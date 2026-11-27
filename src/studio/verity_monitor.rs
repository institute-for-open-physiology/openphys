//! Polar Verity Sense live view for the studio: status (battery, heart rate, clock set, stream
//! starts, packet rates) and decoded PPG / accelerometer / gyro / PPI, read from the Verity WAL's
//! raw GATT records. The raw PMD frames in the WAL stay canonical; this is display only.

use super::Feed;
use super::wal_tail::WalTail;
use crate::config::{BATTERY_LEVEL_UUID, HR_MEASUREMENT_UUID, PMD_DATA_UUID};
use crate::sink::VERITY_WAL_SOURCE;
use crate::source_wal::unix_ns_now;
use crate::wal::WalBody;
use anyhow::Result;
use base64::Engine;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::path::Path;

use super::h10_monitor::heart_rate_bpm;

const WINDOW_NS: i64 = 5_000_000_000;
/// Waveform history replayed at startup (the tail reads the whole current segment).
const RECENT_NS: i64 = 12_000_000_000;
const PMD_PPG: u8 = 0x01;
const PMD_ACC: u8 = 0x02;
const PMD_PPI: u8 = 0x03;
const PMD_GYRO: u8 = 0x05;
/// Verity PPG frame type 0: 3 photodiode channels + ambient, 22-bit (3-byte) reference samples.
const PPG_CHANNELS: usize = 4;
const PPG_REF_BYTES: usize = 3;
/// Verity ACC / GYRO: 3 axes, 16-bit.
const MOTION_REF_BYTES: usize = 2;
/// Collector events worth showing on the Verity tab.
const NOTABLE_EVENTS: &[&str] = &[
    "connected",
    "psftp_set_local_time_success",
    "psftp_set_local_time_error",
    "psftp_set_local_time_unavailable",
    "pmd_stream_start_confirmed",
    "optional_stream_start_failed",
    "central_device_disconnected",
    "notification_watchdog_timeout",
    "pmd_watchdog_timeout",
    "ppg_watchdog_timeout",
    "acc_watchdog_timeout",
    "ctrl_c",
];

pub struct VerityMonitor {
    tail: WalTail,
    ppg: VecDeque<i64>,
    acc: VecDeque<i64>,
    gyro: VecDeque<i64>,
    ppi: VecDeque<i64>,
    hr: VecDeque<i64>,
    last_hr_bpm: Option<u16>,
    battery_percent: Option<u8>,
    clock_set_unix_ns: Option<i64>,
    last_notification_ns: Option<i64>,
}

/// Decoded output of one poll, already in studio message form.
#[derive(Default)]
pub struct VerityPoll {
    /// Summed photodiode channels (ambient excluded), for the overview trace.
    pub ppg_sum: Vec<i32>,
    /// Messages for the Verity tab stream.
    pub messages: Vec<Value>,
}

fn sign_extend(bytes: &[u8]) -> i32 {
    let mut value: i32 = 0;
    for (i, b) in bytes.iter().enumerate() {
        value |= i32::from(*b) << (8 * i);
    }
    let shift = 32 - 8 * bytes.len() as u32;
    (value << shift) >> shift
}

fn signed_bits(payload: &[u8], bit_offset: usize, width: usize) -> i32 {
    let mut value: i64 = 0;
    for i in 0..width {
        let bit = bit_offset + i;
        if (payload[bit / 8] >> (bit % 8)) & 1 == 1 {
            value |= 1 << i;
        }
    }
    if width > 0 && value & (1 << (width - 1)) != 0 {
        value -= 1 << width;
    }
    value as i32
}

/// Polar PMD sample content: uncompressed rows of `channels` little-endian values, or a delta
/// frame (reference sample, then `[bit width][count][packed deltas]` blocks).
fn decode_samples(
    content: &[u8],
    compressed: bool,
    channels: usize,
    ref_bytes: usize,
) -> Vec<Vec<i32>> {
    let ref_len = channels * ref_bytes;
    if !compressed {
        return content
            .chunks_exact(ref_len)
            .map(|c| c.chunks_exact(ref_bytes).map(sign_extend).collect())
            .collect();
    }
    if content.len() < ref_len {
        return Vec::new();
    }
    let mut current: Vec<i32> = content[..ref_len]
        .chunks_exact(ref_bytes)
        .map(sign_extend)
        .collect();
    let mut out = vec![current.clone()];
    let mut offset = ref_len;
    while offset + 2 <= content.len() {
        let width = content[offset] as usize;
        let count = content[offset + 1] as usize;
        offset += 2;
        if width == 0 || count == 0 || width > 32 {
            continue;
        }
        let byte_len = (width * count * channels).div_ceil(8);
        if offset + byte_len > content.len() {
            break;
        }
        let block = &content[offset..offset + byte_len];
        offset += byte_len;
        for s in 0..count {
            for (ch, value) in current.iter_mut().enumerate() {
                *value = value.wrapping_add(signed_bits(block, (s * channels + ch) * width, width));
            }
            out.push(current.clone());
        }
    }
    out
}

/// `(measurement type, compressed, content)` of a PMD data frame `[type][ts u64][frame type][..]`.
fn split_frame(payload: &[u8]) -> Option<(u8, bool, &[u8])> {
    if payload.len() < 10 {
        return None;
    }
    Some((payload[0], payload[9] & 0x80 != 0, &payload[10..]))
}

/// PPG rows `[ch0, ch1, ch2, ambient]` of a Verity PPG frame (frame type 0 only).
pub fn ppg_rows(payload: &[u8]) -> Vec<Vec<i32>> {
    match split_frame(payload) {
        Some((PMD_PPG, compressed, content)) if payload[9] & 0x7f == 0 => {
            decode_samples(content, compressed, PPG_CHANNELS, PPG_REF_BYTES)
        }
        _ => Vec::new(),
    }
}

/// Summed photodiode channels per sample instant (ambient excluded).
pub fn ppg_samples(payload: &[u8]) -> Vec<i32> {
    ppg_rows(payload)
        .iter()
        .map(|r| r[..3].iter().map(|&v| i64::from(v)).sum::<i64>() as i32)
        .collect()
}

/// PPI entries: `[hr u8][ppi ms u16][error estimate ms u16][flags u8]` per beat.
fn ppi_items(content: &[u8]) -> Vec<Value> {
    content
        .chunks_exact(6)
        .map(|c| {
            json!({
                "hr_bpm": c[0],
                "ppi_ms": u16::from_le_bytes([c[1], c[2]]),
                "error_ms": u16::from_le_bytes([c[3], c[4]]),
                "blocker": c[5] & 0x01 != 0,
                "skin_contact": c[5] & 0x02 != 0,
            })
        })
        .collect()
}

impl VerityMonitor {
    pub fn new(data_dir: &Path) -> Result<Self> {
        Ok(Self {
            tail: WalTail::new(data_dir, VERITY_WAL_SOURCE)?,
            ppg: VecDeque::new(),
            acc: VecDeque::new(),
            gyro: VecDeque::new(),
            ppi: VecDeque::new(),
            hr: VecDeque::new(),
            last_hr_bpm: None,
            battery_percent: None,
            clock_set_unix_ns: None,
            last_notification_ns: None,
        })
    }

    pub fn poll(&mut self) -> Result<VerityPoll> {
        let read = self.tail.poll()?;
        let recent = unix_ns_now() - RECENT_NS;
        let mut out = VerityPoll::default();
        let decode = |b64: &str| {
            base64::engine::general_purpose::STANDARD
                .decode(b64)
                .unwrap_or_default()
        };
        for frame in &read.frames {
            let record = &frame.record;
            let ns = record.collector_unix_ns;
            match &record.body {
                WalBody::GattNotification(body) => {
                    let uuid = body.characteristic_uuid.to_ascii_lowercase();
                    let payload = decode(&body.payload_b64);
                    self.last_notification_ns = Some(ns);
                    if uuid == HR_MEASUREMENT_UUID {
                        self.hr.push_back(ns);
                        if let Some(bpm) = heart_rate_bpm(&payload) {
                            self.last_hr_bpm = Some(bpm);
                        }
                        continue;
                    }
                    if uuid != PMD_DATA_UUID {
                        continue;
                    }
                    let Some((kind, compressed, content)) = split_frame(&payload) else {
                        continue;
                    };
                    let fresh = ns >= recent;
                    match kind {
                        PMD_PPG => {
                            self.ppg.push_back(ns);
                            if fresh {
                                let rows = ppg_rows(&payload);
                                out.ppg_sum.extend(ppg_samples(&payload));
                                out.messages
                                    .push(json!({"type": "ppg", "unix_ns": ns, "rows": rows}));
                            }
                        }
                        PMD_ACC | PMD_GYRO => {
                            if kind == PMD_ACC {
                                self.acc.push_back(ns);
                            } else {
                                self.gyro.push_back(ns);
                            }
                            if fresh {
                                let rows = decode_samples(content, compressed, 3, MOTION_REF_BYTES);
                                let name = if kind == PMD_ACC { "acc" } else { "gyro" };
                                out.messages
                                    .push(json!({"type": name, "unix_ns": ns, "rows": rows}));
                            }
                        }
                        PMD_PPI => {
                            self.ppi.push_back(ns);
                            let items = ppi_items(content);
                            if !items.is_empty() {
                                out.messages
                                    .push(json!({"type": "ppi", "unix_ns": ns, "items": items}));
                            }
                        }
                        _ => {}
                    }
                }
                WalBody::GattReadResponse(body)
                    if body
                        .characteristic_uuid
                        .eq_ignore_ascii_case(BATTERY_LEVEL_UUID) =>
                {
                    if let Some(&level) = decode(&body.payload_b64).first() {
                        self.battery_percent = Some(level);
                    }
                }
                WalBody::CollectorEvent(body) if NOTABLE_EVENTS.contains(&body.event.as_str()) => {
                    if body.event == "psftp_set_local_time_success" {
                        self.clock_set_unix_ns = Some(ns);
                    }
                    out.messages.push(json!({
                        "type": "event", "unix_ns": ns, "event": body.event, "detail": body.detail,
                    }));
                }
                _ => {}
            }
        }
        let cutoff = unix_ns_now() - WINDOW_NS;
        for queue in [
            &mut self.ppg,
            &mut self.acc,
            &mut self.gyro,
            &mut self.ppi,
            &mut self.hr,
        ] {
            while queue.front().is_some_and(|&t| t < cutoff) {
                queue.pop_front();
            }
        }
        Ok(out)
    }

    pub fn summary(&self) -> Value {
        let rate = |q: &VecDeque<i64>| q.len() as f64 / (WINDOW_NS as f64 / 1e9);
        json!({
            "ppg_packets_per_s": rate(&self.ppg),
            "acc_packets_per_s": rate(&self.acc),
            "gyro_packets_per_s": rate(&self.gyro),
            "ppi_packets_per_s": rate(&self.ppi),
            "hr_bpm": if self.hr.is_empty() { None } else { self.last_hr_bpm },
            "battery_percent": self.battery_percent,
            "clock_set_unix_ms": self.clock_set_unix_ns.map(|ns| ns / 1_000_000),
            "last_notification_age_ms": self.last_notification_ns.map(|ns| (unix_ns_now() - ns) / 1_000_000),
        })
    }
}

/// Late subscribers to the Verity tab get the last few seconds of every stream and recent events.
#[derive(Default)]
pub struct VeritySnapshot {
    recent: VecDeque<Value>,
    events: VecDeque<Value>,
    ppi: VecDeque<Value>,
}

impl Feed for VeritySnapshot {
    fn apply(&mut self, message: &Value) {
        match message["type"].as_str() {
            Some("event") => {
                self.events.push_back(message.clone());
                while self.events.len() > 40 {
                    self.events.pop_front();
                }
            }
            Some("ppi") => {
                self.ppi.push_back(message.clone());
                while self.ppi.len() > 60 {
                    self.ppi.pop_front();
                }
            }
            Some(_) => {
                self.recent.push_back(message.clone());
                // ~10 s of PPG, ACC and GYRO packets (each ~1 packet/s).
                while self.recent.len() > 60 {
                    self.recent.pop_front();
                }
            }
            None => {}
        }
    }

    fn snapshot(&self) -> Value {
        json!({"type": "snapshot", "recent": self.recent, "events": self.events, "ppi": self.ppi})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header(kind: u8, frame_type: u8) -> Vec<u8> {
        let mut frame = vec![kind];
        frame.extend(0u64.to_le_bytes());
        frame.push(frame_type);
        frame
    }

    #[test]
    fn decodes_uncompressed_ppg_summing_three_channels() {
        let mut frame = header(PMD_PPG, 0x00);
        // ch0=1, ch1=2, ch2=-1, ambient=100 (ignored in the sum)
        frame.extend([1, 0, 0, 2, 0, 0, 0xff, 0xff, 0xff, 100, 0, 0]);
        assert_eq!(ppg_samples(&frame), vec![2]);
        assert_eq!(ppg_rows(&frame), vec![vec![1, 2, -1, 100]]);
    }

    #[test]
    fn decodes_delta_compressed_ppg() {
        let mut frame = header(PMD_PPG, 0x80);
        frame.extend([10, 0, 0, 20, 0, 0, 30, 0, 0, 5, 0, 0]);
        // one block: width 4, 1 sample, deltas +1, +2, -1, 0 over four channels
        frame.extend([4, 1, 0x21, 0x0f]);
        assert_eq!(ppg_samples(&frame), vec![60, 62]);
        assert!(ppg_samples(&header(PMD_PPG, 0x87)).is_empty());
    }

    #[test]
    fn decodes_compressed_motion_and_ppi() {
        // reference x=1, y=-1, z=256; one block width 2, 1 sample: deltas +1, -1, 0
        let content = [1, 0, 0xff, 0xff, 0, 1, 2, 1, 0b0000_1101, 0];
        assert_eq!(
            decode_samples(&content, true, 3, MOTION_REF_BYTES),
            vec![vec![1, -1, 256], vec![2, -2, 256]]
        );
        let items = ppi_items(&[60, 0xe8, 0x03, 10, 0, 0x02]);
        assert_eq!(items[0]["ppi_ms"], 1000);
        assert_eq!(items[0]["skin_contact"], true);
    }
}
