//! Lightweight H10 health summary for the status strip and the test run: ECG / accelerometer
//! packet rates and heart rate over the last few seconds, read from the H10 WAL's raw GATT
//! notifications. The full dashboard stays in `live`.

use super::wal_tail::WalTail;
use crate::config::{BATTERY_LEVEL_UUID, HR_MEASUREMENT_UUID, PMD_DATA_UUID};
use crate::sink::H10_WAL_SOURCE;
use crate::source_wal::unix_ns_now;
use crate::wal::WalBody;
use anyhow::Result;
use base64::Engine;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::path::Path;

const WINDOW_NS: i64 = 5_000_000_000;
/// PMD data frame types (first byte of a PMD data notification).
const PMD_ECG: u8 = 0x00;
const PMD_ACC: u8 = 0x02;

pub struct H10Monitor {
    tail: WalTail,
    ecg: VecDeque<i64>,
    acc: VecDeque<i64>,
    hr: VecDeque<i64>,
    last_hr_bpm: Option<u16>,
    battery_percent: Option<u8>,
    last_notification_ns: Option<i64>,
}

const RECENT_ECG_NS: i64 = 12_000_000_000;

/// Samples (µV) of an uncompressed H10 ECG PMD frame: `[type][timestamp u64][frame type][i24 LE]*`.
pub fn ecg_microvolts(payload: &[u8]) -> Vec<i32> {
    let Some(&frame_type) = payload.get(9) else {
        return Vec::new();
    };
    if payload.first() != Some(&PMD_ECG) || frame_type != 0 {
        return Vec::new(); // compressed or unknown frame types are left to the archiver
    }
    payload[10..]
        .chunks_exact(3)
        .map(|c| i32::from_le_bytes([c[0], c[1], c[2], if c[2] & 0x80 != 0 { 0xff } else { 0 }]))
        .collect()
}

/// Heart rate from a standard Heart Rate Measurement notification (uint8 or uint16 value).
pub fn heart_rate_bpm(payload: &[u8]) -> Option<u16> {
    let flags = *payload.first()?;
    if flags & 0x01 == 0 {
        payload.get(1).map(|&b| u16::from(b))
    } else {
        Some(u16::from_le_bytes([*payload.get(1)?, *payload.get(2)?]))
    }
}

impl H10Monitor {
    pub fn new(data_dir: &Path) -> Result<Self> {
        Ok(Self {
            tail: WalTail::new(data_dir, H10_WAL_SOURCE)?,
            ecg: VecDeque::new(),
            acc: VecDeque::new(),
            hr: VecDeque::new(),
            last_hr_bpm: None,
            battery_percent: None,
            last_notification_ns: None,
        })
    }

    /// Read new notifications; returns the ECG samples (µV, 130 Hz) of the last few seconds, in
    /// order, for the overview waveform. Older history (e.g. at startup) is not replayed.
    pub fn poll(&mut self) -> Result<Vec<i32>> {
        let read = self.tail.poll()?;
        let recent = unix_ns_now() - RECENT_ECG_NS;
        let mut ecg_samples = Vec::new();
        for frame in &read.frames {
            let record = &frame.record;
            if let WalBody::GattReadResponse(body) = &record.body
                && body
                    .characteristic_uuid
                    .eq_ignore_ascii_case(BATTERY_LEVEL_UUID)
            {
                let level = base64::engine::general_purpose::STANDARD
                    .decode(&body.payload_b64)
                    .unwrap_or_default();
                if let Some(&level) = level.first() {
                    self.battery_percent = Some(level);
                }
                continue;
            }
            let WalBody::GattNotification(body) = &record.body else {
                continue;
            };
            let ns = record.collector_unix_ns;
            let uuid = body.characteristic_uuid.to_ascii_lowercase();
            let payload = base64::engine::general_purpose::STANDARD
                .decode(&body.payload_b64)
                .unwrap_or_default();
            self.last_notification_ns = Some(ns);
            if uuid == PMD_DATA_UUID {
                match payload.first() {
                    Some(&PMD_ECG) => {
                        self.ecg.push_back(ns);
                        if ns >= recent {
                            ecg_samples.extend(ecg_microvolts(&payload));
                        }
                    }
                    Some(&PMD_ACC) => self.acc.push_back(ns),
                    _ => {}
                }
            } else if uuid == HR_MEASUREMENT_UUID {
                self.hr.push_back(ns);
                if let Some(bpm) = heart_rate_bpm(&payload) {
                    self.last_hr_bpm = Some(bpm);
                }
            }
        }
        let cutoff = unix_ns_now() - WINDOW_NS;
        for queue in [&mut self.ecg, &mut self.acc, &mut self.hr] {
            while queue.front().is_some_and(|&t| t < cutoff) {
                queue.pop_front();
            }
        }
        Ok(ecg_samples)
    }

    pub fn summary(&self) -> Value {
        let rate = |q: &VecDeque<i64>| q.len() as f64 / (WINDOW_NS as f64 / 1e9);
        let fresh_hr = !self.hr.is_empty();
        json!({
            "ecg_packets_per_s": rate(&self.ecg),
            "acc_packets_per_s": rate(&self.acc),
            "hr_per_s": rate(&self.hr),
            "hr_bpm": if fresh_hr { self.last_hr_bpm } else { None },
            "battery_percent": self.battery_percent,
            "last_notification_age_ms": self.last_notification_ns.map(|ns| (unix_ns_now() - ns) / 1_000_000),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_signed_24_bit_ecg_samples() {
        let mut frame = vec![PMD_ECG];
        frame.extend(0u64.to_le_bytes());
        frame.push(0);
        frame.extend([0x10, 0x00, 0x00, 0xff, 0xff, 0xff, 0x00, 0x00, 0x80]);
        assert_eq!(ecg_microvolts(&frame), vec![16, -1, -8_388_608]);
        frame[9] = 0x80; // compressed: not decoded here
        assert!(ecg_microvolts(&frame).is_empty());
    }

    #[test]
    fn parses_both_heart_rate_formats() {
        assert_eq!(heart_rate_bpm(&[0x00, 72]), Some(72));
        assert_eq!(heart_rate_bpm(&[0x01, 0x2c, 0x01]), Some(300));
        assert_eq!(heart_rate_bpm(&[0x16, 61, 0x10, 0x03]), Some(61));
        assert_eq!(heart_rate_bpm(&[]), None);
    }
}
