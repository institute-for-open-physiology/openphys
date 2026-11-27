//! Live view of a seca CT331 USB capture: tails the capture journal (`records.jsonl`, written and
//! fsynced by `scripts/seca_usb_capture.py`), decodes acquisition frames with the independent
//! Rust decoder and sends 12-lead ECG (box-car decimated for display only), block-counter
//! continuity, lead-off flags, battery and wire statistics. The journal is opened read-only.

use super::Feed;
use super::bp5s_live::compact_record_times;
use crate::seca;
use anyhow::{Context, Result};
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

/// Display rate after decimation. Raw samples stay in the journal untouched.
const DISPLAY_HZ: u32 = 500;
/// Upper bound on journal bytes read per poll, so a backlog cannot stall the server.
const MAX_READ_PER_POLL: usize = 16 << 20;
const EVENT_HISTORY: usize = 200;

#[derive(Default)]
struct Stats {
    tx: u64,
    rx: u64,
    rx_bytes: u64,
    acquisition_rx: u64,
    idle: u64,
    malformed: u64,
    decode_errors: u64,
    blocks: u64,
    missing_blocks: u64,
    gap_events: u64,
    first_block_unix_ns: Option<i64>,
    last_block_unix_ns: Option<i64>,
    last_rx_unix_ns: Option<i64>,
}

pub struct SecaLive {
    dir: Option<PathBuf>,
    offset: u64,
    partial: Vec<u8>,
    rate: Option<u32>,
    nv_per_count: f64,
    decim: usize,
    acc: [f64; 12],
    acc_valid: [bool; 12],
    acc_n: usize,
    next_counter: Option<u32>,
    stats: Stats,
    battery: Option<u8>,
    charging: Option<bool>,
    lead_off: Option<u8>,
    configuration: Option<String>,
    ended: Option<Value>,
}

impl SecaLive {
    pub fn new() -> Self {
        Self {
            dir: None,
            offset: 0,
            partial: Vec::new(),
            rate: None,
            nv_per_count: 0.0,
            decim: 1,
            acc: [0.0; 12],
            acc_valid: [true; 12],
            acc_n: 0,
            next_counter: None,
            stats: Stats::default(),
            battery: None,
            charging: None,
            lead_off: None,
            configuration: None,
            ended: None,
        }
    }

    /// Follow a new capture directory from its first record.
    pub fn follow(&mut self, dir: PathBuf, rate: u32) -> Value {
        *self = Self::new();
        self.set_rate(rate);
        self.dir = Some(dir);
        json!({"type": "session", "rate_hz": rate, "display_hz": self.display_hz()})
    }

    fn set_rate(&mut self, rate: u32) {
        self.rate = Some(rate);
        self.nv_per_count = seca::nano_volts_per_count(rate)
            .map(f64::from)
            .unwrap_or(0.0);
        self.decim = (rate / DISPLAY_HZ).max(1) as usize;
    }

    fn display_hz(&self) -> f64 {
        self.rate
            .map(|r| f64::from(r) / self.decim as f64)
            .unwrap_or(0.0)
    }

    pub fn poll(&mut self) -> Result<Vec<Value>> {
        let Some(dir) = self.dir.clone() else {
            return Ok(Vec::new());
        };
        let path = dir.join("records.jsonl");
        let mut file = match std::fs::File::open(&path) {
            Ok(file) => file,
            Err(_) => return Ok(Vec::new()), // capture has not created its journal yet
        };
        let len = file.metadata().context("stat seca journal")?.len();
        if len <= self.offset {
            return Ok(Vec::new());
        }
        file.seek(SeekFrom::Start(self.offset))?;
        let want = usize::try_from(len - self.offset)
            .unwrap_or(MAX_READ_PER_POLL)
            .min(MAX_READ_PER_POLL);
        let mut buf = vec![0_u8; want];
        file.read_exact(&mut buf).context("read seca journal")?;
        self.offset += want as u64;
        self.partial.extend_from_slice(&buf);
        let Some(last_newline) = self.partial.iter().rposition(|&b| b == b'\n') else {
            return Ok(Vec::new());
        };
        let complete: Vec<u8> = self.partial.drain(..=last_newline).collect();
        let mut messages = Vec::new();
        let mut leads: Vec<Vec<Option<f32>>> = vec![Vec::new(); 12];
        for line in complete.split(|&b| b == b'\n') {
            if line.is_empty() {
                continue;
            }
            let Ok(entry) = serde_json::from_slice::<Value>(line) else {
                messages.push(event_msg(None, "journal_parse_error", "warning", json!({})));
                continue;
            };
            let unix_ns = entry["unix_ns"].as_i64();
            match entry["type"].as_str() {
                Some("wire") => self.wire(&entry, unix_ns, &mut leads, &mut messages),
                Some("event") => self.journal_event(&entry, unix_ns, &mut messages),
                _ => {}
            }
            if let Some(ns) = unix_ns {
                messages.push(json!({"type": "record_time", "unix_ns": ns}));
            }
        }
        if leads.iter().any(|l| !l.is_empty()) {
            messages.push(json!({"type": "ecg", "display_hz": self.display_hz(), "leads": leads}));
        }
        messages.push(self.stats_msg());
        Ok(compact_record_times(messages))
    }

    fn wire(
        &mut self,
        entry: &Value,
        unix_ns: Option<i64>,
        leads: &mut [Vec<Option<f32>>],
        messages: &mut Vec<Value>,
    ) {
        if entry["direction"] == "tx" {
            self.stats.tx += 1;
            return;
        }
        let Ok(bytes) = hex::decode(entry["hex"].as_str().unwrap_or("")) else {
            self.stats.malformed += 1;
            return;
        };
        self.stats.rx += 1;
        self.stats.rx_bytes += bytes.len() as u64;
        self.stats.last_rx_unix_ns = unix_ns;
        if seca::validate_frame(&bytes).is_err() {
            self.stats.malformed += 1;
            return;
        }
        if bytes.len() == 11 {
            self.stats.idle += 1;
        }
        let acquisition = entry["acquisition"].as_bool().unwrap_or(false);
        let packet = match seca::decode(&bytes) {
            Ok(packet) => packet,
            Err(err) => {
                self.stats.decode_errors += 1;
                messages.push(event_msg(
                    unix_ns,
                    "decode_error",
                    "warning",
                    json!({"error": err.to_string(), "len": bytes.len()}),
                ));
                return;
            }
        };
        if let Some(b) = packet.battery_percent {
            self.battery = Some(b);
        }
        if packet.charging.is_some() {
            self.charging = packet.charging;
        }
        if let Some(config) = packet.configuration {
            self.configuration = Some(config);
        }
        if !acquisition {
            return;
        }
        self.stats.acquisition_rx += 1;
        for block in &packet.blocks {
            if let Some(expected) = self.next_counter
                && block.counter != expected
            {
                let missing = block.counter.wrapping_sub(expected);
                // A counter that went backwards is reported as a discontinuity, not a huge gap.
                if missing < 1 << 20 {
                    self.stats.missing_blocks += u64::from(missing);
                }
                self.stats.gap_events += 1;
                messages.push(event_msg(
                    unix_ns,
                    "block_counter_gap",
                    "warning",
                    json!({"expected": expected, "got": block.counter}),
                ));
            }
            self.next_counter = Some(block.counter.wrapping_add(1));
            self.stats.blocks += 1;
            if self.stats.first_block_unix_ns.is_none() {
                self.stats.first_block_unix_ns = unix_ns;
            }
            self.stats.last_block_unix_ns = unix_ns;
            self.lead_off = block.lead_off;
            let samples = block.channels.first().map_or(0, Vec::len);
            for sample in 0..samples {
                let values = seca::lead_sample(block, sample);
                for (lead, value) in values.iter().enumerate() {
                    match value {
                        Some(v) => self.acc[lead] += v,
                        None => self.acc_valid[lead] = false,
                    }
                }
                self.acc_n += 1;
                if self.acc_n == self.decim {
                    let scale = self.nv_per_count / 1e6 / self.acc_n as f64; // counts -> mV
                    for (lead, out) in leads.iter_mut().enumerate() {
                        let mv = self.acc[lead] * scale;
                        out.push(
                            self.acc_valid[lead].then(|| ((mv * 1000.0).round() / 1000.0) as f32),
                        );
                    }
                    self.acc = [0.0; 12];
                    self.acc_valid = [true; 12];
                    self.acc_n = 0;
                }
            }
        }
    }

    fn journal_event(&mut self, entry: &Value, unix_ns: Option<i64>, messages: &mut Vec<Value>) {
        let name = entry["event"].as_str().unwrap_or("event");
        let mut details = entry.clone();
        if let Some(map) = details.as_object_mut() {
            for key in ["type", "event", "unix_ns", "monotonic_ns"] {
                map.remove(key);
            }
        }
        if name == "acquisition_start"
            && let Some(rate) = entry["requested_sample_rate_hz"].as_u64()
            && let Ok(rate) = u32::try_from(rate)
            && Some(rate) != self.rate
        {
            self.set_rate(rate);
        }
        let severity = match name {
            "malformed_frame" | "partial_read" => "warning",
            "session_end" if entry["errors"].as_array().is_some_and(|e| !e.is_empty()) => "error",
            _ => "info",
        };
        if name == "session_end" {
            self.ended = Some(details.clone());
        }
        messages.push(event_msg(unix_ns, name, severity, details));
    }

    fn stats_msg(&self) -> Value {
        let s = &self.stats;
        let delivered_hz = match (s.first_block_unix_ns, s.last_block_unix_ns) {
            (Some(first), Some(last)) if last > first + 1_000_000_000 => {
                Some((s.blocks.saturating_sub(1) as f64) * 32.0 / ((last - first) as f64 / 1e9))
            }
            _ => None,
        };
        json!({
            "type": "stats",
            "rate_hz": self.rate,
            "display_hz": self.display_hz(),
            "tx": s.tx,
            "rx": s.rx,
            "rx_bytes": s.rx_bytes,
            "acquisition_rx": s.acquisition_rx,
            "idle_rx": s.idle,
            "malformed_rx": s.malformed,
            "decode_errors": s.decode_errors,
            "blocks": s.blocks,
            "samples_per_channel": s.blocks * 32,
            "missing_blocks": s.missing_blocks,
            "gap_events": s.gap_events,
            "delivered_hz": delivered_hz,
            "last_rx_unix_ns": s.last_rx_unix_ns,
            "battery_percent": self.battery,
            "charging": self.charging,
            "lead_off_mask": self.lead_off,
            "configuration": self.configuration,
            "ended": self.ended,
            "journal_bytes": self.offset,
        })
    }
}

fn event_msg(unix_ns: Option<i64>, name: &str, severity: &str, details: Value) -> Value {
    json!({"type": "event", "unix_ns": unix_ns, "event": name, "severity": severity, "details": details})
}

/// Mounted volumes that look like a seca CT331 (`ecg.txt` + `ecg.dat`). Only directory metadata is
/// read; opening `ecg.dat` would consume the device stream.
pub fn seca_volumes() -> Vec<String> {
    let mut found = Vec::new();
    if let Ok(entries) = std::fs::read_dir("/Volumes") {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.join("ecg.txt").is_file() && path.join("ecg.dat").is_file() {
                found.push(path.display().to_string());
            }
        }
    }
    found.sort();
    found
}

/// Serial ports of paired seca recorders over Bluetooth (macOS names them `cu.<Bluetooth name>`).
pub fn seca_ports() -> Vec<String> {
    let mut found = Vec::new();
    if let Ok(entries) = std::fs::read_dir("/dev") {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with("cu.") && name.to_ascii_lowercase().contains("seca") {
                found.push(format!("/dev/{name}"));
            }
        }
    }
    found.sort();
    found
}

pub fn journal_mtime_age_ms(dir: &Path) -> Option<i64> {
    let modified = std::fs::metadata(dir.join("records.jsonl"))
        .and_then(|m| m.modified())
        .ok()?;
    Some(
        std::time::SystemTime::now()
            .duration_since(modified)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0),
    )
}

#[derive(Default)]
pub struct SecaSnapshot {
    session: Option<Value>,
    stats: Option<Value>,
    events: VecDeque<Value>,
    last_record_unix_ns: Option<i64>,
}

impl Feed for SecaSnapshot {
    fn apply(&mut self, message: &Value) {
        match message["type"].as_str() {
            Some("session") => {
                *self = Self::default();
                self.session = Some(message.clone());
            }
            Some("stats") => self.stats = Some(message.clone()),
            Some("event") => {
                self.events.push_back(message.clone());
                while self.events.len() > EVENT_HISTORY {
                    self.events.pop_front();
                }
            }
            Some("record_time") => self.last_record_unix_ns = message["unix_ns"].as_i64(),
            _ => {}
        }
    }

    fn snapshot(&self) -> Value {
        json!({
            "type": "snapshot",
            "session": self.session,
            "stats": self.stats,
            "events": self.events,
            "last_record_unix_ns": self.last_record_unix_ns,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::seca::tests::{frame, group};

    #[test]
    fn decodes_journal_lines_counts_gaps_and_decimates() {
        let dir = std::env::temp_dir().join(format!("seca_live_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let journal = dir.join("records.jsonl");
        let payload = group(4); // one block of 32 samples per frame
        let packet = |counter: u32| frame(&payload, counter);
        let line = |hex: String, acquisition: bool| {
            format!(
                "{{\"type\":\"wire\",\"direction\":\"rx\",\"hex\":\"{hex}\",\"acquisition\":{acquisition},\"unix_ns\":1000}}\n"
            )
        };
        let mut text = String::new();
        text.push_str("{\"type\":\"event\",\"event\":\"acquisition_start\",\"requested_sample_rate_hz\":1000,\"unix_ns\":1}\n");
        text.push_str(&line(hex::encode(packet(10)), true));
        text.push_str(&line(hex::encode(packet(13)), true)); // two blocks missing
        text.push_str("{\"type\":\"wire\",\"direction\":\"rx\",\"hex\":\"55aa00\""); // partial line
        std::fs::write(&journal, &text).unwrap();

        let mut live = SecaLive::new();
        live.follow(dir.clone(), 1000);
        let messages = live.poll().unwrap();
        let stats = messages.iter().find(|m| m["type"] == "stats").unwrap();
        assert_eq!(stats["blocks"], 2);
        assert_eq!(stats["missing_blocks"], 2);
        assert_eq!(stats["acquisition_rx"], 2);
        let ecg = messages.iter().find(|m| m["type"] == "ecg").unwrap();
        // 2 blocks x 32 samples at 1000 Hz, decimated by 2 for a 500 Hz display.
        assert_eq!(ecg["leads"].as_array().unwrap().len(), 12);
        assert_eq!(ecg["leads"][0].as_array().unwrap().len(), 32);
        assert!(messages.iter().any(|m| m["event"] == "block_counter_gap"));
        // The partial last line is held back until it is complete.
        assert!(!live.partial.is_empty());
        std::fs::remove_dir_all(dir).ok();
    }
}
