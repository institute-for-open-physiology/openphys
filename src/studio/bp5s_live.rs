//! Live view of the iHealth BP5S WAL: every raw frame, cuff pressure, the 50 Hz pulse channel,
//! readings and collector events, derived with the same [`Bp5sDeriver`] the archiver uses.

use super::Feed;
use super::wal_tail::WalTail;
use crate::bp5s::derive::{Bp5sDerived, Bp5sDeriver};
use crate::bp5s::session::BP5S_WAL_SOURCE;
use crate::wal::WalBody;
use anyhow::Result;
use base64::Engine;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::path::Path;

const RAW_HISTORY: usize = 300;
const EVENT_HISTORY: usize = 100;
const READING_HISTORY: usize = 100;
/// 180 s measurement limit at 50 Hz, plus fill samples.
const WAVE_HISTORY: usize = 10_000;

pub struct Bp5sLive {
    tail: WalTail,
    deriver: Bp5sDeriver,
}

fn decode_b64(encoded: &str) -> Vec<u8> {
    base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .unwrap_or_default()
}

impl Bp5sLive {
    pub fn new(data_dir: &Path) -> Result<Self> {
        Ok(Self {
            tail: WalTail::new(data_dir, BP5S_WAL_SOURCE)?,
            deriver: Bp5sDeriver::new(),
        })
    }

    pub fn poll(&mut self) -> Result<Vec<Value>> {
        let read = self.tail.poll()?;
        let mut messages = Vec::new();
        if read.new_segment {
            // Each `bp5s` command is one session and one segment.
            self.deriver = Bp5sDeriver::new();
            messages.push(json!({"type": "session"}));
        }
        let mut waves: Vec<Value> = Vec::new();
        for frame in &read.frames {
            let record = &frame.record;
            let unix_ns = record.collector_unix_ns;
            match &record.body {
                WalBody::GattNotification(body) => {
                    let payload = decode_b64(&body.payload_b64);
                    messages.push(json!({
                        "type": "raw", "unix_ns": unix_ns, "dir": "rx",
                        "uuid": short_uuid(&body.characteristic_uuid), "hex": hex::encode(&payload),
                    }));
                    let mut out = Vec::new();
                    self.deriver.notification(
                        unix_ns,
                        &body.characteristic_uuid,
                        &payload,
                        &mut out,
                    );
                    for row in out {
                        match row {
                            Bp5sDerived::Wave(w) => waves.push(json!({
                                "unix_ns": w.unix_ns,
                                "m": w.measurement_index,
                                "phase": w.phase,
                                "p": w.pressure_mmhg,
                                "pulse": w.pulse_raw,
                                "i": w.sample_index,
                                "beat": w.beat,
                                "rec": w.recovered,
                            })),
                            Bp5sDerived::Reading(r) => messages.push(json!({
                                "type": "reading",
                                "unix_ns": r.unix_ns,
                                "origin": r.origin,
                                "measurement_index": r.measurement_index,
                                "systolic_mmhg": r.systolic_mmhg,
                                "diastolic_mmhg": r.diastolic_mmhg,
                                "pulse_bpm": r.pulse_bpm,
                                "irregular_heartbeat": r.irregular_heartbeat,
                                "hsd": r.hsd,
                                "memory_index": r.memory_index,
                                "device_unix_s": r.device_unix_s,
                                "body_movement": r.body_movement,
                            })),
                            Bp5sDerived::Battery { unix_ns, percent } => messages.push(
                                json!({"type": "battery", "unix_ns": unix_ns, "percent": percent}),
                            ),
                            Bp5sDerived::Event {
                                unix_ns,
                                event,
                                detail,
                            } => messages.push(json!({
                                "type": "event", "unix_ns": unix_ns, "event": event,
                                "severity": if event.contains("error") || event.contains("gap") { "warning" } else { "info" },
                                "detail": detail,
                            })),
                        }
                    }
                }
                WalBody::GattWriteRequest(body) => messages.push(json!({
                    "type": "raw", "unix_ns": unix_ns, "dir": "tx",
                    "uuid": short_uuid(&body.characteristic_uuid),
                    "hex": hex::encode(decode_b64(&body.payload_b64)),
                    "reason": body.reason,
                })),
                WalBody::CollectorEvent(body) => messages.push(json!({
                    "type": "event", "unix_ns": unix_ns, "event": body.event,
                    "severity": body.severity, "detail": body.detail,
                })),
                WalBody::SessionStarted(_) => messages.push(json!({
                    "type": "event", "unix_ns": unix_ns, "event": "session_started",
                    "severity": "info", "detail": "",
                })),
                WalBody::SessionEnded(body) => messages.push(json!({
                    "type": "event", "unix_ns": unix_ns, "event": "session_ended",
                    "severity": "info", "detail": body.reason,
                })),
                _ => {}
            }
            messages.push(json!({"type": "record_time", "unix_ns": unix_ns}));
        }
        if !waves.is_empty() {
            messages.push(json!({"type": "wave", "samples": waves}));
        }
        Ok(compact_record_times(messages))
    }
}

/// The cuff's most recent battery report in the recorded WAL (newest sessions first, at most
/// `max_segments` read), as a `{"type": "battery", ...}` message. Lets the studio show the level
/// after a restart instead of waiting for the next session.
pub fn last_recorded_battery(data_dir: &Path, max_segments: usize) -> Option<Value> {
    let source_dir =
        crate::wal::WalPathConfig::new(data_dir, crate::sink::WAL_PARTICIPANT_ID, BP5S_WAL_SOURCE)
            .ok()?
            .source_dir();
    for path in super::wal_tail::segments_newest_first(&source_dir)
        .into_iter()
        .take(max_segments)
    {
        let Ok(read) = crate::live_server::read_wal_records_incremental(
            &path,
            crate::wal::WalReadMode::TailTolerant,
            &std::collections::HashMap::new(),
        ) else {
            continue;
        };
        let mut deriver = Bp5sDeriver::new();
        let mut last = None;
        for frame in &read.records {
            if let WalBody::GattNotification(body) = &frame.record.body {
                let mut out = Vec::new();
                deriver.notification(
                    frame.record.collector_unix_ns,
                    &body.characteristic_uuid,
                    &decode_b64(&body.payload_b64),
                    &mut out,
                );
                for row in out {
                    if let Bp5sDerived::Battery { unix_ns, percent } = row {
                        last = Some(
                            json!({"type": "battery", "unix_ns": unix_ns, "percent": percent}),
                        );
                    }
                }
            }
        }
        if last.is_some() {
            return last;
        }
    }
    None
}

fn short_uuid(uuid: &str) -> String {
    uuid.get(..8).unwrap_or(uuid).to_string()
}

pub(super) fn compact_record_times(messages: Vec<Value>) -> Vec<Value> {
    let last = messages.iter().rposition(|m| m["type"] == "record_time");
    messages
        .into_iter()
        .enumerate()
        .filter(|(index, m)| m["type"] != "record_time" || Some(*index) == last)
        .map(|(_, m)| m)
        .collect()
}

#[derive(Default)]
pub struct Bp5sSnapshot {
    raw: VecDeque<Value>,
    events: VecDeque<Value>,
    readings: VecDeque<Value>,
    wave: VecDeque<Value>,
    battery: Option<Value>,
    last_record_unix_ns: Option<i64>,
}

fn push_bounded(queue: &mut VecDeque<Value>, value: Value, limit: usize) {
    queue.push_back(value);
    while queue.len() > limit {
        queue.pop_front();
    }
}

impl Feed for Bp5sSnapshot {
    fn apply(&mut self, message: &Value) {
        match message["type"].as_str() {
            Some("raw") => push_bounded(&mut self.raw, message.clone(), RAW_HISTORY),
            Some("event") => push_bounded(&mut self.events, message.clone(), EVENT_HISTORY),
            Some("reading") => push_bounded(&mut self.readings, message.clone(), READING_HISTORY),
            Some("battery") => self.battery = Some(message.clone()),
            Some("session") => self.wave.clear(),
            Some("wave") => {
                if let Some(samples) = message["samples"].as_array() {
                    for sample in samples {
                        push_bounded(&mut self.wave, sample.clone(), WAVE_HISTORY);
                    }
                }
            }
            Some("record_time") => self.last_record_unix_ns = message["unix_ns"].as_i64(),
            _ => {}
        }
    }

    fn snapshot(&self) -> Value {
        json!({
            "type": "snapshot",
            "raw": self.raw,
            "events": self.events,
            "readings": self.readings,
            "wave": self.wave,
            "battery": self.battery,
            "last_record_unix_ns": self.last_record_unix_ns,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bp5s::protocol::test_support::device_frames;
    use crate::bp5s::protocol::{
        CMD_BATTERY, CMD_PULSE, CMD_RESULT, CMD_START_MEASURE, NOTIFY_UUID,
    };
    use crate::source_wal::SourceWal;
    use crate::wal::GattNotificationBody;

    #[test]
    fn finds_the_last_recorded_battery_across_sessions() {
        let dir = std::env::temp_dir().join(format!("bp5s_bat_{}", uuid::Uuid::new_v4()));
        assert!(last_recorded_battery(&dir, 10).is_none());
        let write = |percent: Option<u8>| {
            let mut cuff = SourceWal::open(&dir, BP5S_WAL_SOURCE, "test", "t", "{}").unwrap();
            if let Some(percent) = percent {
                for frame in device_frames(2, CMD_BATTERY, &[percent, 0]) {
                    cuff.append_now(WalBody::GattNotification(
                        GattNotificationBody::from_payload(NOTIFY_UUID, "bp5s", &frame).unwrap(),
                    ))
                    .unwrap();
                }
            }
            cuff.close("done", "").unwrap();
            // Segment names start with a millisecond timestamp; keep them distinct.
            std::thread::sleep(std::time::Duration::from_millis(5));
        };
        write(Some(64));
        write(Some(61));
        write(None); // newest session without a battery read
        let battery = last_recorded_battery(&dir, 10).unwrap();
        assert_eq!(battery["percent"], 61);
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn tails_cuff_frames_into_wave_reading_and_raw_messages() {
        let dir = std::env::temp_dir().join(format!("bp5s_live_{}", uuid::Uuid::new_v4()));
        let mut live = Bp5sLive::new(&dir).unwrap();
        assert!(live.poll().unwrap().is_empty());

        let mut cuff = SourceWal::open(&dir, BP5S_WAL_SOURCE, "test", "t", "{}").unwrap();
        let mut seq = 2u8;
        let mut send = |cuff: &mut SourceWal, cmd: u8, payload: Vec<u8>| {
            for frame in device_frames(seq, cmd, &payload) {
                cuff.append_now(WalBody::GattNotification(
                    GattNotificationBody::from_payload(NOTIFY_UUID, "bp5s", &frame).unwrap(),
                ))
                .unwrap();
            }
            seq = seq.wrapping_add(8);
        };
        send(&mut cuff, CMD_START_MEASURE, vec![]);
        send(
            &mut cuff,
            CMD_PULSE,
            vec![0, 0x08, 0x01, 1, 2, 3, 4, 0, 0, 0, 0],
        );
        let first = live.poll().unwrap();
        assert_eq!(first[0]["type"], "session");
        let wave = first.iter().find(|m| m["type"] == "wave").unwrap();
        assert_eq!(wave["samples"].as_array().unwrap().len(), 4);
        assert!(first.iter().any(|m| m["type"] == "raw" && m["dir"] == "rx"));

        send(&mut cuff, CMD_RESULT, vec![43, 82, 72, 0, 0]);
        send(&mut cuff, CMD_BATTERY, vec![90, 0]);
        let second = live.poll().unwrap();
        assert!(!second.iter().any(|m| m["type"] == "session"));
        let reading = second.iter().find(|m| m["type"] == "reading").unwrap();
        assert_eq!(reading["diastolic_mmhg"], 82);
        assert_eq!(reading["pulse_bpm"], 72);
        assert!(
            second
                .iter()
                .any(|m| m["type"] == "battery" && m["percent"] == 90)
        );

        let mut snapshot = Bp5sSnapshot::default();
        for m in first.iter().chain(second.iter()) {
            snapshot.apply(m);
        }
        let snap = snapshot.snapshot();
        assert_eq!(snap["readings"].as_array().unwrap().len(), 1);
        assert_eq!(snap["wave"].as_array().unwrap().len(), 4);
        cuff.close("done", "").unwrap();
        std::fs::remove_dir_all(dir).ok();
    }

    /// Writes a synthetic cuff measurement into `$STUDIO_BP5S_DEMO_DIR` for eyeballing the studio
    /// page: `STUDIO_BP5S_DEMO_DIR=... cargo test bp5s_demo -- --ignored`.
    #[test]
    #[ignore]
    fn bp5s_demo_session() {
        use crate::bp5s::protocol::{CMD_FILL_PRESSURE, CMD_PULSE_BEAT};
        let Ok(dir) = std::env::var("STUDIO_BP5S_DEMO_DIR") else {
            return;
        };
        let dir = std::path::PathBuf::from(dir);
        let mut cuff = SourceWal::open(&dir, BP5S_WAL_SOURCE, "demo", "t", "{}").unwrap();
        let start = crate::source_wal::unix_ns_now() - 40_000_000_000;
        let mut t = start;
        let mut seq = 2u8;
        let raw = |mmhg: f64| ((mmhg * 4096.0 - 150.0) / 300.0).max(0.0) as u16;
        let mut send = |cuff: &mut SourceWal, t: i64, cmd: u8, payload: Vec<u8>| {
            for frame in device_frames(seq, cmd, &payload) {
                cuff.append_at(
                    t,
                    0,
                    WalBody::GattNotification(
                        GattNotificationBody::from_payload(NOTIFY_UUID, "bp5s", &frame).unwrap(),
                    ),
                )
                .unwrap();
            }
            seq = seq.wrapping_add(8);
        };
        send(&mut cuff, t, CMD_START_MEASURE, vec![]);
        for k in 0..60 {
            t += 100_000_000;
            let p = raw(f64::from(k) * 3.0).to_be_bytes();
            send(&mut cuff, t, CMD_FILL_PRESSURE, vec![p[0], p[1], 0]);
        }
        let mut previous = [0u8; 4];
        for packet in 0..300u32 {
            t += 80_010_000;
            let mmhg = 180.0 - f64::from(packet) * 0.4;
            let p = raw(mmhg).to_be_bytes();
            let mut new = [0u8; 4];
            for (k, v) in new.iter_mut().enumerate() {
                let phase = ((packet * 4 + k as u32) % 42) as f64 / 42.0;
                let envelope = (-((mmhg - 110.0) / 25.0).powi(2)).exp();
                *v = (128.0 + 100.0 * envelope * (-(phase - 0.2).powi(2) / 0.01).exp()) as u8;
            }
            let beat = (packet * 4) % 42 < 4;
            let mut payload = vec![(packet % 256) as u8, p[0], p[1]];
            payload.extend(new);
            payload.extend(previous);
            previous = new;
            send(
                &mut cuff,
                t,
                if beat { CMD_PULSE_BEAT } else { CMD_PULSE },
                payload,
            );
        }
        send(
            &mut cuff,
            t + 500_000_000,
            CMD_RESULT,
            vec![122 - 78, 78, 71, 0, 0],
        );
        send(&mut cuff, t + 600_000_000, CMD_BATTERY, vec![80, 0]);
        cuff.close("done", "").unwrap();
    }
}
