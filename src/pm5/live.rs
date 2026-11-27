//! `training_sensors live-pm5`: a read-only live view of the Concept2 PM5 WAL.
//!
//! It tails the newest `source=rower_pm5` segment (never writing, renaming or recovering it), runs
//! the same [`Pm5Deriver`] the archiver uses, and pushes force samples, strokes, status and
//! collector events to the browser over SSE.

use crate::live_server::read_wal_records_incremental;
use crate::pm5::PM5_WAL_SOURCE;
use crate::pm5::csafe::stroke_state_name;
use crate::pm5::derive::{Pm5Derived, Pm5Deriver, Pm5Scalars, Pm5StrokeRow, Pm5TransactionRef};
use crate::sink::WAL_PARTICIPANT_ID;
use crate::source_wal::unix_ns_now;
use crate::wal::{WalBody, WalPathConfig, WalReadMode};
use anyhow::{Context, Result};
use axum::Router;
use axum::extract::State;
use axum::http::header;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse};
use axum::routing::get;
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::broadcast;
use uuid::Uuid;

const PAGE: &str = include_str!("live.html");
const POLL_INTERVAL: Duration = Duration::from_millis(150);
const STROKE_HISTORY: usize = 300;
const EVENT_HISTORY: usize = 50;

#[derive(Clone, Debug)]
pub struct Pm5LiveConfig {
    pub data_dir: PathBuf,
    pub port: u16,
}

/// Incremental reader of the newest PM5 WAL segment.
pub struct Pm5LiveTail {
    source_dir: PathBuf,
    segment: Option<Uuid>,
    offsets: HashMap<Uuid, u64>,
    deriver: Pm5Deriver,
}

impl Pm5LiveTail {
    pub fn new(data_dir: &Path) -> Result<Self> {
        let source_dir =
            WalPathConfig::new(data_dir, WAL_PARTICIPANT_ID, PM5_WAL_SOURCE)?.source_dir();
        Ok(Self {
            source_dir,
            segment: None,
            offsets: HashMap::new(),
            deriver: Pm5Deriver::new(),
        })
    }

    fn newest_segment(&self) -> Result<Option<PathBuf>> {
        if !self.source_dir.exists() {
            return Ok(None);
        }
        let mut newest: Option<(String, PathBuf)> = None;
        for date in std::fs::read_dir(&self.source_dir)
            .with_context(|| format!("scan {}", self.source_dir.display()))?
        {
            let date = date?.path();
            if !date.is_dir() {
                continue;
            }
            for file in std::fs::read_dir(&date)? {
                let path = file?.path();
                let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                    continue;
                };
                if !(name.ends_with(".open") || name.ends_with(".closed"))
                    || !name.starts_with("wal-")
                {
                    continue;
                }
                // `wal-<start timestamp>-...`: the start timestamp orders segments.
                let key = name.get(..30).unwrap_or(name).to_string();
                if newest.as_ref().is_none_or(|(best, _)| key > *best) {
                    newest = Some((key, path));
                }
            }
        }
        Ok(newest.map(|(_, path)| path))
    }

    /// Read new frames and translate them to browser messages.
    pub fn poll(&mut self) -> Result<Vec<Value>> {
        let Some(path) = self.newest_segment()? else {
            return Ok(Vec::new());
        };
        let read =
            match read_wal_records_incremental(&path, WalReadMode::TailTolerant, &self.offsets) {
                Ok(read) => read,
                // The writer may be between creating and filling a new segment, or renaming it.
                Err(_) => return Ok(Vec::new()),
            };
        let mut messages = Vec::new();
        let segment_id = read.header.segment_id;
        if self.segment != Some(segment_id) {
            let mut rows = Vec::new();
            self.deriver.finish(&mut rows);
            messages.extend(rows.iter().filter_map(message_for));
            self.deriver = Pm5Deriver::new();
            self.segment = Some(segment_id);
            messages.push(json!({"type": "segment", "segment_id": segment_id}));
        }
        self.offsets.insert(segment_id, read.valid_end_offset);
        let mut rows = Vec::new();
        for frame in &read.records {
            let record = &frame.record;
            match &record.body {
                WalBody::UsbHidTransaction(body) => {
                    self.deriver.push(
                        Pm5TransactionRef {
                            collector_unix_ns: record.collector_unix_ns,
                            collector_monotonic_ns: record.collector_monotonic_ns,
                            body,
                        },
                        &mut rows,
                    )?;
                }
                WalBody::CollectorEvent(body) => {
                    messages.push(json!({
                        "type": "event",
                        "unix_ns": record.collector_unix_ns,
                        "event": body.event,
                        "severity": body.severity,
                        "detail": body.detail,
                    }));
                }
                WalBody::SessionEnded(body) => messages.push(json!({
                    "type": "event",
                    "unix_ns": record.collector_unix_ns,
                    "event": "session_ended",
                    "severity": "info",
                    "detail": body.reason,
                })),
                _ => {}
            }
            messages.extend(rows.drain(..).filter_map(|row| message_for(&row)));
            messages.push(json!({"type": "record_time", "unix_ns": record.collector_unix_ns}));
        }
        Ok(compact_record_times(messages))
    }
}

/// Keep only the last `record_time` marker of a poll.
fn compact_record_times(messages: Vec<Value>) -> Vec<Value> {
    let last = messages.iter().rposition(|m| m["type"] == "record_time");
    messages
        .into_iter()
        .enumerate()
        .filter(|(index, m)| m["type"] != "record_time" || Some(*index) == last)
        .map(|(_, m)| m)
        .collect()
}

/// Concept2 pace from power: 500 m * (2.8 / watts)^(1/3), in seconds per 500 m.
pub fn pace_s_per_500m(power_w: u16) -> Option<f64> {
    (power_w > 0).then(|| 500.0 * (2.8 / f64::from(power_w)).cbrt())
}

fn scalars_json(scalars: &Pm5Scalars) -> Value {
    json!({
        "power_w": scalars.power_w,
        "pace_s_per_500m": scalars.power_w.and_then(pace_s_per_500m),
        "cadence_spm": scalars.cadence_spm,
        "heart_rate_bpm": scalars.heart_rate_bpm,
        "drag_factor": scalars.drag_factor,
        "work_time_s": scalars.work_time_cs.map(|v| f64::from(v) / 100.0),
        "work_distance_m": scalars.work_distance_dm.map(|v| f64::from(v) / 10.0),
        "workout_state": scalars.workout_state,
        "stroke_state": scalars.stroke_state,
        "stroke_state_name": scalars.stroke_state.map(stroke_state_name),
    })
}

pub fn stroke_json(row: &Pm5StrokeRow) -> Value {
    let stats = row.stats.as_ref();
    json!({
        "type": "stroke",
        "stroke_index": row.stroke_index,
        "drive_start_unix_ns": row.drive_start_unix_ns,
        "n_force_samples": row.force_curve.len(),
        "curve_peak_raw": row.curve_peak_raw,
        "force_curve": row.force_curve,
        "complete": row.complete,
        "calibration_raw_per_lbf": row.calibration_raw_per_lbf,
        "work_j": stats.map(|s| s.work_j),
        "peak_force_lbf": stats.map(|s| f64::from(s.peak_force_centi_lbf) / 100.0),
        "avg_force_lbf": stats.map(|s| f64::from(s.avg_force_centi_lbf) / 100.0),
        "impulse_lbf_s": stats.map(|s| f64::from(s.impulse_centi_lbf_s) / 100.0),
        "drive_time_s": stats.map(|s| f64::from(s.drive_time_cs) / 100.0),
        "recovery_time_s": stats.map(|s| f64::from(s.recovery_time_cs) / 100.0),
        "drive_length_m": stats.map(|s| f64::from(s.drive_length_cm) / 100.0),
        "stroke_distance_m": stats.map(|s| f64::from(s.stroke_distance_cm) / 100.0),
        "pm_stroke_count": stats.map(|s| s.stroke_count),
        "scalars": scalars_json(&row.scalars),
    })
}

fn message_for(row: &Pm5Derived) -> Option<Value> {
    match row {
        // Force samples are batched per poll by `batch_force`.
        Pm5Derived::Force(force) => Some(json!({
            "type": "force",
            "stroke_index": force.stroke_index,
            "sample_index": force.sample_index_in_stroke,
            "force_raw": force.force_raw,
        })),
        Pm5Derived::Stroke(stroke) => Some(stroke_json(stroke)),
        Pm5Derived::Status(status) => {
            let mut value = scalars_json(&status.scalars);
            value["type"] = json!("status");
            value["unix_ns"] = json!(status.unix_ns);
            Some(value)
        }
    }
}

/// Merge consecutive per-sample `force` messages into `{type: force, stroke_index, start, samples}`.
pub fn batch_force(messages: Vec<Value>) -> Vec<Value> {
    let mut out: Vec<Value> = Vec::new();
    for message in messages {
        if message["type"] == "force" {
            if let Some(last) = out.last_mut()
                && last["type"] == "force_batch"
                && last["stroke_index"] == message["stroke_index"]
                && let Some(samples) = last["samples"].as_array_mut()
            {
                samples.push(message["force_raw"].clone());
                continue;
            }
            out.push(json!({
                "type": "force_batch",
                "stroke_index": message["stroke_index"],
                "start": message["sample_index"],
                "samples": [message["force_raw"]],
            }));
        } else {
            out.push(message);
        }
    }
    out
}

#[derive(Default)]
struct Snapshot {
    strokes: VecDeque<Value>,
    status: Option<Value>,
    events: VecDeque<Value>,
    last_record_unix_ns: Option<i64>,
}

impl Snapshot {
    fn apply(&mut self, message: &Value) {
        match message["type"].as_str() {
            Some("stroke") => {
                self.strokes.push_back(message.clone());
                while self.strokes.len() > STROKE_HISTORY {
                    self.strokes.pop_front();
                }
            }
            Some("status") => self.status = Some(message.clone()),
            Some("event") => {
                self.events.push_back(message.clone());
                while self.events.len() > EVENT_HISTORY {
                    self.events.pop_front();
                }
            }
            Some("record_time") => self.last_record_unix_ns = message["unix_ns"].as_i64(),
            // Strokes stay visible across the 30-minute WAL segment rotation.
            _ => {}
        }
    }

    fn to_json(&self) -> Value {
        json!({
            "type": "snapshot",
            "strokes": self.strokes,
            "status": self.status,
            "events": self.events,
            "last_record_unix_ns": self.last_record_unix_ns,
            "now_unix_ns": unix_ns_now(),
        })
    }
}

#[derive(Clone)]
struct AppState {
    snapshot: Arc<Mutex<Snapshot>>,
    tx: broadcast::Sender<String>,
}

async fn page() -> impl IntoResponse {
    ([(header::CACHE_CONTROL, "no-store")], Html(PAGE))
}

async fn events(
    State(state): State<AppState>,
) -> Sse<impl futures::Stream<Item = std::result::Result<Event, Infallible>>> {
    let snapshot = state
        .snapshot
        .lock()
        .map(|snapshot| snapshot.to_json().to_string())
        .unwrap_or_else(|_| json!({"type": "snapshot"}).to_string());
    let rx = state.tx.subscribe();
    let stream = futures::stream::unfold((Some(snapshot), rx), |(first, mut rx)| async move {
        if let Some(first) = first {
            return Some((Ok(Event::default().data(first)), (None, rx)));
        }
        let data = match rx.recv().await {
            Ok(message) => message,
            // A slow browser missed messages: tell it to reconnect for a fresh snapshot.
            Err(broadcast::error::RecvError::Lagged(_)) => json!({"type": "lagged"}).to_string(),
            Err(broadcast::error::RecvError::Closed) => return None,
        };
        Some((Ok(Event::default().data(data)), (None, rx)))
    });
    Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(2)))
}

pub async fn run(config: Pm5LiveConfig) -> Result<()> {
    let mut tail = Pm5LiveTail::new(&config.data_dir)?;
    let (tx, _) = broadcast::channel::<String>(4096);
    let snapshot = Arc::new(Mutex::new(Snapshot::default()));
    let state = AppState {
        snapshot: snapshot.clone(),
        tx: tx.clone(),
    };
    tokio::spawn(async move {
        let mut last_heartbeat = std::time::Instant::now();
        loop {
            match tail.poll() {
                Ok(messages) => {
                    let messages = batch_force(messages);
                    if let Ok(mut snapshot) = snapshot.lock() {
                        for message in &messages {
                            snapshot.apply(message);
                        }
                    }
                    for message in messages {
                        let _ = tx.send(message.to_string());
                    }
                }
                Err(err) => eprintln!("PM5 live tail failed: {err:#}"),
            }
            if last_heartbeat.elapsed() >= Duration::from_secs(1) {
                last_heartbeat = std::time::Instant::now();
                let last = snapshot.lock().ok().and_then(|s| s.last_record_unix_ns);
                let _ = tx.send(
                    json!({"type": "heartbeat", "now_unix_ns": unix_ns_now(), "last_record_unix_ns": last})
                        .to_string(),
                );
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    });
    let app = Router::new()
        .route("/", get(page))
        .route("/events", get(events))
        .with_state(state);
    let addr = format!("127.0.0.1:{}", config.port);
    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .with_context(|| format!("bind PM5 live view on {addr}"))?;
    println!(
        "PM5 live view at http://{} reading WAL under {}",
        listener.local_addr()?,
        config.data_dir.display()
    );
    // Read-only view: exit on Ctrl-C at once instead of waiting for open SSE streams to end.
    tokio::select! {
        served = axum::serve(listener, app) => served.context("serve PM5 live view"),
        _ = tokio::signal::ctrl_c() => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pm5::collector::Pm5Sink;
    use crate::pm5::csafe::Pm5Command;
    use crate::pm5::csafe::test_frames::*;
    use crate::pm5::derive::tests::body;
    use crate::source_wal::SourceWal;
    use std::collections::BTreeMap;

    #[test]
    fn tails_new_frames_and_derives_strokes_across_polls() {
        let dir = std::env::temp_dir().join(format!("pm5_live_test_{}", Uuid::new_v4()));
        let mut wal = SourceWal::open(&dir, PM5_WAL_SOURCE, "test", "t", "{}").unwrap();
        let mut tail = Pm5LiveTail::new(&dir).unwrap();
        let base = crate::source_wal::unix_ns_now();
        let mut t_ms = 0u64;
        let mut send = |wal: &mut SourceWal, step: u64, b| {
            t_ms += step;
            wal.transaction(base + (t_ms as i64) * 1_000_000, t_ms * 1_000_000, b)
                .unwrap();
        };
        send(
            &mut wal,
            50,
            body(
                Pm5Command::Power,
                1,
                Some(&reply(Pm5Command::Power, &[0xC8, 0, 0x58])),
            ),
        );
        send(
            &mut wal,
            50,
            body(Pm5Command::ForcePlot, 2, Some(&forceplot_reply(&[1, 2, 3]))),
        );
        wal.sync().unwrap();
        let first = batch_force(tail.poll().unwrap());
        let types: Vec<_> = first
            .iter()
            .map(|m| m["type"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(
            types,
            vec!["segment", "status", "force_batch", "record_time"]
        );
        assert_eq!(first[1]["power_w"], 200);
        assert_eq!(first[2]["samples"], json!([1, 2, 3]));
        for _ in 0..7 {
            send(
                &mut wal,
                50,
                body(Pm5Command::ForcePlot, 3, Some(&forceplot_reply(&[]))),
            );
        }
        let stats = sample_stats(1, 300);
        send(
            &mut wal,
            10,
            body(Pm5Command::StrokeStats, 3, Some(&strokestats_reply(&stats))),
        );
        wal.event("pm5_disconnected", "error", "unplugged", BTreeMap::new())
            .unwrap();
        wal.sync().unwrap();
        let second = tail.poll().unwrap();
        let stroke = second.iter().find(|m| m["type"] == "stroke").unwrap();
        assert_eq!(stroke["force_curve"], json!([1, 2, 3]));
        assert_eq!(stroke["work_j"], 401);
        assert_eq!(stroke["scalars"]["power_w"], 200);
        assert!(second.iter().any(|m| m["event"] == "pm5_disconnected"));
        let mut snapshot = Snapshot::default();
        for message in first.iter().chain(second.iter()) {
            snapshot.apply(message);
        }
        let json = snapshot.to_json();
        assert_eq!(json["strokes"].as_array().unwrap().len(), 1);
        assert_eq!(json["status"]["power_w"], 200);
        assert!(json["last_record_unix_ns"].as_i64().is_some());
        assert!(tail.poll().unwrap().is_empty());
        wal.close("done", "").unwrap();
        let after_close = tail.poll().unwrap();
        assert!(after_close.iter().any(|m| m["event"] == "session_ended"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn empty_data_dir_has_no_messages_and_pace_matches_concept2() {
        let dir = std::env::temp_dir().join(format!("pm5_live_empty_{}", Uuid::new_v4()));
        let mut tail = Pm5LiveTail::new(&dir).unwrap();
        assert!(tail.poll().unwrap().is_empty());
        assert_eq!(pace_s_per_500m(0), None);
        // 2:00/500 m is about 203 W on a Concept2.
        let pace = pace_s_per_500m(203).unwrap();
        assert!((pace - 120.0).abs() < 0.3, "{pace}");
    }

    #[test]
    fn snapshot_is_bounded() {
        let mut snapshot = Snapshot::default();
        for index in 0..(STROKE_HISTORY + 5) {
            snapshot.apply(&json!({"type": "stroke", "stroke_index": index}));
        }
        for _ in 0..(EVENT_HISTORY + 5) {
            snapshot.apply(&json!({"type": "event"}));
        }
        assert_eq!(snapshot.strokes.len(), STROKE_HISTORY);
        assert_eq!(snapshot.events.len(), EVENT_HISTORY);
        snapshot.apply(&json!({"type": "segment"}));
        assert_eq!(snapshot.strokes.len(), STROKE_HISTORY);
    }
}
