//! "Test run": one button that starts every device and checks it end to end before a session.
//!
//! The test only ever starts things: every collector and capture it starts keeps recording
//! afterwards, and neither finishing nor cancelling the test stops anything (Stop test only
//! cancels the checks). Checks run concurrently and report pass / warn / fail with a
//! plain-language detail:
//! - H10: the collector is started if needed, then ECG, accelerometer and heart-rate notifications
//!   must arrive in the WAL;
//! - Verity: the collector is started if needed, then PPG and accelerometer must arrive;
//! - PM5: the collector is started if needed, then a fresh status burst must arrive;
//! - seca: the normal capture is started at the selected rate if none is running, then judged by
//!   its live statistics over a short window (blocks arriving, none missing or malformed);
//! - BP5S: one `bp5s measure` (the cuff inflates once); passes with a valid reading;
//! - markers, competing processes and free disk space.

use super::{AppState, SECA_MAX_DURATION_S, SecaTransport, start_seca_capture};
use crate::source_wal::unix_ns_now;
use serde::Serialize;
use serde_json::Value;
use std::time::{Duration, Instant};

const H10_WAIT: Duration = Duration::from_secs(45);
const VERITY_WAIT: Duration = Duration::from_secs(45);
const PM5_WAIT: Duration = Duration::from_secs(20);
/// How long a seca capture may take to connect and deliver its first blocks.
const SECA_WAIT: Duration = Duration::from_secs(60);
/// Window over which a running seca capture's delivery and loss are judged.
const SECA_WINDOW: Duration = Duration::from_secs(5);
/// Outer backstop: scan + handshake (seconds) + the session's own 60 s measurement limit, after
/// which the session itself sends STOP and the cuff deflates.
const BP5S_WAIT: Duration = Duration::from_secs(90);

#[derive(Clone, Debug, Serialize)]
pub struct Check {
    pub name: &'static str,
    pub label: &'static str,
    /// pending, running, pass, warn, fail or skip.
    pub status: &'static str,
    pub detail: String,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct TestRun {
    pub id: u64,
    pub running: bool,
    pub started_unix_ms: Option<i64>,
    pub finished_unix_ms: Option<i64>,
    pub checks: Vec<Check>,
    pub cancelled: bool,
}

/// Cancel the running test: mark unfinished checks cancelled and make the still-running check
/// tasks' later updates no-ops (the run id moves on). Nothing is stopped: collectors, captures and
/// an in-progress BP measurement carry on (the BP5S tab's Stop / deflate ends a measurement).
/// Returns false if no test is running.
pub fn stop(state: &AppState) -> bool {
    let mut run = state.test_run.lock().unwrap_or_else(|e| e.into_inner());
    if !run.running {
        return false;
    }
    for check in run.checks.iter_mut() {
        if check.status == "running" || check.status == "pending" {
            check.status = "skip";
            check.detail = "cancelled (Stop test)".to_string();
        }
    }
    run.running = false;
    run.cancelled = true;
    run.finished_unix_ms = Some(chrono::Utc::now().timestamp_millis());
    run.id += 1;
    true
}

const CHECKS: [(&str, &str); 8] = [
    ("h10", "Polar H10: ECG, accelerometer, heart rate"),
    ("verity", "Polar Verity Sense: PPG, accelerometer"),
    ("pm5", "Concept2 PM5: USB status"),
    ("seca", "seca CT331: capture started, live delivery"),
    ("bp5s", "iHealth BP5S: one measurement (the cuff inflates)"),
    ("markers", "Session markers"),
    ("conflicts", "No competing recorders"),
    ("disk", "Free disk space"),
];

fn set(state: &AppState, id: u64, name: &str, status: &'static str, detail: impl Into<String>) {
    let mut run = state.test_run.lock().unwrap_or_else(|e| e.into_inner());
    if run.id != id {
        return;
    }
    if let Some(check) = run.checks.iter_mut().find(|c| c.name == name) {
        check.status = status;
        check.detail = detail.into();
    }
}

/// The collector's own most recent output line (supervisor lines skipped), for failure details.
fn last_log(state: &AppState, proc: &str) -> String {
    let lines = state.proc(proc).map(|p| p.log_tail(50)).unwrap_or_default();
    lines
        .iter()
        .rev()
        .map(|l| l.get(13..).unwrap_or(l)) // drop the HH:MM:SS.mmm stamp
        .find(|l| !l.starts_with("[studio]") && !l.trim().is_empty())
        .map(|l| l.chars().take(200).collect())
        .unwrap_or_else(|| "no output yet".to_string())
}

/// Start a test run unless one is in progress. Returns false if one is already running.
pub fn start(
    state: &AppState,
    seca_transport: SecaTransport,
    seca_rate: u32,
    seca_device: Option<String>,
) -> bool {
    let id = {
        let mut run = state.test_run.lock().unwrap_or_else(|e| e.into_inner());
        if run.running {
            return false;
        }
        *run = TestRun {
            id: run.id + 1,
            running: true,
            started_unix_ms: Some(chrono::Utc::now().timestamp_millis()),
            finished_unix_ms: None,
            cancelled: false,
            checks: CHECKS
                .iter()
                .map(|&(name, label)| Check {
                    name,
                    label,
                    status: "running",
                    detail: String::new(),
                })
                .collect(),
        };
        run.id
    };
    let state = state.clone();
    tokio::spawn(async move {
        tokio::join!(
            check_h10(&state, id),
            check_verity(&state, id),
            check_pm5(&state, id),
            check_seca(&state, id, seca_transport, seca_rate, seca_device),
            check_bp5s(&state, id),
            check_markers(&state, id),
            check_conflicts(&state, id),
            check_disk(&state, id),
        );
        let mut run = state.test_run.lock().unwrap_or_else(|e| e.into_inner());
        if run.id == id {
            run.running = false;
            run.finished_unix_ms = Some(chrono::Utc::now().timestamp_millis());
        }
    });
    true
}

async fn check_h10(state: &AppState, id: u64) {
    if let Some(p) = state.proc("h10")
        && !p.status().wanted
    {
        p.start(None);
    }
    set(
        state,
        id,
        "h10",
        "running",
        "waiting for ECG from the H10 (wear it, wet the electrodes)",
    );
    let started = Instant::now();
    let mut ecg_seen = false;
    while started.elapsed() < H10_WAIT {
        let summary = state.h10.lock().map(|s| s.clone()).unwrap_or(Value::Null);
        let ecg = summary["ecg_packets_per_s"].as_f64().unwrap_or(0.0);
        let acc = summary["acc_packets_per_s"].as_f64().unwrap_or(0.0);
        let hr = summary["hr_bpm"].as_u64();
        ecg_seen |= ecg > 0.0;
        if ecg > 0.0 && acc > 0.0 && hr.is_some() {
            set(
                state,
                id,
                "h10",
                "pass",
                format!(
                    "ECG {ecg:.1} packets/s, accelerometer {acc:.1} packets/s, HR {} bpm",
                    hr.unwrap_or(0)
                ),
            );
            return;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let summary = state.h10.lock().map(|s| s.clone()).unwrap_or(Value::Null);
    if ecg_seen {
        set(
            state,
            id,
            "h10",
            "warn",
            format!("ECG arrives but not every stream: {summary}"),
        );
    } else {
        set(
            state,
            id,
            "h10",
            "fail",
            format!(
                "no ECG within {}s. Wear the strap with wet electrodes. Collector: {}",
                H10_WAIT.as_secs(),
                last_log(state, "h10")
            ),
        );
    }
}

async fn check_verity(state: &AppState, id: u64) {
    if let Some(p) = state.proc("verity")
        && !p.status().wanted
    {
        p.start(None);
    }
    set(
        state,
        id,
        "verity",
        "running",
        "waiting for PPG from the Verity Sense (switch it on, wear it snugly on skin)",
    );
    let started = Instant::now();
    let mut ppg_seen = false;
    while started.elapsed() < VERITY_WAIT {
        let summary = state
            .verity
            .lock()
            .map(|s| s.clone())
            .unwrap_or(Value::Null);
        let ppg = summary["ppg_packets_per_s"].as_f64().unwrap_or(0.0);
        let acc = summary["acc_packets_per_s"].as_f64().unwrap_or(0.0);
        ppg_seen |= ppg > 0.0;
        if ppg > 0.0 && acc > 0.0 {
            let hr = summary["hr_bpm"]
                .as_u64()
                .map_or(String::new(), |bpm| format!(", HR {bpm} bpm"));
            set(
                state,
                id,
                "verity",
                "pass",
                format!("PPG {ppg:.1} packets/s, accelerometer {acc:.1} packets/s{hr}"),
            );
            return;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let summary = state
        .verity
        .lock()
        .map(|s| s.clone())
        .unwrap_or(Value::Null);
    if ppg_seen {
        set(
            state,
            id,
            "verity",
            "warn",
            format!("PPG arrives but not every stream: {summary}"),
        );
    } else {
        set(
            state,
            id,
            "verity",
            "fail",
            format!(
                "no PPG within {}s. Switch the Verity on (press its button) and keep it near the Mac. Collector: {}",
                VERITY_WAIT.as_secs(),
                last_log(state, "verity")
            ),
        );
    }
}

async fn check_pm5(state: &AppState, id: u64) {
    if let Some(p) = state.proc("pm5")
        && !p.status().wanted
    {
        p.start(None);
    }
    set(
        state,
        id,
        "pm5",
        "running",
        "waiting for a PM5 status burst (press a PM5 key to wake it)",
    );
    let started = Instant::now();
    while started.elapsed() < PM5_WAIT {
        let status = state.pm5_status.lock().ok().and_then(|s| s.clone());
        if let Some(status) = status
            && status["unix_ns"]
                .as_i64()
                .is_some_and(|ns| unix_ns_now() - ns < 3_000_000_000)
        {
            set(
                state,
                id,
                "pm5",
                "pass",
                format!(
                    "drag factor {}, power {} W, rate {} spm, PM heart rate {}, distance {} m",
                    status["drag_factor"],
                    status["power_w"],
                    status["cadence_spm"],
                    status["heart_rate_bpm"],
                    status["work_distance_m"],
                ),
            );
            return;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    set(
        state,
        id,
        "pm5",
        "fail",
        format!(
            "no PM5 data within {}s. Plug the USB-B cable into the Mac, press a PM5 key, close ErgData/pm5tool. Collector: {}",
            PM5_WAIT.as_secs(),
            last_log(state, "pm5")
        ),
    );
}

fn seca_stats(state: &AppState) -> Value {
    use super::Feed;
    state
        .seca_hub
        .feed
        .lock()
        .map(|f| f.snapshot()["stats"].clone())
        .unwrap_or(Value::Null)
}

fn seca_summary(stats: &Value) -> String {
    format!(
        "delivered {} samples/s/channel, {} blocks, {} missing, {} malformed / {} decode errors, battery {}",
        stats["delivered_hz"]
            .as_f64()
            .map_or("–".to_string(), |v| format!("{v:.0}")),
        stats["blocks"],
        stats["missing_blocks"],
        stats["malformed_rx"],
        stats["decode_errors"],
        stats["battery_percent"]
            .as_u64()
            .map_or("–".to_string(), |b| format!("{b}%")),
    )
}

async fn check_seca(
    state: &AppState,
    id: u64,
    transport: SecaTransport,
    rate: u32,
    device: Option<String>,
) {
    let Some(p) = state.proc("seca").cloned() else {
        return;
    };
    let already = p.is_active();
    if !already {
        // The normal capture, exactly as the seca Start button starts it; it keeps recording.
        if let Err((_, message)) = start_seca_capture(
            state,
            transport,
            rate,
            device,
            false,
            SECA_MAX_DURATION_S,
            "studio",
        ) {
            set(state, id, "seca", "fail", message);
            return;
        }
        set(
            state,
            id,
            "seca",
            "running",
            format!("capture started at {rate} Hz, waiting for data"),
        );
    }
    let prefix = if already {
        "capture already running".to_string()
    } else {
        format!("capture started at {rate} Hz and left running")
    };
    // Wait until blocks are arriving (connection and configuration take a few seconds).
    let started = Instant::now();
    let mut last = seca_stats(state)["blocks"].as_u64().unwrap_or(0);
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let blocks = seca_stats(state)["blocks"].as_u64().unwrap_or(0);
        if blocks > last {
            break;
        }
        last = blocks;
        if !p.is_active() || started.elapsed() >= SECA_WAIT {
            let why = if p.is_active() {
                format!("no data within {}s", SECA_WAIT.as_secs())
            } else {
                "the capture ended".to_string()
            };
            set(
                state,
                id,
                "seca",
                "fail",
                format!("{prefix}: {why}. Capture: {}", last_log(state, "seca")),
            );
            return;
        }
    }
    // Judge delivery and loss over a fixed window, from counter deltas (earlier loss in a long
    // capture does not count against this test).
    let before = seca_stats(state);
    tokio::time::sleep(SECA_WINDOW).await;
    let after = seca_stats(state);
    let delta = |key: &str| {
        after[key]
            .as_u64()
            .unwrap_or(0)
            .saturating_sub(before[key].as_u64().unwrap_or(0))
    };
    let (blocks, missing) = (delta("blocks"), delta("missing_blocks"));
    let bad = delta("malformed_rx") + delta("decode_errors");
    let status = if blocks == 0 {
        "fail"
    } else if missing == 0 && bad == 0 {
        "pass"
    } else {
        "warn"
    };
    let lost = if blocks + missing > 0 {
        100.0 * missing as f64 / (blocks + missing) as f64
    } else {
        0.0
    };
    set(
        state,
        id,
        "seca",
        status,
        format!(
            "{prefix}. Last {}s: {blocks} blocks, {missing} missing ({lost:.1}%), {bad} malformed. Session: {}",
            SECA_WINDOW.as_secs(),
            seca_summary(&after)
        ),
    );
}

async fn check_bp5s(state: &AppState, id: u64) {
    let Some(p) = state.proc("bp5s").cloned() else {
        return;
    };
    let looping = state.bp_loop.lock().map(|l| l.running).unwrap_or(false);
    if p.is_active() || looping {
        set(
            state,
            id,
            "bp5s",
            "skip",
            "a BP5S session or loop is running",
        );
        return;
    }
    set(
        state,
        id,
        "bp5s",
        "running",
        "measuring: the cuff inflates once. Sit still, arm relaxed at heart level",
    );
    let t0 = unix_ns_now();
    p.start(Some(super::bp5s_measure_args(
        &state.config.data_dir,
        "measure",
        0,
    )));
    state
        .auto_marker("bp5s_measure", "test_run".to_string())
        .await;
    let started = Instant::now();
    tokio::time::sleep(Duration::from_millis(500)).await;
    while p.is_active() && started.elapsed() < BP5S_WAIT {
        let pressure = latest_pressure(state, t0);
        if let Some(mmhg) = pressure {
            set(
                state,
                id,
                "bp5s",
                "running",
                format!("measuring: cuff at {mmhg} mmHg"),
            );
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    if p.is_active() {
        // Safety backstop for a hung session (the measurement's own limit is 60 s): STOP is
        // sent and the cuff deflates. A BP measurement is not a recording.
        p.stop();
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let reading = state.bp5s_last.lock().ok().and_then(|r| r.clone());
    match reading.filter(|r| r["unix_ns"].as_i64().is_some_and(|ns| ns >= t0)) {
        Some(r) => set(
            state,
            id,
            "bp5s",
            "pass",
            format!(
                "{}/{} mmHg, pulse {} bpm{}",
                r["systolic_mmhg"],
                r["diastolic_mmhg"],
                r["pulse_bpm"],
                if r["irregular_heartbeat"] == true {
                    ", irregular heartbeat flagged"
                } else {
                    ""
                }
            ),
        ),
        None => set(
            state,
            id,
            "bp5s",
            "fail",
            format!(
                "no reading. Press the cuff's button to wake it, keep the arm still, retry. Session: {}",
                last_log(state, "bp5s")
            ),
        ),
    }
}

/// Current cuff pressure of a measurement started after `t0`, from the live BP5S view.
fn latest_pressure(state: &AppState, t0: i64) -> Option<u64> {
    use super::Feed;
    let snapshot = state.bp5s_hub.feed.lock().ok()?.snapshot();
    let last = snapshot["wave"].as_array()?.last()?.clone();
    (last["unix_ns"].as_i64()? >= t0)
        .then(|| last["p"].as_u64())
        .flatten()
}

async fn check_markers(state: &AppState, id: u64) {
    match state
        .marker("test_run", Some("studio test run".into()))
        .await
    {
        Ok(_) => set(
            state,
            id,
            "markers",
            "pass",
            "marker written to the manual_events WAL",
        ),
        Err(err) => set(state, id, "markers", "fail", format!("{err:#}")),
    }
}

async fn check_conflicts(state: &AppState, id: u64) {
    let conflicts = state
        .conflicts
        .lock()
        .map(|c| c.clone())
        .unwrap_or_default();
    if conflicts.is_empty() {
        set(state, id, "conflicts", "pass", "none found");
    } else {
        set(
            state,
            id,
            "conflicts",
            "fail",
            format!("stop these first: {}", conflicts.join("; ")),
        );
    }
}

async fn check_disk(state: &AppState, id: u64) {
    match free_bytes(&state.config.data_dir) {
        Some(free) => {
            let gb = free as f64 / 1e9;
            let status = if gb < 2.0 {
                "fail"
            } else if gb < 10.0 {
                "warn"
            } else {
                "pass"
            };
            set(
                state,
                id,
                "disk",
                status,
                format!("{gb:.0} GB free in the data directory"),
            );
        }
        None => set(state, id, "disk", "warn", "could not read free space"),
    }
}

fn free_bytes(path: &std::path::Path) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt;
    let c_path = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
    // SAFETY: statvfs fills the zeroed struct for a valid NUL-terminated path.
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) } != 0 {
        return None;
    }
    Some(stat.f_bavail as u64 * stat.f_frsize as u64)
}
