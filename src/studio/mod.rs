//! `training_sensors studio`: one local app for every OpenPhys device.
//!
//! It supervises the existing collectors and dashboards as child processes (Polar H10 `collect` +
//! `live`, Concept2 PM5 `collect-pm5` + `live-pm5`, seca CT331 USB capture, iHealth BP5S
//! `bp5s measure|info`) and serves one page: a status strip, session markers, the H10 and PM5
//! dashboards, and new live views for the seca (12-lead ECG and wire statistics) and the BP5S (cuff
//! pressure, pulse channel, readings and raw frames). Nothing leaves the machine; every view reads
//! the same canonical WAL / journal the archiver uses.

mod bp5s_live;
mod h10_monitor;
mod procs;
mod seca_live;
mod test_run;
mod verity_monitor;
mod wal_tail;

use crate::bp5s::session::BP5S_WAL_SOURCE;
use crate::pm5::PM5_WAL_SOURCE;
use crate::pm5::live::Pm5LiveTail;
use crate::sink::{H10_WAL_SOURCE, VERITY_WAL_SOURCE, WAL_PARTICIPANT_ID};
use crate::wal::WalPathConfig;
use anyhow::{Context, Result};
use axum::extract::{Path as AxumPath, State};
use axum::http::{StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use procs::{ManagedProc, ProcSpec};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use tokio::sync::broadcast;

const PAGE: &str = include_str!("studio.html");
const POLL_INTERVAL: Duration = Duration::from_millis(100);
const SECA_RATES: [u32; 6] = [1000, 2000, 4000, 8000, 16000, 32000];
/// The capture's own upper bound; Stop ends it earlier.
const SECA_MAX_DURATION_S: u32 = 86_400;

#[derive(Clone, Debug)]
pub struct StudioConfig {
    pub data_dir: PathBuf,
    pub port: u16,
    pub h10_port: u16,
    pub pm5_port: u16,
    pub h10_target: String,
    pub verity_target: String,
    pub start_verity: bool,
    pub verity_offline: crate::config::VerityOfflineMode,
    pub python: String,
    pub seca_rate: u32,
    pub start_h10: bool,
    pub start_pm5: bool,
    pub open_browser: bool,
    /// Follow an existing capture directory (`records.jsonl` + `session.json`) at launch.
    pub seca_view: Option<PathBuf>,
}

/// Something with a bounded snapshot for late subscribers, fed by the same messages it broadcasts.
pub trait Feed: Send + 'static {
    fn apply(&mut self, message: &Value);
    fn snapshot(&self) -> Value;
}

struct Hub<F: Feed> {
    feed: Mutex<F>,
    tx: broadcast::Sender<String>,
}

impl<F: Feed> Hub<F> {
    fn new(feed: F) -> Arc<Self> {
        let (tx, _) = broadcast::channel(4096);
        Arc::new(Self {
            feed: Mutex::new(feed),
            tx,
        })
    }

    fn publish(&self, messages: Vec<Value>) {
        if let Ok(mut feed) = self.feed.lock() {
            for message in &messages {
                feed.apply(message);
            }
        }
        for message in messages {
            let _ = self.tx.send(message.to_string());
        }
    }

    fn sse(
        self: &Arc<Self>,
    ) -> Sse<impl futures::Stream<Item = Result<Event, Infallible>> + use<F>> {
        let snapshot = self
            .feed
            .lock()
            .map(|feed| feed.snapshot().to_string())
            .unwrap_or_else(|_| json!({"type": "snapshot"}).to_string());
        let rx = self.tx.subscribe();
        let stream = futures::stream::unfold((Some(snapshot), rx), |(first, mut rx)| async move {
            if let Some(first) = first {
                return Some((Ok(Event::default().data(first)), (None, rx)));
            }
            let data = match rx.recv().await {
                Ok(message) => message,
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    json!({"type": "lagged"}).to_string()
                }
                Err(broadcast::error::RecvError::Closed) => return None,
            };
            Some((Ok(Event::default().data(data)), (None, rx)))
        });
        Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(2)))
    }
}

#[derive(Default)]
struct SecaSession {
    dir: Option<PathBuf>,
    rate: Option<u32>,
    volume: Option<String>,
    started_unix_ms: Option<i64>,
}

/// Live waveforms for the overview: H10 ECG and the PM5 force curve. Seca and BP5S have their
/// own streams. A late subscriber gets the last strokes, status and a few seconds of ECG.
#[derive(Default)]
struct OverviewSnapshot {
    ecg: std::collections::VecDeque<i32>,
    ppg: std::collections::VecDeque<i32>,
    strokes: std::collections::VecDeque<Value>,
    pm5_status: Option<Value>,
}

const OVERVIEW_ECG_SAMPLES: usize = 1300; // 10 s at 130 Hz
const OVERVIEW_PPG_SAMPLES: usize = 550; // 10 s at 55 Hz

impl Feed for OverviewSnapshot {
    fn apply(&mut self, message: &Value) {
        match message["type"].as_str() {
            Some("h10_ecg") => {
                for v in message["samples"].as_array().into_iter().flatten() {
                    self.ecg.push_back(v.as_i64().unwrap_or(0) as i32);
                }
                while self.ecg.len() > OVERVIEW_ECG_SAMPLES {
                    self.ecg.pop_front();
                }
            }
            Some("verity_ppg") => {
                for v in message["samples"].as_array().into_iter().flatten() {
                    self.ppg.push_back(v.as_i64().unwrap_or(0) as i32);
                }
                while self.ppg.len() > OVERVIEW_PPG_SAMPLES {
                    self.ppg.pop_front();
                }
            }
            Some("stroke") => {
                self.strokes.push_back(message.clone());
                while self.strokes.len() > 2 {
                    self.strokes.pop_front();
                }
            }
            Some("status") => self.pm5_status = Some(message.clone()),
            _ => {}
        }
    }

    fn snapshot(&self) -> Value {
        json!({"type": "snapshot", "ecg": self.ecg, "ppg": self.ppg, "strokes": self.strokes, "pm5_status": self.pm5_status})
    }
}

struct Studio {
    config: StudioConfig,
    overview_hub: Arc<Hub<OverviewSnapshot>>,
    procs: BTreeMap<&'static str, ManagedProc>,
    seca_hub: Arc<Hub<seca_live::SecaSnapshot>>,
    bp5s_hub: Arc<Hub<bp5s_live::Bp5sSnapshot>>,
    verity_hub: Arc<Hub<verity_monitor::VeritySnapshot>>,
    bp5s_battery: Mutex<Option<Value>>,
    seca_session: Mutex<SecaSession>,
    seca_follow: Mutex<Option<(PathBuf, u32)>>,
    pm5_status: Mutex<Option<Value>>,
    pm5_strokes: Mutex<u64>,
    bp5s_last: Mutex<Option<Value>>,
    bp_loop: Mutex<BpLoop>,
    h10: Mutex<Value>,
    verity: Mutex<Value>,
    test_run: Mutex<test_run::TestRun>,
    markers: Mutex<std::collections::VecDeque<Value>>,
    conflicts: Mutex<Vec<String>>,
    shutdown: AtomicBool,
    http: reqwest::Client,
}

type AppState = Arc<Studio>;

fn source_dir(data_dir: &Path, source: &str) -> Option<PathBuf> {
    WalPathConfig::new(data_dir, WAL_PARTICIPANT_ID, source)
        .ok()
        .map(|c| c.source_dir())
}

fn age_ms(mtime: SystemTime) -> i64 {
    SystemTime::now()
        .duration_since(mtime)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn wal_age_ms(data_dir: &Path, source: &str) -> Option<i64> {
    let dir = source_dir(data_dir, source)?;
    wal_tail::newest_segment_with_mtime(&dir)
        .ok()
        .flatten()
        .map(|(_, mtime)| age_ms(mtime))
}

impl Studio {
    fn proc(&self, name: &str) -> Option<&ManagedProc> {
        self.procs.get(name)
    }

    fn state_json(&self) -> Value {
        let data_dir = &self.config.data_dir;
        let procs: Vec<_> = self.procs.values().map(|p| p.status()).collect();
        let seca = self.seca_session.lock().map(|s| {
            json!({
                "dir": s.dir.as_ref().map(|d| d.display().to_string()),
                "rate_hz": s.rate,
                "volume": s.volume,
                "started_unix_ms": s.started_unix_ms,
                "journal_age_ms": s.dir.as_deref().and_then(seca_live::journal_mtime_age_ms),
            })
        });
        json!({
            "now_unix_ms": chrono::Utc::now().timestamp_millis(),
            "data_dir": data_dir.display().to_string(),
            "ports": {"h10": self.config.h10_port, "pm5": self.config.pm5_port},
            "processes": procs,
            "data_age_ms": {
                "h10": wal_age_ms(data_dir, H10_WAL_SOURCE),
                "verity": wal_age_ms(data_dir, VERITY_WAL_SOURCE),
                "pm5": wal_age_ms(data_dir, PM5_WAL_SOURCE),
                "bp5s": wal_age_ms(data_dir, BP5S_WAL_SOURCE),
                "markers": wal_age_ms(data_dir, "manual_events"),
            },
            "seca": seca.unwrap_or(Value::Null),
            "seca_volumes": seca_live::seca_volumes(),
            "seca_ports": seca_live::seca_ports(),
            "seca_bt_rates": SECA_BT_RATES,
            "seca_rates": SECA_RATES,
            "seca_default_rate": self.config.seca_rate,
            "pm5": {
                "status": self.pm5_status.lock().ok().and_then(|s| s.clone()),
                "strokes": self.pm5_strokes.lock().map(|s| *s).unwrap_or(0),
            },
            "bp5s_battery": self.bp5s_battery.lock().ok().and_then(|s| s.clone()),
            "bp5s_last_reading": self.bp5s_last.lock().ok().and_then(|s| s.clone()),
            "bp_loop": self.bp_loop.lock().map(|l| l.to_json()).unwrap_or(Value::Null),
            "h10": self.h10.lock().map(|h| h.clone()).unwrap_or(Value::Null),
            "verity": self.verity.lock().map(|h| h.clone()).unwrap_or(Value::Null),
            "test_run": self.test_run.lock().map(|t| json!(*t)).unwrap_or(Value::Null),
            "markers": self.markers.lock().map(|m| json!(*m)).unwrap_or(Value::Null),
            "conflicts": self.conflicts.lock().map(|c| c.clone()).unwrap_or_default(),
        })
    }

    async fn marker(&self, label: &str, note: Option<String>) -> Result<Value> {
        let note_copy = note.clone();
        let url = format!("http://127.0.0.1:{}/api/marker", self.config.h10_port);
        let response = self
            .http
            .post(url)
            .json(&json!({"label": label, "note": note, "client_id": "studio"}))
            .timeout(Duration::from_secs(3))
            .send()
            .await
            .context("H10 dashboard (marker writer) is not reachable")?;
        let status = response.status();
        let body: Value = response.json().await.unwrap_or(Value::Null);
        if !status.is_success() || body["ok"] != json!(true) {
            anyhow::bail!("marker rejected ({status}): {}", body["error"]);
        }
        if let Ok(mut markers) = self.markers.lock() {
            markers.push_back(json!({
                "label": body["label"],
                "unix_ns": body["collector_unix_ns"],
                "note": note_copy,
            }));
            while markers.len() > 500 {
                markers.pop_front();
            }
        }
        Ok(body)
    }

    /// Best-effort marker for studio actions; failures are logged on the H10 dashboard process.
    async fn auto_marker(&self, label: &str, note: String) {
        if let Err(err) = self.marker(label, Some(note)).await
            && let Some(p) = self.proc("h10_live")
        {
            p.note(&format!("auto marker {label:?} not written: {err:#}"));
        }
    }
}

fn exe() -> PathBuf {
    std::env::current_exe().unwrap_or_else(|_| PathBuf::from("training_sensors"))
}

/// A file under the repository root (working directory, or the checkout holding this binary).
fn repo_file(parts: &[&str]) -> Option<PathBuf> {
    let relative: PathBuf = parts.iter().collect();
    let from_cwd = std::env::current_dir().ok().map(|d| d.join(&relative));
    let from_exe = std::env::current_exe()
        .ok()
        .and_then(|e| e.ancestors().nth(3).map(|root| root.join(&relative)));
    [from_cwd, from_exe]
        .into_iter()
        .flatten()
        .find(|p| p.is_file())
}

/// `scripts/<name>` from the working directory, or from the checkout that holds this binary
/// (`target/<profile>/training_sensors`).
fn repo_script(name: &str) -> Option<PathBuf> {
    let relative = Path::new("scripts").join(name);
    let from_cwd = std::env::current_dir().ok().map(|d| d.join(&relative));
    let from_exe = std::env::current_exe()
        .ok()
        .and_then(|e| e.ancestors().nth(3).map(|root| root.join(&relative)));
    [from_cwd, from_exe]
        .into_iter()
        .flatten()
        .find(|p| p.is_file())
}

fn build_procs(config: &StudioConfig, log_dir: &Path) -> BTreeMap<&'static str, ManagedProc> {
    let data = config.data_dir.display().to_string();
    let bin = exe();
    let specs = [
        ProcSpec {
            name: "h10",
            label: "Polar H10 collector",
            program: bin.clone(),
            args: vec![
                "collect".into(),
                "--target".into(),
                config.h10_target.clone(),
                "--data-dir".into(),
                data.clone(),
            ],
            restart: true,
            stop_grace: Duration::from_secs(20),
        },
        ProcSpec {
            name: "verity",
            label: "Polar Verity Sense collector",
            program: bin.clone(),
            args: vec![
                "collect".into(),
                "--device".into(),
                "verity".into(),
                "--target".into(),
                config.verity_target.clone(),
                "--verity-offline".into(),
                config.verity_offline.as_arg().into(),
                "--data-dir".into(),
                data.clone(),
            ],
            restart: true,
            stop_grace: Duration::from_secs(20),
        },
        ProcSpec {
            name: "h10_live",
            label: "H10 dashboard + markers",
            program: bin.clone(),
            args: vec![
                "live".into(),
                "--data-dir".into(),
                data.clone(),
                "--port".into(),
                config.h10_port.to_string(),
            ],
            restart: true,
            stop_grace: Duration::from_secs(10),
        },
        ProcSpec {
            name: "pm5",
            label: "Concept2 PM5 collector",
            program: bin.clone(),
            args: vec!["collect-pm5".into(), "--data-dir".into(), data.clone()],
            restart: true,
            stop_grace: Duration::from_secs(10),
        },
        ProcSpec {
            name: "pm5_live",
            label: "PM5 live view",
            program: bin.clone(),
            args: vec![
                "live-pm5".into(),
                "--data-dir".into(),
                data.clone(),
                "--port".into(),
                config.pm5_port.to_string(),
            ],
            restart: true,
            stop_grace: Duration::from_secs(5),
        },
        ProcSpec {
            name: "seca",
            label: "seca CT331 USB capture",
            program: PathBuf::from(&config.python),
            args: Vec::new(),
            // Never restart a seca capture blindly: device state after a failure is uncertain.
            restart: false,
            stop_grace: Duration::from_secs(15),
        },
        ProcSpec {
            name: "verity_offline",
            label: "Verity sensor recordings (download)",
            program: bin.clone(),
            args: Vec::new(),
            restart: false,
            stop_grace: Duration::from_secs(10),
        },
        ProcSpec {
            name: "bp5s",
            label: "iHealth BP5S session",
            program: bin.clone(),
            args: Vec::new(),
            restart: false,
            // Abandoning a measurement sends STOP so the cuff deflates.
            stop_grace: Duration::from_secs(15),
        },
    ];
    specs
        .into_iter()
        .map(|spec| (spec.name, ManagedProc::new(spec, log_dir.to_path_buf())))
        .collect()
}

fn error_response(status: StatusCode, message: impl std::fmt::Display) -> Response {
    (
        status,
        Json(json!({"ok": false, "error": message.to_string()})),
    )
        .into_response()
}

/// Header every state-changing request must carry. Browsers cannot add it to a cross-site form
/// post or a simple cross-origin request, so another web page cannot start a capture, stop a
/// collector or inflate the cuff.
const ACTION_HEADER: &str = "x-openphys-studio";

async fn local_only(request: axum::extract::Request, next: axum::middleware::Next) -> Response {
    // Host check: refuse DNS-rebinding names, which would make this page same-origin with a site.
    let host = request
        .headers()
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("");
    let name = host.rsplit_once(':').map_or(host, |(name, _)| name);
    if !matches!(name, "127.0.0.1" | "localhost" | "[::1]") {
        return error_response(StatusCode::FORBIDDEN, "studio is local-only");
    }
    if request.method() != axum::http::Method::GET && !request.headers().contains_key(ACTION_HEADER)
    {
        return error_response(StatusCode::FORBIDDEN, "missing studio action header");
    }
    next.run(request).await
}

async fn page() -> impl IntoResponse {
    ([(header::CACHE_CONTROL, "no-store")], Html(PAGE))
}

async fn api_state(State(state): State<AppState>) -> impl IntoResponse {
    Json(state.state_json())
}

async fn api_log(State(state): State<AppState>, AxumPath(name): AxumPath<String>) -> Response {
    match state.proc(&name) {
        Some(p) => Json(json!({"name": name, "lines": p.log_tail(400)})).into_response(),
        None => error_response(StatusCode::NOT_FOUND, "unknown process"),
    }
}

/// Start/stop for the long-running collectors and dashboards. seca and BP5S have their own routes.
async fn api_proc(
    State(state): State<AppState>,
    AxumPath((name, action)): AxumPath<(String, String)>,
) -> Response {
    if !["h10", "verity", "h10_live", "pm5", "pm5_live"].contains(&name.as_str()) {
        return error_response(StatusCode::BAD_REQUEST, "use the device's own controls");
    }
    let Some(p) = state.proc(&name) else {
        return error_response(StatusCode::NOT_FOUND, "unknown process");
    };
    match action.as_str() {
        "start" => p.start(None),
        "stop" => p.stop(),
        _ => return error_response(StatusCode::BAD_REQUEST, "action must be start or stop"),
    }
    Json(json!({"ok": true})).into_response()
}

/// How the seca is connected: USB mass-storage volume or a paired Bluetooth (SPP) serial port.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SecaTransport {
    #[default]
    Usb,
    Bluetooth,
}

/// Bluetooth carries 1-8 kHz; 16 and 32 kHz are USB-only (IFU section 2.3).
const SECA_BT_RATES: [u32; 4] = [1000, 2000, 4000, 8000];

#[derive(Deserialize)]
struct SecaStart {
    rate_hz: u32,
    #[serde(default)]
    transport: SecaTransport,
    /// USB volume or Bluetooth serial port; default: the only one present.
    #[serde(alias = "volume")]
    device: Option<String>,
    #[serde(default)]
    contact_detection: bool,
}

async fn api_seca_start(State(state): State<AppState>, Json(req): Json<SecaStart>) -> Response {
    match start_seca_capture(
        &state,
        req.transport,
        req.rate_hz,
        req.device,
        req.contact_detection,
        SECA_MAX_DURATION_S,
        "studio",
    ) {
        Ok(dir) => Json(json!({"ok": true, "dir": dir.display().to_string()})).into_response(),
        Err((status, message)) => error_response(status, message),
    }
}

/// Start a seca capture of at most `duration_s` into `DATA_DIR/seca_usb/<tag>_<time>_<rate>hz/`
/// and point the live view at it.
fn start_seca_capture(
    state: &AppState,
    transport: SecaTransport,
    rate_hz: u32,
    device: Option<String>,
    contact_detection: bool,
    duration_s: u32,
    tag: &str,
) -> std::result::Result<PathBuf, (StatusCode, String)> {
    let Some(p) = state.proc("seca") else {
        return Err((StatusCode::INTERNAL_SERVER_ERROR, "no seca process".into()));
    };
    if p.is_active() {
        return Err((
            StatusCode::CONFLICT,
            "a seca capture is already running".into(),
        ));
    }
    let rates: &[u32] = match transport {
        SecaTransport::Usb => &SECA_RATES,
        SecaTransport::Bluetooth => &SECA_BT_RATES,
    };
    if !rates.contains(&rate_hz) {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("unsupported sample rate over {transport:?}: use one of {rates:?}"),
        ));
    }
    let device = match transport {
        SecaTransport::Usb => resolve_seca_volume(device),
        SecaTransport::Bluetooth => resolve_seca_port(device),
    }
    .map_err(|m| (StatusCode::BAD_REQUEST, m.to_string()))?;
    let parent = state.config.data_dir.join("seca_usb");
    std::fs::create_dir_all(&parent).map_err(|err| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("create {}: {err}", parent.display()),
        )
    })?;
    let stamp = chrono::Local::now().format("%Y%m%dT%H%M%S");
    let (script_name, device_flag, tag) = match transport {
        SecaTransport::Usb => ("seca_usb_capture.py", "--volume", format!("{tag}_usb")),
        SecaTransport::Bluetooth => ("seca_bt_capture.py", "--port", format!("{tag}_bt")),
    };
    let dir = parent.join(format!("{tag}_{stamp}_{rate_hz}hz"));
    let Some(script) = repo_script(script_name) else {
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("scripts/{script_name} not found: run the studio from the repository root"),
        ));
    };
    let mut args = vec![
        "-s".to_string(),
        "-u".to_string(),
        script.display().to_string(),
        device_flag.into(),
        device.clone(),
        "--output-dir".into(),
        dir.display().to_string(),
        "--sample-rate".into(),
        rate_hz.to_string(),
        "--duration".into(),
        duration_s.to_string(),
    ];
    if contact_detection {
        args.push("--contact-detection".into());
    }
    if transport == SecaTransport::Bluetooth {
        // macOS does not reliably open a paired device's serial port; the native helper opens the
        // RFCOMM channel with IOBluetooth (built by scripts/studio.sh).
        match repo_file(&["target", "macos", "seca_rfcomm_bridge"]) {
            Some(bridge) => {
                args.push("--bridge".into());
                args.push(bridge.display().to_string());
            }
            None => {
                return Err((
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "target/macos/seca_rfcomm_bridge missing: start the studio with scripts/studio.sh, which builds it".into(),
                ));
            }
        }
    }
    {
        let mut session = state.seca_session.lock().unwrap_or_else(|p| p.into_inner());
        *session = SecaSession {
            dir: Some(dir.clone()),
            rate: Some(rate_hz),
            volume: Some(device),
            started_unix_ms: Some(chrono::Utc::now().timestamp_millis()),
        };
    }
    if let Ok(mut follow) = state.seca_follow.lock() {
        *follow = Some((dir.clone(), rate_hz));
    }
    p.start(Some(args));
    let studio = state.clone();
    let tag = tag.to_string();
    tokio::spawn(async move {
        studio
            .auto_marker("seca_start", format!("rate_hz={rate_hz} tag={tag}"))
            .await
    });
    Ok(dir)
}

fn resolve_seca_volume(requested: Option<String>) -> Result<String, &'static str> {
    let volumes = seca_live::seca_volumes();
    match requested.filter(|v| !v.is_empty()) {
        Some(v) if volumes.contains(&v) => Ok(v),
        Some(_) => Err("that volume is not a mounted seca"),
        None => match volumes.as_slice() {
            [only] => Ok(only.clone()),
            [] => Err(
                "no seca volume mounted: connect the CT331 by USB and wait for it to appear under /Volumes",
            ),
            _ => Err("several seca volumes: pick one"),
        },
    }
}

fn resolve_seca_port(requested: Option<String>) -> Result<String, &'static str> {
    let ports = seca_live::seca_ports();
    match requested.filter(|v| !v.is_empty()) {
        Some(v) if ports.contains(&v) => Ok(v),
        Some(_) => Err("that is not a paired seca serial port"),
        None => match ports.as_slice() {
            [only] => Ok(only.clone()),
            [] => Err(
                "no paired seca Bluetooth port (/dev/cu.*seca*): pair the CT331 in System Settings > Bluetooth and switch it on",
            ),
            _ => Err("several seca Bluetooth ports: pick one"),
        },
    }
}

#[derive(Deserialize)]
struct SecaAccess {
    volume: Option<String>,
}

/// Trigger macOS's removable-volume permission prompt with a bounded read of `ecg.txt` (identity
/// text), never `ecg.dat`, before a capture whose 2 s I/O timeout would not survive the prompt.
async fn api_seca_access(State(state): State<AppState>, Json(req): Json<SecaAccess>) -> Response {
    let Some(p) = state.proc("seca") else {
        return error_response(StatusCode::INTERNAL_SERVER_ERROR, "no seca process");
    };
    if p.is_active() {
        return error_response(StatusCode::CONFLICT, "the seca is busy");
    }
    let volume = match resolve_seca_volume(req.volume) {
        Ok(volume) => volume,
        Err(message) => return error_response(StatusCode::BAD_REQUEST, message),
    };
    p.start(Some(vec![
        "-s".into(),
        "-c".into(),
        "import sys; open(sys.argv[1] + '/ecg.txt', 'rb').read(4096); print('USB access granted')"
            .into(),
        volume,
    ]));
    Json(json!({"ok": true})).into_response()
}

async fn api_seca_stop(State(state): State<AppState>) -> Response {
    if let Some(p) = state.proc("seca") {
        p.stop();
    }
    let studio = state.clone();
    tokio::spawn(async move { studio.auto_marker("seca_stop", String::new()).await });
    Json(json!({"ok": true})).into_response()
}

/// Repeated BP5S measurements. Each one starts `interval` after the previous one started, or as
/// soon as the previous session has ended if it took longer (a reading takes ~30-60 s).
#[derive(Default)]
struct BpLoop {
    /// Bumped on every start/stop so an old loop task notices it was replaced.
    generation: u64,
    running: bool,
    interval_s: u64,
    started: u32,
    next_start_unix_ms: Option<i64>,
}

impl BpLoop {
    fn to_json(&self) -> Value {
        json!({
            "running": self.running,
            "interval_s": self.interval_s,
            "measurements_started": self.started,
            "next_start_unix_ms": self.next_start_unix_ms,
        })
    }
}

fn bp5s_measure_args(data_dir: &Path, action: &str, delay: u64) -> Vec<String> {
    vec![
        "bp5s".to_string(),
        action.to_string(),
        "--data-dir".into(),
        data_dir.display().to_string(),
        "--delay".into(),
        delay.to_string(),
    ]
}

async fn bp_loop_task(state: AppState, generation: u64, interval: Duration) {
    let Some(p) = state.proc("bp5s").cloned() else {
        return;
    };
    let current = |state: &AppState| {
        state
            .bp_loop
            .lock()
            .map(|l| l.running && l.generation == generation)
            .unwrap_or(false)
    };
    while current(&state) {
        // Wait for any session still running (a manual one, or the previous loop measurement).
        while p.is_active() {
            if !current(&state) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        let started_at = std::time::Instant::now();
        let count = {
            let mut l = state.bp_loop.lock().unwrap_or_else(|e| e.into_inner());
            if !(l.running && l.generation == generation) {
                return;
            }
            l.started += 1;
            l.next_start_unix_ms =
                Some(chrono::Utc::now().timestamp_millis() + interval.as_millis() as i64);
            l.started
        };
        p.note(&format!(
            "loop measurement {count} (every {}s)",
            interval.as_secs()
        ));
        p.start(Some(bp5s_measure_args(
            &state.config.data_dir,
            "measure",
            0,
        )));
        state
            .auto_marker(
                "bp5s_measure",
                format!("loop={count} interval_s={}", interval.as_secs()),
            )
            .await;
        // Let the session start before checking whether it has ended.
        tokio::time::sleep(Duration::from_millis(500)).await;
        while p.is_active() || started_at.elapsed() < interval {
            if !current(&state) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
}

#[derive(Deserialize)]
struct BpLoopRequest {
    #[serde(default = "default_loop_interval")]
    interval_s: u64,
}

fn default_loop_interval() -> u64 {
    30
}

fn start_bp_loop(state: &AppState, interval_s: u64) {
    let interval = interval_s.clamp(10, 3600);
    let generation = {
        let mut l = state.bp_loop.lock().unwrap_or_else(|e| e.into_inner());
        l.generation += 1;
        l.running = true;
        l.interval_s = interval;
        l.started = 0;
        l.generation
    };
    tokio::spawn(bp_loop_task(
        state.clone(),
        generation,
        Duration::from_secs(interval),
    ));
}

fn stop_bp_loop(state: &AppState) {
    let mut l = state.bp_loop.lock().unwrap_or_else(|e| e.into_inner());
    l.generation += 1;
    l.running = false;
    l.next_start_unix_ms = None;
}

async fn api_bp5s_loop(
    State(state): State<AppState>,
    AxumPath(action): AxumPath<String>,
    body: Option<Json<BpLoopRequest>>,
) -> Response {
    match action.as_str() {
        "start" => start_bp_loop(&state, body.map(|b| b.interval_s).unwrap_or(30)),
        "stop" => stop_bp_loop(&state),
        _ => return error_response(StatusCode::BAD_REQUEST, "action must be start or stop"),
    }
    Json(json!({"ok": true})).into_response()
}

/// Collectors started and stopped together by "Start all devices" / "Stop all devices". The
/// dashboards (`h10_live`, `pm5_live`) keep running either way.
const ALL_COLLECTORS: [&str; 3] = ["h10", "verity", "pm5"];

#[derive(Deserialize)]
struct AllDevicesRequest {
    #[serde(default)]
    seca_transport: SecaTransport,
    #[serde(default = "default_test_rate")]
    seca_rate_hz: u32,
    seca_device: Option<String>,
    #[serde(default)]
    seca_contact_detection: bool,
    /// Also start the BP5S loop (one measurement every 30 s).
    #[serde(default = "default_true")]
    bp_loop: bool,
}

fn default_true() -> bool {
    true
}

/// Start or stop every device at once; each device reports its own result, and one failing does
/// not stop the others.
async fn api_all_devices(
    State(state): State<AppState>,
    AxumPath(action): AxumPath<String>,
    body: Option<Json<AllDevicesRequest>>,
) -> Response {
    let mut results = serde_json::Map::new();
    match action.as_str() {
        "start" => {
            let Some(Json(req)) = body else {
                return error_response(StatusCode::BAD_REQUEST, "missing JSON body");
            };
            for name in ALL_COLLECTORS {
                if let Some(p) = state.proc(name) {
                    let already = p.status().wanted;
                    p.start(None);
                    results.insert(
                        name.into(),
                        json!(if already {
                            "already running"
                        } else {
                            "started"
                        }),
                    );
                }
            }
            let seca_busy = state.proc("seca").is_some_and(ManagedProc::is_active);
            let seca = if seca_busy {
                "already recording".to_string()
            } else {
                match start_seca_capture(
                    &state,
                    req.seca_transport,
                    req.seca_rate_hz,
                    req.seca_device,
                    req.seca_contact_detection,
                    SECA_MAX_DURATION_S,
                    "studio",
                ) {
                    Ok(_) => format!("recording at {} Hz", req.seca_rate_hz),
                    Err((_, message)) => format!("not started: {message}"),
                }
            };
            results.insert("seca".into(), json!(seca));
            let looping = state.bp_loop.lock().map(|l| l.running).unwrap_or(false);
            let bp = if !req.bp_loop {
                "not started (loop off)"
            } else if looping {
                "loop already running"
            } else {
                start_bp_loop(&state, 30);
                "measuring every 30 s"
            };
            results.insert("bp5s".into(), json!(bp));
            let studio = state.clone();
            tokio::spawn(
                async move { studio.auto_marker("all_devices_start", String::new()).await },
            );
        }
        "stop" => {
            // Marker first, while every stream is still running.
            let _ = state.marker("all_devices_stop", None).await;
            stop_bp_loop(&state);
            if let Some(p) = state.proc("bp5s") {
                p.stop(); // abandons a measurement in progress: the cuff deflates
            }
            results.insert("bp5s".into(), json!("stopped"));
            if let Some(p) = state.proc("seca") {
                p.stop(); // the capture puts the seca in standby and closes its journal
            }
            results.insert("seca".into(), json!("stopped"));
            for name in ALL_COLLECTORS {
                if let Some(p) = state.proc(name) {
                    p.stop();
                    results.insert(name.into(), json!("stopped"));
                }
            }
        }
        _ => return error_response(StatusCode::BAD_REQUEST, "action must be start or stop"),
    }
    Json(json!({"ok": true, "devices": results})).into_response()
}

#[derive(Deserialize)]
struct Bp5sRequest {
    #[serde(default)]
    delay_s: u64,
}

async fn api_bp5s(
    State(state): State<AppState>,
    AxumPath(action): AxumPath<String>,
    body: Option<Json<Bp5sRequest>>,
) -> Response {
    let Some(p) = state.proc("bp5s") else {
        return error_response(StatusCode::INTERNAL_SERVER_ERROR, "no bp5s process");
    };
    if action == "stop" {
        // Stop / deflate also ends a loop, so the cuff is not re-inflated a moment later.
        if let Ok(mut l) = state.bp_loop.lock() {
            l.generation += 1;
            l.running = false;
            l.next_start_unix_ms = None;
        }
        p.stop();
        return Json(json!({"ok": true})).into_response();
    }
    if action != "measure" && action != "info" {
        return error_response(
            StatusCode::BAD_REQUEST,
            "action must be measure, info or stop",
        );
    }
    if p.is_active() {
        return error_response(StatusCode::CONFLICT, "a BP5S session is already running");
    }
    let delay = body.map(|b| b.delay_s).unwrap_or(0).min(600);
    p.start(Some(bp5s_measure_args(
        &state.config.data_dir,
        &action,
        delay,
    )));
    if action == "measure" {
        let studio = state.clone();
        tokio::spawn(async move {
            studio
                .auto_marker("bp5s_measure", format!("inflate_after_s={delay}"))
                .await
        });
    }
    Json(json!({"ok": true})).into_response()
}

/// Runs one `verity-offline` action (download, list, status) on the sensor. The Verity collector
/// owns the sensor while it runs, so it must be stopped first.
async fn api_verity_offline(
    State(state): State<AppState>,
    AxumPath(action): AxumPath<String>,
) -> Response {
    if !["download", "list", "status"].contains(&action.as_str()) {
        return error_response(
            StatusCode::BAD_REQUEST,
            "action must be download, list or status",
        );
    }
    let Some(p) = state.proc("verity_offline") else {
        return error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "no verity_offline process",
        );
    };
    if state.proc("verity").is_some_and(|v| v.is_active()) {
        return error_response(
            StatusCode::CONFLICT,
            "stop the Verity collector first: it owns the sensor",
        );
    }
    if p.is_active() {
        return error_response(
            StatusCode::CONFLICT,
            "a Verity recordings session is already running",
        );
    }
    p.start(Some(verity_offline_args(
        &state.config.data_dir,
        &state.config.verity_target,
        &action,
    )));
    Json(json!({"ok": true})).into_response()
}

fn verity_offline_args(data_dir: &Path, target: &str, action: &str) -> Vec<String> {
    vec![
        "verity-offline".into(),
        action.into(),
        "--target".into(),
        target.into(),
        "--data-dir".into(),
        data_dir.display().to_string(),
    ]
}

#[derive(Deserialize)]
struct MarkerRequest {
    label: String,
    note: Option<String>,
}

async fn api_marker(State(state): State<AppState>, Json(req): Json<MarkerRequest>) -> Response {
    let label = req.label.trim();
    if label.is_empty() || label.len() > 120 {
        return error_response(StatusCode::BAD_REQUEST, "label must be 1-120 characters");
    }
    match state.marker(label, req.note).await {
        Ok(body) => Json(body).into_response(),
        Err(err) => error_response(StatusCode::BAD_GATEWAY, format!("{err:#}")),
    }
}

#[derive(Deserialize)]
struct TestRunRequest {
    #[serde(default = "default_test_rate")]
    seca_rate_hz: u32,
    #[serde(default)]
    seca_transport: SecaTransport,
    #[serde(alias = "seca_volume")]
    seca_device: Option<String>,
}

fn default_test_rate() -> u32 {
    1000
}

async fn api_test_start(
    State(state): State<AppState>,
    Json(req): Json<TestRunRequest>,
) -> Response {
    if test_run::start(
        &state,
        req.seca_transport,
        req.seca_rate_hz,
        req.seca_device,
    ) {
        Json(json!({"ok": true})).into_response()
    } else {
        error_response(StatusCode::CONFLICT, "a test run is already in progress")
    }
}

async fn api_test_stop(State(state): State<AppState>) -> Response {
    if test_run::stop(&state) {
        let studio = state.clone();
        tokio::spawn(async move { studio.auto_marker("test_run_stopped", String::new()).await });
        Json(json!({"ok": true})).into_response()
    } else {
        error_response(StatusCode::CONFLICT, "no test run in progress")
    }
}

async fn overview_events(State(state): State<AppState>) -> impl IntoResponse {
    state.overview_hub.sse()
}

async fn seca_events(State(state): State<AppState>) -> impl IntoResponse {
    state.seca_hub.sse()
}

async fn bp5s_events(State(state): State<AppState>) -> impl IntoResponse {
    state.bp5s_hub.sse()
}

async fn verity_events(State(state): State<AppState>) -> impl IntoResponse {
    state.verity_hub.sse()
}

const CONFLICT_SCAN_INTERVAL: Duration = Duration::from_secs(5);

/// `"  123   1 /path/prog args"` (right-aligned `ps -o pid=,ppid=,command=`) -> (123, 1, command).
fn parse_ps_line(line: &str) -> Option<(u32, u32, &str)> {
    let line = line.trim_start();
    let (pid, rest) = line.split_once(char::is_whitespace)?;
    let rest = rest.trim_start();
    let (ppid, command) = rest.split_once(char::is_whitespace).unwrap_or((rest, ""));
    Some((pid.parse().ok()?, ppid.parse().ok()?, command.trim()))
}

/// Other programs that would fight the studio's collectors for a device: the PM5 and the seca are
/// opened exclusively, and the H10 serves its ECG stream to one collector only.
fn conflicting_processes(ours: &[u32]) -> Vec<String> {
    let Ok(output) = std::process::Command::new("ps")
        .args(["-axo", "pid=,ppid=,command="])
        .output()
    else {
        return Vec::new();
    };
    let me = std::process::id();
    let mut found = Vec::new();
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        let Some((pid, ppid, command)) = parse_ps_line(line) else {
            continue;
        };
        // Our own children (and their helpers) are not conflicts, even before their pid is known.
        if pid == me || ppid == me || ours.contains(&pid) || ours.contains(&ppid) {
            continue;
        }
        let mut words = command.split_whitespace();
        let program = words.next().unwrap_or("");
        let base = program.rsplit('/').next().unwrap_or(program);
        let sub = words.next().unwrap_or("");
        let reason = if base == "pm5tool" {
            Some("holds the Concept2 PM5 USB device")
        } else if base == "training_sensors" && matches!(sub, "collect" | "collect-pm5" | "bp5s") {
            Some("another collector for the same device")
        } else if command.contains("seca_usb_capture.py")
            || command.contains("seca_bt_capture.py")
            || command.contains("Seca Recorder")
        {
            Some("another seca recorder")
        } else {
            None
        };
        if let Some(reason) = reason {
            let short: String = command.chars().take(120).collect();
            found.push(format!("pid {pid}: {short} ({reason})"));
        }
    }
    found
}

/// Poll the seca journal, the BP5S WAL and the PM5 WAL (for the status strip).
fn spawn_tails(state: AppState) -> Result<()> {
    // Show the cuff's last known battery right away, not only after the next session.
    if let Some(battery) = bp5s_live::last_recorded_battery(&state.config.data_dir, 50)
        && let Ok(mut slot) = state.bp5s_battery.lock()
        && slot.is_none()
    {
        *slot = Some(battery);
    }
    let mut bp5s = bp5s_live::Bp5sLive::new(&state.config.data_dir)?;
    let mut pm5 = Pm5LiveTail::new(&state.config.data_dir)?;
    let mut h10 = h10_monitor::H10Monitor::new(&state.config.data_dir)?;
    let mut verity = verity_monitor::VerityMonitor::new(&state.config.data_dir)?;
    let mut seca = seca_live::SecaLive::new();
    tokio::task::spawn_blocking(move || {
        let mut followed: Option<PathBuf> = None;
        let mut last_conflict_scan: Option<std::time::Instant> = None;
        while !state.shutdown.load(Ordering::Relaxed) {
            let started = std::time::Instant::now();
            if last_conflict_scan.is_none_or(|t| t.elapsed() >= CONFLICT_SCAN_INTERVAL) {
                last_conflict_scan = Some(started);
                let ours: Vec<u32> = state
                    .procs
                    .values()
                    .filter_map(|p| p.status().pid)
                    .collect();
                let found = conflicting_processes(&ours);
                if let Ok(mut slot) = state.conflicts.lock() {
                    *slot = found;
                }
            }
            // seca: switch to a newly started capture.
            let wanted = state.seca_follow.lock().ok().and_then(|f| f.clone());
            if let Some((dir, rate)) = wanted
                && followed.as_ref() != Some(&dir)
            {
                followed = Some(dir.clone());
                state.seca_hub.publish(vec![seca.follow(dir, rate)]);
            }
            match seca.poll() {
                Ok(messages) if !messages.is_empty() => state.seca_hub.publish(messages),
                Ok(_) => {}
                Err(err) => eprintln!("seca live tail: {err:#}"),
            }
            match bp5s.poll() {
                Ok(messages) => {
                    if let Some(last) = messages
                        .iter()
                        .rev()
                        .find(|m| m["type"] == "reading" && m["origin"] == "measurement")
                        && let Ok(mut slot) = state.bp5s_last.lock()
                    {
                        *slot = Some(last.clone());
                    }
                    if let Some(battery) = messages.iter().rev().find(|m| m["type"] == "battery")
                        && let Ok(mut slot) = state.bp5s_battery.lock()
                    {
                        *slot = Some(battery.clone());
                    }
                    if !messages.is_empty() {
                        state.bp5s_hub.publish(messages);
                    }
                }
                Err(err) => eprintln!("BP5S live tail: {err:#}"),
            }
            let mut overview = Vec::new();
            match h10.poll() {
                Ok(samples) => {
                    if let Ok(mut slot) = state.h10.lock() {
                        *slot = h10.summary();
                    }
                    if !samples.is_empty() {
                        overview.push(json!({"type": "h10_ecg", "samples": samples}));
                    }
                }
                Err(err) => eprintln!("H10 monitor: {err:#}"),
            }
            match verity.poll() {
                Ok(polled) => {
                    if let Ok(mut slot) = state.verity.lock() {
                        *slot = verity.summary();
                    }
                    if !polled.ppg_sum.is_empty() {
                        overview.push(json!({"type": "verity_ppg", "samples": polled.ppg_sum}));
                    }
                    if !polled.messages.is_empty() {
                        state.verity_hub.publish(polled.messages);
                    }
                }
                Err(err) => eprintln!("Verity monitor: {err:#}"),
            }
            match pm5.poll() {
                Ok(messages) => {
                    for message in crate::pm5::live::batch_force(messages) {
                        match message["type"].as_str() {
                            Some("status") => {
                                if let Ok(mut slot) = state.pm5_status.lock() {
                                    *slot = Some(message.clone());
                                }
                                overview.push(message);
                            }
                            Some("stroke") => {
                                if let Ok(mut count) = state.pm5_strokes.lock() {
                                    *count += 1;
                                }
                                overview.push(message);
                            }
                            Some("force_batch") => overview.push(message),
                            _ => {}
                        }
                    }
                }
                Err(err) => eprintln!("PM5 status tail: {err:#}"),
            }
            if !overview.is_empty() {
                state.overview_hub.publish(overview);
            }
            if let Some(rest) = POLL_INTERVAL.checked_sub(started.elapsed()) {
                std::thread::sleep(rest);
            }
        }
    });
    Ok(())
}

fn new_state(config: StudioConfig, procs: BTreeMap<&'static str, ManagedProc>) -> AppState {
    Arc::new(Studio {
        procs,
        overview_hub: Hub::new(OverviewSnapshot::default()),
        seca_hub: Hub::new(seca_live::SecaSnapshot::default()),
        bp5s_hub: Hub::new(bp5s_live::Bp5sSnapshot::default()),
        verity_hub: Hub::new(verity_monitor::VeritySnapshot::default()),
        bp5s_battery: Mutex::new(None),
        seca_session: Mutex::new(SecaSession::default()),
        seca_follow: Mutex::new(None),
        pm5_status: Mutex::new(None),
        pm5_strokes: Mutex::new(0),
        bp5s_last: Mutex::new(None),
        bp_loop: Mutex::new(BpLoop::default()),
        h10: Mutex::new(Value::Null),
        verity: Mutex::new(Value::Null),
        test_run: Mutex::new(test_run::TestRun::default()),
        markers: Mutex::new(std::collections::VecDeque::new()),
        conflicts: Mutex::new(Vec::new()),
        shutdown: AtomicBool::new(false),
        http: reqwest::Client::new(),
        config,
    })
}

pub async fn run(config: StudioConfig) -> Result<()> {
    std::fs::create_dir_all(&config.data_dir)
        .with_context(|| format!("create {}", config.data_dir.display()))?;
    let log_dir = config.data_dir.join("studio").join("logs");
    std::fs::create_dir_all(&log_dir).with_context(|| format!("create {}", log_dir.display()))?;
    let procs = build_procs(&config, &log_dir);
    let state = new_state(config.clone(), procs);

    let app = Router::new()
        .route("/", get(page))
        .route("/api/state", get(api_state))
        .route("/api/log/{name}", get(api_log))
        .route("/api/proc/{name}/{action}", post(api_proc))
        .route("/api/seca/start", post(api_seca_start))
        .route("/api/seca/stop", post(api_seca_stop))
        .route("/api/seca/access", post(api_seca_access))
        .route("/api/all/{action}", post(api_all_devices))
        .route("/api/bp5s/loop/{action}", post(api_bp5s_loop))
        .route("/api/verity-offline/{action}", post(api_verity_offline))
        .route("/api/bp5s/{action}", post(api_bp5s))
        .route("/api/marker", post(api_marker))
        .route("/api/test/start", post(api_test_start))
        .route("/api/test/stop", post(api_test_stop))
        .route("/events/overview", get(overview_events))
        .route("/events/seca", get(seca_events))
        .route("/events/bp5s", get(bp5s_events))
        .route("/events/verity", get(verity_events))
        .layer(axum::middleware::from_fn(local_only))
        .with_state(state.clone());
    let addr = format!("127.0.0.1:{}", config.port);
    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .with_context(|| format!("bind studio on {addr} (is another studio running?)"))?;

    // Dashboards first, so the H10 marker writer is up before anything posts markers.
    state.procs["h10_live"].start(None);
    state.procs["pm5_live"].start(None);
    if config.start_h10 {
        state.procs["h10"].start(None);
    }
    if config.start_verity {
        state.procs["verity"].start(None);
    }
    if config.start_pm5 {
        state.procs["pm5"].start(None);
    }
    if let Some(dir) = &config.seca_view {
        let rate = std::fs::read(dir.join("session.json"))
            .ok()
            .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
            .and_then(|v| v["requested_sample_rate_hz"].as_u64())
            .and_then(|r| u32::try_from(r).ok())
            .unwrap_or(config.seca_rate);
        if let Ok(mut session) = state.seca_session.lock() {
            session.dir = Some(dir.clone());
            session.rate = Some(rate);
        }
        if let Ok(mut follow) = state.seca_follow.lock() {
            *follow = Some((dir.clone(), rate));
        }
    }
    spawn_tails(state.clone())?;

    let url = format!("http://{}", listener.local_addr()?);
    println!(
        "OpenPhys studio at {url} (data dir {})",
        config.data_dir.display()
    );
    println!("Logs: {}", log_dir.display());
    println!("Ctrl-C stops every collector cleanly.");
    if config.open_browser {
        let _ = std::process::Command::new("open").arg(&url).status();
    }

    // Not a graceful HTTP shutdown: open SSE streams from a browser would hold it forever, and
    // stopping the collectors is what matters.
    tokio::select! {
        served = axum::serve(listener, app) => served.context("serve studio")?,
        _ = tokio::signal::ctrl_c() => {}
    }

    state.shutdown.store(true, Ordering::Relaxed);
    if let Ok(mut l) = state.bp_loop.lock() {
        l.generation += 1;
        l.running = false;
    }
    println!("Stopping collectors…");
    for p in state.procs.values() {
        p.stop();
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while state.procs.values().any(ManagedProc::is_active) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    for p in state.procs.values() {
        let status = p.status();
        println!(
            "  {:<9} {}",
            status.name,
            status.last_exit.unwrap_or_else(|| "not started".into())
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A stand-in "cuff session" that takes 0.3 s, so the loop's timing can be checked without
    /// Bluetooth. The script ignores the `bp5s measure ...` arguments the loop passes.
    fn test_state(dir: &Path) -> AppState {
        let script = dir.join("fake_bp5s.sh");
        // Records an overlap if a session starts while another is still running.
        let body = format!(
            "#!/bin/sh\ncd '{}'\n[ -e running ] && echo overlap >> overlaps\ntouch running\nsleep 0.3\nrm running\n",
            dir.display()
        );
        std::fs::write(&script, body).unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let spec = ProcSpec {
            name: "bp5s",
            label: "fake cuff",
            program: script,
            args: Vec::new(),
            restart: false,
            stop_grace: Duration::from_secs(2),
        };
        let mut procs = BTreeMap::new();
        procs.insert("bp5s", ManagedProc::new(spec, dir.to_path_buf()));
        new_state(
            StudioConfig {
                data_dir: dir.to_path_buf(),
                port: 0,
                // Nothing listens here: auto markers fail fast and are only logged.
                h10_port: 9,
                pm5_port: 9,
                h10_target: String::new(),
                verity_target: String::new(),
                start_verity: false,
                verity_offline: crate::config::VerityOfflineMode::Backup,
                python: String::new(),
                seca_rate: 1000,
                start_h10: false,
                start_pm5: false,
                open_browser: false,
                seca_view: None,
            },
            procs,
        )
    }

    /// Every device as a long-running stand-in (`sleep`), so start/stop-all can be checked
    /// without hardware.
    fn all_devices_state(dir: &Path) -> AppState {
        let state = test_state(dir);
        let mut procs: BTreeMap<&'static str, ManagedProc> = state.procs.clone();
        for name in ["h10", "verity", "pm5", "seca"] {
            let spec = ProcSpec {
                name,
                label: name,
                program: PathBuf::from("/bin/sleep"),
                args: vec!["30".into()],
                restart: false,
                stop_grace: Duration::from_secs(2),
            };
            procs.insert(name, ManagedProc::new(spec, dir.to_path_buf()));
        }
        let config = state.config.clone();
        new_state(config, procs)
    }

    async fn body_json(response: Response) -> Value {
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn start_all_then_stop_all() {
        let dir = std::env::temp_dir().join(format!("all_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let state = all_devices_state(&dir);
        let request = AllDevicesRequest {
            seca_transport: SecaTransport::Bluetooth,
            seca_rate_hz: 8000,
            seca_device: None,
            seca_contact_detection: false,
            bp_loop: true,
        };
        let started = body_json(
            api_all_devices(
                State(state.clone()),
                AxumPath("start".into()),
                Some(Json(request)),
            )
            .await,
        )
        .await;
        for name in ["h10", "verity", "pm5"] {
            assert_eq!(started["devices"][name], "started", "{started}");
            assert!(state.procs[name].status().wanted);
        }
        // The seca reports its own outcome (no paired port in a test machine is fine) without
        // stopping the others.
        assert!(started["devices"]["seca"].is_string());
        assert_eq!(started["devices"]["bp5s"], "measuring every 30 s");
        assert!(state.bp_loop.lock().unwrap().running);

        let stopped =
            body_json(api_all_devices(State(state.clone()), AxumPath("stop".into()), None).await)
                .await;
        assert_eq!(stopped["ok"], true);
        assert!(!state.bp_loop.lock().unwrap().running);
        for name in ["h10", "verity", "pm5", "seca", "bp5s"] {
            assert!(!state.procs[name].status().wanted, "{name} still wanted");
        }
        for _ in 0..100 {
            if ["h10", "verity", "pm5"]
                .iter()
                .all(|n| !state.procs[*n].is_active())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            ["h10", "verity", "pm5"]
                .iter()
                .all(|n| !state.procs[*n].is_active())
        );
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn stop_test_cancels_checks_and_stops_nothing() {
        let dir = std::env::temp_dir().join(format!("stoptest_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let state = all_devices_state(&dir);
        assert!(!test_run::stop(&state), "nothing to stop yet");
        assert!(test_run::start(
            &state,
            SecaTransport::Bluetooth,
            8000,
            None
        ));
        // Let the checks start every collector and the BP (stand-in) measurement.
        for _ in 0..100 {
            if ["h10", "verity", "pm5", "bp5s"]
                .iter()
                .all(|n| state.procs[*n].status().wanted)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(test_run::stop(&state));
        let run = state.test_run.lock().unwrap().clone();
        assert!(!run.running && run.cancelled);
        assert!(run.checks.iter().all(|c| c.status != "running"));
        assert!(
            run.checks
                .iter()
                .any(|c| c.detail == "cancelled (Stop test)")
        );
        // Nothing the test started is stopped: the collectors (Verity included) and the BP
        // measurement keep running.
        for name in ["h10", "verity", "pm5", "bp5s"] {
            assert!(state.procs[name].status().wanted, "{name} was stopped");
        }
        // Check tasks still finishing in the background no longer change the cancelled run.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let later = state.test_run.lock().unwrap().clone();
        let statuses =
            |r: &test_run::TestRun| r.checks.iter().map(|c| c.status).collect::<Vec<_>>();
        assert_eq!(statuses(&later), statuses(&run));
        assert!(!test_run::stop(&state), "already stopped");
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn verity_offline_download_runs_the_cli_against_the_studio_target() {
        let args = verity_offline_args(Path::new("data"), "Polar Sense", "download");
        assert_eq!(
            args,
            [
                "verity-offline",
                "download",
                "--target",
                "Polar Sense",
                "--data-dir",
                "data"
            ]
        );
    }

    #[test]
    fn parses_right_aligned_ps_lines() {
        assert_eq!(
            parse_ps_line("  62901     1 /opt/pm5tool usb-collect 8091 1000"),
            Some((62901, 1, "/opt/pm5tool usb-collect 8091 1000"))
        );
        assert_eq!(parse_ps_line("7 1 init"), Some((7, 1, "init")));
        assert_eq!(parse_ps_line("   "), None);
        assert_eq!(parse_ps_line("x 1 y"), None);
    }

    #[test]
    fn finds_a_running_competing_process() {
        // A child named like pm5tool shows up, and is excluded once it is "ours".
        let dir = std::env::temp_dir().join(format!("conflict_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let fake = dir.join("pm5tool");
        std::fs::copy("/bin/sleep", &fake).unwrap();
        let mut child = std::process::Command::new(&fake).arg("5").spawn().unwrap();
        let pid = child.id();
        // Spawned by this test process, so it would be excluded as "ours" via ppid; check the
        // parser path on the real `ps` output instead.
        let output = std::process::Command::new("ps")
            .args(["-axo", "pid=,ppid=,command="])
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&output.stdout);
        let line = text
            .lines()
            .find(|l| parse_ps_line(l).is_some_and(|(p, _, _)| p == pid))
            .expect("child visible in ps");
        let (_, ppid, command) = parse_ps_line(line).unwrap();
        assert_eq!(ppid, std::process::id());
        assert!(command.contains("pm5tool"));
        assert!(
            conflicting_processes(&[])
                .iter()
                .all(|c| !c.contains(&format!("pid {pid}:")))
        );
        child.kill().ok();
        child.wait().ok();
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn loop_starts_a_measurement_every_interval_until_stopped() {
        let dir = std::env::temp_dir().join(format!("bp_loop_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let state = test_state(&dir);
        let generation = {
            let mut l = state.bp_loop.lock().unwrap();
            l.generation += 1;
            l.running = true;
            l.interval_s = 1;
            l.generation
        };
        let task = tokio::spawn(bp_loop_task(
            state.clone(),
            generation,
            Duration::from_secs(1),
        ));
        tokio::time::sleep(Duration::from_millis(2600)).await;
        let started = state.bp_loop.lock().unwrap().started;
        // Starts at ~0 s, ~1 s and ~2 s: start-to-start interval, not end-to-start.
        assert_eq!(started, 3, "measurements started: {started}");
        assert_eq!(state.procs["bp5s"].status().runs, 3);
        // The loop passes a real `bp5s measure` command line.
        assert_eq!(state.procs["bp5s"].status().args[..2], ["bp5s", "measure"]);

        {
            let mut l = state.bp_loop.lock().unwrap();
            l.generation += 1;
            l.running = false;
        }
        tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .expect("loop task ends after stop")
            .unwrap();
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert_eq!(
            state.procs["bp5s"].status().runs,
            3,
            "no measurement after stop"
        );
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_measurement_longer_than_the_interval_is_never_overlapped() {
        let dir = std::env::temp_dir().join(format!("bp_loop_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let state = test_state(&dir);
        // Sessions take 0.3 s; with a 0.1 s interval the next must wait for the previous to end.
        let generation = {
            let mut l = state.bp_loop.lock().unwrap();
            l.generation += 1;
            l.running = true;
            l.generation
        };
        let task = tokio::spawn(bp_loop_task(
            state.clone(),
            generation,
            Duration::from_millis(100),
        ));
        tokio::time::sleep(Duration::from_secs(2)).await;
        state.bp_loop.lock().unwrap().running = false;
        let _ = tokio::time::timeout(Duration::from_secs(3), task).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        let started = state.bp_loop.lock().unwrap().started;
        assert!(started >= 2, "loop kept going: {started}");
        assert!(
            !dir.join("overlaps").exists(),
            "a measurement started while the previous one was running"
        );
        std::fs::remove_dir_all(dir).ok();
    }
}
