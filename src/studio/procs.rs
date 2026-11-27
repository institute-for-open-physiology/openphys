//! Child-process supervisor for the studio.
//!
//! Each collector and dashboard runs as its own child process, so one failing device cannot take
//! the others down, and each keeps the locks and Ctrl-C handling it already has. Children get their
//! own process group: a terminal Ctrl-C reaches only the studio, which then stops every child with
//! one SIGINT and waits for it to close its WAL, deflate the cuff or put the seca in standby. A
//! child that ignores SIGINT past its grace period is killed, and that is logged.

use serde::Serialize;
use std::collections::VecDeque;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::watch;

const LOG_LINES: usize = 400;
/// How long to wait for a child's stdout/stderr readers after it exits.
const READER_DRAIN: Duration = Duration::from_secs(2);
const RESTART_BACKOFF_MIN: Duration = Duration::from_secs(2);
const RESTART_BACKOFF_MAX: Duration = Duration::from_secs(30);
/// A run this long resets the restart back-off.
const HEALTHY_RUN: Duration = Duration::from_secs(60);

#[derive(Clone, Debug)]
pub struct ProcSpec {
    pub name: &'static str,
    pub label: &'static str,
    pub program: PathBuf,
    pub args: Vec<String>,
    /// Restart after an unexpected exit (collectors and dashboards). One-shot jobs do not.
    pub restart: bool,
    /// How long to wait after SIGINT before SIGKILL.
    pub stop_grace: Duration,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProcPhase {
    Stopped,
    Running,
    Stopping,
    Backoff,
}

#[derive(Clone, Debug, Serialize)]
pub struct ProcStatus {
    pub name: &'static str,
    pub label: &'static str,
    pub phase: ProcPhase,
    pub wanted: bool,
    pub pid: Option<u32>,
    pub runs: u32,
    pub started_unix_ms: Option<i64>,
    pub last_exit: Option<String>,
    pub last_exit_ok: Option<bool>,
    pub args: Vec<String>,
}

struct Inner {
    spec: ProcSpec,
    phase: ProcPhase,
    pid: Option<u32>,
    runs: u32,
    started_unix_ms: Option<i64>,
    last_exit: Option<String>,
    last_exit_ok: Option<bool>,
    log: VecDeque<String>,
}

#[derive(Clone)]
pub struct ManagedProc {
    inner: Arc<Mutex<Inner>>,
    wanted: watch::Sender<bool>,
    log_path: PathBuf,
}

fn now_unix_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

impl ManagedProc {
    pub fn new(spec: ProcSpec, log_dir: PathBuf) -> Self {
        let log_path = log_dir.join(format!("{}.log", spec.name));
        let (wanted, _) = watch::channel(false);
        let proc = Self {
            inner: Arc::new(Mutex::new(Inner {
                spec,
                phase: ProcPhase::Stopped,
                pid: None,
                runs: 0,
                started_unix_ms: None,
                last_exit: None,
                last_exit_ok: None,
                log: VecDeque::new(),
            })),
            wanted,
            log_path,
        };
        let task = proc.clone();
        tokio::spawn(async move { task.run_loop().await });
        proc
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        // A panic while holding this lock only loses log lines; keep serving.
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Start (or keep running). `args` replaces the argument list for this and later runs.
    pub fn start(&self, args: Option<Vec<String>>) {
        if let Some(args) = args {
            self.lock().spec.args = args;
        }
        self.wanted.send_replace(true);
    }

    pub fn stop(&self) {
        self.wanted.send_replace(false);
    }

    pub fn is_active(&self) -> bool {
        let inner = self.lock();
        inner.phase != ProcPhase::Stopped || *self.wanted.borrow()
    }

    pub fn status(&self) -> ProcStatus {
        let inner = self.lock();
        ProcStatus {
            name: inner.spec.name,
            label: inner.spec.label,
            phase: inner.phase.clone(),
            wanted: *self.wanted.borrow(),
            pid: inner.pid,
            runs: inner.runs,
            started_unix_ms: inner.started_unix_ms,
            last_exit: inner.last_exit.clone(),
            last_exit_ok: inner.last_exit_ok,
            args: inner.spec.args.clone(),
        }
    }

    pub fn log_tail(&self, lines: usize) -> Vec<String> {
        let inner = self.lock();
        let skip = inner.log.len().saturating_sub(lines);
        inner.log.iter().skip(skip).cloned().collect()
    }

    pub fn note(&self, line: &str) {
        push_line(&self.inner, &self.log_path, &format!("[studio] {line}"));
    }

    async fn run_loop(self) {
        let mut wanted = self.wanted.subscribe();
        let mut backoff = RESTART_BACKOFF_MIN;
        loop {
            if wanted.wait_for(|w| *w).await.is_err() {
                return;
            }
            let spec = self.lock().spec.clone();
            let mut command = Command::new(&spec.program);
            command
                .args(&spec.args)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .process_group(0)
                .kill_on_drop(true);
            let mut child = match command.spawn() {
                Ok(child) => child,
                Err(err) => {
                    self.note(&format!("spawn failed: {err}"));
                    {
                        let mut inner = self.lock();
                        inner.phase = ProcPhase::Stopped;
                        inner.last_exit = Some(format!("spawn failed: {err}"));
                        inner.last_exit_ok = Some(false);
                    }
                    self.wanted.send_replace(false);
                    continue;
                }
            };
            let pid = child.id();
            let started = std::time::Instant::now();
            {
                let mut inner = self.lock();
                inner.phase = ProcPhase::Running;
                inner.pid = pid;
                inner.runs += 1;
                inner.started_unix_ms = Some(now_unix_ms());
            }
            self.note(&format!(
                "started pid={pid:?}: {} {}",
                spec.program.display(),
                spec.args.join(" ")
            ));
            let mut readers = Vec::new();
            if let Some(stdout) = child.stdout.take() {
                let inner = self.inner.clone();
                let path = self.log_path.clone();
                readers.push(tokio::spawn(async move {
                    let mut lines = BufReader::new(stdout).lines();
                    while let Ok(Some(line)) = lines.next_line().await {
                        push_line(&inner, &path, &line);
                    }
                }));
            }
            if let Some(stderr) = child.stderr.take() {
                let inner = self.inner.clone();
                let path = self.log_path.clone();
                readers.push(tokio::spawn(async move {
                    let mut lines = BufReader::new(stderr).lines();
                    while let Ok(Some(line)) = lines.next_line().await {
                        push_line(&inner, &path, &line);
                    }
                }));
            }

            let mut stop_requested = false;
            let exit = tokio::select! {
                exit = child.wait() => exit,
                _ = async { let _ = wanted.wait_for(|w| !*w).await; } => {
                    stop_requested = true;
                    self.lock().phase = ProcPhase::Stopping;
                    if let Some(pid) = pid {
                        self.note("sending SIGINT");
                        // SAFETY: plain kill(2) on our own child's pid.
                        unsafe { libc::kill(pid as i32, libc::SIGINT) };
                    }
                    match tokio::time::timeout(spec.stop_grace, child.wait()).await {
                        Ok(exit) => exit,
                        Err(_) => {
                            self.note(&format!(
                                "did not exit {}s after SIGINT; killing",
                                spec.stop_grace.as_secs()
                            ));
                            let _ = child.kill().await;
                            child.wait().await
                        }
                    }
                }
            };
            // Drain the child's last output before logging the exit, so a crash message comes
            // before "exit N". Bounded: a grandchild may still hold the pipes open.
            let _ = tokio::time::timeout(READER_DRAIN, async {
                for reader in readers {
                    let _ = reader.await;
                }
            })
            .await;
            let (text, ok) = match exit {
                Ok(status) if status.success() => ("exit 0".to_string(), true),
                Ok(status) => {
                    use std::os::unix::process::ExitStatusExt;
                    match (status.code(), status.signal()) {
                        (Some(code), _) => (format!("exit {code}"), stop_requested && code == 130),
                        (None, Some(signal)) => (format!("signal {signal}"), false),
                        _ => ("exited".to_string(), false),
                    }
                }
                Err(err) => (format!("wait failed: {err}"), false),
            };
            self.note(&format!(
                "{text} after {:.0}s",
                started.elapsed().as_secs_f64()
            ));
            {
                let mut inner = self.lock();
                inner.pid = None;
                inner.last_exit = Some(text);
                inner.last_exit_ok = Some(ok);
                inner.phase = ProcPhase::Stopped;
            }
            if stop_requested || !*wanted.borrow() {
                continue;
            }
            if !spec.restart {
                self.wanted.send_replace(false);
                continue;
            }
            if started.elapsed() >= HEALTHY_RUN {
                backoff = RESTART_BACKOFF_MIN;
            }
            self.lock().phase = ProcPhase::Backoff;
            self.note(&format!("restarting in {}s", backoff.as_secs()));
            tokio::select! {
                _ = tokio::time::sleep(backoff) => {}
                _ = async { let _ = wanted.wait_for(|w| !*w).await; } => {}
            }
            backoff = (backoff * 2).min(RESTART_BACKOFF_MAX);
            if self.lock().phase == ProcPhase::Backoff {
                self.lock().phase = ProcPhase::Stopped;
            }
        }
    }
}

fn push_line(inner: &Arc<Mutex<Inner>>, path: &PathBuf, line: &str) {
    let stamp = chrono::Local::now().format("%H:%M:%S%.3f");
    let line = format!("{stamp} {line}");
    if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) {
        let _ = writeln!(file, "{line}");
    }
    let mut inner = inner.lock().unwrap_or_else(|p| p.into_inner());
    inner.log.push_back(line);
    while inner.log.len() > LOG_LINES {
        inner.log.pop_front();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(args: &[&str], restart: bool) -> ProcSpec {
        ProcSpec {
            name: "t",
            label: "test",
            program: PathBuf::from("/bin/sh"),
            args: args.iter().map(|a| a.to_string()).collect(),
            restart,
            stop_grace: Duration::from_secs(2),
        }
    }

    async fn wait_until(proc: &ManagedProc, done: impl Fn(&ProcStatus) -> bool) -> ProcStatus {
        for _ in 0..200 {
            let status = proc.status();
            if done(&status) {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("timed out: {:?}", proc.status());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn one_shot_records_exit_and_output_then_stays_stopped() {
        let dir = std::env::temp_dir().join(format!("procs_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let proc = ManagedProc::new(spec(&["-c", "echo hello; exit 3"], false), dir.clone());
        proc.start(None);
        let status = wait_until(&proc, |s| {
            s.runs == 1 && s.phase == ProcPhase::Stopped && !s.wanted
        })
        .await;
        assert_eq!(status.last_exit.as_deref(), Some("exit 3"));
        assert_eq!(status.last_exit_ok, Some(false));
        assert!(proc.log_tail(50).iter().any(|l| l.ends_with("hello")));
        assert!(
            std::fs::read_to_string(dir.join("t.log"))
                .unwrap()
                .contains("hello")
        );
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn stop_sends_sigint_and_a_long_runner_is_not_restarted() {
        let dir = std::env::temp_dir().join(format!("procs_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        // The shell exits 130 on SIGINT via the trap.
        let proc = ManagedProc::new(
            spec(
                &["-c", "trap 'exit 130' INT; while true; do sleep 0.05; done"],
                true,
            ),
            dir.clone(),
        );
        proc.start(None);
        wait_until(&proc, |s| s.phase == ProcPhase::Running).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        proc.stop();
        let status = wait_until(&proc, |s| {
            s.phase == ProcPhase::Stopped && s.last_exit.is_some()
        })
        .await;
        assert_eq!(status.last_exit.as_deref(), Some("exit 130"));
        assert_eq!(status.last_exit_ok, Some(true));
        assert_eq!(status.runs, 1);
        assert!(!proc.is_active());
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn unexpected_exit_restarts_with_backoff() {
        let dir = std::env::temp_dir().join(format!("procs_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let proc = ManagedProc::new(spec(&["-c", "exit 1"], true), dir.clone());
        proc.start(None);
        wait_until(&proc, |s| s.phase == ProcPhase::Backoff).await;
        proc.stop();
        let status = wait_until(&proc, |s| s.phase == ProcPhase::Stopped).await;
        assert!(!status.wanted);
        std::fs::remove_dir_all(dir).ok();
    }
}
