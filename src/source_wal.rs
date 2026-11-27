//! WAL writer for single-source collectors (Concept2 PM5, iHealth BP5S).
//!
//! It holds the source's writer lock for its whole life, recovers stale `.open` segments left by a
//! crashed writer, rotates segments on the standard policy and brackets the capture with
//! `session_started` / `session_ended`, like the H10 collector's sink.

use crate::process_lock::SourceWriterLock;
use crate::sink::WAL_PARTICIPANT_ID;
use crate::wal::{
    CollectorEventBody, RecoveryEventBody, SessionEndedBody, SessionStartedBody, WalBody,
    WalPathConfig, WalRecordContext, WalSegmentManager, WalSegmentManagerOptions,
    recover_stale_open_segments,
};
use anyhow::{Context, Result, anyhow, bail};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

pub fn unix_ns_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| i64::try_from(elapsed.as_nanos()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

pub struct SourceWal {
    _lock: SourceWriterLock,
    manager: Option<WalSegmentManager>,
    base_context: WalRecordContext,
    started_at: Instant,
    source_dir: PathBuf,
}

impl SourceWal {
    /// Open a new capture session for `source` under `data_dir/wal/participant_id=local`.
    pub fn open(
        data_dir: &Path,
        source: &str,
        writer_id: &str,
        target: &str,
        config_json: &str,
    ) -> Result<Self> {
        std::fs::create_dir_all(data_dir)
            .with_context(|| format!("create data dir {}", data_dir.display()))?;
        let lock = SourceWriterLock::try_acquire(data_dir, WAL_PARTICIPANT_ID, source)?
            .ok_or_else(|| {
                anyhow!(
                    "another process is already writing source={source} in {}",
                    data_dir.display()
                )
            })?;
        let path_config = WalPathConfig::new(data_dir, WAL_PARTICIPANT_ID, source)?;
        let base_context = WalRecordContext::new(
            WAL_PARTICIPANT_ID,
            source,
            writer_id,
            Uuid::new_v4(),
            Uuid::new_v4(),
        )?;
        let recovery_end_ns = unix_ns_now();
        let reports = recover_stale_open_segments(
            &path_config,
            &base_context.clone().at_time(recovery_end_ns, 0),
            recovery_end_ns,
        )
        .with_context(|| format!("recover stale source={source} WAL segments"))?;
        let started_at = Instant::now();
        let manager = WalSegmentManager::create(
            path_config.clone(),
            base_context.clone(),
            unix_ns_now(),
            0,
            WalSegmentManagerOptions::default(),
        )
        .with_context(|| format!("open source={source} WAL segment"))?;
        let mut wal = Self {
            _lock: lock,
            manager: Some(manager),
            base_context,
            started_at,
            source_dir: path_config.source_dir(),
        };
        for report in &reports {
            wal.append_now(WalBody::RecoveryEvent(RecoveryEventBody {
                recovered_path: report.path.display().to_string(),
                action: report.action.as_str().to_string(),
                valid_records: report.valid_records,
                truncated_tail_bytes: report.truncated_tail_bytes,
                message: report.message.clone(),
            }))?;
        }
        wal.append_now(WalBody::SessionStarted(SessionStartedBody {
            software_name: "training_sensors".to_string(),
            software_version: env!("CARGO_PKG_VERSION").to_string(),
            git_commit: option_env!("GIT_COMMIT").map(str::to_string),
            hostname: std::env::var("HOSTNAME").unwrap_or_else(|_| "unknown".to_string()),
            pid: std::process::id(),
            target: target.to_string(),
            started_reason: "process_start".to_string(),
            config_json: config_json.to_string(),
        }))?;
        Ok(wal)
    }

    pub fn source_dir(&self) -> &Path {
        &self.source_dir
    }

    #[cfg(test)]
    pub fn current_open_path(&self) -> Option<&Path> {
        self.manager
            .as_ref()
            .and_then(WalSegmentManager::current_open_path)
    }

    /// Monotonic nanoseconds since this writer opened; the `collector_monotonic_ns` time base.
    pub fn monotonic_ns(&self) -> u64 {
        u64::try_from(self.started_at.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }

    pub fn started_at(&self) -> Instant {
        self.started_at
    }

    pub fn set_connection_id(&mut self, connection_id: Option<Uuid>) {
        self.base_context.connection_id = connection_id;
    }

    pub fn set_physical_device_id(&mut self, physical_device_id: Option<String>) {
        self.base_context.physical_device_id = physical_device_id;
    }

    pub fn set_ble_peripheral_id(&mut self, ble_peripheral_id: Option<String>) {
        self.base_context.ble_peripheral_id = ble_peripheral_id;
    }

    pub fn append_at(&mut self, unix_ns: i64, monotonic_ns: u64, body: WalBody) -> Result<()> {
        let record = self
            .base_context
            .clone()
            .at_time(unix_ns, monotonic_ns)
            .make_record(body);
        let manager = self
            .manager
            .as_mut()
            .ok_or_else(|| anyhow!("source WAL is already closed"))?;
        manager
            .append_record(&record)
            .with_context(|| format!("append {} record", record.kind.as_str()))?;
        Ok(())
    }

    pub fn append_now(&mut self, body: WalBody) -> Result<()> {
        let monotonic_ns = self.monotonic_ns();
        self.append_at(unix_ns_now(), monotonic_ns, body)
    }

    pub fn event(
        &mut self,
        event: &str,
        severity: &str,
        detail: &str,
        fields: BTreeMap<String, Value>,
    ) -> Result<()> {
        self.append_now(WalBody::CollectorEvent(CollectorEventBody {
            event: event.to_string(),
            severity: severity.to_string(),
            detail: detail.to_string(),
            fields,
        }))
    }

    /// Force buffered frames to stable storage.
    #[cfg(test)]
    pub fn sync(&mut self) -> Result<()> {
        if let Some(manager) = self.manager.as_mut() {
            manager.sync_all()?;
        }
        Ok(())
    }

    /// Write `session_ended` and close the active segment so the archiver can consume it.
    pub fn close(mut self, reason: &str, message: &str) -> Result<()> {
        self.close_inner(reason, message)
    }

    fn close_inner(&mut self, reason: &str, message: &str) -> Result<()> {
        if self.manager.is_none() {
            bail!("source WAL is already closed");
        }
        self.append_now(WalBody::SessionEnded(SessionEndedBody {
            reason: reason.to_string(),
            message: message.to_string(),
        }))?;
        let monotonic_ns = self.monotonic_ns();
        let manager = self
            .manager
            .take()
            .ok_or_else(|| anyhow!("source WAL closed during shutdown"))?;
        manager
            .close(unix_ns_now(), monotonic_ns, reason)
            .context("close source WAL segment")?;
        Ok(())
    }
}

impl Drop for SourceWal {
    fn drop(&mut self) {
        if self.manager.is_some()
            && let Err(err) = self.close_inner("dropped", "writer dropped without explicit close")
        {
            eprintln!("source WAL close on drop failed: {err:#}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::{WalReadMode, read_wal_records};

    fn closed_segments(dir: &Path) -> Vec<PathBuf> {
        let mut out = Vec::new();
        for date in std::fs::read_dir(dir).unwrap() {
            let date = date.unwrap().path();
            if !date.is_dir() {
                continue;
            }
            for file in std::fs::read_dir(date).unwrap() {
                let path = file.unwrap().path();
                if path.extension().is_some_and(|ext| ext == "closed") {
                    out.push(path);
                }
            }
        }
        out.sort();
        out
    }

    #[test]
    fn writes_session_bracketed_segment_and_excludes_second_writer() {
        let dir = tempdir();
        let mut wal = SourceWal::open(dir.path(), "test_source", "test", "target", "{}").unwrap();
        assert!(wal.current_open_path().is_some());
        let err = SourceWal::open(dir.path(), "test_source", "test", "target", "{}")
            .err()
            .expect("second writer must fail");
        assert!(err.to_string().contains("already writing"));
        wal.set_connection_id(Some(Uuid::nil()));
        wal.set_physical_device_id(Some("dev".to_string()));
        wal.set_ble_peripheral_id(Some("peripheral".to_string()));
        wal.event("hello", "info", "detail", BTreeMap::new())
            .unwrap();
        wal.sync().unwrap();
        let source_dir = wal.source_dir().to_path_buf();
        assert!(wal.started_at() <= Instant::now());
        wal.close("test_done", "").unwrap();
        let segments = closed_segments(&source_dir);
        assert_eq!(segments.len(), 1);
        let read = read_wal_records(&segments[0], WalReadMode::Strict).unwrap();
        let kinds: Vec<_> = read
            .records
            .iter()
            .map(|r| r.record.kind.as_str())
            .collect();
        assert_eq!(
            kinds,
            vec![
                "segment_started",
                "session_started",
                "collector_event",
                "session_ended",
                "segment_closed"
            ]
        );
        let event = &read.records[2].record;
        assert_eq!(event.connection_id, Some(Uuid::nil()));
        assert_eq!(event.physical_device_id.as_deref(), Some("dev"));
        assert_eq!(event.ble_peripheral_id.as_deref(), Some("peripheral"));
    }

    #[test]
    fn drop_closes_and_next_open_recovers_cleanly() {
        let dir = tempdir();
        {
            let wal = SourceWal::open(dir.path(), "test_source", "test", "t", "{}").unwrap();
            drop(wal);
        }
        let wal = SourceWal::open(dir.path(), "test_source", "test", "t", "{}").unwrap();
        let source_dir = wal.source_dir().to_path_buf();
        wal.close("done", "").unwrap();
        assert_eq!(closed_segments(&source_dir).len(), 2);
    }

    struct TempDir(PathBuf);
    impl TempDir {
        fn path(&self) -> &Path {
            &self.0
        }
    }
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    fn tempdir() -> TempDir {
        let path = std::env::temp_dir().join(format!("source_wal_test_{}", Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        TempDir(path)
    }
}
