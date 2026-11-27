//! Read-only incremental reader of the newest WAL segment of one source.
//!
//! It never writes, renames, closes or recovers a segment, so it can run beside the collector that
//! owns the source. Records the writer appends to an older segment after a newer one appears are
//! not read; this is a live view, and the archiver reads every segment.

use crate::live_server::read_wal_records_incremental;
use crate::sink::WAL_PARTICIPANT_ID;
use crate::wal::{WalFrameRecord, WalPathConfig, WalReadMode};
use anyhow::{Context, Result};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::SystemTime;
use uuid::Uuid;

pub struct WalTail {
    source_dir: PathBuf,
    offsets: HashMap<Uuid, u64>,
    segment: Option<Uuid>,
}

/// New frames from one poll; `new_segment` is set when they come from a segment not seen before.
pub struct TailRead {
    pub new_segment: bool,
    pub frames: Vec<WalFrameRecord>,
}

impl WalTail {
    pub fn new(data_dir: &Path, source: &str) -> Result<Self> {
        Ok(Self {
            source_dir: WalPathConfig::new(data_dir, WAL_PARTICIPANT_ID, source)?.source_dir(),
            offsets: HashMap::new(),
            segment: None,
        })
    }

    pub fn poll(&mut self) -> Result<TailRead> {
        let Some(path) = newest_segment(&self.source_dir)? else {
            return Ok(TailRead {
                new_segment: false,
                frames: Vec::new(),
            });
        };
        let read =
            match read_wal_records_incremental(&path, WalReadMode::TailTolerant, &self.offsets) {
                Ok(read) => read,
                // The writer may be between creating and filling a segment, or renaming it.
                Err(_) => {
                    return Ok(TailRead {
                        new_segment: false,
                        frames: Vec::new(),
                    });
                }
            };
        let segment_id = read.header.segment_id;
        let new_segment = self.segment != Some(segment_id);
        self.segment = Some(segment_id);
        self.offsets.insert(segment_id, read.valid_end_offset);
        Ok(TailRead {
            new_segment,
            frames: read.records,
        })
    }
}

/// Every `wal-*.open` / `wal-*.closed` file under `source_dir/date=*/`, newest first.
pub fn segments_newest_first(source_dir: &Path) -> Vec<PathBuf> {
    let mut found: Vec<(String, PathBuf)> = Vec::new();
    let Ok(dates) = std::fs::read_dir(source_dir) else {
        return Vec::new();
    };
    for date in dates.flatten() {
        let Ok(files) = std::fs::read_dir(date.path()) else {
            continue;
        };
        for file in files.flatten() {
            let path = file.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if name.starts_with("wal-") && (name.ends_with(".open") || name.ends_with(".closed")) {
                found.push((name.get(..30).unwrap_or(name).to_string(), path));
            }
        }
    }
    found.sort_by(|a, b| b.0.cmp(&a.0));
    found.into_iter().map(|(_, path)| path).collect()
}

/// The newest `wal-*.open` / `wal-*.closed` file under `source_dir/date=*/`.
pub fn newest_segment(source_dir: &Path) -> Result<Option<PathBuf>> {
    Ok(newest_segment_with_mtime(source_dir)?.map(|(path, _)| path))
}

/// Newest segment by name (start timestamp) and its modification time.
pub fn newest_segment_with_mtime(source_dir: &Path) -> Result<Option<(PathBuf, SystemTime)>> {
    if !source_dir.exists() {
        return Ok(None);
    }
    let mut newest: Option<(String, PathBuf)> = None;
    for date in
        std::fs::read_dir(source_dir).with_context(|| format!("scan {}", source_dir.display()))?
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
            if !(name.ends_with(".open") || name.ends_with(".closed")) || !name.starts_with("wal-")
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
    let Some((_, path)) = newest else {
        return Ok(None);
    };
    // A segment renamed from .open to .closed between the scan and the stat is not an error.
    match std::fs::metadata(&path).and_then(|m| m.modified()) {
        Ok(mtime) => Ok(Some((path, mtime))),
        Err(_) => Ok(None),
    }
}
