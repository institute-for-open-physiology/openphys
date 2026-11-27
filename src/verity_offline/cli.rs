//! `training_sensors verity-offline <action>`: start/stop/inspect offline recording on a Verity
//! Sense, download recordings into `data/verity_offline/`, and delete them from the sensor once
//! they are safely stored.

use super::protocol::{RecFilePart, measurement_name, parse_rec};
use super::session::{OfflineLink, StartOutcome};
use crate::config::{
    ACC_MEASUREMENT_TYPE, GYRO_MEASUREMENT_TYPE, OFFLINE_HR_MEASUREMENT_TYPE, OFFLINE_HR_START_CMD,
    PPG_MEASUREMENT_TYPE, PPI_MEASUREMENT_TYPE, VERITY_ACC_START_CMD, VERITY_GYRO_START_CMD,
    VERITY_PPG_START_CMD, VERITY_PPI_START_CMD,
};
use crate::gatt::{BleNotification, GattPeripheral};
use crate::sink::RecordSink;
use anyhow::{Context, Result, bail};
use futures::Stream;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum OfflineAction {
    /// Show which measurements are recording online/offline.
    Status,
    /// Start offline recording of `--types`.
    Start,
    /// Stop offline recording of `--types`.
    Stop,
    /// List recordings stored on the sensor.
    List,
    /// Download every recording to `--out-dir` and verify each file.
    Download,
    /// Delete recordings from the sensor that `download` stored and verified (`--force` skips
    /// the check).
    Delete,
    /// Hardware check: can online streaming and offline recording run together?
    Probe,
}

/// Measurements that can be recorded offline on the Verity Sense.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum OfflineType {
    Ppg,
    Acc,
    Ppi,
    Gyro,
    /// Heart rate (1 Hz). Recorded through PMD type 14; online HR uses the standard HR service,
    /// so it never collides with offline HR.
    Hr,
}

impl OfflineType {
    pub fn measurement_type(self) -> u8 {
        match self {
            Self::Ppg => PPG_MEASUREMENT_TYPE,
            Self::Acc => ACC_MEASUREMENT_TYPE,
            Self::Ppi => PPI_MEASUREMENT_TYPE,
            Self::Gyro => GYRO_MEASUREMENT_TYPE,
            Self::Hr => OFFLINE_HR_MEASUREMENT_TYPE,
        }
    }

    /// Same settings as the online streams, so offline and online data are interchangeable.
    pub fn online_start(self) -> &'static [u8] {
        match self {
            Self::Ppg => VERITY_PPG_START_CMD,
            Self::Acc => VERITY_ACC_START_CMD,
            Self::Ppi => VERITY_PPI_START_CMD,
            Self::Gyro => VERITY_GYRO_START_CMD,
            Self::Hr => OFFLINE_HR_START_CMD,
        }
    }
}

pub struct OfflineArgs {
    pub action: OfflineAction,
    pub types: Vec<OfflineType>,
    pub out_dir: PathBuf,
    pub delete_after: bool,
    pub force: bool,
}

pub async fn run_action<P, S, W>(
    link: &mut OfflineLink<'_, P, S, W>,
    args: &OfflineArgs,
) -> Result<()>
where
    P: GattPeripheral,
    S: Stream<Item = BleNotification> + Unpin,
    W: RecordSink,
{
    match args.action {
        OfflineAction::Status => print_status(link).await,
        OfflineAction::Start => {
            for t in &args.types {
                let outcome = link.start(t.online_start()).await?;
                println!(
                    "{}: {}",
                    measurement_name(t.measurement_type()),
                    match outcome {
                        StartOutcome::Started => "offline recording started",
                        StartOutcome::AlreadyRecording => "already recording offline",
                    }
                );
            }
            print_status(link).await
        }
        OfflineAction::Stop => {
            for t in &args.types {
                let stopped = link.stop(t.measurement_type()).await?;
                println!(
                    "{}: {}",
                    measurement_name(t.measurement_type()),
                    if stopped {
                        "stopped"
                    } else {
                        "was not recording"
                    }
                );
            }
            print_status(link).await
        }
        OfflineAction::List => {
            let parts = link.list().await?;
            if parts.is_empty() {
                println!("no offline recordings on the sensor");
            }
            for part in parts {
                println!("{:>10} {}", part.size, part.path);
            }
            Ok(())
        }
        OfflineAction::Download => {
            let stored = download_all(link, &args.out_dir).await?;
            if args.delete_after {
                delete_verified(link, &args.out_dir, false).await?;
            }
            println!("downloaded {stored} file(s) to {}", args.out_dir.display());
            Ok(())
        }
        OfflineAction::Delete => delete_verified(link, &args.out_dir, args.force).await,
        OfflineAction::Probe => probe(link).await,
    }
}

async fn print_status<P, S, W>(link: &mut OfflineLink<'_, P, S, W>) -> Result<()>
where
    P: GattPeripheral,
    S: Stream<Item = BleNotification> + Unpin,
    W: RecordSink,
{
    for (t, state) in link.status().await? {
        println!("{:>5}: {}", measurement_name(t), state.name());
    }
    Ok(())
}

/// Starts each type online, then tries offline on top (and the reverse), recording what the
/// sensor allows. Leaves everything it started stopped.
async fn probe<P, S, W>(link: &mut OfflineLink<'_, P, S, W>) -> Result<()>
where
    P: GattPeripheral,
    S: Stream<Item = BleNotification> + Unpin,
    W: RecordSink,
{
    for t in [OfflineType::Ppg, OfflineType::Acc, OfflineType::Ppi] {
        let name = measurement_name(t.measurement_type());
        let online = link.start_online(t.online_start()).await;
        let offline = link.start(t.online_start()).await;
        let line = format!(
            "{name}: online start {} -> offline start on top {}",
            online
                .as_ref()
                .map_or_else(|e| format!("failed ({e:#})"), |_| "ok".into()),
            offline
                .as_ref()
                .map_or_else(|e| format!("failed ({e:#})"), |o| format!("{o:?}")),
        );
        println!("{line}");
        link.log_event("verity_offline_probe", &line)?;
        print_status(link).await?;
        link.stop(t.measurement_type()).await.ok();
        link.stop(t.measurement_type()).await.ok();
    }
    // Different types side by side: online PPG + ACC with offline PPI.
    let a = link.start_online(OfflineType::Ppg.online_start()).await;
    let b = link.start_online(OfflineType::Acc.online_start()).await;
    let c = link.start(OfflineType::Ppi.online_start()).await;
    let line = format!(
        "mixed: online PPG {} online ACC {} offline PPI {}",
        a.is_ok(),
        b.is_ok(),
        c.as_ref()
            .map_or_else(|e| format!("failed ({e:#})"), |o| format!("{o:?}"))
    );
    println!("{line}");
    link.log_event("verity_offline_probe", &line)?;
    print_status(link).await?;
    for t in [
        PPG_MEASUREMENT_TYPE,
        ACC_MEASUREMENT_TYPE,
        PPI_MEASUREMENT_TYPE,
    ] {
        link.stop(t).await.ok();
    }
    print_status(link).await
}

fn recording_dir(out_dir: &Path, part: &RecFilePart) -> Option<PathBuf> {
    let (date, time, _) = part.recording_key()?;
    Some(out_dir.join(date).join(time))
}

/// Downloads every listed part, verifies it parses as a `.REC`, writes it and a per-recording
/// `manifest.json`. Files already stored with the same size and hash are skipped.
async fn download_all<P, S, W>(link: &mut OfflineLink<'_, P, S, W>, out_dir: &Path) -> Result<usize>
where
    P: GattPeripheral,
    S: Stream<Item = BleNotification> + Unpin,
    W: RecordSink,
{
    let parts = link.list().await?;
    if parts.is_empty() {
        println!("no offline recordings on the sensor");
    }
    let mut stored = 0usize;
    for part in &parts {
        let Some(dir) = recording_dir(out_dir, part) else {
            continue;
        };
        let file_name = part
            .path
            .rsplit('/')
            .next()
            .unwrap_or("UNKNOWN.REC")
            .to_string();
        let mut manifest = read_manifest(&dir)?;
        if manifest
            .get(&file_name)
            .and_then(|m| m["size"].as_u64())
            .is_some_and(|size| size == part.size)
        {
            println!("{:>10} {} (already stored)", part.size, part.path);
            continue;
        }
        let bytes = link.download(part).await?;
        let entry = match parse_rec(&bytes) {
            Ok(rec) => json!({
                "path": part.path,
                "size": bytes.len(),
                "listed_size": part.size,
                "sha256": hex::encode(Sha256::digest(&bytes)),
                "frames": rec.frames.len(),
                "start_time_device_local": rec.start_time,
                "rec_version": rec.version,
                "verified": bytes.len() as u64 == part.size,
            }),
            Err(err) => json!({
                "path": part.path,
                "size": bytes.len(),
                "listed_size": part.size,
                "sha256": hex::encode(Sha256::digest(&bytes)),
                "verified": false,
                "parse_error": format!("{err:#}"),
            }),
        };
        std::fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
        let path = dir.join(&file_name);
        let tmp = dir.join(format!(".{file_name}.tmp"));
        std::fs::write(&tmp, &bytes).with_context(|| format!("write {}", tmp.display()))?;
        std::fs::rename(&tmp, &path).with_context(|| format!("rename to {}", path.display()))?;
        println!(
            "{:>10} {} -> {} ({})",
            bytes.len(),
            part.path,
            path.display(),
            if entry["verified"] == true {
                format!("{} frames, verified", entry["frames"])
            } else {
                format!(
                    "NOT verified: {}",
                    entry["parse_error"].as_str().unwrap_or("size mismatch")
                )
            }
        );
        link.log_event(
            "verity_offline_stored",
            &format!("path={} verified={}", part.path, entry["verified"]),
        )?;
        manifest.insert(file_name, entry);
        write_manifest(&dir, &manifest)?;
        stored += 1;
    }
    Ok(stored)
}

fn read_manifest(dir: &Path) -> Result<BTreeMap<String, Value>> {
    let path = dir.join("manifest.json");
    if !path.exists() {
        return Ok(BTreeMap::new());
    }
    let text =
        std::fs::read_to_string(&path).with_context(|| format!("read {}", path.display()))?;
    serde_json::from_str(&text).with_context(|| format!("parse {}", path.display()))
}

fn write_manifest(dir: &Path, manifest: &BTreeMap<String, Value>) -> Result<()> {
    let path = dir.join("manifest.json");
    let tmp = dir.join(".manifest.json.tmp");
    std::fs::write(&tmp, serde_json::to_vec_pretty(manifest)?)?;
    std::fs::rename(&tmp, &path).with_context(|| format!("write {}", path.display()))
}

/// Deletes from the sensor only recordings whose every part is stored locally with the same size
/// and verified, unless `force`.
async fn delete_verified<P, S, W>(
    link: &mut OfflineLink<'_, P, S, W>,
    out_dir: &Path,
    force: bool,
) -> Result<()>
where
    P: GattPeripheral,
    S: Stream<Item = BleNotification> + Unpin,
    W: RecordSink,
{
    let recording: Vec<u8> = link
        .status()
        .await?
        .into_iter()
        .filter(|(_, state)| state.offline())
        .map(|(t, _)| t)
        .collect();
    if !recording.is_empty() && !force {
        let names: Vec<&str> = recording.iter().map(|t| measurement_name(*t)).collect();
        bail!(
            "offline recording is running ({}); stop it before deleting (or --force)",
            names.join(", ")
        );
    }
    let parts = link.list().await?;
    let mut recordings: BTreeMap<(String, String), Vec<RecFilePart>> = BTreeMap::new();
    for part in parts {
        if let Some((date, time, _)) = part.recording_key() {
            recordings.entry((date, time)).or_default().push(part);
        }
    }
    let mut refused = 0usize;
    for ((date, time), parts) in recordings {
        let manifest = read_manifest(&out_dir.join(&date).join(&time))?;
        let safe = parts.iter().all(|part| {
            let file = part.path.rsplit('/').next().unwrap_or_default();
            manifest
                .get(file)
                .is_some_and(|m| m["verified"] == true && m["size"].as_u64() == Some(part.size))
        });
        if !safe && !force {
            println!("keeping {date}/{time}: not every file is downloaded and verified");
            refused += 1;
            continue;
        }
        link.remove_recording(&date, &time).await?;
        println!("deleted {date}/{time} from the sensor");
    }
    if refused > 0 {
        bail!("{refused} recording(s) kept on the sensor; run download first (or --force)");
    }
    Ok(())
}
