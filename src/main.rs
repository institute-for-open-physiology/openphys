mod archive;
mod archive_devices;
mod ble;
mod bp5s;
mod cloud;
mod config;
#[cfg(test)]
mod csv;
mod gatt;
mod hr;
mod live_server;
mod pm5;
mod pmd;
mod process_lock;
mod psftp;
mod records;
mod replay;
mod seca;
mod sink;
mod source_wal;
mod studio;
mod util;
mod verity_offline;
mod wal;

use anyhow::{Result, bail};
use clap::{Parser, Subcommand};
use config::{CollectorConfig, DEFAULT_TARGET};
use std::path::PathBuf;

#[derive(Debug, Parser)]
#[command(name = "training_sensors")]
#[command(about = "OpenPhys collectors, archiver and dashboards")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Scan nearby BLE devices and print what CoreBluetooth exposes.
    Scan {
        #[arg(long, default_value_t = 12)]
        seconds: u64,
    },
    /// Aggressively connect/reconnect to the fixed H10 and write raw WAL capture.
    Collect {
        #[arg(long, default_value = DEFAULT_TARGET)]
        target: String,
        #[arg(long, default_value = "data")]
        data_dir: PathBuf,
        #[arg(long, default_value_t = 30)]
        scan_timeout_seconds: u64,
        /// Polar sensor model: `h10` (ECG+ACC) or `verity` (PPG+ACC, best-effort GYRO+PPI).
        #[arg(long, value_enum, default_value_t = config::PolarDevice::H10)]
        device: config::PolarDevice,
        /// Verity only: what to record on the sensor's own memory, which survives BLE dropouts
        /// (`off`, `backup`: PPI+HR, `full`: PPG+ACC+PPI+HR with no live PMD streams).
        #[arg(long, value_enum, default_value_t = config::VerityOfflineMode::Backup)]
        verity_offline: config::VerityOfflineMode,
    },
    /// Scan closed WAL segments and write derived Parquet archive files.
    Archive {
        #[arg(long, default_value = "data")]
        data_dir: PathBuf,
    },
    /// Serve a WAL-backed live dashboard and marker API.
    Live {
        #[arg(long, default_value = "data")]
        data_dir: PathBuf,
        #[arg(long, default_value_t = 8000)]
        port: u16,
        #[arg(long, default_value_t = 20)]
        live_window_seconds: u64,
        #[arg(long, default_value_t = 10.0)]
        history_window_hours: f64,
    },
    /// Collect a Concept2 PM5 over USB (CSAFE): every force-plot sample, stroke and scalar.
    CollectPm5 {
        #[arg(long, default_value = "data")]
        data_dir: PathBuf,
        /// Only use the PM5 with this USB serial number.
        #[arg(long)]
        serial: Option<String>,
        /// How often to read power, rate, heart rate, drag, time and distance.
        #[arg(long, default_value_t = 1000)]
        status_ms: u64,
    },
    /// Connect to an iHealth BP5S cuff: `info` reads battery and stored readings, `measure`
    /// takes one reading (inflates the cuff).
    Bp5s {
        #[arg(value_enum)]
        action: bp5s::session::Bp5sAction,
        #[arg(long, default_value = "data")]
        data_dir: PathBuf,
        /// Peripheral id or name fragment (default: first cuff advertising as BP5S).
        #[arg(long)]
        target: Option<String>,
        /// Seconds to wait before inflating.
        #[arg(long, default_value_t = 0)]
        delay: u64,
    },
    /// Serve a read-only live view of the PM5 WAL: force curve, strokes and status.
    LivePm5 {
        #[arg(long, default_value = "data")]
        data_dir: PathBuf,
        #[arg(long, default_value_t = 8001)]
        port: u16,
    },
    /// One local app for every device: supervises the H10, PM5, seca USB and BP5S collectors and
    /// serves a single page with their live data.
    Studio {
        #[arg(long, default_value = "data")]
        data_dir: PathBuf,
        /// Port of the studio page.
        #[arg(long, default_value_t = 8780)]
        port: u16,
        /// Port of the embedded H10 dashboard (`live`), which also writes session markers.
        #[arg(long, default_value_t = 8781)]
        h10_port: u16,
        /// Port of the embedded PM5 view (`live-pm5`).
        #[arg(long, default_value_t = 8782)]
        pm5_port: u16,
        /// H10 ID or name fragment; the default takes the first Polar H10 seen.
        #[arg(long, env = "OPENPHYS_H10_TARGET", default_value = "Polar H10")]
        h10_target: String,
        /// Polar Verity Sense ID or name fragment; the default takes the first one seen.
        #[arg(long, env = "OPENPHYS_VERITY_TARGET", default_value = "Polar Sense")]
        verity_target: String,
        /// Do not start the Verity Sense collector at launch (start it from the page).
        #[arg(long)]
        no_verity: bool,
        /// What the Verity collector records on the sensor itself (see `collect --help`).
        #[arg(long, value_enum, default_value_t = config::VerityOfflineMode::Backup)]
        verity_offline: config::VerityOfflineMode,
        /// Python 3.9+ used for the seca USB capture helper.
        #[arg(long, default_value = "python3")]
        python: String,
        /// Default seca sample rate offered in the page (Hz). 2000 is gap-free in practice over
        /// Bluetooth; 8000 exceeds the Bluetooth link (~44 kB/s) and loses blocks.
        #[arg(long, default_value_t = 2000)]
        seca_rate: u32,
        /// Do not start the H10 collector at launch (start it from the page).
        #[arg(long)]
        no_h10: bool,
        /// Do not start the PM5 collector at launch (start it from the page).
        #[arg(long)]
        no_pm5: bool,
        /// Open the studio page in the default browser.
        #[arg(long)]
        open: bool,
        /// Show an existing seca capture directory (with `records.jsonl`) in the seca tab.
        #[arg(long)]
        seca_view: Option<PathBuf>,
    },
    /// Run the authenticated multi-user cloud ingestion and dashboard service.
    Cloud {
        #[arg(long, default_value = "data")]
        data_dir: PathBuf,
        #[arg(long, default_value = "data/db/cloud.sqlite3")]
        db_path: PathBuf,
        #[arg(long, default_value_t = 8000)]
        port: u16,
    },
    /// Polar Verity Sense offline (on-sensor) recording: status, start/stop, list, download,
    /// delete. The Verity collector must be stopped. See docs/verity_offline_recording.md.
    VerityOffline {
        #[arg(value_enum)]
        action: verity_offline::cli::OfflineAction,
        /// Measurements for start/stop.
        #[arg(long, value_enum, value_delimiter = ',', default_values_t = [
            verity_offline::cli::OfflineType::Ppg,
            verity_offline::cli::OfflineType::Acc,
            verity_offline::cli::OfflineType::Ppi,
        ])]
        types: Vec<verity_offline::cli::OfflineType>,
        #[arg(long, default_value = "data")]
        data_dir: PathBuf,
        #[arg(long, default_value = "Polar Sense")]
        target: String,
        /// Where downloads go (default: <data-dir>/verity_offline).
        #[arg(long)]
        out_dir: Option<PathBuf>,
        /// After download, delete recordings whose files all verified.
        #[arg(long)]
        delete_after: bool,
        /// Delete even if not downloaded and verified, or while recording.
        #[arg(long)]
        force: bool,
        #[arg(long, default_value_t = 30)]
        scan_timeout_seconds: u64,
    },
    /// Replay WAL records deterministically as JSONL or a summary.
    Replay {
        #[arg(long = "from-wal")]
        from_wal: PathBuf,
        #[arg(long, value_enum, default_value_t = replay::ReplayMode::Batch)]
        mode: replay::ReplayMode,
        #[arg(long = "speed-factor", default_value_t = 1.0)]
        speed_factor: f64,
        #[arg(long)]
        allow_open: bool,
        #[arg(long, value_enum, default_value_t = replay::ReplayOutput::Jsonl)]
        output: replay::ReplayOutput,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Commands::Scan { seconds } => ble::scan(seconds).await,
        Commands::Collect {
            target,
            data_dir,
            scan_timeout_seconds,
            device,
            verity_offline,
        } => {
            let mut config = CollectorConfig::new(target, data_dir, scan_timeout_seconds);
            config.device = device;
            config.verity_offline = verity_offline;
            ble::collect(config).await
        }
        Commands::VerityOffline {
            action,
            types,
            data_dir,
            target,
            out_dir,
            delete_after,
            force,
            scan_timeout_seconds,
        } => {
            let mut config = CollectorConfig::new(target, data_dir.clone(), scan_timeout_seconds);
            config.device = config::PolarDevice::Verity;
            let args = verity_offline::cli::OfflineArgs {
                action,
                types,
                out_dir: out_dir.unwrap_or_else(|| data_dir.join("verity_offline")),
                delete_after,
                force,
            };
            ble::verity_offline(config, args).await
        }
        Commands::Archive { data_dir } => {
            let summary = archive::run_wal_archiver(&data_dir)?;
            println!(
                "archive complete: scanned={} archived={} skipped={} outputs={} stale_tmp_removed={}",
                summary.scanned_segments,
                summary.archived_segments,
                summary.skipped_segments,
                summary.output_files,
                summary.stale_tmp_files_removed
            );
            Ok(())
        }
        Commands::Live {
            data_dir,
            port,
            live_window_seconds,
            history_window_hours,
        } => {
            if !history_window_hours.is_finite() || history_window_hours <= 0.0 {
                bail!("--history-window-hours must be a positive finite number");
            }
            let mut config = live_server::LiveServerConfig::new(data_dir, port);
            config.live_window = std::time::Duration::from_secs(live_window_seconds);
            config.history_window =
                std::time::Duration::from_secs_f64(history_window_hours * 3600.0);
            live_server::run(config).await
        }
        Commands::CollectPm5 {
            data_dir,
            serial,
            status_ms,
        } => {
            if status_ms < 200 {
                bail!(
                    "--status-ms must be at least 200; faster scalar reads starve the force curve"
                );
            }
            pm5::collector::collect(pm5::collector::Pm5CollectorConfig {
                data_dir,
                serial,
                status_period: std::time::Duration::from_millis(status_ms),
                min_gap: pm5::collector::DEFAULT_CSAFE_MIN_GAP,
            })
            .await
        }
        Commands::Bp5s {
            action,
            data_dir,
            target,
            delay,
        } => {
            bp5s::session::run(bp5s::session::Bp5sConfig {
                data_dir,
                action,
                target,
                delay: std::time::Duration::from_secs(delay),
            })
            .await
        }
        Commands::LivePm5 { data_dir, port } => {
            pm5::live::run(pm5::live::Pm5LiveConfig { data_dir, port }).await
        }
        Commands::Studio {
            data_dir,
            port,
            h10_port,
            pm5_port,
            h10_target,
            verity_target,
            no_verity,
            verity_offline,
            python,
            seca_rate,
            no_h10,
            no_pm5,
            open,
            seca_view,
        } => {
            studio::run(studio::StudioConfig {
                data_dir,
                port,
                h10_port,
                pm5_port,
                h10_target,
                verity_target,
                start_verity: !no_verity,
                verity_offline,
                python,
                seca_rate,
                start_h10: !no_h10,
                start_pm5: !no_pm5,
                open_browser: open,
                seca_view,
            })
            .await
        }
        Commands::Cloud {
            data_dir,
            db_path,
            port,
        } => {
            let config = cloud::CloudConfig::from_env(data_dir, db_path, port)?;
            cloud::run(config).await
        }
        Commands::Replay {
            from_wal,
            mode,
            speed_factor,
            allow_open,
            output,
        } => {
            let mut config = replay::ReplayConfig::new(from_wal);
            config.mode = mode;
            config.speed_factor = speed_factor;
            config.allow_open = allow_open;
            config.output = output;
            replay::run(config)?;
            Ok(())
        }
    }
}
