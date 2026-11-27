use std::path::PathBuf;
use std::time::Duration;

pub const DEFAULT_TARGET: &str = "A1B2C3D4";

// Standard GATT UUIDs.
pub const HR_MEASUREMENT_UUID: &str = "00002a37-0000-1000-8000-00805f9b34fb";
pub const BATTERY_LEVEL_UUID: &str = "00002a19-0000-1000-8000-00805f9b34fb";
pub const CURRENT_TIME_UUID: &str = "00002a2b-0000-1000-8000-00805f9b34fb";
pub const MANUFACTURER_NAME_UUID: &str = "00002a29-0000-1000-8000-00805f9b34fb";
pub const MODEL_NUMBER_UUID: &str = "00002a24-0000-1000-8000-00805f9b34fb";
pub const SERIAL_NUMBER_UUID: &str = "00002a25-0000-1000-8000-00805f9b34fb";
pub const HARDWARE_REV_UUID: &str = "00002a27-0000-1000-8000-00805f9b34fb";
pub const FIRMWARE_REV_UUID: &str = "00002a26-0000-1000-8000-00805f9b34fb";
pub const SOFTWARE_REV_UUID: &str = "00002a28-0000-1000-8000-00805f9b34fb";

// Polar Measurement Data (PMD) service.
pub const PMD_CONTROL_UUID: &str = "fb005c81-02e7-f387-1cad-8acd2d8df0c8";
pub const PMD_DATA_UUID: &str = "fb005c82-02e7-f387-1cad-8acd2d8df0c8";

// Polar PS-FTP/PFTP service used by the official SDK for H10 local time setting.
pub const PSFTP_MTU_UUID: &str = "fb005c51-02e7-f387-1cad-8acd2d8df0c8";
pub const PSFTP_SET_LOCAL_TIME_QUERY_ID: u16 = 3;
pub const PSFTP_ATT_MTU_PAYLOAD: usize = 20;

pub const ECG_MEASUREMENT_TYPE: u8 = 0;
pub const ACC_MEASUREMENT_TYPE: u8 = 2;

// Known H10 online stream start commands from Polar PMD docs / SDK examples.
// ECG: 130 Hz, 14-bit resolution. Data frame samples are 24-bit signed µV.
pub const ECG_START_CMD: &[u8] = &[0x02, 0x00, 0x00, 0x01, 0x82, 0x00, 0x01, 0x01, 0x0e, 0x00];
// ACC: 200 Hz, 16-bit resolution, +/-8G range. Data is usually compressed delta frames.
pub const ACC_START_CMD: &[u8] = &[
    0x02, 0x02, 0x00, 0x01, 0xc8, 0x00, 0x01, 0x01, 0x10, 0x00, 0x02, 0x01, 0x08, 0x00,
];
pub const ECG_STOP_CMD: &[u8] = &[0x03, 0x00];
pub const ACC_STOP_CMD: &[u8] = &[0x03, 0x02];

// Polar Verity Sense (optical, PPG) measurement types and online stream start commands.
pub const PPG_MEASUREMENT_TYPE: u8 = 1;
pub const PPI_MEASUREMENT_TYPE: u8 = 3;
pub const GYRO_MEASUREMENT_TYPE: u8 = 5;
// PPG: 55 Hz, 22-bit, 4 channels (3 photodiode channels + ambient). Raw pulse wave.
pub const VERITY_PPG_START_CMD: &[u8] = &[
    0x02, 0x01, 0x00, 0x01, 0x37, 0x00, 0x01, 0x01, 0x16, 0x00, 0x04, 0x01, 0x04,
];
// ACC: 52 Hz, 16-bit, +/-8G, 3 channels. Used for the tap fiducial.
pub const VERITY_ACC_START_CMD: &[u8] = &[
    0x02, 0x02, 0x00, 0x01, 0x34, 0x00, 0x01, 0x01, 0x10, 0x00, 0x02, 0x01, 0x08, 0x00, 0x04, 0x01,
    0x03,
];
// GYRO: 52 Hz, 16-bit, 2000 deg/s, 3 channels.
pub const VERITY_GYRO_START_CMD: &[u8] = &[
    0x02, 0x05, 0x00, 0x01, 0x34, 0x00, 0x01, 0x01, 0x10, 0x00, 0x02, 0x01, 0xd0, 0x07, 0x04, 0x01,
    0x03,
];
// PPI (device-derived pulse-to-pulse intervals): no settings.
pub const VERITY_PPI_START_CMD: &[u8] = &[0x02, 0x03];
pub const PPG_STOP_CMD: &[u8] = &[0x03, 0x01];
pub const PPI_STOP_CMD: &[u8] = &[0x03, 0x03];
pub const GYRO_STOP_CMD: &[u8] = &[0x03, 0x05];

/// Which Polar sensor the collector drives. Both share PMD, PS-FTP time setting and the WAL.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, clap::ValueEnum)]
pub enum PolarDevice {
    #[default]
    H10,
    Verity,
}

/// One PMD online stream the collector starts on connect.
#[derive(Clone, Copy, Debug)]
pub struct PmdStreamSpec {
    pub name: &'static str,
    pub measurement_type: u8,
    pub start_cmd: &'static [u8],
    pub stop_cmd: &'static [u8],
    /// A rejected start fails the connection (and retries) instead of being logged and skipped.
    pub required: bool,
    /// Break and reconnect if this stream goes quiet for longer than its watchdog window.
    pub watchdog: StreamWatchdog,
}

/// How long a started PMD stream may stay quiet before the collector reconnects.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamWatchdog {
    /// Not watched (optional streams).
    Off,
    /// `CollectorConfig::pmd_stream_watchdog`: frames of fixed size that arrive several times a
    /// second (H10 ECG/ACC, Verity PPG).
    Standard,
    /// `CollectorConfig::pmd_long_frame_watchdog`: delta-compressed frames that hold more samples,
    /// and so arrive less often, the stiller the signal. Verity ACC frames last ~1.1 s while
    /// rowing and ~1.8-2.1 s at rest; a 2 s window reconnected the Verity every few seconds at
    /// rest (PROJECT_LOG.md, "Stress test 1: data QC").
    LongFrames,
}

impl CollectorConfig {
    /// The quiet window for a stream, or `None` if it is not watched.
    pub fn stream_watchdog(&self, watchdog: StreamWatchdog) -> Option<Duration> {
        match watchdog {
            StreamWatchdog::Off => None,
            StreamWatchdog::Standard => Some(self.pmd_stream_watchdog),
            StreamWatchdog::LongFrames => Some(self.pmd_long_frame_watchdog),
        }
    }
}

const H10_STREAMS: &[PmdStreamSpec] = &[
    PmdStreamSpec {
        name: "ECG",
        measurement_type: ECG_MEASUREMENT_TYPE,
        start_cmd: ECG_START_CMD,
        stop_cmd: ECG_STOP_CMD,
        required: true,
        watchdog: StreamWatchdog::Standard,
    },
    PmdStreamSpec {
        name: "ACC",
        measurement_type: ACC_MEASUREMENT_TYPE,
        start_cmd: ACC_START_CMD,
        stop_cmd: ACC_STOP_CMD,
        required: true,
        watchdog: StreamWatchdog::Standard,
    },
];

const VERITY_STREAMS: &[PmdStreamSpec] = &[
    PmdStreamSpec {
        name: "PPG",
        measurement_type: PPG_MEASUREMENT_TYPE,
        start_cmd: VERITY_PPG_START_CMD,
        stop_cmd: PPG_STOP_CMD,
        required: true,
        watchdog: StreamWatchdog::Standard,
    },
    PmdStreamSpec {
        name: "ACC",
        measurement_type: ACC_MEASUREMENT_TYPE,
        start_cmd: VERITY_ACC_START_CMD,
        stop_cmd: ACC_STOP_CMD,
        required: true,
        watchdog: StreamWatchdog::LongFrames,
    },
    PmdStreamSpec {
        name: "GYRO",
        measurement_type: GYRO_MEASUREMENT_TYPE,
        start_cmd: VERITY_GYRO_START_CMD,
        stop_cmd: GYRO_STOP_CMD,
        required: false,
        watchdog: StreamWatchdog::Off,
    },
    PmdStreamSpec {
        name: "PPI",
        measurement_type: PPI_MEASUREMENT_TYPE,
        start_cmd: VERITY_PPI_START_CMD,
        stop_cmd: PPI_STOP_CMD,
        required: false,
        watchdog: StreamWatchdog::Off,
    },
];

/// Offline HR (PMD type 14): recorded on the sensor; online HR uses the standard HR service.
pub const OFFLINE_HR_MEASUREMENT_TYPE: u8 = 14;
pub const OFFLINE_HR_START_CMD: &[u8] = &[0x02, OFFLINE_HR_MEASUREMENT_TYPE];
pub const OFFLINE_HR_STOP_CMD: &[u8] = &[0x03, OFFLINE_HR_MEASUREMENT_TYPE];

/// What the Verity collector records on the sensor's own memory ("offline recording"), which
/// survives BLE dropouts. A measurement type cannot stream online and record offline at the same
/// time (checked on hardware), so the modes trade live data for loss-proof data.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, clap::ValueEnum)]
pub enum VerityOfflineMode {
    /// Stream PPG, ACC, GYRO and PPI online; record nothing on the sensor.
    Off,
    /// Stream PPG, ACC and GYRO online; record PPI and HR on the sensor.
    #[default]
    Backup,
    /// Record PPG, ACC, PPI and HR on the sensor; stream nothing online (HR service only). A type
    /// whose offline start fails is streamed online instead.
    Full,
}

impl VerityOfflineMode {
    /// The `--verity-offline` value.
    pub fn as_arg(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Backup => "backup",
            Self::Full => "full",
        }
    }
}

const fn offline_spec(
    name: &'static str,
    measurement_type: u8,
    start_cmd: &'static [u8],
    stop_cmd: &'static [u8],
) -> PmdStreamSpec {
    PmdStreamSpec {
        name,
        measurement_type,
        start_cmd,
        stop_cmd,
        required: false,
        watchdog: StreamWatchdog::Off,
    }
}

const VERITY_BACKUP_STREAMS: &[PmdStreamSpec] = &[
    VERITY_STREAMS[0], // PPG
    VERITY_STREAMS[1], // ACC
    VERITY_STREAMS[2], // GYRO
];

const VERITY_BACKUP_OFFLINE: &[PmdStreamSpec] = &[
    offline_spec(
        "PPI",
        PPI_MEASUREMENT_TYPE,
        VERITY_PPI_START_CMD,
        PPI_STOP_CMD,
    ),
    offline_spec(
        "HR",
        OFFLINE_HR_MEASUREMENT_TYPE,
        OFFLINE_HR_START_CMD,
        OFFLINE_HR_STOP_CMD,
    ),
];

const VERITY_FULL_OFFLINE: &[PmdStreamSpec] = &[
    offline_spec(
        "PPG",
        PPG_MEASUREMENT_TYPE,
        VERITY_PPG_START_CMD,
        PPG_STOP_CMD,
    ),
    offline_spec(
        "ACC",
        ACC_MEASUREMENT_TYPE,
        VERITY_ACC_START_CMD,
        ACC_STOP_CMD,
    ),
    offline_spec(
        "PPI",
        PPI_MEASUREMENT_TYPE,
        VERITY_PPI_START_CMD,
        PPI_STOP_CMD,
    ),
    offline_spec(
        "HR",
        OFFLINE_HR_MEASUREMENT_TYPE,
        OFFLINE_HR_START_CMD,
        OFFLINE_HR_STOP_CMD,
    ),
];

impl CollectorConfig {
    /// PMD streams started online on each connection.
    pub fn online_streams(&self) -> &'static [PmdStreamSpec] {
        match (self.device, self.verity_offline) {
            (PolarDevice::H10, _) => H10_STREAMS,
            (PolarDevice::Verity, VerityOfflineMode::Off) => VERITY_STREAMS,
            (PolarDevice::Verity, VerityOfflineMode::Backup) => VERITY_BACKUP_STREAMS,
            (PolarDevice::Verity, VerityOfflineMode::Full) => &[],
        }
    }

    /// Measurements kept recording on the sensor (started if not already running).
    pub fn offline_streams(&self) -> &'static [PmdStreamSpec] {
        match (self.device, self.verity_offline) {
            (PolarDevice::H10, _) | (PolarDevice::Verity, VerityOfflineMode::Off) => &[],
            (PolarDevice::Verity, VerityOfflineMode::Backup) => VERITY_BACKUP_OFFLINE,
            (PolarDevice::Verity, VerityOfflineMode::Full) => VERITY_FULL_OFFLINE,
        }
    }

    /// The online stream that replaces a failed offline start in `Full` mode.
    pub fn online_fallback(&self, measurement_type: u8) -> Option<PmdStreamSpec> {
        self.device
            .streams()
            .iter()
            .find(|spec| spec.measurement_type == measurement_type)
            .copied()
    }
}

impl PolarDevice {
    pub fn wal_source(self) -> &'static str {
        match self {
            PolarDevice::H10 => crate::sink::H10_WAL_SOURCE,
            PolarDevice::Verity => crate::sink::VERITY_WAL_SOURCE,
        }
    }

    /// Directory holding this device's collector process lock. The H10 keeps the historical
    /// lock at the data-dir root; the Verity locks separately so both can share one data dir.
    pub fn lock_dir(self, data_dir: &std::path::Path) -> PathBuf {
        match self {
            PolarDevice::H10 => data_dir.to_path_buf(),
            PolarDevice::Verity => data_dir.join("collector_locks").join("verity"),
        }
    }

    pub fn streams(self) -> &'static [PmdStreamSpec] {
        match self {
            PolarDevice::H10 => H10_STREAMS,
            PolarDevice::Verity => VERITY_STREAMS,
        }
    }
}

pub const BLE_MANAGER_TIMEOUT: Duration = Duration::from_secs(5);
pub const BLE_SCAN_OP_TIMEOUT: Duration = Duration::from_secs(3);
pub const SCAN_COMMAND_POLL_INTERVAL: Duration = Duration::from_millis(750);

#[derive(Clone, Debug)]
pub struct CollectorConfig {
    pub target: String,
    pub device: PolarDevice,
    pub verity_offline: VerityOfflineMode,
    pub data_dir: PathBuf,
    pub scan_timeout: Duration,
    pub scan_poll_interval: Duration,
    pub reconnect_sleep: Duration,
    pub pre_connect_disconnect_timeout: Duration,
    pub pre_connect_settle: Duration,
    pub connect_timeout: Duration,
    pub pairing_failure_threshold: u32,
    pub pairing_retry_interval: Duration,
    pub outage_alert_after: Duration,
    pub outage_alert_repeat: Duration,
    pub discover_services_timeout: Duration,
    pub notification_stream_timeout: Duration,
    pub central_events_timeout: Duration,
    pub read_timeout: Duration,
    pub write_timeout: Duration,
    pub subscribe_timeout: Duration,
    pub pmd_control_response_timeout: Duration,
    pub startup_stop_settle: Duration,
    pub startup_between_streams: Duration,
    pub notification_watchdog: Duration,
    pub pmd_stream_watchdog: Duration,
    pub pmd_long_frame_watchdog: Duration,
    pub health_interval: Duration,
    pub battery_interval: Duration,
    pub rssi_timeout: Duration,
    pub properties_timeout: Duration,
    pub cleanup_timeout: Duration,
    pub psftp_response_timeout: Duration,
    pub progress_every_pmd_frames: u64,
}

impl CollectorConfig {
    pub fn new(target: String, data_dir: PathBuf, scan_timeout_seconds: u64) -> Self {
        Self {
            target,
            device: PolarDevice::H10,
            verity_offline: VerityOfflineMode::Backup,
            data_dir,
            scan_timeout: Duration::from_secs(scan_timeout_seconds),
            scan_poll_interval: Duration::from_millis(200),
            reconnect_sleep: Duration::from_millis(200),
            pre_connect_disconnect_timeout: Duration::from_millis(500),
            pre_connect_settle: Duration::from_millis(100),
            // 8 s is intentionally conservative for CoreBluetooth: the attempted 3 s
            // fast-fail policy could preempt macOS' own connect/encryption retry window
            // and trigger a persistent LE connection deny-list storm. See
            // docs/connect_timeout_regression_20260603.md.
            connect_timeout: Duration::from_secs(8),
            // After this many consecutive pairing/encryption rejections ("Peer removed pairing
            // information" / "Failed to encrypt", STATUS 634) the Mac<->H10 bond has almost
            // certainly desynced. The collector cannot clear a macOS bond, so we (a) raise a loud
            // ACTION-NEEDED banner on the dashboard telling the user to forget the device, and
            // (b) keep retrying at the calm `pairing_retry_interval` below so the moment the user
            // fixes it, we reconnect. See docs/connect_storm_rootcause_20260603.md.
            pairing_failure_threshold: 2,
            // Normal reconnect stays at the fast `reconnect_sleep` (200 ms) cadence so
            // out-of-range -> walk-back and weak-RF blips recover instantly. Only once the bond
            // is recognised as broken do we slow to this calm fixed interval (no escalation, no
            // long cooldown) — just "keep trying every ~8 s" while the dashboard banner asks the
            // user to forget the device.
            pairing_retry_interval: Duration::from_secs(8),
            // Prefer loud failure over silent data loss: if no successful stream has happened
            // for this long, the collector emits a loud, rate-limited outage alert instead of
            // churning silently (the 2026-06-03 storm lost ~11h of data with no alert).
            outage_alert_after: Duration::from_secs(300),
            outage_alert_repeat: Duration::from_secs(60),
            discover_services_timeout: Duration::from_secs(8),
            notification_stream_timeout: Duration::from_secs(3),
            central_events_timeout: Duration::from_secs(3),
            read_timeout: Duration::from_secs(3),
            write_timeout: Duration::from_secs(3),
            subscribe_timeout: Duration::from_secs(3),
            pmd_control_response_timeout: Duration::from_secs(3),
            startup_stop_settle: Duration::from_millis(100),
            startup_between_streams: Duration::from_millis(100),
            notification_watchdog: Duration::from_secs(2),
            pmd_stream_watchdog: Duration::from_secs(2),
            // ~3x the longest resting Verity ACC frame seen (2.1 s); also covers the first frame
            // after a (re)start, which arrives only once a full frame has accumulated.
            pmd_long_frame_watchdog: Duration::from_secs(6),
            health_interval: Duration::from_secs(1),
            battery_interval: Duration::from_secs(60),
            rssi_timeout: Duration::from_millis(500),
            properties_timeout: Duration::from_millis(500),
            cleanup_timeout: Duration::from_secs(2),
            psftp_response_timeout: Duration::from_secs(8),
            progress_every_pmd_frames: 25,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collector_config_new_sets_all_expected_defaults() {
        let config = CollectorConfig::new("TARGET".to_string(), PathBuf::from("out"), 42);
        assert_eq!(config.target, "TARGET");
        assert_eq!(config.data_dir, PathBuf::from("out"));
        assert_eq!(config.scan_timeout, Duration::from_secs(42));
        assert_eq!(config.scan_poll_interval, Duration::from_millis(200));
        assert_eq!(config.reconnect_sleep, Duration::from_millis(200));
        assert_eq!(
            config.pre_connect_disconnect_timeout,
            Duration::from_millis(500)
        );
        assert_eq!(config.pre_connect_settle, Duration::from_millis(100));
        assert_eq!(config.connect_timeout, Duration::from_secs(8));
        assert_eq!(config.pairing_failure_threshold, 2);
        assert_eq!(config.pairing_retry_interval, Duration::from_secs(8));
        assert_eq!(config.outage_alert_after, Duration::from_secs(300));
        assert_eq!(config.outage_alert_repeat, Duration::from_secs(60));
        assert_eq!(config.discover_services_timeout, Duration::from_secs(8));
        assert_eq!(config.notification_stream_timeout, Duration::from_secs(3));
        assert_eq!(config.central_events_timeout, Duration::from_secs(3));
        assert_eq!(config.read_timeout, Duration::from_secs(3));
        assert_eq!(config.write_timeout, Duration::from_secs(3));
        assert_eq!(config.subscribe_timeout, Duration::from_secs(3));
        assert_eq!(config.pmd_control_response_timeout, Duration::from_secs(3));
        assert_eq!(config.startup_stop_settle, Duration::from_millis(100));
        assert_eq!(config.startup_between_streams, Duration::from_millis(100));
        assert_eq!(config.notification_watchdog, Duration::from_secs(2));
        assert_eq!(config.pmd_stream_watchdog, Duration::from_secs(2));
        assert_eq!(config.pmd_long_frame_watchdog, Duration::from_secs(6));
        assert_eq!(config.health_interval, Duration::from_secs(1));
        assert_eq!(config.battery_interval, Duration::from_secs(60));
        assert_eq!(config.rssi_timeout, Duration::from_millis(500));
        assert_eq!(config.properties_timeout, Duration::from_millis(500));
        assert_eq!(config.cleanup_timeout, Duration::from_secs(2));
        assert_eq!(config.psftp_response_timeout, Duration::from_secs(8));
        assert_eq!(config.progress_every_pmd_frames, 25);
    }

    #[test]
    fn verity_streams_start_ppg_and_acc_as_required() {
        let streams = PolarDevice::Verity.streams();
        assert_eq!(streams[0].name, "PPG");
        assert!(streams[0].required);
        assert_eq!(streams[0].watchdog, StreamWatchdog::Standard);
        assert_eq!(streams[0].start_cmd[1], PPG_MEASUREMENT_TYPE);
        assert_eq!(streams[1].name, "ACC");
        assert!(streams[1].required);
        assert_eq!(streams[1].watchdog, StreamWatchdog::LongFrames);
        assert!(
            streams[2..]
                .iter()
                .all(|s| !s.required && s.watchdog == StreamWatchdog::Off)
        );
        for spec in streams {
            assert_eq!(spec.start_cmd[..2], [0x02, spec.measurement_type]);
            assert_eq!(spec.stop_cmd, &[0x03, spec.measurement_type]);
        }
        let h10 = PolarDevice::H10.streams();
        assert!(h10.iter().all(|s| s.watchdog == StreamWatchdog::Standard));
        assert_eq!(h10[0].start_cmd, ECG_START_CMD);
        assert_eq!(h10[1].start_cmd, ACC_START_CMD);
        assert_eq!(PolarDevice::default(), PolarDevice::H10);
    }

    #[test]
    fn verity_offline_modes_never_share_a_type_between_online_and_offline() {
        let mut config = CollectorConfig::new("x".into(), PathBuf::from("data"), 1);
        assert_eq!(config.online_streams().len(), 2); // H10 ECG + ACC
        assert!(config.offline_streams().is_empty());
        config.device = PolarDevice::Verity;
        for mode in [
            VerityOfflineMode::Off,
            VerityOfflineMode::Backup,
            VerityOfflineMode::Full,
        ] {
            config.verity_offline = mode;
            for offline in config.offline_streams() {
                assert!(
                    config
                        .online_streams()
                        .iter()
                        .all(|s| s.measurement_type != offline.measurement_type),
                    "{mode:?}: {} both online and offline",
                    offline.name
                );
                assert_eq!(offline.start_cmd[0], 0x02);
                assert_eq!(offline.stop_cmd, &[0x03, offline.measurement_type]);
            }
        }
        config.verity_offline = VerityOfflineMode::Backup;
        let online: Vec<&str> = config.online_streams().iter().map(|s| s.name).collect();
        let offline: Vec<&str> = config.offline_streams().iter().map(|s| s.name).collect();
        assert_eq!(online, ["PPG", "ACC", "GYRO"]);
        assert_eq!(offline, ["PPI", "HR"]);
        config.verity_offline = VerityOfflineMode::Full;
        assert!(config.online_streams().is_empty());
        assert_eq!(config.offline_streams().len(), 4);
        let fallback = config.online_fallback(ACC_MEASUREMENT_TYPE).unwrap();
        assert_eq!(fallback.watchdog, StreamWatchdog::LongFrames);
        assert!(
            config
                .online_fallback(OFFLINE_HR_MEASUREMENT_TYPE)
                .is_none()
        );
    }

    #[test]
    fn protocol_constants_match_h10_mvp_settings() {
        assert_eq!(DEFAULT_TARGET, "A1B2C3D4");
        assert_eq!(ECG_MEASUREMENT_TYPE, 0);
        assert_eq!(ACC_MEASUREMENT_TYPE, 2);
        assert_eq!(
            ECG_START_CMD,
            &[0x02, 0x00, 0x00, 0x01, 0x82, 0x00, 0x01, 0x01, 0x0e, 0x00]
        );
        assert_eq!(ACC_STOP_CMD, &[0x03, 0x02]);
        assert_eq!(PSFTP_ATT_MTU_PAYLOAD, 20);
    }
}
