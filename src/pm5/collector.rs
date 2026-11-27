//! Concept2 PM5 USB collector: polls CSAFE and writes every exchange to the WAL.
//!
//! Each loop tick drains the force-plot buffer (drain-on-read, so no sample is read twice or
//! skipped), reads STROKESTATS once a drive ends, and every status period reads the scalar burst.
//! The force path is never interrupted by other reads: an extra read can consume a force reply,
//! and over-polling has wedged the PM before (only a battery pull recovers it).
//!
//! Every USB read and write has a timeout; a HID error ends the session and the supervisor
//! re-opens the device with back-off, recording the disconnect and reconnect in the WAL.

use crate::pm5::csafe::{
    CONCEPT2_USB_VENDOR_ID, Pm5Command, Pm5Version, decode_forceplot, decode_serial, decode_u8,
    forceplot_block_full, parse_frame, trim_report,
};
use crate::pm5::derive::{StrokeTracker, TrackerEvent};
use crate::source_wal::{SourceWal, unix_ns_now};
use crate::wal::{UsbHidTransactionBody, WalBody};
use anyhow::{Context, Result, anyhow};
use base64::Engine;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use uuid::Uuid;

pub const PM5_WAL_SOURCE: &str = "rower_pm5";
const PM5_WRITER_ID: &str = "training_sensors collect-pm5";

/// Minimum gap between CSAFE writes. The specification asks for 50 ms, but the force-plot buffer
/// must be drained back-to-back or it returns nothing; 25 ms was validated live.
pub const DEFAULT_CSAFE_MIN_GAP: Duration = Duration::from_millis(25);
const READ_TIMEOUT_MS: i32 = 250;
const STATS_DEADLINE: Duration = Duration::from_millis(400);
const FORCEPLOT_MAX_SUBPOLLS: usize = 16;
const IDLE_DEDUPE_AFTER_NS: u64 = 2_000_000_000;
const IDLE_DEDUPE_MAX_GAP_NS: u64 = 1_000_000_000;
const PROGRESS_INTERVAL: Duration = Duration::from_secs(30);
const BACKOFF_MIN: Duration = Duration::from_millis(250);
const BACKOFF_MAX: Duration = Duration::from_secs(2);

#[derive(Clone, Debug)]
pub struct Pm5CollectorConfig {
    pub data_dir: PathBuf,
    /// Only open the PM5 with this USB serial number.
    pub serial: Option<String>,
    pub status_period: Duration,
    pub min_gap: Duration,
}

/// The HID handle, so tests can replace the PM5.
pub trait HidLink {
    fn write(&mut self, report: &[u8]) -> Result<usize>;
    /// Read one input report; `Ok(0)` means the timeout elapsed.
    fn read_timeout(&mut self, buf: &mut [u8], timeout_ms: i32) -> Result<usize>;
}

pub trait HidOpener {
    fn open(&mut self, serial: Option<&str>) -> Result<Box<dyn HidLink>>;
}

pub trait Clock {
    fn monotonic_ns(&self) -> u64;
    fn unix_ns(&self) -> i64;
    fn sleep(&self, duration: Duration);
}

pub struct RealClock {
    start: Instant,
}

impl RealClock {
    pub fn new(start: Instant) -> Self {
        Self { start }
    }
}

impl Clock for RealClock {
    fn monotonic_ns(&self) -> u64 {
        u64::try_from(self.start.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }
    fn unix_ns(&self) -> i64 {
        unix_ns_now()
    }
    fn sleep(&self, duration: Duration) {
        std::thread::sleep(duration);
    }
}

/// Where transactions and collector events go (the WAL in production).
pub trait Pm5Sink {
    fn transaction(
        &mut self,
        unix_ns: i64,
        monotonic_ns: u64,
        body: UsbHidTransactionBody,
    ) -> Result<()>;
    fn event(
        &mut self,
        event: &str,
        severity: &str,
        detail: &str,
        fields: BTreeMap<String, Value>,
    ) -> Result<()>;
    fn device(&mut self, _physical_device_id: Option<String>, _connection_id: Option<Uuid>) {}
}

impl Pm5Sink for SourceWal {
    fn transaction(
        &mut self,
        unix_ns: i64,
        monotonic_ns: u64,
        body: UsbHidTransactionBody,
    ) -> Result<()> {
        self.append_at(unix_ns, monotonic_ns, WalBody::UsbHidTransaction(body))
    }

    fn event(
        &mut self,
        event: &str,
        severity: &str,
        detail: &str,
        fields: BTreeMap<String, Value>,
    ) -> Result<()> {
        SourceWal::event(self, event, severity, detail, fields)
    }

    fn device(&mut self, physical_device_id: Option<String>, connection_id: Option<Uuid>) {
        self.set_physical_device_id(physical_device_id);
        self.set_connection_id(connection_id);
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Pm5Counters {
    pub transactions: u64,
    pub timeouts: u64,
    pub frame_errors: u64,
    pub suppressed_idle: u64,
    pub strokes: u64,
    pub sessions: u64,
}

/// One live session against an open PM5.
struct Session<'a, C: Clock, S: Pm5Sink> {
    link: &'a mut dyn HidLink,
    clock: &'a C,
    sink: &'a mut S,
    min_gap: Duration,
    last_write_ns: Option<u64>,
    tick_seq: u64,
    tracker: StrokeTracker,
    counters: &'a mut Pm5Counters,
    idle_forceplot: Option<(Vec<u8>, u64)>,
    suppressed: u64,
}

struct Exchange {
    data: Option<Vec<u8>>,
}

impl<C: Clock, S: Pm5Sink> Session<'_, C, S> {
    fn transact(&mut self, command: Pm5Command) -> Result<Exchange> {
        let (report_id, report_len) = command.report();
        let request = command.output_report()?;
        if let Some(last) = self.last_write_ns {
            let since = self.clock.monotonic_ns().saturating_sub(last);
            let gap = u64::try_from(self.min_gap.as_nanos()).unwrap_or(u64::MAX);
            if since < gap {
                self.clock.sleep(Duration::from_nanos(gap - since));
            }
        }
        let request_monotonic_ns = self.clock.monotonic_ns();
        self.link.write(&request).context("PM5 HID write")?;
        self.last_write_ns = Some(request_monotonic_ns);
        let mut buf = vec![0u8; report_len + 1];
        let read_len = self
            .link
            .read_timeout(&mut buf, READ_TIMEOUT_MS)
            .context("PM5 HID read")?;
        let unix_ns = self.clock.unix_ns();
        let monotonic_ns = self.clock.monotonic_ns();
        let raw = &buf[..read_len.min(buf.len())];
        let (status, data) = if read_len == 0 {
            self.counters.timeouts += 1;
            ("timeout", None)
        } else {
            match parse_frame(raw) {
                Ok(content) => ("ok", command.response_data(&content).map(<[u8]>::to_vec)),
                Err(_) => {
                    self.counters.frame_errors += 1;
                    ("frame_error", None)
                }
            }
        };
        let response = trim_report(raw).to_vec();
        self.counters.transactions += 1;

        if command == Pm5Command::ForcePlot
            && self.suppress_idle(status, &data, &response, monotonic_ns)
        {
            return Ok(Exchange { data });
        }
        let request = trim_report(&request);
        let suppressed_identical_before = if command == Pm5Command::ForcePlot {
            std::mem::take(&mut self.suppressed)
        } else {
            0
        };
        let body = UsbHidTransactionBody {
            operation_id: Uuid::new_v4(),
            tick_seq: self.tick_seq,
            command: command.name().to_string(),
            report_id,
            request_monotonic_ns,
            request_b64: base64::engine::general_purpose::STANDARD.encode(request),
            request_len: u32::try_from(request.len()).context("request length")?,
            response_status: status.to_string(),
            response_b64: base64::engine::general_purpose::STANDARD.encode(&response),
            response_len: u32::try_from(response.len()).context("response length")?,
            response_read_len: u32::try_from(read_len).context("read length")?,
            suppressed_identical_before,
        };
        self.sink.transaction(unix_ns, monotonic_ns, body)?;
        Ok(Exchange { data })
    }

    /// Skip writing an empty force-plot reply when nobody has rowed for a while and it repeats the
    /// last written one byte for byte; one is still written every second, carrying the count.
    fn suppress_idle(
        &mut self,
        status: &str,
        data: &Option<Vec<u8>>,
        response: &[u8],
        monotonic_ns: u64,
    ) -> bool {
        let empty = status == "ok"
            && data
                .as_deref()
                .map(decode_forceplot)
                .is_some_and(|s| s.is_empty());
        let idle = !self.tracker.in_drive()
            && self
                .tracker
                .since_last_data_ns(monotonic_ns)
                .is_none_or(|since| since > IDLE_DEDUPE_AFTER_NS);
        if !(empty && idle) {
            self.idle_forceplot = None;
            return false;
        }
        if let Some((last, written_at)) = &self.idle_forceplot
            && last == response
            && monotonic_ns.saturating_sub(*written_at) < IDLE_DEDUPE_MAX_GAP_NS
        {
            self.suppressed += 1;
            self.counters.suppressed_idle += 1;
            return true;
        }
        self.idle_forceplot = Some((response.to_vec(), monotonic_ns));
        false
    }

    fn identify(&mut self, wanted_serial: Option<&str>) -> Result<Option<String>> {
        let serial = self
            .transact(Pm5Command::Serial)?
            .data
            .map(|data| decode_serial(&data));
        let version = self
            .transact(Pm5Command::Version)?
            .data
            .and_then(|data| Pm5Version::parse(&data));
        let drag = self
            .transact(Pm5Command::DragFactor)?
            .data
            .and_then(|data| decode_u8(&data));
        let mut fields = BTreeMap::new();
        fields.insert("serial_reported".to_string(), json!(serial.is_some()));
        if let Some(version) = version {
            fields.insert("model".to_string(), json!(version.model));
            fields.insert(
                "hardware_revision".to_string(),
                json!(version.hardware_revision),
            );
            fields.insert(
                "software_revision".to_string(),
                json!(version.software_revision),
            );
        }
        fields.insert("drag_factor".to_string(), json!(drag));
        self.sink
            .event("pm5_session_started", "info", "PM5 identity read", fields)?;
        if let (Some(wanted), Some(got)) = (wanted_serial, serial.as_deref())
            && wanted != got
        {
            self.sink.event(
                "pm5_serial_mismatch",
                "warning",
                "CSAFE serial differs from the requested --serial",
                BTreeMap::new(),
            )?;
        }
        Ok(serial)
    }

    /// Drain the force-plot buffer; returns whether a drive ended during the drain.
    fn drain_forceplot(&mut self) -> Result<(usize, bool)> {
        let mut samples = 0;
        let mut ended = false;
        for _ in 0..FORCEPLOT_MAX_SUBPOLLS {
            let exchange = self.transact(Pm5Command::ForcePlot)?;
            let monotonic_ns = self.clock.monotonic_ns();
            let data = exchange.data.unwrap_or_default();
            let new = decode_forceplot(&data).len();
            samples += new;
            match self.tracker.observe_forceplot(monotonic_ns, new) {
                TrackerEvent::Ended { .. } => ended = true,
                TrackerEvent::Started { .. } | TrackerEvent::None => {}
            }
            if !forceplot_block_full(&data) {
                break;
            }
        }
        Ok((samples, ended))
    }

    fn read_strokestats(&mut self) -> Result<bool> {
        let deadline = self.clock.monotonic_ns()
            + u64::try_from(STATS_DEADLINE.as_nanos()).unwrap_or(u64::MAX);
        while self.clock.monotonic_ns() < deadline {
            if self.transact(Pm5Command::StrokeStats)?.data.is_some() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn run(
        &mut self,
        wanted_serial: Option<&str>,
        status_period: Duration,
        stop: &AtomicBool,
    ) -> Result<()> {
        drain_stale(self.link, self.clock, self.sink)?;
        self.identify(wanted_serial)?;
        let status_ns = u64::try_from(status_period.as_nanos()).unwrap_or(u64::MAX);
        let mut last_status_ns: Option<u64> = None;
        let mut last_progress = self.clock.monotonic_ns();
        while !stop.load(Ordering::Relaxed) {
            self.tick_seq += 1;
            let (_, ended) = self.drain_forceplot()?;
            if ended {
                self.counters.strokes += 1;
                self.read_strokestats()?;
            }
            let now = self.clock.monotonic_ns();
            if last_status_ns.is_none_or(|last| now.saturating_sub(last) >= status_ns) {
                last_status_ns = Some(now);
                for command in Pm5Command::STATUS_BURST {
                    self.transact(command)?;
                }
            }
            if now.saturating_sub(last_progress)
                >= u64::try_from(PROGRESS_INTERVAL.as_nanos()).unwrap_or(u64::MAX)
            {
                last_progress = now;
                self.sink
                    .event("pm5_progress", "debug", "", counters_fields(self.counters))?;
            }
        }
        Ok(())
    }
}

/// Clear replies left in the PM's queue by an earlier process before polling.
fn drain_stale(link: &mut dyn HidLink, clock: &impl Clock, sink: &mut impl Pm5Sink) -> Result<()> {
    let start = clock.monotonic_ns();
    let mut quiet = 0;
    let mut discarded = 0u64;
    let mut scratch = [0u8; 256];
    while clock.monotonic_ns().saturating_sub(start) < 1_200_000_000 {
        if link
            .read_timeout(&mut scratch, 15)
            .context("PM5 HID drain")?
            == 0
        {
            quiet += 1;
            if quiet >= 30 {
                break;
            }
        } else {
            quiet = 0;
            discarded += 1;
        }
    }
    if discarded > 0 {
        let mut fields = BTreeMap::new();
        fields.insert("reports".to_string(), json!(discarded));
        sink.event(
            "pm5_stale_replies_discarded",
            "info",
            "replies queued before this session",
            fields,
        )?;
    }
    Ok(())
}

fn counters_fields(counters: &Pm5Counters) -> BTreeMap<String, Value> {
    let mut fields = BTreeMap::new();
    fields.insert("transactions".to_string(), json!(counters.transactions));
    fields.insert("timeouts".to_string(), json!(counters.timeouts));
    fields.insert("frame_errors".to_string(), json!(counters.frame_errors));
    fields.insert(
        "suppressed_idle".to_string(),
        json!(counters.suppressed_idle),
    );
    fields.insert("strokes".to_string(), json!(counters.strokes));
    fields.insert("sessions".to_string(), json!(counters.sessions));
    fields
}

/// Open the PM5, run sessions until `stop`, and re-open after every disconnect.
pub fn supervise<C: Clock, S: Pm5Sink>(
    config: &Pm5CollectorConfig,
    opener: &mut dyn HidOpener,
    clock: &C,
    sink: &mut S,
    stop: &AtomicBool,
) -> Result<Pm5Counters> {
    let mut counters = Pm5Counters::default();
    let mut backoff = BACKOFF_MIN;
    let mut waiting_reported = false;
    while !stop.load(Ordering::Relaxed) {
        match opener.open(config.serial.as_deref()) {
            Ok(mut link) => {
                waiting_reported = false;
                backoff = BACKOFF_MIN;
                counters.sessions += 1;
                let connection_id = Uuid::new_v4();
                sink.device(None, Some(connection_id));
                sink.event(
                    "pm5_connected",
                    "info",
                    "PM5 USB HID opened",
                    BTreeMap::new(),
                )?;
                let mut session = Session {
                    link: link.as_mut(),
                    clock,
                    sink: &mut *sink,
                    min_gap: config.min_gap,
                    last_write_ns: None,
                    tick_seq: 0,
                    tracker: StrokeTracker::default(),
                    counters: &mut counters,
                    idle_forceplot: None,
                    suppressed: 0,
                };
                let result = session.run(config.serial.as_deref(), config.status_period, stop);
                match result {
                    Ok(()) => {
                        sink.event(
                            "pm5_session_stopped",
                            "info",
                            "stop requested",
                            counters_fields(&counters),
                        )?;
                        break;
                    }
                    Err(err) => {
                        let mut fields = counters_fields(&counters);
                        fields.insert("error".to_string(), json!(format!("{err:#}")));
                        sink.event("pm5_disconnected", "error", "PM5 session ended", fields)?;
                        eprintln!("PM5 session ended: {err:#}");
                    }
                }
                sink.device(None, None);
            }
            Err(err) => {
                if !waiting_reported {
                    waiting_reported = true;
                    let mut fields = BTreeMap::new();
                    fields.insert("error".to_string(), json!(format!("{err:#}")));
                    sink.event("pm5_not_available", "warning", "waiting for PM5", fields)?;
                    eprintln!("waiting for PM5: {err:#}");
                }
            }
        }
        if stop.load(Ordering::Relaxed) {
            break;
        }
        clock.sleep(backoff);
        backoff = (backoff * 2).min(BACKOFF_MAX);
    }
    Ok(counters)
}

/// hidapi-backed opener: first Concept2 HID device (by vendor id), optionally matching a serial.
pub struct HidApiOpener {
    api: Option<hidapi::HidApi>,
}

impl HidApiOpener {
    pub fn new() -> Self {
        Self { api: None }
    }
}

impl Default for HidApiOpener {
    fn default() -> Self {
        Self::new()
    }
}

struct HidDeviceLink(hidapi::HidDevice);

impl HidLink for HidDeviceLink {
    fn write(&mut self, report: &[u8]) -> Result<usize> {
        // hidapi writes to the interrupt endpoint synchronously; the PM5 acknowledges at once.
        // A wedged device surfaces as a read timeout below, which bounds the transaction.
        Ok(self.0.write(report)?)
    }
    fn read_timeout(&mut self, buf: &mut [u8], timeout_ms: i32) -> Result<usize> {
        Ok(self.0.read_timeout(buf, timeout_ms)?)
    }
}

impl HidOpener for HidApiOpener {
    fn open(&mut self, serial: Option<&str>) -> Result<Box<dyn HidLink>> {
        match self.api.as_mut() {
            Some(api) => api.refresh_devices().context("refresh HID devices")?,
            None => self.api = Some(hidapi::HidApi::new().context("initialise hidapi")?),
        }
        let api = self
            .api
            .as_ref()
            .ok_or_else(|| anyhow!("hidapi is not initialised"))?;
        for info in api.device_list() {
            if info.vendor_id() != CONCEPT2_USB_VENDOR_ID {
                continue;
            }
            let matches = match (serial, info.serial_number()) {
                (Some(wanted), Some(got)) => wanted == got,
                (Some(_), None) => false,
                (None, _) => true,
            };
            if matches {
                let device = info.open_device(api).context(
                    "found the PM5 but could not open it; close ErgData or any other app holding it",
                )?;
                return Ok(Box::new(HidDeviceLink(device)));
            }
        }
        Err(anyhow!(
            "no Concept2 USB HID device (vendor 0x17a4); check the USB-B cable and wake the PM5"
        ))
    }
}

/// `training_sensors collect-pm5`.
pub async fn collect(config: Pm5CollectorConfig) -> Result<()> {
    let config_json = serde_json::to_string(&json!({
        "serial_filter": config.serial.is_some(),
        "status_period_ms": config.status_period.as_millis(),
        "min_gap_ms": config.min_gap.as_millis(),
    }))?;
    let mut wal = SourceWal::open(
        &config.data_dir,
        PM5_WAL_SOURCE,
        PM5_WRITER_ID,
        "concept2_pm5_usb",
        &config_json,
    )?;
    println!(
        "collecting Concept2 PM5 over USB into {} (Ctrl-C to stop)",
        wal.source_dir().display()
    );
    let stop = Arc::new(AtomicBool::new(false));
    let worker_stop = stop.clone();
    let clock = RealClock::new(wal.started_at());
    let worker = tokio::task::spawn_blocking(move || {
        let mut opener = HidApiOpener::new();
        let result = supervise(&config, &mut opener, &clock, &mut wal, &worker_stop);
        (wal, result)
    });
    let ctrl_c_stop = stop.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            eprintln!("stopping PM5 collector...");
            ctrl_c_stop.store(true, Ordering::Relaxed);
        }
    });
    let (wal, result) = worker.await.context("join PM5 collector")?;
    let counters = result?;
    wal.close("stopped", "")?;
    println!(
        "PM5 collector stopped: transactions={} strokes={} timeouts={} frame_errors={} sessions={}",
        counters.transactions,
        counters.strokes,
        counters.timeouts,
        counters.frame_errors,
        counters.sessions
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pm5::csafe::test_frames::*;
    use crate::pm5::derive::{Pm5Derived, Pm5Deriver, Pm5TransactionRef};
    use std::cell::Cell;
    use std::collections::VecDeque;
    use std::rc::Rc;

    #[derive(Clone, Default)]
    struct FakeClock(Rc<Cell<u64>>);
    impl FakeClock {
        fn advance_ms(&self, ms: u64) {
            self.0.set(self.0.get() + ms * 1_000_000);
        }
    }
    impl Clock for FakeClock {
        fn monotonic_ns(&self) -> u64 {
            self.0.get()
        }
        fn unix_ns(&self) -> i64 {
            1_800_000_000_000_000_000 + self.0.get() as i64
        }
        fn sleep(&self, duration: Duration) {
            self.0.set(self.0.get() + duration.as_nanos() as u64);
        }
    }

    /// A scripted PM5: answers each command from a queue of force-plot sample sets.
    struct FakePm5 {
        clock: FakeClock,
        force: VecDeque<Vec<u16>>,
        pending: Option<Vec<u8>>,
        stale: usize,
        fail_after_writes: Option<usize>,
        writes: usize,
        stats_count: u16,
        stop: Arc<AtomicBool>,
        stop_when_force_empty: bool,
        timeout_strokestats_once: bool,
    }

    impl FakePm5 {
        fn reply_for(&mut self, request: &[u8]) -> Option<Vec<u8>> {
            let contents = parse_frame(request).unwrap();
            let command = Pm5Command::ALL
                .into_iter()
                .find(|command| command.contents() == contents)
                .unwrap();
            Some(match command {
                Pm5Command::ForcePlot => {
                    let samples = self.force.pop_front().unwrap_or_default();
                    if self.force.is_empty() && self.stop_when_force_empty {
                        self.stop.store(true, Ordering::Relaxed);
                    }
                    forceplot_reply(&samples)
                }
                Pm5Command::StrokeStats => {
                    if std::mem::take(&mut self.timeout_strokestats_once) {
                        return None;
                    }
                    self.stats_count += 1;
                    strokestats_reply(&sample_stats(self.stats_count, 9_000))
                }
                Pm5Command::Serial => reply(command, b"000000001\0"),
                Pm5Command::Version => reply(command, &[22, 2, 5, 1, 0, 168, 0]),
                Pm5Command::Power => reply(command, &[0xC8, 0, 0x58]),
                Pm5Command::Cadence | Pm5Command::WorkTime | Pm5Command::WorkDistance => {
                    reply(command, &[1, 0, 0, 0, 0])
                }
                Pm5Command::Status => reply(command, &[]),
                _ => reply(command, &[3]),
            })
        }
    }

    struct SharedPm5(Rc<std::cell::RefCell<FakePm5>>);
    impl HidLink for SharedPm5 {
        fn write(&mut self, report: &[u8]) -> Result<usize> {
            let mut pm5 = self.0.borrow_mut();
            pm5.writes += 1;
            if pm5
                .fail_after_writes
                .is_some_and(|limit| pm5.writes > limit)
            {
                pm5.fail_after_writes = None;
                return Err(anyhow!("device unplugged"));
            }
            pm5.pending = pm5.reply_for(report);
            Ok(report.len())
        }
        fn read_timeout(&mut self, buf: &mut [u8], timeout_ms: i32) -> Result<usize> {
            let mut pm5 = self.0.borrow_mut();
            if pm5.stale > 0 {
                pm5.stale -= 1;
                buf[..4].copy_from_slice(&[1, 0xF1, 0, 0xF2]);
                return Ok(4);
            }
            match pm5.pending.take() {
                Some(reply) => {
                    pm5.clock.advance_ms(3);
                    buf[..reply.len()].copy_from_slice(&reply);
                    Ok(reply.len())
                }
                None => {
                    pm5.clock.advance_ms(timeout_ms as u64);
                    Ok(0)
                }
            }
        }
    }

    struct FakeOpener {
        pm5: Rc<std::cell::RefCell<FakePm5>>,
        fail_first: usize,
    }
    impl HidOpener for FakeOpener {
        fn open(&mut self, _serial: Option<&str>) -> Result<Box<dyn HidLink>> {
            if self.fail_first > 0 {
                self.fail_first -= 1;
                return Err(anyhow!("not plugged in"));
            }
            Ok(Box::new(SharedPm5(self.pm5.clone())))
        }
    }

    #[derive(Default)]
    struct MemorySink {
        transactions: Vec<(i64, u64, UsbHidTransactionBody)>,
        events: Vec<(String, BTreeMap<String, Value>)>,
        devices: Vec<Option<Uuid>>,
    }
    impl Pm5Sink for MemorySink {
        fn transaction(
            &mut self,
            unix_ns: i64,
            monotonic_ns: u64,
            body: UsbHidTransactionBody,
        ) -> Result<()> {
            self.transactions.push((unix_ns, monotonic_ns, body));
            Ok(())
        }
        fn event(
            &mut self,
            event: &str,
            _severity: &str,
            _detail: &str,
            fields: BTreeMap<String, Value>,
        ) -> Result<()> {
            self.events.push((event.to_string(), fields));
            Ok(())
        }
        fn device(&mut self, _physical_device_id: Option<String>, connection_id: Option<Uuid>) {
            self.devices.push(connection_id);
        }
    }

    fn rowing_script() -> VecDeque<Vec<u16>> {
        let mut force = VecDeque::new();
        for _ in 0..3 {
            force.push_back(vec![]);
        }
        for stroke in 0..2u16 {
            force.push_back(vec![10 + stroke, 50, 90]);
            force.push_back(vec![7; 16]); // full block: drained again immediately
            force.push_back(vec![80, 30]);
            for _ in 0..12 {
                force.push_back(vec![]);
            }
        }
        // Long idle: identical empty replies get de-duplicated.
        for _ in 0..120 {
            force.push_back(vec![]);
        }
        force
    }

    fn fake(stop: &Arc<AtomicBool>, clock: &FakeClock) -> Rc<std::cell::RefCell<FakePm5>> {
        Rc::new(std::cell::RefCell::new(FakePm5 {
            clock: clock.clone(),
            force: rowing_script(),
            pending: None,
            stale: 2,
            fail_after_writes: None,
            writes: 0,
            stats_count: 0,
            stop: stop.clone(),
            stop_when_force_empty: true,
            timeout_strokestats_once: false,
        }))
    }

    fn config() -> Pm5CollectorConfig {
        Pm5CollectorConfig {
            data_dir: PathBuf::from("unused"),
            serial: Some("999".to_string()),
            status_period: Duration::from_secs(1),
            min_gap: Duration::from_millis(25),
        }
    }

    fn derive(sink: &MemorySink) -> Vec<Pm5Derived> {
        let mut deriver = Pm5Deriver::new();
        let mut out = Vec::new();
        for (unix_ns, monotonic_ns, body) in &sink.transactions {
            deriver
                .push(
                    Pm5TransactionRef {
                        collector_unix_ns: *unix_ns,
                        collector_monotonic_ns: *monotonic_ns,
                        body,
                    },
                    &mut out,
                )
                .unwrap();
        }
        deriver.finish(&mut out);
        out
    }

    #[test]
    fn records_every_force_sample_and_strokestats_and_replay_rebuilds_strokes() {
        let stop = Arc::new(AtomicBool::new(false));
        let clock = FakeClock::default();
        let pm5 = fake(&stop, &clock);
        let mut opener = FakeOpener {
            pm5: pm5.clone(),
            fail_first: 0,
        };
        let mut sink = MemorySink::default();
        let counters = supervise(&config(), &mut opener, &clock, &mut sink, &stop).unwrap();

        assert_eq!(counters.strokes, 2);
        assert!(counters.suppressed_idle > 50, "{counters:?}");
        let names: Vec<_> = sink.events.iter().map(|(name, _)| name.as_str()).collect();
        assert!(names.contains(&"pm5_stale_replies_discarded"));
        assert!(names.contains(&"pm5_serial_mismatch"));
        assert_eq!(names.last(), Some(&"pm5_session_stopped"));
        // Requests are paced to the minimum gap.
        let request_times: Vec<_> = sink
            .transactions
            .iter()
            .map(|(_, _, b)| b.request_monotonic_ns)
            .collect();
        assert!(request_times.windows(2).all(|w| w[1] - w[0] >= 25_000_000));
        // Suppressed counts are carried on the next written idle reply.
        let carried: u64 = sink
            .transactions
            .iter()
            .map(|(_, _, b)| b.suppressed_identical_before)
            .sum();
        // Polls suppressed after the last written idle reply are only counted, never carried.
        assert!(carried <= counters.suppressed_idle);
        assert!(
            counters.suppressed_idle - carried < 45,
            "{carried} vs {counters:?}"
        );

        let derived = derive(&sink);
        let strokes: Vec<_> = derived
            .iter()
            .filter_map(|row| match row {
                Pm5Derived::Stroke(row) => Some(row),
                _ => None,
            })
            .collect();
        assert_eq!(strokes.len(), 2);
        assert_eq!(strokes[0].force_curve.len(), 3 + 16 + 2);
        assert_eq!(strokes[0].force_curve[0], 10);
        assert_eq!(strokes[1].force_curve[0], 11);
        assert!(
            strokes
                .iter()
                .all(|stroke| stroke.stats.is_some() && stroke.complete)
        );
        assert_eq!(strokes[1].stats.unwrap().stroke_count, 2);
        assert!(
            derived
                .iter()
                .any(|row| matches!(row, Pm5Derived::Status(_)))
        );
    }

    #[test]
    fn reconnects_after_open_failure_and_disconnect() {
        let stop = Arc::new(AtomicBool::new(false));
        let clock = FakeClock::default();
        let pm5 = fake(&stop, &clock);
        {
            let mut pm5 = pm5.borrow_mut();
            pm5.fail_after_writes = Some(10);
            pm5.timeout_strokestats_once = true;
        }
        let mut opener = FakeOpener {
            pm5: pm5.clone(),
            fail_first: 2,
        };
        let mut sink = MemorySink::default();
        let counters = supervise(&config(), &mut opener, &clock, &mut sink, &stop).unwrap();
        assert_eq!(counters.sessions, 2);
        assert!(counters.timeouts >= 1);
        let names: Vec<_> = sink.events.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(
            names
                .iter()
                .filter(|name| **name == "pm5_not_available")
                .count(),
            1
        );
        assert_eq!(
            names
                .iter()
                .filter(|name| **name == "pm5_disconnected")
                .count(),
            1
        );
        assert_eq!(
            names
                .iter()
                .filter(|name| **name == "pm5_connected")
                .count(),
            2
        );
        let disconnect = sink
            .events
            .iter()
            .find(|(name, _)| name == "pm5_disconnected")
            .unwrap();
        assert!(
            disconnect.1["error"]
                .as_str()
                .unwrap()
                .contains("unplugged")
        );
        assert_eq!(
            sink.devices
                .iter()
                .filter(|device| device.is_some())
                .count(),
            2
        );
    }

    #[test]
    fn stop_before_open_does_nothing() {
        let stop = Arc::new(AtomicBool::new(true));
        let clock = FakeClock::default();
        let pm5 = fake(&stop, &clock);
        let mut opener = FakeOpener { pm5, fail_first: 0 };
        let mut sink = MemorySink::default();
        let counters = supervise(&config(), &mut opener, &clock, &mut sink, &stop).unwrap();
        assert_eq!(counters, Pm5Counters::default());
        assert!(sink.transactions.is_empty());
    }

    #[test]
    fn real_clock_advances() {
        let clock = RealClock::new(Instant::now());
        let before = clock.monotonic_ns();
        clock.sleep(Duration::from_millis(1));
        assert!(clock.monotonic_ns() > before);
        assert!(clock.unix_ns() > 0);
        let _ = HidApiOpener::default();
    }
}
