//! `training_sensors bp5s`: one on-demand BLE session with an iHealth BP5S cuff.
//!
//! Connect, identify, set the cuff clock, then either read battery and stored readings (`info`)
//! or take an online measurement (`measure`, which INFLATES THE CUFF), and disconnect; the cuff
//! drops the link after each operation anyway. Every write and notification is logged raw to
//! `source=arm_bp5s`. Every BLE await has a timeout. If a measurement is abandoned for any reason
//! (Ctrl-C, timeout, link error) the host sends STOP so the cuff deflates.

use crate::ble::default_adapter;
use crate::bp5s::protocol::{
    BATTERY, BP5S_PRODUCT_KEY, Bp5sLink, Bp5sMessage, BpResult, CMD_BATTERY, CMD_ERROR,
    CMD_FUNCTION_INFO, CMD_IDENTIFY_CHALLENGE, CMD_IDENTIFY_FAILED, CMD_IDENTIFY_OK,
    CMD_INTERRUPTED, CMD_OFFLINE_COUNT, CMD_OFFLINE_DATA, CMD_RESULT, CMD_ZERO_DONE, Inbound,
    LOCAL_NAME_PREFIX, NOTIFY_UUID, OFFLINE_COUNT, OFFLINE_DATA, SERVICE_UUID, START_MEASURE,
    STOP_MEASURE, StoredReading, WRITE_UUID, answer_identify, challenge_from_random, echo,
    error_name, function_info_request, identify_request,
};
use crate::source_wal::{SourceWal, unix_ns_now};
use crate::util::ble_timeout;
use crate::wal::{
    ConnectAttemptBody, ConnectErrorBody, ConnectResultBody, DisconnectAttemptBody,
    DisconnectErrorBody, DisconnectResultBody, GattNotificationBody, GattWriteErrorBody,
    GattWriteRequestBody, GattWriteResultBody, ScanAttemptBody, ScanResultBody,
    SubscriptionAttemptBody, SubscriptionErrorBody, SubscriptionResultBody, WalBody,
};
use anyhow::{Context, Result, anyhow, bail};
use btleplug::api::{
    Central, Characteristic, Peripheral as _, ScanFilter, ValueNotification, WriteType,
};
use btleplug::platform::Peripheral;
use chrono::{Datelike, Local, TimeZone};
use futures::FutureExt;
use futures::future::BoxFuture;
use futures::stream::{BoxStream, StreamExt};
use serde_json::json;
use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::time::Instant;
use uuid::Uuid;

pub const BP5S_WAL_SOURCE: &str = "arm_bp5s";
const BP5S_WRITER_ID: &str = "training_sensors bp5s";
const SCAN_TIMEOUT: Duration = Duration::from_secs(20);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);
const GATT_TIMEOUT: Duration = Duration::from_secs(10);
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const REPLY_TIMEOUT: Duration = Duration::from_secs(8);
const MEASURE_INACTIVITY: Duration = Duration::from_secs(15);
/// Longest a measurement may run from the start command; past it STOP is sent and the cuff deflates
/// (owner decision: a cuff inflated for more than 60 s is cut loose).
const MEASURE_LIMIT: Duration = Duration::from_secs(60);
/// Battery is read after a measurement; the reply normally takes well under 0.3 s.
const POST_MEASURE_BATTERY_TIMEOUT: Duration = Duration::from_millis(1500);
const FRAME_GAP: Duration = Duration::from_millis(20);
/// Upper bound on one wait for a notification, so stop requests are noticed promptly.
const PUMP_SLICE: Duration = Duration::from_millis(500);

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum Bp5sAction {
    /// Battery, set the cuff clock and read stored readings.
    Info,
    /// Take one online measurement (inflates the cuff).
    Measure,
}

#[derive(Clone, Debug)]
pub struct Bp5sConfig {
    pub data_dir: PathBuf,
    pub action: Bp5sAction,
    /// Peripheral id or local-name fragment; default: any cuff advertising as `BP5S...`.
    pub target: Option<String>,
    /// Seconds to wait before inflating, so the wearer can settle.
    pub delay: Duration,
}

/// The GATT link to the cuff, so sessions can be tested without hardware.
pub trait Bp5sTransport: Send {
    fn write(&mut self, frame: &[u8]) -> BoxFuture<'_, Result<()>>;
    /// Next notification on the BP5S notify characteristic, or `None` after `wait`.
    fn next_notification(&mut self, wait: Duration) -> BoxFuture<'_, Result<Option<Vec<u8>>>>;
}

pub struct Bp5sSession<'a, T: Bp5sTransport> {
    transport: &'a mut T,
    wal: &'a mut SourceWal,
    link: Bp5sLink,
    inbox: VecDeque<(u8, Vec<u8>)>,
    stop: Arc<AtomicBool>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MeasureOutcome {
    Result(BpResult),
    DeviceError(u8),
    Interrupted,
}

impl<'a, T: Bp5sTransport> Bp5sSession<'a, T> {
    pub fn new(transport: &'a mut T, wal: &'a mut SourceWal, stop: Arc<AtomicBool>) -> Self {
        Self {
            transport,
            wal,
            link: Bp5sLink::new(),
            inbox: VecDeque::new(),
            stop,
        }
    }

    async fn write_frame(&mut self, frame: &[u8], reason: &str) -> Result<()> {
        let operation_id = Uuid::new_v4();
        self.wal.append_now(WalBody::GattWriteRequest(
            GattWriteRequestBody::from_payload(
                operation_id,
                WRITE_UUID,
                "with_response",
                reason,
                frame,
            )?,
        ))?;
        let started = Instant::now();
        let result = tokio::time::timeout(WRITE_TIMEOUT, self.transport.write(frame))
            .await
            .map_err(|_| {
                anyhow!(
                    "BP5S write timed out after {} ms",
                    WRITE_TIMEOUT.as_millis()
                )
            })
            .and_then(|inner| inner);
        let elapsed_ms = started.elapsed().as_millis() as u64;
        match result {
            Ok(()) => {
                self.wal
                    .append_now(WalBody::GattWriteResult(GattWriteResultBody {
                        operation_id,
                        characteristic_uuid: WRITE_UUID.to_string(),
                        elapsed_ms,
                    }))?;
                Ok(())
            }
            Err(err) => {
                self.wal
                    .append_now(WalBody::GattWriteError(GattWriteErrorBody {
                        operation_id,
                        characteristic_uuid: WRITE_UUID.to_string(),
                        error: format!("{err:#}"),
                        elapsed_ms,
                    }))?;
                Err(err)
            }
        }
    }

    pub async fn send(&mut self, ins: &[u8], reason: &str) -> Result<()> {
        let frames = self.link.frames(ins)?;
        for (index, frame) in frames.iter().enumerate() {
            if index > 0 {
                tokio::time::sleep(FRAME_GAP).await;
            }
            self.write_frame(frame, reason).await?;
        }
        Ok(())
    }

    /// Wait up to `wait` for one notification; log it, acknowledge it, queue its messages.
    async fn pump(&mut self, wait: Duration) -> Result<bool> {
        let notification = tokio::time::timeout(
            wait + Duration::from_secs(1),
            self.transport.next_notification(wait),
        )
        .await
        .map_err(|_| anyhow!("BP5S notification wait overran its watchdog"))??;
        let Some(data) = notification else {
            return Ok(false);
        };
        self.wal.append_now(WalBody::GattNotification(
            GattNotificationBody::from_payload(NOTIFY_UUID, "bp5s", &data)?,
        ))?;
        for inbound in self.link.receive(&data) {
            match inbound {
                Inbound::Ack(ack) => {
                    // The cuff often drops the link right after its last frame; a failed ACK is
                    // recorded (write error) but not fatal.
                    if let Err(err) = self.write_frame(&ack, "ack").await {
                        eprintln!("BP5S ack failed: {err:#}");
                    }
                }
                Inbound::Message { cmd, payload } => self.inbox.push_back((cmd, payload)),
                Inbound::BadChecksum => {
                    self.wal
                        .event("bp5s_bad_checksum", "warning", "", BTreeMap::new())?
                }
                Inbound::UnknownState(state) => {
                    let mut fields = BTreeMap::new();
                    fields.insert("state".to_string(), json!(state));
                    self.wal
                        .event("bp5s_unknown_frame_state", "warning", "", fields)?;
                }
                Inbound::DeviceAck | Inbound::Duplicate => {}
            }
        }
        Ok(true)
    }

    /// Next queued message, waiting up to `wait` in total.
    async fn next_message(&mut self, wait: Duration) -> Result<Option<(u8, Vec<u8>)>> {
        let deadline = Instant::now() + wait;
        loop {
            if let Some(message) = self.inbox.pop_front() {
                return Ok(Some(message));
            }
            if self.stop.load(Ordering::Relaxed) {
                bail!("stop requested");
            }
            let now = Instant::now();
            if now >= deadline {
                return Ok(None);
            }
            self.pump((deadline - now).min(PUMP_SLICE)).await?;
        }
    }

    /// Wait for one of `cmds`, discarding other messages.
    async fn wait_for(&mut self, cmds: &[u8], wait: Duration) -> Result<(u8, Vec<u8>)> {
        let deadline = Instant::now() + wait;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match self.next_message(remaining).await? {
                Some((cmd, payload)) if cmds.contains(&cmd) => return Ok((cmd, payload)),
                Some(_) => continue,
                None => bail!(
                    "timed out after {} ms waiting for BP5S {}",
                    wait.as_millis(),
                    cmds.iter()
                        .map(|c| format!("0x{c:02x}"))
                        .collect::<Vec<_>>()
                        .join("/")
                ),
            }
        }
    }

    pub async fn identify(&mut self) -> Result<String> {
        let r1 = challenge_from_random(rand::random());
        self.send(&identify_request(&r1), "identify").await?;
        let (cmd, challenge) = self
            .wait_for(
                &[CMD_IDENTIFY_CHALLENGE, CMD_IDENTIFY_FAILED],
                REPLY_TIMEOUT,
            )
            .await?;
        if cmd != CMD_IDENTIFY_CHALLENGE {
            bail!("BP5S rejected identify");
        }
        let outcome = answer_identify(&r1, &challenge, &BP5S_PRODUCT_KEY)?;
        let device_id = String::from_utf8_lossy(&outcome.device_id)
            .trim()
            .to_string();
        self.wal
            .set_physical_device_id(Some(format!("bp5s_{device_id}")));
        let mut fields = BTreeMap::new();
        fields.insert(
            "device_verified".to_string(),
            json!(outcome.device_verified),
        );
        self.wal
            .event("bp5s_identify_challenge", "info", "", fields)?;
        if !outcome.device_verified {
            bail!("BP5S did not prove knowledge of the product key; refusing to continue");
        }
        self.send(&outcome.reply, "identify_reply").await?;
        let (cmd, _) = self
            .wait_for(&[CMD_IDENTIFY_OK, CMD_IDENTIFY_FAILED], REPLY_TIMEOUT)
            .await?;
        if cmd != CMD_IDENTIFY_OK {
            bail!("BP5S identify failed");
        }
        self.wal
            .event("bp5s_identified", "info", "", BTreeMap::new())?;
        Ok(device_id)
    }

    /// Record a warning event; a WAL failure here is reported on stderr, not raised.
    pub fn event_best_effort(&mut self, event: &str, detail: &str) {
        if let Err(err) =
            self.wal
                .event(event, "warning", detail, std::collections::BTreeMap::new())
        {
            eprintln!("could not record {event}: {err:#}");
        }
    }

    pub async fn battery(&mut self) -> Result<u8> {
        self.send(&BATTERY, "battery").await?;
        let (_, payload) = self.wait_for(&[CMD_BATTERY], REPLY_TIMEOUT).await?;
        payload
            .first()
            .copied()
            .ok_or_else(|| anyhow!("empty BP5S battery reply"))
    }

    /// Function info; also sets the cuff clock to host time.
    pub async fn set_clock(&mut self, unix_s: u32, standard_offset_minutes: i16) -> Result<()> {
        self.send(
            &function_info_request(unix_s, standard_offset_minutes),
            "function_info_and_time",
        )
        .await?;
        self.wait_for(&[CMD_FUNCTION_INFO], REPLY_TIMEOUT).await?;
        let mut fields = BTreeMap::new();
        fields.insert("host_unix_s".to_string(), json!(unix_s));
        fields.insert(
            "standard_offset_minutes".to_string(),
            json!(standard_offset_minutes),
        );
        self.wal.event("bp5s_clock_set", "info", "", fields)
    }

    /// Read stored readings without deleting them (`0x43`/`0x47` are never sent).
    pub async fn stored_readings(&mut self) -> Result<Vec<StoredReading>> {
        self.send(&OFFLINE_COUNT, "offline_count").await?;
        let (_, payload) = self.wait_for(&[CMD_OFFLINE_COUNT], REPLY_TIMEOUT).await?;
        let Bp5sMessage::OfflineCount(count) = Bp5sMessage::parse(CMD_OFFLINE_COUNT, &payload)
        else {
            bail!("malformed BP5S offline count");
        };
        let mut readings = Vec::new();
        if count == 0 {
            return Ok(readings);
        }
        for _ in 0..=count {
            self.send(&OFFLINE_DATA, "offline_data").await?;
            let (_, payload) = self.wait_for(&[CMD_OFFLINE_DATA], REPLY_TIMEOUT).await?;
            let Bp5sMessage::OfflineData {
                more,
                readings: page,
            } = Bp5sMessage::parse(CMD_OFFLINE_DATA, &payload)
            else {
                bail!("malformed BP5S offline data");
            };
            readings.extend(page);
            if !more {
                break;
            }
        }
        Ok(readings)
    }

    /// Take one measurement. Any failure after inflation starts sends STOP before returning.
    pub async fn measure(&mut self) -> Result<MeasureOutcome> {
        self.send(&START_MEASURE, "start_measure").await?;
        self.wal
            .event("bp5s_inflating", "info", "", BTreeMap::new())?;
        let outcome = self.measure_loop().await;
        if outcome.is_err() {
            let stopped = self.send(&STOP_MEASURE, "interrupt_measure").await;
            let mut fields = BTreeMap::new();
            fields.insert("stop_sent".to_string(), json!(stopped.is_ok()));
            if let Err(err) = &outcome {
                fields.insert("error".to_string(), json!(format!("{err:#}")));
            }
            self.wal
                .event("bp5s_measurement_abandoned", "error", "", fields)?;
        }
        outcome
    }

    async fn measure_loop(&mut self) -> Result<MeasureOutcome> {
        let started = Instant::now();
        while started.elapsed() < MEASURE_LIMIT {
            // Never wait past the limit, so a long measurement is cut at 60 s, not up to 15 s later.
            let wait = MEASURE_INACTIVITY.min(MEASURE_LIMIT.saturating_sub(started.elapsed()));
            let Some((cmd, payload)) = self.next_message(wait).await? else {
                if started.elapsed() >= MEASURE_LIMIT {
                    break;
                }
                bail!(
                    "BP5S went silent for {} s during a measurement",
                    MEASURE_INACTIVITY.as_secs()
                );
            };
            match Bp5sMessage::parse(cmd, &payload) {
                Bp5sMessage::ZeroDone => self.send(&echo(CMD_ZERO_DONE), "ack_zero_over").await?,
                Bp5sMessage::Result(result) => {
                    self.send(&echo(CMD_RESULT), "ack_result").await?;
                    let mut fields = BTreeMap::new();
                    fields.insert("systolic_mmhg".to_string(), json!(result.systolic_mmhg));
                    fields.insert("diastolic_mmhg".to_string(), json!(result.diastolic_mmhg));
                    fields.insert("pulse_bpm".to_string(), json!(result.pulse_bpm));
                    fields.insert(
                        "irregular_heartbeat".to_string(),
                        json!(result.irregular_heartbeat),
                    );
                    self.wal.event("bp5s_result", "info", "", fields)?;
                    return Ok(MeasureOutcome::Result(result));
                }
                Bp5sMessage::Error { code } => {
                    self.send(&echo(CMD_ERROR), "ack_error").await?;
                    let mut fields = BTreeMap::new();
                    fields.insert("code".to_string(), json!(code));
                    self.wal
                        .event("bp5s_device_error", "error", error_name(code), fields)?;
                    return Ok(MeasureOutcome::DeviceError(code));
                }
                Bp5sMessage::Interrupted => {
                    self.send(&echo(CMD_INTERRUPTED), "ack_interrupt").await?;
                    return Ok(MeasureOutcome::Interrupted);
                }
                Bp5sMessage::Stopped => return Ok(MeasureOutcome::Interrupted),
                _ => {}
            }
        }
        bail!(
            "BP5S measurement exceeded {} s; stopping it (the cuff deflates)",
            MEASURE_LIMIT.as_secs()
        )
    }
}

/// Offset from UTC in minutes for standard (non-daylight-saving) local time, as the SDK sends.
pub fn standard_offset_minutes() -> i16 {
    let year = Local::now().year();
    let offset = |month| {
        Local
            .with_ymd_and_hms(year, month, 1, 12, 0, 0)
            .single()
            .map(|t| t.offset().local_minus_utc() / 60)
            .unwrap_or(0)
    };
    // Daylight saving adds time, so the smaller of the January and July offsets is standard time.
    offset(1).min(offset(7)) as i16
}

// ----------------------------------------------------------------------------- real hardware

struct BtleTransport {
    peripheral: Peripheral,
    write_char: Characteristic,
    notifications: BoxStream<'static, ValueNotification>,
    notify_uuid: Uuid,
}

impl Bp5sTransport for BtleTransport {
    fn write(&mut self, frame: &[u8]) -> BoxFuture<'_, Result<()>> {
        let frame = frame.to_vec();
        async move {
            ble_timeout(
                "BP5S write",
                WRITE_TIMEOUT,
                self.peripheral
                    .write(&self.write_char, &frame, WriteType::WithResponse),
            )
            .await
        }
        .boxed()
    }

    fn next_notification(&mut self, wait: Duration) -> BoxFuture<'_, Result<Option<Vec<u8>>>> {
        async move {
            let deadline = Instant::now() + wait;
            loop {
                let remaining = deadline.saturating_duration_since(Instant::now());
                match tokio::time::timeout(remaining, self.notifications.next()).await {
                    Err(_) => return Ok(None),
                    Ok(None) => bail!("BP5S notification stream ended (link dropped)"),
                    Ok(Some(n)) if n.uuid == self.notify_uuid => return Ok(Some(n.value)),
                    Ok(Some(_)) => continue,
                }
            }
        }
        .boxed()
    }
}

fn matches_target(target: Option<&str>, id: &str, name: Option<&str>, services: &[Uuid]) -> bool {
    match target {
        Some(target) => {
            let target = target.to_ascii_lowercase();
            id.to_ascii_lowercase().contains(&target)
                || name.is_some_and(|name| name.to_ascii_lowercase().contains(&target))
        }
        None => {
            name.is_some_and(|name| name.starts_with(LOCAL_NAME_PREFIX))
                || services.iter().any(|uuid| uuid.to_string() == SERVICE_UUID)
        }
    }
}

async fn find_cuff(
    wal: &mut SourceWal,
    target: Option<&str>,
) -> Result<(Peripheral, Option<String>, Option<i16>)> {
    let adapter = default_adapter().await?;
    let attempt_id = Uuid::new_v4();
    wal.append_now(WalBody::ScanAttempt(ScanAttemptBody {
        attempt_id,
        target: target.unwrap_or(LOCAL_NAME_PREFIX).to_string(),
        scan_timeout_ms: SCAN_TIMEOUT.as_millis() as u64,
        service_uuids: vec![SERVICE_UUID.to_string()],
    }))?;
    ble_timeout(
        "start BLE scan",
        GATT_TIMEOUT,
        adapter.start_scan(ScanFilter::default()),
    )
    .await?;
    let deadline = Instant::now() + SCAN_TIMEOUT;
    let found = loop {
        if Instant::now() >= deadline {
            break None;
        }
        let peripherals =
            ble_timeout("list peripherals", GATT_TIMEOUT, adapter.peripherals()).await?;
        let mut hit = None;
        for peripheral in peripherals {
            let Ok(Some(props)) = ble_timeout(
                "read peripheral properties",
                GATT_TIMEOUT,
                peripheral.properties(),
            )
            .await
            else {
                continue;
            };
            let id = peripheral.id().to_string();
            if matches_target(target, &id, props.local_name.as_deref(), &props.services) {
                wal.append_now(WalBody::ScanResult(ScanResultBody {
                    attempt_id,
                    peripheral_id: id,
                    local_name: props.local_name.clone(),
                    rssi_dbm: props.rssi,
                    manufacturer_data_b64: None,
                    service_uuids: props.services.iter().map(Uuid::to_string).collect(),
                    matched: true,
                }))?;
                hit = Some((peripheral, props.local_name, props.rssi));
                break;
            }
        }
        if hit.is_some() {
            break hit;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    let _ = tokio::time::timeout(GATT_TIMEOUT, adapter.stop_scan()).await;
    found.ok_or_else(|| {
        anyhow!(
            "no BP5S advertising within {} s; press the cuff button to wake it",
            SCAN_TIMEOUT.as_secs()
        )
    })
}

async fn connect(wal: &mut SourceWal, target: Option<&str>) -> Result<(Peripheral, BtleTransport)> {
    let (peripheral, local_name, rssi) = find_cuff(wal, target).await?;
    let attempt_id = Uuid::new_v4();
    let peripheral_id = peripheral.id().to_string();
    wal.set_ble_peripheral_id(Some(peripheral_id.clone()));
    wal.set_connection_id(Some(Uuid::new_v4()));
    wal.append_now(WalBody::ConnectAttempt(ConnectAttemptBody {
        attempt_id,
        peripheral_id,
        local_name,
        rssi_dbm: rssi,
    }))?;
    let started = Instant::now();
    let connected = async {
        ble_timeout("connect BP5S", CONNECT_TIMEOUT, peripheral.connect()).await?;
        ble_timeout(
            "discover BP5S services",
            GATT_TIMEOUT,
            peripheral.discover_services(),
        )
        .await?;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let elapsed_ms = started.elapsed().as_millis() as u64;
    if let Err(err) = connected {
        wal.append_now(WalBody::ConnectError(ConnectErrorBody {
            attempt_id,
            stage: "connect".to_string(),
            error: format!("{err:#}"),
            elapsed_ms,
        }))?;
        return Err(err);
    }
    wal.append_now(WalBody::ConnectResult(ConnectResultBody {
        attempt_id,
        connected: true,
        elapsed_ms,
    }))?;
    let characteristics = peripheral.characteristics();
    let find = |uuid: &str| {
        characteristics
            .iter()
            .find(|c| c.uuid.to_string() == uuid)
            .cloned()
            .ok_or_else(|| anyhow!("BP5S characteristic {uuid} not found"))
    };
    let notify_char = find(NOTIFY_UUID)?;
    let write_char = find(WRITE_UUID)?;
    let operation_id = Uuid::new_v4();
    wal.append_now(WalBody::SubscriptionAttempt(SubscriptionAttemptBody {
        operation_id,
        characteristic_uuid: NOTIFY_UUID.to_string(),
        notify_kind: "notify".to_string(),
        reason: "bp5s".to_string(),
    }))?;
    let started = Instant::now();
    let subscribed = async {
        // Take the stream before subscribing so no early frame is lost.
        let stream = ble_timeout(
            "open BP5S notification stream",
            GATT_TIMEOUT,
            peripheral.notifications(),
        )
        .await?;
        ble_timeout(
            "subscribe BP5S notify",
            GATT_TIMEOUT,
            peripheral.subscribe(&notify_char),
        )
        .await?;
        Ok::<_, anyhow::Error>(stream)
    }
    .await;
    let elapsed_ms = started.elapsed().as_millis() as u64;
    let stream = match subscribed {
        Ok(stream) => {
            wal.append_now(WalBody::SubscriptionResult(SubscriptionResultBody {
                operation_id,
                characteristic_uuid: NOTIFY_UUID.to_string(),
                elapsed_ms,
            }))?;
            stream
        }
        Err(err) => {
            wal.append_now(WalBody::SubscriptionError(SubscriptionErrorBody {
                operation_id,
                characteristic_uuid: NOTIFY_UUID.to_string(),
                error: format!("{err:#}"),
                elapsed_ms,
            }))?;
            return Err(err);
        }
    };
    let transport = BtleTransport {
        peripheral: peripheral.clone(),
        write_char,
        notifications: stream,
        notify_uuid: notify_char.uuid,
    };
    // Let the cuff settle after the CCCD write, as the SDK does.
    tokio::time::sleep(Duration::from_millis(300)).await;
    Ok((peripheral, transport))
}

async fn disconnect(wal: &mut SourceWal, peripheral: &Peripheral) -> Result<()> {
    wal.append_now(WalBody::DisconnectAttempt(DisconnectAttemptBody {
        reason: "session_done".to_string(),
        peripheral_id: peripheral.id().to_string(),
    }))?;
    let started = Instant::now();
    let result = ble_timeout("disconnect BP5S", GATT_TIMEOUT, peripheral.disconnect()).await;
    let elapsed_ms = started.elapsed().as_millis() as u64;
    match result {
        Ok(()) => wal.append_now(WalBody::DisconnectResult(DisconnectResultBody {
            reason: "session_done".to_string(),
            elapsed_ms,
        })),
        // The cuff usually drops the link itself after its last frame.
        Err(err) => wal.append_now(WalBody::DisconnectError(DisconnectErrorBody {
            reason: "session_done".to_string(),
            elapsed_ms,
            error: format!("{err:#}"),
        })),
    }
}

/// Run the requested action against `transport` (shared by hardware and tests).
pub async fn run_action<T: Bp5sTransport>(
    transport: &mut T,
    wal: &mut SourceWal,
    config: &Bp5sConfig,
    stop: Arc<AtomicBool>,
) -> Result<()> {
    let mut session = Bp5sSession::new(transport, wal, stop.clone());
    session.identify().await?;
    println!("BP5S identified");
    let now =
        u32::try_from(unix_ns_now() / 1_000_000_000).context("host clock out of u32 range")?;
    session.set_clock(now, standard_offset_minutes()).await?;
    match config.action {
        Bp5sAction::Info => {
            println!("battery: {}%", session.battery().await?);
            let readings = session.stored_readings().await?;
            println!("stored readings: {}", readings.len());
            for reading in readings {
                let when = chrono::DateTime::from_timestamp(i64::from(reading.device_unix_s), 0)
                    .map(|t| t.with_timezone(&Local).format("%Y-%m-%d %H:%M").to_string())
                    .unwrap_or_default();
                println!(
                    "  #{:<3} {when}  {}/{} mmHg  pulse {}{}",
                    reading.index,
                    reading.systolic_mmhg,
                    reading.diastolic_mmhg,
                    reading.pulse_bpm,
                    if reading.irregular_heartbeat {
                        "  irregular heartbeat"
                    } else {
                        ""
                    }
                );
            }
        }
        Bp5sAction::Measure => {
            if !config.delay.is_zero() {
                println!(
                    "cuff inflates in {} s: sit still, arm relaxed and supported at heart level",
                    config.delay.as_secs()
                );
                let deadline = Instant::now() + config.delay;
                while Instant::now() < deadline {
                    if stop.load(Ordering::Relaxed) {
                        bail!("stop requested before inflating");
                    }
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }
            println!("measuring (Ctrl-C deflates the cuff)...");
            match session.measure().await? {
                MeasureOutcome::Result(result) => println!(
                    "{}/{} mmHg, pulse {} bpm{}",
                    result.systolic_mmhg,
                    result.diastolic_mmhg,
                    result.pulse_bpm,
                    if result.irregular_heartbeat {
                        ", irregular heartbeat flagged"
                    } else {
                        ""
                    }
                ),
                MeasureOutcome::DeviceError(code) => {
                    println!("cuff error {code}: {}", error_name(code))
                }
                MeasureOutcome::Interrupted => println!("measurement interrupted by the cuff"),
            }
            // Battery after the result, so it adds nothing before inflation. Bounded: a cuff that
            // has already dropped the link must not hold up the next measurement.
            match tokio::time::timeout(POST_MEASURE_BATTERY_TIMEOUT, session.battery()).await {
                Ok(Ok(percent)) => println!("battery: {percent}%"),
                Ok(Err(err)) => {
                    eprintln!("battery read after the measurement failed: {err:#}");
                    session.event_best_effort("bp5s_battery_read_failed", &format!("{err:#}"));
                }
                Err(_) => {
                    eprintln!("battery read after the measurement timed out");
                    session.event_best_effort("bp5s_battery_read_failed", "timeout");
                }
            }
        }
    }
    Ok(())
}

/// `training_sensors bp5s <info|measure>`.
pub async fn run(config: Bp5sConfig) -> Result<()> {
    let config_json = serde_json::to_string(&json!({
        "action": format!("{:?}", config.action).to_ascii_lowercase(),
        "target_filter": config.target.is_some(),
        "delay_s": config.delay.as_secs(),
    }))?;
    let mut wal = SourceWal::open(
        &config.data_dir,
        BP5S_WAL_SOURCE,
        BP5S_WRITER_ID,
        "ihealth_bp5s",
        &config_json,
    )?;
    let stop = Arc::new(AtomicBool::new(false));
    let ctrl_c_stop = stop.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            eprintln!("stopping BP5S session...");
            ctrl_c_stop.store(true, Ordering::Relaxed);
        }
    });
    let result = async {
        let (peripheral, mut transport) = connect(&mut wal, config.target.as_deref()).await?;
        let outcome = run_action(&mut transport, &mut wal, &config, stop).await;
        disconnect(&mut wal, &peripheral).await?;
        outcome
    }
    .await;
    match &result {
        Ok(()) => wal.close("session_done", "")?,
        Err(err) => {
            let mut fields = BTreeMap::new();
            fields.insert("error".to_string(), json!(format!("{err:#}")));
            wal.event("bp5s_session_failed", "error", "", fields)?;
            wal.close("error", &format!("{err:#}"))?;
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bp5s::derive::{Bp5sDerived, Bp5sDeriver};
    use crate::bp5s::protocol::test_support::{
        SYNTHETIC_DEVICE_ID, device_challenge, device_frames,
    };
    use crate::bp5s::protocol::*;
    use crate::wal::{WalReadMode, read_wal_records};
    use base64::Engine;

    /// A scripted cuff: answers host instructions the way the BP5S does.
    struct FakeCuff {
        outbox: VecDeque<Vec<u8>>,
        written: Vec<Vec<u8>>,
        seq: u8,
        pending_long: Vec<u8>,
        measurement: Vec<(u8, Vec<u8>)>,
        fail_identify: bool,
        go_silent_after_start: bool,
        fail_writes_after: Option<usize>,
        stored: Vec<[u8; 10]>,
    }

    impl FakeCuff {
        fn new() -> Self {
            Self {
                outbox: VecDeque::new(),
                written: Vec::new(),
                seq: 0x10,
                pending_long: Vec::new(),
                measurement: vec![
                    (CMD_START_MEASURE, vec![]),
                    (CMD_ZEROING, vec![]),
                    (CMD_ZERO_DONE, vec![]),
                    (CMD_FILL_PRESSURE, vec![0x01, 0x00]),
                    (CMD_PULSE, vec![0, 0x08, 0x01, 1, 2, 3, 4, 0, 0, 0, 0]),
                    (CMD_PULSE_BEAT, vec![1, 0x08, 0x01, 5, 6, 7, 8, 1, 2, 3, 4]),
                    (CMD_RESULT, vec![43, 82, 72, 0, 0]),
                ],
                fail_identify: false,
                go_silent_after_start: false,
                fail_writes_after: None,
                stored: vec![[0, 1, 0x6A, 0, 0, 0, 51, 82, 70, 0x00]],
            }
        }

        fn reply(&mut self, cmd: u8, payload: &[u8]) {
            for frame in device_frames(self.seq, cmd, payload) {
                self.outbox.push_back(frame);
            }
            self.seq = self.seq.wrapping_add(8);
        }

        fn handle(&mut self, ins: &[u8]) {
            match ins.get(1).copied() {
                Some(CMD_IDENTIFY) => {
                    if self.fail_identify {
                        self.reply(CMD_IDENTIFY_FAILED, &[]);
                        return;
                    }
                    let mut r1 = [0u8; 16];
                    r1.copy_from_slice(&word_reverse(&ins[2..18].try_into().unwrap()));
                    let challenge =
                        device_challenge(&SYNTHETIC_DEVICE_ID, &r1, b"synthetic nonce!");
                    self.reply(CMD_IDENTIFY_CHALLENGE, &challenge);
                }
                Some(CMD_IDENTIFY_REPLY) => self.reply(CMD_IDENTIFY_OK, &[]),
                Some(CMD_FUNCTION_INFO) => self.reply(CMD_FUNCTION_INFO, &[0x01, 0x02]),
                Some(CMD_BATTERY) => self.reply(CMD_BATTERY, &[87, 0]),
                Some(CMD_OFFLINE_COUNT) => {
                    let count = self.stored.len() as u16;
                    self.reply(CMD_OFFLINE_COUNT, &[0, (count >> 8) as u8, count as u8]);
                }
                Some(CMD_OFFLINE_DATA) => {
                    let mut payload = vec![0, 0];
                    for record in &self.stored {
                        payload.extend_from_slice(record);
                    }
                    self.reply(CMD_OFFLINE_DATA, &payload);
                }
                Some(CMD_START_MEASURE) => {
                    if self.go_silent_after_start {
                        self.reply(CMD_START_MEASURE, &[]);
                        return;
                    }
                    for (cmd, payload) in std::mem::take(&mut self.measurement) {
                        self.reply(cmd, &payload);
                    }
                }
                _ => {}
            }
        }
    }

    impl Bp5sTransport for FakeCuff {
        fn write(&mut self, frame: &[u8]) -> BoxFuture<'_, Result<()>> {
            let frame = frame.to_vec();
            async move {
                if self
                    .fail_writes_after
                    .is_some_and(|limit| self.written.len() >= limit)
                {
                    bail!("link dropped");
                }
                self.written.push(frame.clone());
                // Host ACKs are `B0 03 ...`; instructions are reassembled from their chunks.
                if frame[1] == 0x03 {
                    return Ok(());
                }
                let state = frame[2];
                if state == 0x00 {
                    self.handle(&frame[4..frame.len() - 1]);
                } else {
                    if state & 0x0F == state >> 4 {
                        self.pending_long = vec![frame[4]];
                    }
                    self.pending_long
                        .extend_from_slice(&frame[5..frame.len() - 1]);
                    if state & 0x0F == 0 {
                        let ins = std::mem::take(&mut self.pending_long);
                        self.handle(&ins);
                    }
                }
                Ok(())
            }
            .boxed()
        }

        fn next_notification(&mut self, wait: Duration) -> BoxFuture<'_, Result<Option<Vec<u8>>>> {
            async move {
                match self.outbox.pop_front() {
                    Some(frame) => Ok(Some(frame)),
                    None => {
                        tokio::time::sleep(wait).await;
                        Ok(None)
                    }
                }
            }
            .boxed()
        }
    }

    fn temp_data_dir() -> PathBuf {
        let dir = std::env::temp_dir().join(format!("bp5s_test_{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn config(dir: &std::path::Path, action: Bp5sAction) -> Bp5sConfig {
        Bp5sConfig {
            data_dir: dir.to_path_buf(),
            action,
            target: None,
            delay: Duration::ZERO,
        }
    }

    fn replay(wal_dir: &std::path::Path) -> (Vec<String>, Vec<Bp5sDerived>) {
        let mut kinds = Vec::new();
        let mut derived = Vec::new();
        let mut deriver = Bp5sDeriver::new();
        for date in std::fs::read_dir(wal_dir).unwrap() {
            let date = date.unwrap().path();
            if !date.is_dir() {
                continue;
            }
            for file in std::fs::read_dir(date).unwrap() {
                let read = read_wal_records(&file.unwrap().path(), WalReadMode::Strict).unwrap();
                for frame in read.records {
                    kinds.push(frame.record.kind.as_str().to_string());
                    if let WalBody::GattNotification(body) = &frame.record.body {
                        let payload = base64::engine::general_purpose::STANDARD
                            .decode(&body.payload_b64)
                            .unwrap();
                        deriver.notification(
                            frame.record.collector_unix_ns,
                            &body.characteristic_uuid,
                            &payload,
                            &mut derived,
                        );
                    }
                    if let WalBody::CollectorEvent(body) = &frame.record.body {
                        kinds.push(body.event.clone());
                    }
                }
            }
        }
        (kinds, derived)
    }

    #[tokio::test]
    async fn measure_session_is_logged_raw_and_replays_to_the_reading() {
        let dir = temp_data_dir();
        let mut wal = SourceWal::open(&dir, BP5S_WAL_SOURCE, "test", "t", "{}").unwrap();
        let wal_dir = wal.source_dir().to_path_buf();
        let mut cuff = FakeCuff::new();
        run_action(
            &mut cuff,
            &mut wal,
            &config(&dir, Bp5sAction::Measure),
            Arc::new(AtomicBool::new(false)),
        )
        .await
        .unwrap();
        wal.close("done", "").unwrap();
        // Host echoed zero-done and the result, and acknowledged every device frame.
        let instructions: Vec<_> = cuff
            .written
            .iter()
            .filter(|f| f[1] != 0x03)
            .map(|f| f[5])
            .collect();
        assert!(instructions.contains(&CMD_ZERO_DONE));
        assert!(instructions.contains(&CMD_RESULT));
        assert!(cuff.written.iter().filter(|f| f[1] == 0x03).count() >= 10);
        let (kinds, derived) = replay(&wal_dir);
        assert!(kinds.contains(&"bp5s_identified".to_string()));
        assert!(kinds.contains(&"bp5s_clock_set".to_string()));
        assert!(kinds.contains(&"bp5s_result".to_string()));
        assert!(kinds.iter().filter(|k| *k == "gatt_write_result").count() >= 10);
        let reading = derived
            .iter()
            .find_map(|row| match row {
                Bp5sDerived::Reading(r) => Some(r),
                _ => None,
            })
            .unwrap();
        assert_eq!(
            (
                reading.systolic_mmhg,
                reading.diastolic_mmhg,
                reading.pulse_bpm
            ),
            (125, 82, 72)
        );
        assert_eq!(
            derived
                .iter()
                .filter(|row| matches!(row, Bp5sDerived::Wave(w) if w.phase == "pulse"))
                .count(),
            8
        );
        // Every measurement session also records the battery level (read after the result).
        assert!(
            derived
                .iter()
                .any(|row| matches!(row, Bp5sDerived::Battery { percent: 87, .. }))
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn info_session_reads_battery_and_memory() {
        let dir = temp_data_dir();
        let mut wal = SourceWal::open(&dir, BP5S_WAL_SOURCE, "test", "t", "{}").unwrap();
        let wal_dir = wal.source_dir().to_path_buf();
        let mut cuff = FakeCuff::new();
        run_action(
            &mut cuff,
            &mut wal,
            &config(&dir, Bp5sAction::Info),
            Arc::new(AtomicBool::new(false)),
        )
        .await
        .unwrap();
        wal.close("done", "").unwrap();
        let (_, derived) = replay(&wal_dir);
        assert!(
            derived.contains(&Bp5sDerived::Battery {
                unix_ns: match derived
                    .iter()
                    .find(|r| matches!(r, Bp5sDerived::Battery { .. }))
                {
                    Some(Bp5sDerived::Battery { unix_ns, .. }) => *unix_ns,
                    _ => 0,
                },
                percent: 87
            })
        );
        assert!(derived.iter().any(|row| matches!(row, Bp5sDerived::Reading(r) if r.origin == "memory" && r.systolic_mmhg == 133)));
        // No delete-memory or clear-queue instruction was ever sent.
        assert!(
            cuff.written
                .iter()
                .all(|f| f[1] == 0x03 || (f[5] != 0x43 && f[5] != 0x47))
        );
        let _ = std::fs::remove_dir_all(&dir);

        // An empty memory needs no data request.
        let dir = temp_data_dir();
        let mut wal = SourceWal::open(&dir, BP5S_WAL_SOURCE, "test", "t", "{}").unwrap();
        let mut cuff = FakeCuff::new();
        cuff.stored.clear();
        run_action(
            &mut cuff,
            &mut wal,
            &config(&dir, Bp5sAction::Info),
            Arc::new(AtomicBool::new(false)),
        )
        .await
        .unwrap();
        wal.close("done", "").unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(start_paused = true)]
    async fn silent_cuff_during_measurement_gets_stop_and_failures_are_reported() {
        let dir = temp_data_dir();
        let mut wal = SourceWal::open(&dir, BP5S_WAL_SOURCE, "test", "t", "{}").unwrap();
        let wal_dir = wal.source_dir().to_path_buf();
        let mut cuff = FakeCuff::new();
        cuff.go_silent_after_start = true;
        let err = run_action(
            &mut cuff,
            &mut wal,
            &config(&dir, Bp5sAction::Measure),
            Arc::new(AtomicBool::new(false)),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("went silent"), "{err:#}");
        let last_instruction = cuff.written.iter().rev().find(|f| f[1] != 0x03).unwrap();
        assert_eq!(last_instruction[5], CMD_STOP);
        wal.close("done", "").unwrap();
        let (kinds, _) = replay(&wal_dir);
        assert!(kinds.contains(&"bp5s_measurement_abandoned".to_string()));

        // Rejected identify.
        let mut wal = SourceWal::open(&dir, BP5S_WAL_SOURCE, "test", "t", "{}").unwrap();
        let mut cuff = FakeCuff::new();
        cuff.fail_identify = true;
        let err = run_action(
            &mut cuff,
            &mut wal,
            &config(&dir, Bp5sAction::Info),
            Arc::new(AtomicBool::new(false)),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("rejected"));

        // Stop requested: waits are abandoned at once.
        let mut cuff = FakeCuff::new();
        let err = run_action(
            &mut cuff,
            &mut wal,
            &config(&dir, Bp5sAction::Info),
            Arc::new(AtomicBool::new(true)),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("stop requested"));

        // Stop during the pre-inflation delay.
        let mut cuff = FakeCuff::new();
        let stop = Arc::new(AtomicBool::new(false));
        let mut delayed = config(&dir, Bp5sAction::Measure);
        delayed.delay = Duration::from_secs(5);
        let flag = stop.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            flag.store(true, Ordering::Relaxed);
        });
        let err = run_action(&mut cuff, &mut wal, &delayed, stop)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("before inflating"));

        // A write failure is recorded as a GATT write error.
        let mut cuff = FakeCuff::new();
        cuff.fail_writes_after = Some(0);
        assert!(
            run_action(
                &mut cuff,
                &mut wal,
                &config(&dir, Bp5sAction::Info),
                Arc::new(AtomicBool::new(false))
            )
            .await
            .is_err()
        );
        wal.close("done", "").unwrap();
        let (kinds, _) = replay(&wal_dir);
        assert!(kinds.contains(&"gatt_write_error".to_string()));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn target_matching_and_standard_offset() {
        assert!(matches_target(None, "id", Some("BP5S 00000"), &[]));
        assert!(!matches_target(None, "id", Some("Polar H10"), &[]));
        assert!(matches_target(
            None,
            "id",
            None,
            &[Uuid::parse_str(SERVICE_UUID).unwrap()]
        ));
        assert!(matches_target(Some("abc"), "XABCX", None, &[]));
        assert!(matches_target(Some("bp5s"), "id", Some("BP5S 1"), &[]));
        assert!(!matches_target(Some("zzz"), "id", Some("BP5S 1"), &[]));
        let offset = standard_offset_minutes();
        assert!((-12 * 60..=14 * 60).contains(&i32::from(offset)));
    }
}
