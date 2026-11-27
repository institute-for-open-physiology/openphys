//! Offline-recording operations over an open GATT connection: PMD offline start/stop/status and
//! PS-FTP list/get/remove. Every write and notification goes through the record sink, so the WAL
//! holds the raw exchange (downloaded files included) as canonical data.

use super::protocol::{
    MeasurementState, PMD_ERROR_ALREADY_IN_STATE, PMD_OP_GET_STATUS, PftpCommand, PftpResponse,
    PftpResponseAssembler, RecFilePart, measurement_name, offline_start_command, parse_directory,
    parse_measurement_status, parse_pmdfiles_txt, psftp_request_frames, recording_parts,
    stop_command,
};
use crate::ble::write_gatt_logged;
use crate::config::{CollectorConfig, PMD_CONTROL_UUID, PSFTP_ATT_MTU_PAYLOAD, PSFTP_MTU_UUID};
use crate::gatt::{BleCharacteristic, BleNotification, BleWriteType, GattPeripheral};
use crate::pmd::{PmdControlResponse, parse_pmd_control_response};
use crate::sink::RecordSink;
use crate::util::{unix_ns, uuid};
use anyhow::{Context, Result, anyhow, bail};
use futures::{Stream, StreamExt};
use tokio::time::{Instant, timeout};

/// Result of asking the sensor to record a measurement offline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StartOutcome {
    Started,
    /// Already recording offline (from an earlier connection): left running.
    AlreadyRecording,
}

pub struct OfflineLink<'a, P, S, W> {
    peripheral: &'a P,
    pmd_cp: BleCharacteristic,
    mtu: Option<BleCharacteristic>,
    notifications: &'a mut S,
    writers: &'a mut W,
    config: &'a CollectorConfig,
}

impl<'a, P, S, W> OfflineLink<'a, P, S, W>
where
    P: GattPeripheral,
    S: Stream<Item = BleNotification> + Unpin,
    W: RecordSink,
{
    /// Characteristics must already be subscribed (PMD control point; PS-FTP MTU if given, which
    /// file operations need).
    pub fn new(
        peripheral: &'a P,
        pmd_cp: BleCharacteristic,
        mtu: Option<BleCharacteristic>,
        notifications: &'a mut S,
        writers: &'a mut W,
        config: &'a CollectorConfig,
    ) -> Self {
        Self {
            peripheral,
            pmd_cp,
            mtu,
            notifications,
            writers,
            config,
        }
    }

    /// Waits for the next notification before `deadline`, logging it raw.
    async fn next_notification(
        &mut self,
        deadline: Instant,
        what: &str,
    ) -> Result<BleNotification> {
        let now = Instant::now();
        if now >= deadline {
            bail!("timeout waiting for {what}");
        }
        let notification = timeout(deadline - now, self.notifications.next())
            .await
            .map_err(|_| anyhow!("timeout waiting for {what}"))?
            .ok_or_else(|| anyhow!("notification stream ended while waiting for {what}"))?;
        self.writers.raw_gatt(
            unix_ns(),
            &notification.uuid.to_string(),
            "inbound",
            "notification",
            &notification.value,
            "verity_offline_notification",
        )?;
        Ok(notification)
    }

    /// Sends one PMD control command and returns its response (params of multi-part responses
    /// joined). Responses are matched on opcode, and on measurement type for start/stop.
    async fn pmd_command(&mut self, command: &[u8], reason: &str) -> Result<PmdControlResponse> {
        write_gatt_logged(
            self.peripheral,
            &self.pmd_cp,
            command,
            BleWriteType::WithResponse,
            reason,
            self.writers,
            self.config,
        )
        .await?;
        let op = command[0];
        let wanted_type = (op != PMD_OP_GET_STATUS).then(|| command.get(1).map(|t| t & 0x3f));
        let deadline = Instant::now() + self.config.pmd_control_response_timeout;
        let mut response: Option<PmdControlResponse> = None;
        loop {
            let notification = self
                .next_notification(deadline, &format!("PMD response to {reason}"))
                .await?;
            if notification.uuid != uuid(PMD_CONTROL_UUID) {
                continue;
            }
            let Some(part) = parse_pmd_control_response(&notification.value) else {
                continue;
            };
            if part.op != op || wanted_type.is_some_and(|t| t != Some(part.measurement_type & 0x3f))
            {
                continue;
            }
            let more = part.more;
            match response.as_mut() {
                None => response = Some(part),
                Some(first) => first.params.extend_from_slice(&part.params),
            }
            if !more {
                return response.ok_or_else(|| anyhow!("PMD response missing"));
            }
        }
    }

    pub fn log_event(&mut self, event: &str, detail: &str) -> Result<()> {
        self.writers.event(event, detail)
    }

    /// Starts an online stream (used by the probe and by the collector's offline modes).
    pub async fn start_online(&mut self, online_start: &[u8]) -> Result<()> {
        let name = measurement_name(online_start.get(1).copied().unwrap_or(0));
        let response = self
            .pmd_command(
                online_start,
                &format!("pmd_online_start_{}", name.to_ascii_lowercase()),
            )
            .await?;
        match response.error_code {
            0 => Ok(()),
            code => bail!(
                "online {name} start rejected: error_code={code} ({})",
                pmd_error_name(code)
            ),
        }
    }

    pub async fn status(&mut self) -> Result<Vec<(u8, MeasurementState)>> {
        let response = self
            .pmd_command(&[PMD_OP_GET_STATUS], "pmd_measurement_status")
            .await?;
        if response.error_code != 0 {
            bail!(
                "PMD measurement status rejected: error_code={}",
                response.error_code
            );
        }
        let status = parse_measurement_status(&response.params);
        let detail = status
            .iter()
            .map(|(t, s)| format!("{}={}", measurement_name(*t), s.name()))
            .collect::<Vec<_>>()
            .join(" ");
        self.writers.event("verity_offline_status", &detail)?;
        Ok(status)
    }

    /// Starts offline recording with the given online start command's settings.
    pub async fn start(&mut self, online_start: &[u8]) -> Result<StartOutcome> {
        let command = offline_start_command(online_start)?;
        let name = measurement_name(command[1]);
        let response = self
            .pmd_command(
                &command,
                &format!("pmd_offline_start_{}", name.to_ascii_lowercase()),
            )
            .await?;
        match response.error_code {
            0 => {
                self.writers
                    .event("verity_offline_started", &format!("type={name}"))?;
                Ok(StartOutcome::Started)
            }
            PMD_ERROR_ALREADY_IN_STATE => {
                // Either already recording offline (keep it) or streaming this type online
                // (offline and online cannot share a type). Ask which.
                let status = self.status().await?;
                let state = status
                    .iter()
                    .find(|(t, _)| *t == command[1] & 0x3f)
                    .map(|(_, s)| *s);
                if state.is_some_and(MeasurementState::offline) {
                    self.writers
                        .event("verity_offline_already_recording", &format!("type={name}"))?;
                    Ok(StartOutcome::AlreadyRecording)
                } else {
                    bail!(
                        "offline {name} start rejected: already in state, but status is {}",
                        state.map_or("unknown", MeasurementState::name)
                    )
                }
            }
            code => bail!(
                "offline {name} start rejected: error_code={code} ({})",
                pmd_error_name(code)
            ),
        }
    }

    /// Stops a recording of this type (online or offline). "Already in state" means not running.
    pub async fn stop(&mut self, measurement_type: u8) -> Result<bool> {
        let name = measurement_name(measurement_type);
        let response = self
            .pmd_command(
                &stop_command(measurement_type),
                &format!("pmd_offline_stop_{}", name.to_ascii_lowercase()),
            )
            .await?;
        match response.error_code {
            0 => {
                self.writers
                    .event("verity_offline_stopped", &format!("type={name}"))?;
                Ok(true)
            }
            PMD_ERROR_ALREADY_IN_STATE => Ok(false),
            code => bail!(
                "stop {name} rejected: error_code={code} ({})",
                pmd_error_name(code)
            ),
        }
    }

    /// One PS-FTP request. The per-frame wait is bounded by `psftp_response_timeout`, so long
    /// downloads proceed while a silent sensor still fails.
    pub async fn pftp(&mut self, command: PftpCommand, path: &str) -> Result<PftpResponse> {
        let reason = format!("psftp_{command:?}").to_ascii_lowercase();
        let mtu = self
            .mtu
            .clone()
            .ok_or_else(|| anyhow!("PS-FTP characteristic not available"))?;
        for frame in psftp_request_frames(command, path, PSFTP_ATT_MTU_PAYLOAD) {
            write_gatt_logged(
                self.peripheral,
                &mtu,
                &frame,
                BleWriteType::WithResponse,
                &reason,
                self.writers,
                self.config,
            )
            .await?;
        }
        let mut assembler = PftpResponseAssembler::default();
        loop {
            let deadline = Instant::now() + self.config.psftp_response_timeout;
            let notification = self
                .next_notification(deadline, &format!("PS-FTP response for {path}"))
                .await?;
            if notification.uuid != uuid(PSFTP_MTU_UUID) {
                continue;
            }
            if let Some(response) = assembler
                .push(&notification.value)
                .with_context(|| format!("PS-FTP response for {path}"))?
            {
                return Ok(response);
            }
        }
    }

    async fn get(&mut self, path: &str) -> Result<Vec<u8>> {
        match self.pftp(PftpCommand::Get, path).await? {
            PftpResponse::Data(data) => Ok(data),
            PftpResponse::Error(code) => Err(PftpError { code }.into()),
        }
    }

    /// Lists recording file parts on the sensor: `/PMDFILES.TXT` when present, else a directory
    /// walk of `/U/0/<date>/R/<time>/`.
    pub async fn list(&mut self) -> Result<Vec<RecFilePart>> {
        match self.get("/PMDFILES.TXT").await {
            Ok(bytes) => {
                let text = String::from_utf8_lossy(&bytes);
                return Ok(recording_parts(parse_pmdfiles_txt(&text)));
            }
            Err(err) if is_pftp_error(&err) => {
                self.writers
                    .event("verity_offline_list_fallback", &format!("{err:#}"))?;
            }
            Err(err) => return Err(err),
        }
        let mut found = Vec::new();
        for date in self.dir("/U/0/").await? {
            if !is_digits_dir(&date.name, 8) {
                continue;
            }
            let date_path = format!("/U/0/{}", date.name);
            for r in self.dir(&date_path).await? {
                if r.name != "R/" {
                    continue;
                }
                let r_path = format!("{date_path}R/");
                for time in self.dir(&r_path).await? {
                    if !is_digits_dir(&time.name, 6) {
                        continue;
                    }
                    let time_path = format!("{r_path}{}", time.name);
                    for file in self.dir(&time_path).await? {
                        if file.name.ends_with(".REC") {
                            found.push((file.size, format!("{time_path}{}", file.name)));
                        }
                    }
                }
            }
        }
        Ok(recording_parts(found))
    }

    async fn dir(&mut self, path: &str) -> Result<Vec<super::protocol::DirEntry>> {
        match self.get(path).await {
            Ok(bytes) => parse_directory(&bytes),
            Err(err)
                if err.downcast_ref::<PftpError>().is_some_and(|e| {
                    e.code == super::protocol::PFTP_ERROR_NO_SUCH_FILE_OR_DIRECTORY
                }) =>
            {
                Ok(Vec::new())
            }
            Err(err) => Err(err),
        }
    }

    pub async fn download(&mut self, part: &RecFilePart) -> Result<Vec<u8>> {
        let started = Instant::now();
        let bytes = self.get(&part.path).await?;
        self.writers.event(
            "verity_offline_downloaded",
            &format!(
                "path={} bytes={} listed={} ms={}",
                part.path,
                bytes.len(),
                part.size,
                started.elapsed().as_millis()
            ),
        )?;
        Ok(bytes)
    }

    /// Removes a file or directory (directory paths end in `/`).
    pub async fn remove(&mut self, path: &str) -> Result<()> {
        match self.pftp(PftpCommand::Remove, path).await? {
            PftpResponse::Data(_) => {
                self.writers
                    .event("verity_offline_removed", &format!("path={path}"))?;
                Ok(())
            }
            PftpResponse::Error(code) => Err(PftpError { code }.into()),
        }
    }

    /// Removes the recording directory `/U/0/<date>/R/<time>/`, then the date directory if empty.
    pub async fn remove_recording(&mut self, date: &str, time: &str) -> Result<()> {
        self.remove(&format!("/U/0/{date}/R/{time}/")).await?;
        let r_path = format!("/U/0/{date}/R/");
        if self.dir(&r_path).await?.is_empty() {
            self.remove(&r_path).await.ok();
            if self.dir(&format!("/U/0/{date}/")).await?.is_empty() {
                self.remove(&format!("/U/0/{date}/")).await.ok();
            }
        }
        Ok(())
    }
}

fn is_digits_dir(name: &str, digits: usize) -> bool {
    name.len() == digits + 1
        && name.ends_with('/')
        && name[..digits].bytes().all(|b| b.is_ascii_digit())
}

/// A PS-FTP error code from the sensor.
#[derive(Debug)]
pub struct PftpError {
    pub code: u16,
}

impl std::fmt::Display for PftpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self.code {
            103 => "no such file or directory",
            106 => "operation not permitted",
            202 => "system busy (sensor in recording or swimming mode?)",
            205 => "disk full",
            209 => "battery too low",
            _ => "PS-FTP error",
        };
        write!(f, "PS-FTP error {}: {name}", self.code)
    }
}

impl std::error::Error for PftpError {}

fn is_pftp_error(err: &anyhow::Error) -> bool {
    err.downcast_ref::<PftpError>().is_some()
}

pub fn pmd_error_name(code: u8) -> &'static str {
    match code {
        3 => "not supported",
        5 => "invalid parameter",
        6 => "already in state",
        8 => "invalid sample rate",
        12 => "invalid state",
        13 => "device in charger",
        14 => "disk full",
        _ => "PMD error",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{PMD_CONTROL_UUID, VERITY_ACC_START_CMD};
    use crate::csv::CsvWriters;
    use crate::gatt::{
        BleCharacteristicProperties, BleNotificationStream, BlePeripheralProperties,
    };
    use crate::verity_offline::protocol::{parse_rec, tests::synthetic_rec};
    use futures::future::BoxFuture;
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};

    /// A sensor that answers PMD and PS-FTP writes from a scripted file system.
    #[derive(Clone)]
    struct FakeSensor {
        tx: futures::channel::mpsc::UnboundedSender<BleNotification>,
        state: Arc<Mutex<FakeState>>,
    }

    #[derive(Default)]
    struct FakeState {
        files: Vec<(String, Vec<u8>)>,
        offline: Vec<u8>,
        online: Vec<u8>,
        pending_request: Vec<u8>,
        writes: Vec<Vec<u8>>,
        pmdfiles: bool,
    }

    fn ch(uuid_str: &str) -> BleCharacteristic {
        BleCharacteristic {
            uuid: uuid(uuid_str),
            service_uuid: uuid(uuid_str),
            properties: BleCharacteristicProperties::default(),
        }
    }

    impl FakeSensor {
        fn notify(&self, uuid_str: &str, value: Vec<u8>) {
            self.tx
                .unbounded_send(BleNotification {
                    uuid: uuid(uuid_str),
                    value,
                })
                .ok();
        }

        fn respond_pftp(&self, payload: Result<Vec<u8>, u16>) {
            match payload {
                Err(code) => {
                    let c = code.to_le_bytes();
                    self.notify(PSFTP_MTU_UUID, vec![0x00, c[0], c[1]]);
                }
                Ok(data) if data.is_empty() => self.notify(PSFTP_MTU_UUID, vec![0x00, 0, 0]),
                Ok(data) => {
                    let chunks: Vec<&[u8]> = data.chunks(50).collect();
                    for (i, chunk) in chunks.iter().enumerate() {
                        let last = i + 1 == chunks.len();
                        let header = u8::from(i > 0)
                            | if last { 0x02 } else { 0x06 }
                            | (((i % 16) as u8) << 4);
                        let mut frame = vec![header];
                        frame.extend_from_slice(chunk);
                        self.notify(PSFTP_MTU_UUID, frame);
                    }
                }
            }
        }

        fn handle_pftp_message(&self, message: &[u8]) {
            let op = &message[2..];
            let command = op[1];
            let path = String::from_utf8(op[4..].to_vec()).unwrap();
            let mut state = self.state.lock().unwrap();
            let reply = if command == 0 {
                if path == "/PMDFILES.TXT" {
                    if state.pmdfiles {
                        let text: String = state
                            .files
                            .iter()
                            .map(|(p, d)| format!("{} {p}\n", d.len()))
                            .collect();
                        Ok(text.into_bytes())
                    } else {
                        Err(103)
                    }
                } else if path.ends_with('/') {
                    let mut names: Vec<(String, u64)> = Vec::new();
                    for (p, d) in &state.files {
                        if let Some(rest) = p.strip_prefix(&path) {
                            let name = match rest.find('/') {
                                Some(i) => (rest[..=i].to_string(), 0),
                                None => (rest.to_string(), d.len() as u64),
                            };
                            if !names.iter().any(|n| n.0 == name.0) {
                                names.push(name);
                            }
                        }
                    }
                    if names.is_empty() {
                        Err(103)
                    } else {
                        Ok(directory_bytes(&names))
                    }
                } else {
                    state
                        .files
                        .iter()
                        .find(|(p, _)| *p == path)
                        .map(|(_, d)| d.clone())
                        .ok_or(103)
                }
            } else {
                let before = state.files.len();
                state.files.retain(|(p, _)| !p.starts_with(&path));
                if state.files.len() < before || path.ends_with('/') {
                    Ok(Vec::new())
                } else {
                    Err(103)
                }
            };
            drop(state);
            self.respond_pftp(reply);
        }

        fn handle_pmd(&self, data: &[u8]) {
            let mut state = self.state.lock().unwrap();
            let response = match data[0] {
                0x05 => {
                    let mut params = Vec::new();
                    for t in [1u8, 2, 3, 5] {
                        let mut s = 0u8;
                        if state.online.contains(&t) {
                            s |= 1;
                        }
                        if state.offline.contains(&t) {
                            s |= 2;
                        }
                        params.push((s << 6) | t);
                    }
                    let mut r = vec![0xf0, 0x05, 0x00, 0x00, 0x00];
                    r.extend(params);
                    r
                }
                0x02 => {
                    let t = data[1] & 0x3f;
                    let offline = data[1] & 0x80 != 0;
                    let busy = state.online.contains(&t) || state.offline.contains(&t);
                    let code = if busy { 6 } else { 0 };
                    if !busy {
                        if offline {
                            state.offline.push(t);
                        } else {
                            state.online.push(t);
                        }
                    }
                    vec![0xf0, 0x02, data[1], code, 0x00]
                }
                _ => {
                    let t = data[1];
                    let was = state.offline.contains(&t) || state.online.contains(&t);
                    state.offline.retain(|x| *x != t);
                    state.online.retain(|x| *x != t);
                    vec![0xf0, 0x03, t, if was { 0 } else { 6 }, 0x00]
                }
            };
            drop(state);
            self.notify(PMD_CONTROL_UUID, response);
        }
    }

    fn directory_bytes(entries: &[(String, u64)]) -> Vec<u8> {
        let mut out = Vec::new();
        for (name, size) in entries {
            let mut e = vec![0x0a, name.len() as u8];
            e.extend_from_slice(name.as_bytes());
            e.push(0x10);
            let mut v = *size;
            while v >= 0x80 {
                e.push((v as u8 & 0x7f) | 0x80);
                v >>= 7;
            }
            e.push(v as u8);
            out.push(0x0a);
            out.push(e.len() as u8);
            out.extend_from_slice(&e);
        }
        out
    }

    struct FakePeripheral {
        sensor: FakeSensor,
        rx: Mutex<Option<futures::channel::mpsc::UnboundedReceiver<BleNotification>>>,
    }

    impl GattPeripheral for FakePeripheral {
        fn id_string(&self) -> String {
            "fake".into()
        }
        fn is_connected_gatt(&self) -> BoxFuture<'_, Result<bool>> {
            Box::pin(async { Ok(true) })
        }
        fn connect_gatt(&self) -> BoxFuture<'_, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn disconnect_gatt(&self) -> BoxFuture<'_, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn discover_services_gatt(&self) -> BoxFuture<'_, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn characteristics_gatt(&self) -> Vec<BleCharacteristic> {
            vec![ch(PMD_CONTROL_UUID), ch(PSFTP_MTU_UUID)]
        }
        fn read_gatt(&self, _c: &BleCharacteristic) -> BoxFuture<'_, Result<Vec<u8>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn write_gatt(
            &self,
            characteristic: &BleCharacteristic,
            data: &[u8],
            _write_type: BleWriteType,
        ) -> BoxFuture<'_, Result<()>> {
            let data = data.to_vec();
            let is_pmd = characteristic.uuid == uuid(PMD_CONTROL_UUID);
            Box::pin(async move {
                let sensor = &self.sensor;
                sensor.state.lock().unwrap().writes.push(data.clone());
                if is_pmd {
                    sensor.handle_pmd(&data);
                } else {
                    let complete = {
                        let mut state = sensor.state.lock().unwrap();
                        state.pending_request.extend_from_slice(&data[1..]);
                        if data[0] & 0x06 == 0x02 {
                            Some(std::mem::take(&mut state.pending_request))
                        } else {
                            None
                        }
                    };
                    if let Some(message) = complete {
                        sensor.handle_pftp_message(&message);
                    }
                }
                Ok(())
            })
        }
        fn subscribe_gatt(&self, _c: &BleCharacteristic) -> BoxFuture<'_, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn notifications_gatt(&self) -> BoxFuture<'_, Result<BleNotificationStream>> {
            let rx = self.rx.lock().unwrap().take().expect("one stream");
            Box::pin(async move { Ok(Box::pin(rx) as BleNotificationStream) })
        }
        fn read_rssi_gatt(&self) -> BoxFuture<'_, Result<i16>> {
            Box::pin(async { Ok(-50) })
        }
        fn properties_gatt(&self) -> BoxFuture<'_, Result<Option<BlePeripheralProperties>>> {
            Box::pin(async { Ok(None) })
        }
    }

    fn fake(files: Vec<(String, Vec<u8>)>, pmdfiles: bool) -> FakePeripheral {
        let (tx, rx) = futures::channel::mpsc::unbounded();
        let state = FakeState {
            files,
            pmdfiles,
            ..FakeState::default()
        };
        FakePeripheral {
            sensor: FakeSensor {
                tx,
                state: Arc::new(Mutex::new(state)),
            },
            rx: Mutex::new(Some(rx)),
        }
    }

    fn writers(name: &str) -> (PathBuf, CsvWriters) {
        let dir = std::env::temp_dir().join(format!(
            "openphys_verity_offline_{name}_{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let writers = CsvWriters::new(&dir).unwrap();
        (dir, writers)
    }

    fn acc_frame(ts: u64) -> Vec<u8> {
        let mut f = vec![0x02];
        f.extend_from_slice(&ts.to_le_bytes());
        f.push(0x01);
        f.extend_from_slice(&[1, 0, 2, 0, 3, 0]);
        f
    }

    #[tokio::test]
    async fn start_status_and_stop_offline_recording() {
        let peripheral = fake(Vec::new(), true);
        let mut notifications = peripheral.notifications_gatt().await.unwrap();
        let (dir, mut w) = writers("start");
        let config = CollectorConfig::new("fake".into(), dir.clone(), 1);
        let mut link = OfflineLink::new(
            &peripheral,
            ch(PMD_CONTROL_UUID),
            Some(ch(PSFTP_MTU_UUID)),
            &mut notifications,
            &mut w,
            &config,
        );
        assert_eq!(
            link.start(VERITY_ACC_START_CMD).await.unwrap(),
            StartOutcome::Started
        );
        // A second start (e.g. after a reconnect) keeps the running recording.
        assert_eq!(
            link.start(VERITY_ACC_START_CMD).await.unwrap(),
            StartOutcome::AlreadyRecording
        );
        let status = link.status().await.unwrap();
        assert!(status.contains(&(2, MeasurementState::Offline)));
        assert!(link.stop(2).await.unwrap());
        assert!(!link.stop(2).await.unwrap());
        let writes = peripheral.sensor.state.lock().unwrap().writes.clone();
        assert_eq!(writes[0][..2], [0x02, 0x82]);
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn offline_start_fails_loudly_when_the_type_streams_online() {
        let peripheral = fake(Vec::new(), true);
        peripheral.sensor.state.lock().unwrap().online.push(2);
        let mut notifications = peripheral.notifications_gatt().await.unwrap();
        let (dir, mut w) = writers("busy");
        let config = CollectorConfig::new("fake".into(), dir.clone(), 1);
        let mut link = OfflineLink::new(
            &peripheral,
            ch(PMD_CONTROL_UUID),
            Some(ch(PSFTP_MTU_UUID)),
            &mut notifications,
            &mut w,
            &config,
        );
        let err = link.start(VERITY_ACC_START_CMD).await.unwrap_err();
        assert!(format!("{err:#}").contains("status is online"), "{err:#}");
        std::fs::remove_dir_all(dir).ok();
    }

    async fn list_download_remove(pmdfiles: bool) {
        let acc0 = synthetic_rec(&[acc_frame(1), acc_frame(2)]);
        let acc1 = synthetic_rec(&[acc_frame(3)]);
        let ppg = synthetic_rec(&[acc_frame(4)]);
        let files = vec![
            ("/U/0/20240102/R/030405/ACC1.REC".to_string(), acc1.clone()),
            ("/U/0/20240102/R/030405/ACC0.REC".to_string(), acc0.clone()),
            ("/U/0/20240102/R/030405/PPG.REC".to_string(), ppg),
        ];
        let peripheral = fake(files, pmdfiles);
        let mut notifications = peripheral.notifications_gatt().await.unwrap();
        let (dir, mut w) = writers("list");
        let config = CollectorConfig::new("fake".into(), dir.clone(), 1);
        let mut link = OfflineLink::new(
            &peripheral,
            ch(PMD_CONTROL_UUID),
            Some(ch(PSFTP_MTU_UUID)),
            &mut notifications,
            &mut w,
            &config,
        );
        let parts = link.list().await.unwrap();
        let names: Vec<&str> = parts
            .iter()
            .map(|p| p.path.rsplit('/').next().unwrap())
            .collect();
        assert_eq!(names, ["ACC0.REC", "ACC1.REC", "PPG.REC"]);
        let bytes = link.download(&parts[0]).await.unwrap();
        assert_eq!(bytes, acc0);
        assert_eq!(parse_rec(&bytes).unwrap().frames.len(), 2);
        assert_eq!(link.download(&parts[1]).await.unwrap(), acc1);
        link.remove_recording("20240102", "030405").await.unwrap();
        assert!(link.list().await.unwrap().is_empty());
        assert!(peripheral.sensor.state.lock().unwrap().files.is_empty());
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn lists_downloads_and_removes_with_pmdfiles_index() {
        list_download_remove(true).await;
    }

    #[tokio::test]
    async fn lists_by_walking_directories_without_pmdfiles_index() {
        list_download_remove(false).await;
    }

    #[tokio::test]
    async fn missing_file_reports_the_pftp_error() {
        let peripheral = fake(Vec::new(), true);
        let mut notifications = peripheral.notifications_gatt().await.unwrap();
        let (dir, mut w) = writers("missing");
        let config = CollectorConfig::new("fake".into(), dir.clone(), 1);
        let mut link = OfflineLink::new(
            &peripheral,
            ch(PMD_CONTROL_UUID),
            Some(ch(PSFTP_MTU_UUID)),
            &mut notifications,
            &mut w,
            &config,
        );
        let part = RecFilePart {
            path: "/U/0/20240102/R/000000/ACC.REC".into(),
            size: 10,
        };
        let err = link.download(&part).await.unwrap_err();
        assert!(format!("{err:#}").contains("103"), "{err:#}");
        std::fs::remove_dir_all(dir).ok();
    }
}
