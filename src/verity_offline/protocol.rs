//! Byte-level pieces of Polar offline recording: PMD offline start/status commands, PS-FTP
//! request framing and responses, directory listings and the `.REC` file layout. Pure functions,
//! no I/O. Layouts follow Polar's Apache-2.0 BLE SDK; see `docs/verity_offline_recording.md`.

use anyhow::{Context, Result, anyhow, bail, ensure};

/// Bit 7 of the PMD measurement-type byte selects offline (on-sensor) recording.
pub const PMD_OFFLINE_BIT: u8 = 0x80;
pub const PMD_OP_START: u8 = 0x02;
pub const PMD_OP_STOP: u8 = 0x03;
pub const PMD_OP_GET_STATUS: u8 = 0x05;
pub const PMD_ERROR_ALREADY_IN_STATE: u8 = 6;

/// PS-FTP errors seen in practice (`pftp_error.proto`).
pub const PFTP_ERROR_NO_SUCH_FILE_OR_DIRECTORY: u16 = 103;

/// Name of a PMD measurement type in offline file names and logs.
pub fn measurement_name(measurement_type: u8) -> &'static str {
    match measurement_type & 0x3f {
        0 => "ECG",
        1 => "PPG",
        2 => "ACC",
        3 => "PPI",
        5 => "GYRO",
        6 => "MAG",
        14 => "HR",
        _ => "UNKNOWN",
    }
}

/// Offline start: the online start command with the offline bit set on the type byte.
pub fn offline_start_command(online_start: &[u8]) -> Result<Vec<u8>> {
    ensure!(
        online_start.len() >= 2 && online_start[0] == PMD_OP_START,
        "not a PMD start command: {}",
        hex::encode(online_start)
    );
    let mut command = online_start.to_vec();
    command[1] |= PMD_OFFLINE_BIT;
    Ok(command)
}

/// Stop is the same for online and offline recordings (the SDK sends no offline bit).
pub fn stop_command(measurement_type: u8) -> [u8; 2] {
    [PMD_OP_STOP, measurement_type & 0x3f]
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MeasurementState {
    Idle,
    Online,
    Offline,
    OnlineAndOffline,
}

impl MeasurementState {
    pub fn offline(self) -> bool {
        matches!(self, Self::Offline | Self::OnlineAndOffline)
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Online => "online",
            Self::Offline => "offline",
            Self::OnlineAndOffline => "online+offline",
        }
    }
}

/// Parameters of a `GET_MEASUREMENT_STATUS` (0x05) response: one byte per measurement type,
/// `state << 6 | type`.
pub fn parse_measurement_status(params: &[u8]) -> Vec<(u8, MeasurementState)> {
    params
        .iter()
        .map(|byte| {
            let state = match byte >> 6 {
                0 => MeasurementState::Idle,
                1 => MeasurementState::Online,
                2 => MeasurementState::Offline,
                _ => MeasurementState::OnlineAndOffline,
            };
            (byte & 0x3f, state)
        })
        .collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PftpCommand {
    Get = 0,
    Remove = 3,
}

/// RFC76 frames for one PS-FTP request (`PbPFtpOperation`). `frame_size` is the largest frame
/// the link accepts (header byte included).
pub fn psftp_request_frames(command: PftpCommand, path: &str, frame_size: usize) -> Vec<Vec<u8>> {
    // proto2 `required` field: always encoded, even for GET = 0.
    let mut operation = vec![0x08, command as u8, 0x12];
    push_varint(&mut operation, path.len() as u64);
    operation.extend_from_slice(path.as_bytes());
    let mut message = Vec::with_capacity(operation.len() + 2);
    message.push((operation.len() & 0xff) as u8);
    message.push(((operation.len() >> 8) & 0x7f) as u8);
    message.extend_from_slice(&operation);
    rfc76_frames(&message, frame_size)
}

fn rfc76_frames(message: &[u8], frame_size: usize) -> Vec<Vec<u8>> {
    let payload = frame_size.max(2) - 1;
    let mut frames = Vec::new();
    let mut offset = 0usize;
    let mut seq = 0u8;
    loop {
        let take = (message.len() - offset).min(payload);
        let more = offset + take < message.len();
        let next = u8::from(offset > 0);
        let status = if more { 0x06 } else { 0x02 };
        let mut frame = Vec::with_capacity(take + 1);
        frame.push(next | status | (seq << 4));
        frame.extend_from_slice(&message[offset..offset + take]);
        frames.push(frame);
        offset += take;
        if !more {
            return frames;
        }
        seq = (seq + 1) & 0x0f;
    }
}

/// Outcome of a complete PS-FTP response.
#[derive(Debug, PartialEq, Eq)]
pub enum PftpResponse {
    Data(Vec<u8>),
    Error(u16),
}

/// Reassembles RFC76 response frames into one PS-FTP response.
#[derive(Debug, Default)]
pub struct PftpResponseAssembler {
    expected_seq: u8,
    started: bool,
    data: Vec<u8>,
}

impl PftpResponseAssembler {
    /// Feeds one notification; returns the response once its last frame arrived.
    pub fn push(&mut self, frame: &[u8]) -> Result<Option<PftpResponse>> {
        let Some(&header) = frame.first() else {
            bail!("empty PS-FTP response frame");
        };
        let next = header & 0x01;
        let status = (header >> 1) & 0x03;
        let seq = header >> 4;
        ensure!(
            next == u8::from(self.started),
            "PS-FTP next bit {next} unexpected (frame {} of the response)",
            if self.started { "2+" } else { "1" }
        );
        ensure!(
            seq == self.expected_seq,
            "PS-FTP sequence mismatch: expected {}, got {seq}",
            self.expected_seq
        );
        self.started = true;
        self.expected_seq = (self.expected_seq + 1) & 0x0f;
        match status {
            3 => {
                self.data.extend_from_slice(&frame[1..]);
                Ok(None)
            }
            1 => {
                self.data.extend_from_slice(&frame[1..]);
                Ok(Some(PftpResponse::Data(std::mem::take(&mut self.data))))
            }
            0 => {
                let code = match frame.len() {
                    1 => 0,
                    2 => u16::from(frame[1]),
                    _ => u16::from_le_bytes([frame[1], frame[2]]),
                };
                if code == 0 {
                    Ok(Some(PftpResponse::Data(std::mem::take(&mut self.data))))
                } else {
                    Ok(Some(PftpResponse::Error(code)))
                }
            }
            other => bail!("unexpected PS-FTP frame status {other}"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirEntry {
    pub name: String,
    pub size: u64,
}

/// Decodes a `PbPFtpDirectory` (repeated `PbPFtpEntry entries = 1`; entry `name = 1`,
/// `size = 2`). Other fields are skipped.
pub fn parse_directory(bytes: &[u8]) -> Result<Vec<DirEntry>> {
    let mut entries = Vec::new();
    let mut reader = ProtoReader::new(bytes);
    while let Some((field, wire)) = reader.key()? {
        if field == 1 && wire == 2 {
            let entry = reader.bytes()?;
            entries.push(parse_entry(entry)?);
        } else {
            reader.skip(wire)?;
        }
    }
    Ok(entries)
}

fn parse_entry(bytes: &[u8]) -> Result<DirEntry> {
    let mut name = None;
    let mut size = None;
    let mut reader = ProtoReader::new(bytes);
    while let Some((field, wire)) = reader.key()? {
        match (field, wire) {
            (1, 2) => {
                name = Some(
                    String::from_utf8(reader.bytes()?.to_vec())
                        .context("PS-FTP entry name is not UTF-8")?,
                )
            }
            (2, 0) => size = Some(reader.varint()?),
            _ => reader.skip(wire)?,
        }
    }
    Ok(DirEntry {
        name: name.ok_or_else(|| anyhow!("PS-FTP entry without name"))?,
        size: size.ok_or_else(|| anyhow!("PS-FTP entry without size"))?,
    })
}

/// `/PMDFILES.TXT`: one `"<size> <path>"` per line.
pub fn parse_pmdfiles_txt(text: &str) -> Vec<(u64, String)> {
    text.lines()
        .filter_map(|line| {
            let (size, path) = line.trim().split_once(' ')?;
            Some((size.trim().parse().ok()?, path.trim().to_string()))
        })
        .collect()
}

/// One recorded file part, as listed on the sensor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecFilePart {
    pub path: String,
    pub size: u64,
}

impl RecFilePart {
    /// `/U/0/20240102/R/030405/ACC0.REC` -> ("20240102", "030405", "ACC").
    pub fn recording_key(&self) -> Option<(String, String, String)> {
        let parts: Vec<&str> = self.path.trim_start_matches('/').split('/').collect();
        if parts.len() != 6 || parts[0] != "U" || parts[3] != "R" {
            return None;
        }
        let file = parts[5].strip_suffix(".REC")?;
        let kind: String = file.chars().filter(|c| !c.is_ascii_digit()).collect();
        Some((parts[2].to_string(), parts[4].to_string(), kind))
    }

    /// Part number of `TYPEn.REC`, 0 for an unsplit `TYPE.REC`.
    pub fn part_index(&self) -> u32 {
        let file = self.path.rsplit('/').next().unwrap_or_default();
        let digits: String = file
            .trim_end_matches(".REC")
            .chars()
            .filter(|c| c.is_ascii_digit())
            .collect();
        digits.parse().unwrap_or(0)
    }
}

/// Keeps recording files (`/U/0/<date>/R/<time>/<TYPE>[n].REC`, non-empty), sorted by recording
/// then type then part.
pub fn recording_parts(listed: impl IntoIterator<Item = (u64, String)>) -> Vec<RecFilePart> {
    let mut parts: Vec<RecFilePart> = listed
        .into_iter()
        .map(|(size, path)| RecFilePart { path, size })
        .filter(|part| part.size > 0 && part.recording_key().is_some())
        .collect();
    parts.sort_by_key(|part| (part.recording_key(), part.part_index()));
    parts
}

/// A parsed `.REC` file: metadata plus the online-format PMD data frames it contains.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecFile {
    pub version: u32,
    /// Device-local start time, `YYYY-MM-DD HH:MM:SS`.
    pub start_time: String,
    /// GET-settings TLVs the recording was started with.
    pub settings: Vec<u8>,
    pub frames: Vec<Vec<u8>>,
}

const REC_MAGIC: [u8; 4] = [0x2b, 0x4c, 0x7c, 0x3d];

pub fn parse_rec(bytes: &[u8]) -> Result<RecFile> {
    let mut at = 0usize;
    let take = |at: &mut usize, n: usize| -> Result<&[u8]> {
        let end = at
            .checked_add(n)
            .filter(|end| *end <= bytes.len())
            .ok_or_else(|| anyhow!("REC file truncated at byte {} (need {n})", *at))?;
        let out = &bytes[*at..end];
        *at = end;
        Ok(out)
    };
    let security = take(&mut at, 1)?[0];
    ensure!(
        security == 0,
        "encrypted REC files are not supported (security strategy {security})"
    );
    let header = take(&mut at, 16)?;
    ensure!(
        header[..4] == REC_MAGIC,
        "REC magic mismatch: {}",
        hex::encode(&header[..4])
    );
    let version = u32::from_le_bytes([header[4], header[5], header[6], header[7]]);
    let start_raw = take(&mut at, 20)?;
    let start_time = String::from_utf8_lossy(start_raw)
        .trim_end_matches('\0')
        .to_string();
    let settings_len = usize::from(take(&mut at, 1)?[0]);
    let settings = take(&mut at, settings_len)?.to_vec();
    let security_info_len = usize::from(take(&mut at, 1)?[0]);
    take(&mut at, security_info_len)?;
    let mut frames = Vec::new();
    while at < bytes.len() {
        let size_bytes = take(&mut at, 2)?;
        let size = usize::from(u16::from_le_bytes([size_bytes[0], size_bytes[1]]));
        ensure!(
            size >= 10,
            "REC frame of {size} bytes is shorter than a PMD header"
        );
        frames.push(take(&mut at, size)?.to_vec());
    }
    Ok(RecFile {
        version,
        start_time,
        settings,
        frames,
    })
}

fn push_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

struct ProtoReader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> ProtoReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, at: 0 }
    }

    fn key(&mut self) -> Result<Option<(u64, u8)>> {
        if self.at >= self.bytes.len() {
            return Ok(None);
        }
        let key = self.varint()?;
        Ok(Some((key >> 3, (key & 7) as u8)))
    }

    fn varint(&mut self) -> Result<u64> {
        let mut value = 0u64;
        for shift in (0..64).step_by(7) {
            let byte = *self
                .bytes
                .get(self.at)
                .ok_or_else(|| anyhow!("truncated protobuf varint"))?;
            self.at += 1;
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok(value);
            }
        }
        bail!("protobuf varint too long")
    }

    fn bytes(&mut self) -> Result<&'a [u8]> {
        let len = usize::try_from(self.varint()?).context("protobuf length overflow")?;
        let end = self
            .at
            .checked_add(len)
            .filter(|end| *end <= self.bytes.len())
            .ok_or_else(|| anyhow!("truncated protobuf field"))?;
        let out = &self.bytes[self.at..end];
        self.at = end;
        Ok(out)
    }

    fn skip(&mut self, wire: u8) -> Result<()> {
        match wire {
            0 => {
                self.varint()?;
            }
            1 => self.advance(8)?,
            2 => {
                self.bytes()?;
            }
            5 => self.advance(4)?,
            other => bail!("unsupported protobuf wire type {other}"),
        }
        Ok(())
    }

    fn advance(&mut self, n: usize) -> Result<()> {
        ensure!(self.at + n <= self.bytes.len(), "truncated protobuf field");
        self.at += n;
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::config::VERITY_ACC_START_CMD;

    #[test]
    fn offline_start_sets_bit_7_on_the_type_byte() {
        let command = offline_start_command(VERITY_ACC_START_CMD).unwrap();
        // SDK example: offline ACC 52 Hz, 16-bit, +/-8 g, 3 channels.
        assert_eq!(hex::encode(&command), "0282000134000101100002010800040103");
        assert!(offline_start_command(&[0x03, 0x02]).is_err());
        assert_eq!(stop_command(0x82), [0x03, 0x02]);
    }

    #[test]
    fn measurement_status_bytes_carry_state_and_type() {
        let status = parse_measurement_status(&[0x01, 0x82, 0x43, 0xc5]);
        assert_eq!(
            status,
            vec![
                (1, MeasurementState::Idle),
                (2, MeasurementState::Offline),
                (3, MeasurementState::Online),
                (5, MeasurementState::OnlineAndOffline),
            ]
        );
        assert!(status[1].1.offline() && status[3].1.offline() && !status[2].1.offline());
    }

    #[test]
    fn request_frames_match_the_sdk_example() {
        // SDK: listing /U/0/ -> 02 09 00 08 00 12 05 2F 55 2F 30 2F.
        let frames = psftp_request_frames(PftpCommand::Get, "/U/0/", 20);
        assert_eq!(frames.len(), 1);
        assert_eq!(hex::encode(&frames[0]), "020900080012052f552f302f");
        let remove = psftp_request_frames(PftpCommand::Remove, "/U/0/20240102/R/050607/", 20);
        assert_eq!(remove[0][0], 0x06); // first of several: more, next 0, seq 0
        assert_eq!(remove[1][0], 0x13); // second: next 1, seq 1
        let joined: Vec<u8> = remove.iter().flat_map(|f| f[1..].to_vec()).collect();
        assert_eq!(joined[2..5], [0x08, 0x03, 0x12]);
        assert_eq!(remove.last().unwrap()[0] & 0x06, 0x02);
    }

    #[test]
    fn assembler_joins_frames_and_reports_errors() {
        let mut assembler = PftpResponseAssembler::default();
        assert_eq!(assembler.push(&[0x06, 1, 2]).unwrap(), None);
        assert_eq!(assembler.push(&[0x17, 3]).unwrap(), None);
        assert_eq!(
            assembler.push(&[0x23, 4]).unwrap(),
            Some(PftpResponse::Data(vec![1, 2, 3, 4]))
        );
        let mut error = PftpResponseAssembler::default();
        assert_eq!(
            error.push(&[0x00, 0x67, 0x00]).unwrap(),
            Some(PftpResponse::Error(103))
        );
        let mut empty = PftpResponseAssembler::default();
        assert_eq!(
            empty.push(&[0x00, 0x00, 0x00]).unwrap(),
            Some(PftpResponse::Data(Vec::new()))
        );
        let mut bad = PftpResponseAssembler::default();
        assert!(bad.push(&[0x16, 1]).is_err()); // wrong sequence for a first frame
        assert!(PftpResponseAssembler::default().push(&[]).is_err());
    }

    fn entry(name: &str, size: u64) -> Vec<u8> {
        let mut out = vec![0x0a];
        push_varint(&mut out, name.len() as u64);
        out.extend_from_slice(name.as_bytes());
        out.push(0x10);
        push_varint(&mut out, size);
        out.extend_from_slice(&[0x1a, 0x02, 0x08, 0x01]); // created: skipped
        out
    }

    #[test]
    fn directory_listing_decodes_names_and_sizes() {
        let mut dir = Vec::new();
        for (name, size) in [("20240102/", 0u64), ("ACC0.REC", 300_000)] {
            let e = entry(name, size);
            dir.push(0x0a);
            push_varint(&mut dir, e.len() as u64);
            dir.extend_from_slice(&e);
        }
        let entries = parse_directory(&dir).unwrap();
        assert_eq!(entries[0].name, "20240102/");
        assert_eq!(entries[1].size, 300_000);
        assert!(parse_directory(&[0x0a, 0x05, 0x0a]).is_err());
    }

    #[test]
    fn recording_parts_group_and_order_split_files() {
        let text = "\
120 /U/0/20240102/R/030405/ACC1.REC
4096 /U/0/20240102/R/030405/ACC0.REC
0 /U/0/20240102/R/030405/PPG.REC
900 /U/0/20240102/R/030405/PPG.REC
55 /SYS/OTHER.TXT
";
        let parts = recording_parts(parse_pmdfiles_txt(text));
        let paths: Vec<&str> = parts.iter().map(|p| p.path.as_str()).collect();
        assert_eq!(
            paths,
            [
                "/U/0/20240102/R/030405/ACC0.REC",
                "/U/0/20240102/R/030405/ACC1.REC",
                "/U/0/20240102/R/030405/PPG.REC",
            ]
        );
        assert_eq!(
            parts[1].recording_key(),
            Some(("20240102".into(), "030405".into(), "ACC".into()))
        );
        assert_eq!(parts[1].part_index(), 1);
    }

    pub(crate) fn synthetic_rec(frames: &[Vec<u8>]) -> Vec<u8> {
        let mut out = vec![0u8];
        out.extend_from_slice(&REC_MAGIC);
        out.extend_from_slice(&1u32.to_le_bytes());
        out.extend_from_slice(&[0; 8]);
        let mut start = b"2024-01-02 03:04:05".to_vec();
        start.push(0);
        out.extend_from_slice(&start);
        let settings = [0x00, 0x01, 0x34, 0x00, 0x04, 0x01, 0x03];
        out.push(settings.len() as u8);
        out.extend_from_slice(&settings);
        out.push(0);
        for frame in frames {
            out.extend_from_slice(&(frame.len() as u16).to_le_bytes());
            out.extend_from_slice(frame);
        }
        out
    }

    #[test]
    fn rec_file_yields_online_format_frames() {
        let frame = |ts: u64| {
            let mut f = vec![0x02];
            f.extend_from_slice(&ts.to_le_bytes());
            f.push(0x01);
            f.extend_from_slice(&[1, 0, 2, 0, 3, 0]);
            f
        };
        let bytes = synthetic_rec(&[frame(10), frame(20)]);
        let rec = parse_rec(&bytes).unwrap();
        assert_eq!(rec.version, 1);
        assert_eq!(rec.start_time, "2024-01-02 03:04:05");
        assert_eq!(rec.settings[2], 0x34);
        assert_eq!(rec.frames, vec![frame(10), frame(20)]);

        let mut encrypted = bytes.clone();
        encrypted[0] = 2;
        assert!(parse_rec(&encrypted).is_err());
        assert!(parse_rec(&bytes[..bytes.len() - 3]).is_err());
        let mut bad_magic = bytes;
        bad_magic[1] = 0;
        assert!(parse_rec(&bad_magic).is_err());
    }
}
