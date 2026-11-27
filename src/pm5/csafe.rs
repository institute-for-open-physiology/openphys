//! CSAFE framing and Concept2 PM5 response decoding over USB-HID.
//!
//! A CSAFE standard frame is `0xF1`, contents, a one-byte XOR checksum and `0xF2`. Contents and
//! checksum are byte-stuffed (`0xF0..=0xF3` becomes `0xF3`, `b & 0x03`); the start/stop flags are
//! never stuffed. The PM5 HID output report is `[report_id, F1, stuffed(contents + checksum), F2]`
//! zero-padded to the report length, and macOS hidapi keeps the report id as byte 0 of input
//! reports too. Concept2 proprietary "get" commands are wrapped in `CSAFE_SETUSERCFG1` (`0x1A`).
//!
//! Sources: Concept2 *PM CSAFE Communication Definition* (rev 0.27), the PyRow family of USB
//! implementations, and live verification against PM5 firmware 168 (see `docs/concept2_pm5.md`).

use anyhow::{Result, anyhow, bail};

pub const CONCEPT2_USB_VENDOR_ID: u16 = 0x17a4;

/// 21-byte HID report: status, identity and scalar requests.
pub const REPORT_ID_SHORT: u8 = 0x01;
pub const REPORT_LEN_SHORT: usize = 21;
/// 121-byte HID report: needed for force-plot and stroke-statistics replies.
pub const REPORT_ID_LONG: u8 = 0x02;
pub const REPORT_LEN_LONG: usize = 121;

const FRAME_START_STD: u8 = 0xF1;
const FRAME_START_EXT: u8 = 0xF0;
const FRAME_STOP: u8 = 0xF2;
const FRAME_STUFF: u8 = 0xF3;

const CMD_GETSTATUS: u8 = 0x80;
const CMD_GETVERSION: u8 = 0x91;
const CMD_GETSERIAL: u8 = 0x94;
const CMD_GETCADENCE: u8 = 0xA7;
const CMD_GETHRCUR: u8 = 0xB0;
const CMD_GETPOWER: u8 = 0xB4;
const WRAP_SETUSERCFG1: u8 = 0x1A;
const PM_GET_FORCEPLOTDATA: u8 = 0x6B;
const PM_GET_STROKESTATS: u8 = 0x6E;
const PM_GET_WORKOUTSTATE: u8 = 0x8D;
const PM_GET_WORKTIME: u8 = 0xA0;
const PM_GET_WORKDISTANCE: u8 = 0xA3;
const PM_GET_STROKESTATE: u8 = 0xBF;
const PM_GET_DRAGFACTOR: u8 = 0xC1;

/// Bytes requested per force-plot read: up to 16 little-endian u16 samples.
pub const FORCEPLOT_BLOCK_LEN: u8 = 0x20;
/// The PM samples drive force at 64 Hz.
pub const FORCE_SAMPLE_PERIOD_NS: u64 = 15_625_000;

/// The requests the collector issues. Names are stored in the WAL (`usb_hid_transaction.command`)
/// and must stay stable.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Pm5Command {
    Status,
    Serial,
    Version,
    ForcePlot,
    StrokeStats,
    Power,
    Cadence,
    HeartRate,
    DragFactor,
    WorkTime,
    WorkDistance,
    WorkoutState,
    StrokeState,
}

impl Pm5Command {
    pub const ALL: [Self; 13] = [
        Self::Status,
        Self::Serial,
        Self::Version,
        Self::ForcePlot,
        Self::StrokeStats,
        Self::Power,
        Self::Cadence,
        Self::HeartRate,
        Self::DragFactor,
        Self::WorkTime,
        Self::WorkDistance,
        Self::WorkoutState,
        Self::StrokeState,
    ];

    /// Scalars read once per status period, in the order the collector issues them.
    pub const STATUS_BURST: [Self; 8] = [
        Self::Power,
        Self::Cadence,
        Self::HeartRate,
        Self::DragFactor,
        Self::WorkTime,
        Self::WorkDistance,
        Self::WorkoutState,
        Self::StrokeState,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::Status => "status",
            Self::Serial => "serial",
            Self::Version => "version",
            Self::ForcePlot => "forceplot",
            Self::StrokeStats => "strokestats",
            Self::Power => "power",
            Self::Cadence => "cadence",
            Self::HeartRate => "heart_rate",
            Self::DragFactor => "drag_factor",
            Self::WorkTime => "work_time",
            Self::WorkDistance => "work_distance",
            Self::WorkoutState => "workout_state",
            Self::StrokeState => "stroke_state",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|command| command.name() == name)
    }

    pub fn report(self) -> (u8, usize) {
        match self {
            Self::ForcePlot | Self::StrokeStats => (REPORT_ID_LONG, REPORT_LEN_LONG),
            _ => (REPORT_ID_SHORT, REPORT_LEN_SHORT),
        }
    }

    /// Unframed CSAFE command contents.
    pub fn contents(self) -> Vec<u8> {
        match self {
            Self::Status => vec![CMD_GETSTATUS],
            Self::Serial => vec![CMD_GETSERIAL],
            Self::Version => vec![CMD_GETVERSION],
            Self::Power => vec![CMD_GETPOWER],
            Self::Cadence => vec![CMD_GETCADENCE],
            Self::HeartRate => vec![CMD_GETHRCUR],
            Self::ForcePlot => vec![
                WRAP_SETUSERCFG1,
                0x03,
                PM_GET_FORCEPLOTDATA,
                0x01,
                FORCEPLOT_BLOCK_LEN,
            ],
            Self::StrokeStats => vec![WRAP_SETUSERCFG1, 0x02, PM_GET_STROKESTATS, 0x00],
            _ => vec![WRAP_SETUSERCFG1, 0x01, self.wrapped_code().unwrap_or(0)],
        }
    }

    fn wrapped_code(self) -> Option<u8> {
        match self {
            Self::ForcePlot => Some(PM_GET_FORCEPLOTDATA),
            Self::StrokeStats => Some(PM_GET_STROKESTATS),
            Self::DragFactor => Some(PM_GET_DRAGFACTOR),
            Self::WorkTime => Some(PM_GET_WORKTIME),
            Self::WorkDistance => Some(PM_GET_WORKDISTANCE),
            Self::WorkoutState => Some(PM_GET_WORKOUTSTATE),
            Self::StrokeState => Some(PM_GET_STROKESTATE),
            _ => None,
        }
    }

    fn standard_code(self) -> Option<u8> {
        match self {
            Self::Serial => Some(CMD_GETSERIAL),
            Self::Version => Some(CMD_GETVERSION),
            Self::Power => Some(CMD_GETPOWER),
            Self::Cadence => Some(CMD_GETCADENCE),
            Self::HeartRate => Some(CMD_GETHRCUR),
            _ => None,
        }
    }

    pub fn output_report(self) -> Result<Vec<u8>> {
        let (report_id, len) = self.report();
        build_report(report_id, len, &self.contents())
    }

    /// The data bytes answering this command inside parsed frame contents.
    pub fn response_data(self, content: &[u8]) -> Option<&[u8]> {
        if let Some(code) = self.wrapped_code() {
            wrapped_data(content, code)
        } else if let Some(code) = self.standard_code() {
            cmd_data(content, code)
        } else {
            // GETSTATUS has no data field; the status byte itself is the answer.
            content.first().map(std::slice::from_ref)
        }
    }
}

/// Build a full HID output report: `[report_id, F1, stuffed(contents + xor), F2, 0 pad...]`.
pub fn build_report(report_id: u8, total_len: usize, contents: &[u8]) -> Result<Vec<u8>> {
    let checksum = contents.iter().fold(0u8, |acc, byte| acc ^ byte);
    let mut out = Vec::with_capacity(total_len);
    out.push(report_id);
    out.push(FRAME_START_STD);
    for &byte in contents.iter().chain(std::iter::once(&checksum)) {
        if (0xF0..=0xF3).contains(&byte) {
            out.push(FRAME_STUFF);
            out.push(byte & 0x03);
        } else {
            out.push(byte);
        }
    }
    out.push(FRAME_STOP);
    if out.len() > total_len {
        bail!(
            "CSAFE frame needs {} bytes but the HID report holds {total_len}",
            out.len()
        );
    }
    out.resize(total_len, 0);
    Ok(out)
}

/// Parse an HID input report into CSAFE contents (status byte first, checksum removed).
pub fn parse_frame(report: &[u8]) -> Result<Vec<u8>> {
    if report.len() < 4 {
        bail!("short report ({} bytes)", report.len());
    }
    let mut index = 1; // report id
    let extended = match report[index] {
        FRAME_START_STD => false,
        FRAME_START_EXT => true,
        other => bail!("no CSAFE start flag (got 0x{other:02x})"),
    };
    index += 1;
    if extended {
        index += 2; // destination and source addresses
    }
    let stop = report
        .iter()
        .skip(index)
        .position(|&byte| byte == FRAME_STOP)
        .map(|offset| index + offset)
        .ok_or_else(|| anyhow!("no CSAFE stop flag"))?;
    let mut content = Vec::with_capacity(stop.saturating_sub(index));
    let mut stuffed = report[index..stop].iter();
    while let Some(&byte) = stuffed.next() {
        if byte == FRAME_STUFF {
            let low = stuffed
                .next()
                .ok_or_else(|| anyhow!("truncated stuffing escape"))?;
            content.push(0xF0 | (low & 0x03));
        } else {
            content.push(byte);
        }
    }
    if content.is_empty() {
        bail!("empty frame");
    }
    let xor = content.iter().fold(0u8, |acc, byte| acc ^ byte);
    if xor != 0 {
        bail!("checksum mismatch (xor=0x{xor:02x})");
    }
    content.pop();
    Ok(content)
}

/// The prefix of an HID report up to and including the first CSAFE stop flag after the start
/// flag; the whole report when there is none. This is what the WAL keeps of each report.
pub fn trim_report(report: &[u8]) -> &[u8] {
    report
        .iter()
        .enumerate()
        .skip(2)
        .find(|(_, byte)| **byte == FRAME_STOP)
        .map(|(index, _)| &report[..=index])
        .unwrap_or(report)
}

/// Data bytes of a top-level command in the response: the bytes after `[cmd, len]`.
fn cmd_data(content: &[u8], cmd: u8) -> Option<&[u8]> {
    let mut index = 1;
    while index + 1 < content.len() {
        if content[index] == cmd {
            let len = usize::from(content[index + 1]);
            let start = index + 2;
            return content.get(start..(start + len).min(content.len()));
        }
        index += 1;
    }
    None
}

/// Data bytes of a proprietary command inside `[0x1A, wrap_len, inner_cmd, inner_len, data...]`.
fn wrapped_data(content: &[u8], inner_cmd: u8) -> Option<&[u8]> {
    let mut index = 1;
    while index + 1 < content.len() {
        if content[index] == WRAP_SETUSERCFG1 {
            let wrap_len = usize::from(content[index + 1]);
            let wrap_start = index + 2;
            let wrap = content.get(wrap_start..(wrap_start + wrap_len).min(content.len()))?;
            if wrap.len() >= 2 && wrap[0] == inner_cmd {
                let inner_len = usize::from(wrap[1]);
                return wrap.get(2..(2 + inner_len).min(wrap.len()));
            }
            index = wrap_start + wrap_len;
        } else {
            index += 1;
        }
    }
    None
}

fn u16le(data: &[u8], offset: usize) -> Option<u16> {
    data.get(offset..offset + 2)
        .map(|bytes| u16::from_le_bytes([bytes[0], bytes[1]]))
}

fn u32le(data: &[u8], offset: usize) -> Option<u32> {
    data.get(offset..offset + 4)
        .map(|bytes| u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
}

/// New force samples from one drain-on-read force-plot reply. The reply always carries the whole
/// 32-byte block, but only the first `count` bytes are fresh; the rest is stale buffer content.
pub fn decode_forceplot(data: &[u8]) -> Vec<u16> {
    let Some((&count, block)) = data.split_first() else {
        return Vec::new();
    };
    let valid = usize::from(count).min(block.len()) & !1;
    block[..valid]
        .chunks_exact(2)
        .map(|pair| u16::from_le_bytes([pair[0], pair[1]]))
        .collect()
}

/// True when a force-plot reply returned a full block, so more samples may still be buffered.
pub fn forceplot_block_full(data: &[u8]) -> bool {
    data.first().copied().unwrap_or(0) >= FORCEPLOT_BLOCK_LEN
}

/// CSAFE_PM_GET_STROKESTATS (`0x6E`). The specification labels the fields big-endian, but PM5
/// firmware returns little-endian; this was verified against the calibrated force-curve peak and the
/// work = power x period identity. Raw integer units are kept; see the accessors for scaling.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StrokeStats {
    /// Stroke distance, 0.01 m.
    pub stroke_distance_cm: u16,
    /// Drive time, 0.01 s.
    pub drive_time_cs: u8,
    /// Recovery time, 0.01 s.
    pub recovery_time_cs: u16,
    /// Drive length, 0.01 m.
    pub drive_length_cm: u8,
    /// PM drive counter.
    pub stroke_count: u16,
    /// Peak drive force, 0.01 lbf.
    pub peak_force_centi_lbf: u16,
    /// Impulse drive force, 0.01 lbf.s.
    pub impulse_centi_lbf_s: u16,
    /// Average drive force, 0.01 lbf.
    pub avg_force_centi_lbf: u16,
    /// Work per stroke, J.
    pub work_j: u16,
}

impl StrokeStats {
    pub fn parse(data: &[u8]) -> Option<Self> {
        Some(Self {
            stroke_distance_cm: u16le(data, 0)?,
            drive_time_cs: *data.get(2)?,
            recovery_time_cs: u16le(data, 3)?,
            drive_length_cm: *data.get(5)?,
            stroke_count: u16le(data, 6)?,
            peak_force_centi_lbf: u16le(data, 8)?,
            impulse_centi_lbf_s: u16le(data, 10)?,
            avg_force_centi_lbf: u16le(data, 12)?,
            work_j: u16le(data, 14)?,
        })
    }

    pub fn peak_force_lbf(&self) -> f64 {
        f64::from(self.peak_force_centi_lbf) / 100.0
    }
}

/// PM5 version block: manufacturer, class id, model, hardware and software revisions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Pm5Version {
    pub model: u8,
    pub hardware_revision: u16,
    pub software_revision: u16,
}

impl Pm5Version {
    pub fn parse(data: &[u8]) -> Option<Self> {
        Some(Self {
            model: *data.get(2)?,
            hardware_revision: u16le(data, 3)?,
            software_revision: u16le(data, 5)?,
        })
    }
}

pub fn decode_serial(data: &[u8]) -> String {
    String::from_utf8_lossy(data)
        .trim_end_matches('\0')
        .trim()
        .to_string()
}

pub fn decode_u16(data: &[u8]) -> Option<u16> {
    u16le(data, 0)
}

pub fn decode_u8(data: &[u8]) -> Option<u8> {
    data.first().copied()
}

/// Work time or work distance: a u32 count of the base unit (0.01 s or 0.1 m) followed by a
/// fractional byte whose unit the specification does not state. Both are kept raw.
pub fn decode_u32_with_fraction(data: &[u8]) -> Option<(u32, Option<u8>)> {
    Some((u32le(data, 0)?, data.get(4).copied()))
}

pub fn stroke_state_name(value: u8) -> &'static str {
    match value {
        0 => "waiting_for_wheel_min_speed",
        1 => "waiting_for_wheel_accelerate",
        2 => "driving",
        3 => "dwelling_after_drive",
        4 => "recovery",
        _ => "unknown",
    }
}

#[cfg(test)]
pub(crate) mod test_frames {
    //! Synthetic PM5 replies, built with the same framing the device uses.

    use super::*;

    /// An HID input report answering `command` with `data`, padded to the report length.
    pub fn reply(command: Pm5Command, data: &[u8]) -> Vec<u8> {
        let (report_id, len) = command.report();
        let mut contents = vec![0x01]; // CSAFE status byte
        if let Some(code) = command.wrapped_code() {
            let mut inner = vec![code, u8::try_from(data.len()).expect("short data")];
            inner.extend_from_slice(data);
            contents.push(WRAP_SETUSERCFG1);
            contents.push(u8::try_from(inner.len()).expect("short wrap"));
            contents.extend(inner);
        } else if let Some(code) = command.standard_code() {
            contents.push(code);
            contents.push(u8::try_from(data.len()).expect("short data"));
            contents.extend_from_slice(data);
        }
        build_report(report_id, len, &contents).expect("reply fits")
    }

    pub fn forceplot_reply(samples: &[u16]) -> Vec<u8> {
        let mut data = vec![u8::try_from(samples.len() * 2).expect("<= 16 samples")];
        let mut block = [0u8; FORCEPLOT_BLOCK_LEN as usize];
        for (index, sample) in samples.iter().enumerate() {
            block[2 * index..2 * index + 2].copy_from_slice(&sample.to_le_bytes());
        }
        data.extend_from_slice(&block);
        reply(Pm5Command::ForcePlot, &data)
    }

    pub fn strokestats_reply(stats: &StrokeStats) -> Vec<u8> {
        let mut data = Vec::new();
        data.extend_from_slice(&stats.stroke_distance_cm.to_le_bytes());
        data.push(stats.drive_time_cs);
        data.extend_from_slice(&stats.recovery_time_cs.to_le_bytes());
        data.push(stats.drive_length_cm);
        data.extend_from_slice(&stats.stroke_count.to_le_bytes());
        data.extend_from_slice(&stats.peak_force_centi_lbf.to_le_bytes());
        data.extend_from_slice(&stats.impulse_centi_lbf_s.to_le_bytes());
        data.extend_from_slice(&stats.avg_force_centi_lbf.to_le_bytes());
        data.extend_from_slice(&stats.work_j.to_le_bytes());
        reply(Pm5Command::StrokeStats, &data)
    }

    pub fn sample_stats(stroke_count: u16, peak_force_centi_lbf: u16) -> StrokeStats {
        StrokeStats {
            stroke_distance_cm: 1_012,
            drive_time_cs: 64,
            recovery_time_cs: 141,
            drive_length_cm: 142,
            stroke_count,
            peak_force_centi_lbf,
            impulse_centi_lbf_s: 4_310,
            avg_force_centi_lbf: 6_734,
            work_j: 401,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::test_frames::*;
    use super::*;

    #[test]
    fn build_report_stuffs_flag_bytes_and_pads() {
        let report = build_report(REPORT_ID_SHORT, REPORT_LEN_SHORT, &[0xF1, 0x10]).unwrap();
        // checksum 0xF1 ^ 0x10 = 0xE1 is not stuffed; 0xF1 is.
        assert_eq!(&report[..7], &[0x01, 0xF1, 0xF3, 0x01, 0x10, 0xE1, 0xF2]);
        assert_eq!(report.len(), REPORT_LEN_SHORT);
        assert!(report[7..].iter().all(|byte| *byte == 0));
    }

    #[test]
    fn build_report_rejects_oversized_contents() {
        let err = build_report(REPORT_ID_SHORT, REPORT_LEN_SHORT, &[0u8; 40]).unwrap_err();
        assert!(err.to_string().contains("HID report holds 21"));
    }

    #[test]
    fn parse_frame_round_trips_stuffed_contents() {
        let contents = [0x81, 0xF0, 0xF2, 0xF3, 0x00, 0x7F];
        let report = build_report(REPORT_ID_LONG, REPORT_LEN_LONG, &contents).unwrap();
        assert_eq!(parse_frame(&report).unwrap(), contents);
    }

    #[test]
    fn parse_frame_reports_framing_errors() {
        assert!(
            parse_frame(&[1, 2])
                .unwrap_err()
                .to_string()
                .contains("short")
        );
        assert!(
            parse_frame(&[1, 0x00, 0, 0])
                .unwrap_err()
                .to_string()
                .contains("start")
        );
        assert!(
            parse_frame(&[1, 0xF1, 0x10, 0x10])
                .unwrap_err()
                .to_string()
                .contains("stop")
        );
        assert!(
            parse_frame(&[1, 0xF1, 0x10, 0x11, 0xF2])
                .unwrap_err()
                .to_string()
                .contains("checksum")
        );
        assert!(
            parse_frame(&[1, 0xF1, 0xF3, 0xF2])
                .unwrap_err()
                .to_string()
                .contains("escape")
        );
        assert!(
            parse_frame(&[1, 0xF1, 0xF2, 0x00])
                .unwrap_err()
                .to_string()
                .contains("empty")
        );
    }

    #[test]
    fn parse_frame_skips_extended_addresses() {
        let report = [0x01, 0xF0, 0xAA, 0xBB, 0x01, 0x01, 0xF2];
        assert_eq!(parse_frame(&report).unwrap(), vec![0x01]);
    }

    #[test]
    fn trim_report_keeps_through_stop_flag() {
        let report = forceplot_reply(&[1, 2]);
        let trimmed = trim_report(&report);
        assert_eq!(*trimmed.last().unwrap(), FRAME_STOP);
        assert!(trimmed.len() < report.len());
        assert_eq!(parse_frame(trimmed).unwrap(), parse_frame(&report).unwrap());
        assert_eq!(trim_report(&[0x01, 0x00, 0x00]), &[0x01, 0x00, 0x00]);
    }

    #[test]
    fn command_names_round_trip_and_reports_fit() {
        for command in Pm5Command::ALL {
            assert_eq!(Pm5Command::from_name(command.name()), Some(command));
            let report = command.output_report().unwrap();
            assert_eq!(report.len(), command.report().1);
            assert_eq!(parse_frame(&report).unwrap(), command.contents());
        }
        assert_eq!(Pm5Command::from_name("nope"), None);
    }

    #[test]
    fn decodes_forceplot_samples_and_full_block_flag() {
        let report = forceplot_reply(&[100, 0x0102, 65_535]);
        let content = parse_frame(&report).unwrap();
        let data = Pm5Command::ForcePlot.response_data(&content).unwrap();
        assert_eq!(decode_forceplot(data), vec![100, 0x0102, 65_535]);
        assert!(!forceplot_block_full(data));
        let full = forceplot_reply(&[7; 16]);
        let content = parse_frame(&full).unwrap();
        let data = Pm5Command::ForcePlot.response_data(&content).unwrap();
        assert_eq!(decode_forceplot(data).len(), 16);
        assert!(forceplot_block_full(data));
        assert!(decode_forceplot(&[]).is_empty());
        // An odd or oversized count is clamped to the bytes present.
        assert_eq!(decode_forceplot(&[9, 1, 0, 2, 0]), vec![1, 2]);
    }

    #[test]
    fn decodes_strokestats_little_endian() {
        let stats = sample_stats(42, 13_150);
        let content = parse_frame(&strokestats_reply(&stats)).unwrap();
        let data = Pm5Command::StrokeStats.response_data(&content).unwrap();
        let parsed = StrokeStats::parse(data).unwrap();
        assert_eq!(parsed, stats);
        assert!((parsed.peak_force_lbf() - 131.5).abs() < 1e-9);
        assert_eq!(StrokeStats::parse(&data[..10]), None);
    }

    #[test]
    fn decodes_scalar_and_identity_replies() {
        let content = parse_frame(&reply(Pm5Command::Power, &[0xC8, 0x00, 0x58])).unwrap();
        assert_eq!(
            decode_u16(Pm5Command::Power.response_data(&content).unwrap()),
            Some(200)
        );
        let content = parse_frame(&reply(Pm5Command::HeartRate, &[151])).unwrap();
        assert_eq!(
            decode_u8(Pm5Command::HeartRate.response_data(&content).unwrap()),
            Some(151)
        );
        let content = parse_frame(&reply(Pm5Command::DragFactor, &[118])).unwrap();
        assert_eq!(
            decode_u8(Pm5Command::DragFactor.response_data(&content).unwrap()),
            Some(118)
        );
        let content = parse_frame(&reply(
            Pm5Command::WorkTime,
            &[0x10, 0x27, 0x00, 0x00, 0x05],
        ))
        .unwrap();
        assert_eq!(
            decode_u32_with_fraction(Pm5Command::WorkTime.response_data(&content).unwrap()),
            Some((10_000, Some(5)))
        );
        let content = parse_frame(&reply(Pm5Command::Serial, b"000000001\0")).unwrap();
        assert_eq!(
            decode_serial(Pm5Command::Serial.response_data(&content).unwrap()),
            "000000001"
        );
        let content = parse_frame(&reply(
            Pm5Command::Version,
            &[22, 2, 5, 0x34, 0x12, 0xA8, 0x00],
        ))
        .unwrap();
        assert_eq!(
            Pm5Version::parse(Pm5Command::Version.response_data(&content).unwrap()),
            Some(Pm5Version {
                model: 5,
                hardware_revision: 0x1234,
                software_revision: 168
            })
        );
        let content = parse_frame(&reply(Pm5Command::Status, &[])).unwrap();
        assert_eq!(
            Pm5Command::Status.response_data(&content),
            Some(&[0x01][..])
        );
        // A reply for a different wrapped command does not answer this one.
        let content = parse_frame(&reply(Pm5Command::DragFactor, &[118])).unwrap();
        assert_eq!(Pm5Command::StrokeState.response_data(&content), None);
        assert_eq!(Pm5Command::Power.response_data(&content), None);
    }

    #[test]
    fn names_stroke_states() {
        assert_eq!(stroke_state_name(2), "driving");
        assert_eq!(stroke_state_name(4), "recovery");
        assert_eq!(stroke_state_name(0), "waiting_for_wheel_min_speed");
        assert_eq!(stroke_state_name(1), "waiting_for_wheel_accelerate");
        assert_eq!(stroke_state_name(3), "dwelling_after_drive");
        assert_eq!(stroke_state_name(9), "unknown");
    }
}
