//! Derive force curves, strokes and status rows from raw PM5 USB-HID transactions.
//!
//! The WAL keeps every CSAFE request/response; nothing here is canonical. The same
//! [`StrokeTracker`] decides stroke boundaries in the collector (to know when to read
//! STROKESTATS) and here, so archives regenerated from the WAL see the same strokes.
//!
//! The PM5 force-plot buffer is drain-on-read: every sample appears in exactly one reply, at
//! 64 Hz. A stroke starts with the first non-empty force-plot reply after an idle gap and ends
//! with the first empty reply more than [`STROKE_END_GAP_NS`] after the last force sample.

use crate::pm5::csafe::{
    FORCE_SAMPLE_PERIOD_NS, Pm5Command, StrokeStats, decode_forceplot, decode_u8, decode_u16,
    decode_u32_with_fraction, parse_frame,
};
use crate::wal::UsbHidTransactionBody;
use anyhow::{Context, Result};
use base64::Engine;
use serde::{Deserialize, Serialize};

/// Force-flow gap that ends a drive. Validated live on PM5 firmware 168.
pub const STROKE_END_GAP_NS: u64 = 250_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TrackerEvent {
    None,
    Started { stroke_index: u64 },
    Ended { stroke_index: u64 },
}

#[derive(Clone, Debug, Default)]
pub struct StrokeTracker {
    in_drive: bool,
    stroke_index: u64,
    last_data_monotonic_ns: u64,
}

impl StrokeTracker {
    pub fn observe_forceplot(&mut self, monotonic_ns: u64, new_samples: usize) -> TrackerEvent {
        if new_samples > 0 {
            self.last_data_monotonic_ns = monotonic_ns;
            if !self.in_drive {
                self.in_drive = true;
                self.stroke_index += 1;
                return TrackerEvent::Started {
                    stroke_index: self.stroke_index,
                };
            }
        } else if self.in_drive
            && monotonic_ns.saturating_sub(self.last_data_monotonic_ns) > STROKE_END_GAP_NS
        {
            self.in_drive = false;
            return TrackerEvent::Ended {
                stroke_index: self.stroke_index,
            };
        }
        TrackerEvent::None
    }

    /// End the current drive now (a STROKESTATS read is only issued after a drive ended).
    pub fn force_end(&mut self) -> Option<u64> {
        if self.in_drive {
            self.in_drive = false;
            Some(self.stroke_index)
        } else {
            None
        }
    }

    pub fn in_drive(&self) -> bool {
        self.in_drive
    }

    /// Nanoseconds since the last force sample, or `None` before the first.
    pub fn since_last_data_ns(&self, monotonic_ns: u64) -> Option<u64> {
        (self.stroke_index > 0).then(|| monotonic_ns.saturating_sub(self.last_data_monotonic_ns))
    }
}

/// One raw force-curve sample (raw PM units; 1 LSB is approximately 1 lbf, calibrated live).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pm5ForceRow {
    /// Host time when the reply carrying this sample was read.
    pub poll_unix_ns: i64,
    pub stroke_index: u64,
    pub sample_index_in_stroke: u32,
    /// `sample_index_in_stroke * 15.625 ms`: position on the PM's 64 Hz sample clock.
    pub offset_in_stroke_ns: u64,
    pub force_raw: u16,
}

/// The latest value of every polled scalar (raw PM integers).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pm5Scalars {
    pub power_w: Option<u16>,
    pub cadence_spm: Option<u16>,
    pub heart_rate_bpm: Option<u8>,
    pub drag_factor: Option<u8>,
    /// PM work time in 0.01 s, plus the PM's fractional byte (unit not specified).
    pub work_time_cs: Option<u32>,
    pub work_time_fraction: Option<u8>,
    /// PM work distance in 0.1 m, plus the PM's fractional byte (unit not specified).
    pub work_distance_dm: Option<u32>,
    pub work_distance_fraction: Option<u8>,
    pub workout_state: Option<u8>,
    pub stroke_state: Option<u8>,
}

impl Pm5Scalars {
    fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Pm5StrokeRow {
    pub stroke_index: u64,
    /// Host time of the reply carrying the first force sample.
    pub drive_start_unix_ns: i64,
    /// Host time of the reply carrying the last force sample.
    pub drive_last_force_unix_ns: i64,
    pub force_curve: Vec<u16>,
    pub curve_peak_raw: u16,
    pub stats: Option<StrokeStats>,
    pub stats_unix_ns: Option<i64>,
    /// Raw curve peak / PM peak force; about 1.0 when the curve is calibrated.
    pub calibration_raw_per_lbf: Option<f64>,
    /// Scalars last read before the drive ended.
    pub scalars: Pm5Scalars,
    /// False when the WAL segment ended before the drive did.
    pub complete: bool,
    /// True when the segment started while force was already flowing.
    pub starts_mid_drive: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pm5StatusRow {
    pub unix_ns: i64,
    pub tick_seq: u64,
    pub scalars: Pm5Scalars,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Pm5Derived {
    Force(Pm5ForceRow),
    Stroke(Pm5StrokeRow),
    Status(Pm5StatusRow),
}

/// A transaction as read back from the WAL.
#[derive(Clone, Copy, Debug)]
pub struct Pm5TransactionRef<'a> {
    pub collector_unix_ns: i64,
    pub collector_monotonic_ns: u64,
    pub body: &'a UsbHidTransactionBody,
}

#[derive(Debug)]
struct OpenStroke {
    row: Pm5StrokeRow,
}

#[derive(Debug, Default)]
pub struct Pm5Deriver {
    tracker: StrokeTracker,
    seen_forceplot: bool,
    current: Option<OpenStroke>,
    pending: Option<Pm5StrokeRow>,
    latest: Pm5Scalars,
    burst: Pm5Scalars,
    burst_tick: Option<(u64, i64)>,
    pub frame_errors: u64,
    pub timeouts: u64,
}

impl Pm5Deriver {
    pub fn new() -> Self {
        Self::default()
    }

    /// Feed the next transaction in WAL order and collect any rows it completes.
    pub fn push(&mut self, tx: Pm5TransactionRef<'_>, out: &mut Vec<Pm5Derived>) -> Result<()> {
        let Some(command) = Pm5Command::from_name(&tx.body.command) else {
            return Ok(());
        };
        let data = match tx.body.response_status.as_str() {
            "ok" => {
                let response = base64::engine::general_purpose::STANDARD
                    .decode(&tx.body.response_b64)
                    .context("decode usb_hid_transaction response")?;
                match parse_frame(&response) {
                    Ok(content) => command.response_data(&content).map(<[u8]>::to_vec),
                    Err(_) => {
                        self.frame_errors += 1;
                        None
                    }
                }
            }
            "timeout" => {
                self.timeouts += 1;
                None
            }
            _ => {
                self.frame_errors += 1;
                None
            }
        };

        if Pm5Command::STATUS_BURST.contains(&command) {
            self.push_scalar(command, tx, data.as_deref(), out);
            return Ok(());
        }
        self.flush_burst(out);
        match command {
            Pm5Command::ForcePlot => self.push_forceplot(tx, data.as_deref(), out),
            Pm5Command::StrokeStats => self.push_strokestats(tx, data.as_deref(), out),
            _ => {}
        }
        Ok(())
    }

    /// Emit everything still open: a cut drive (`complete == false`) and the last status burst.
    pub fn finish(&mut self, out: &mut Vec<Pm5Derived>) {
        self.flush_burst(out);
        if let Some(pending) = self.pending.take() {
            out.push(Pm5Derived::Stroke(pending));
        }
        if let Some(open) = self.current.take() {
            let mut row = open.row;
            row.complete = false;
            row.scalars = self.latest;
            out.push(Pm5Derived::Stroke(row));
        }
    }

    /// The stroke in progress, if any.
    #[cfg(test)]
    pub fn current_stroke(&self) -> Option<&Pm5StrokeRow> {
        self.current.as_ref().map(|open| &open.row)
    }

    #[cfg(test)]
    pub fn latest_scalars(&self) -> Pm5Scalars {
        self.latest
    }

    fn push_forceplot(
        &mut self,
        tx: Pm5TransactionRef<'_>,
        data: Option<&[u8]>,
        out: &mut Vec<Pm5Derived>,
    ) {
        let first_forceplot = !self.seen_forceplot;
        self.seen_forceplot = true;
        let samples = data.map(decode_forceplot).unwrap_or_default();
        match self
            .tracker
            .observe_forceplot(tx.collector_monotonic_ns, samples.len())
        {
            TrackerEvent::Started { stroke_index } => {
                if let Some(pending) = self.pending.take() {
                    out.push(Pm5Derived::Stroke(pending));
                }
                self.current = Some(OpenStroke {
                    row: Pm5StrokeRow {
                        stroke_index,
                        drive_start_unix_ns: tx.collector_unix_ns,
                        drive_last_force_unix_ns: tx.collector_unix_ns,
                        force_curve: Vec::new(),
                        curve_peak_raw: 0,
                        stats: None,
                        stats_unix_ns: None,
                        calibration_raw_per_lbf: None,
                        scalars: Pm5Scalars::default(),
                        complete: true,
                        starts_mid_drive: first_forceplot,
                    },
                });
            }
            TrackerEvent::Ended { .. } => self.end_drive(),
            TrackerEvent::None => {}
        }
        if samples.is_empty() {
            return;
        }
        let Some(open) = self.current.as_mut() else {
            return;
        };
        for sample in samples {
            let index = u32::try_from(open.row.force_curve.len()).unwrap_or(u32::MAX);
            out.push(Pm5Derived::Force(Pm5ForceRow {
                poll_unix_ns: tx.collector_unix_ns,
                stroke_index: open.row.stroke_index,
                sample_index_in_stroke: index,
                offset_in_stroke_ns: u64::from(index) * FORCE_SAMPLE_PERIOD_NS,
                force_raw: sample,
            }));
            open.row.force_curve.push(sample);
            open.row.curve_peak_raw = open.row.curve_peak_raw.max(sample);
        }
        open.row.drive_last_force_unix_ns = tx.collector_unix_ns;
    }

    fn end_drive(&mut self) {
        if let Some(open) = self.current.take() {
            let mut row = open.row;
            row.scalars = self.latest;
            self.pending = Some(row);
        }
    }

    fn push_strokestats(
        &mut self,
        tx: Pm5TransactionRef<'_>,
        data: Option<&[u8]>,
        out: &mut Vec<Pm5Derived>,
    ) {
        if self.tracker.force_end().is_some() {
            self.end_drive();
        }
        let Some(stats) = data.and_then(StrokeStats::parse) else {
            return;
        };
        if let Some(mut row) = self.pending.take() {
            row.calibration_raw_per_lbf = (stats.peak_force_centi_lbf > 0)
                .then(|| f64::from(row.curve_peak_raw) / stats.peak_force_lbf());
            row.stats = Some(stats);
            row.stats_unix_ns = Some(tx.collector_unix_ns);
            out.push(Pm5Derived::Stroke(row));
        }
    }

    fn push_scalar(
        &mut self,
        command: Pm5Command,
        tx: Pm5TransactionRef<'_>,
        data: Option<&[u8]>,
        out: &mut Vec<Pm5Derived>,
    ) {
        if self
            .burst_tick
            .is_some_and(|(tick, _)| tick != tx.body.tick_seq)
        {
            self.flush_burst(out);
        }
        if self.burst_tick.is_none() {
            self.burst_tick = Some((tx.body.tick_seq, tx.collector_unix_ns));
        }
        let Some(data) = data else {
            return;
        };
        let (latest, burst) = (&mut self.latest, &mut self.burst);
        match command {
            Pm5Command::Power => set(&mut latest.power_w, &mut burst.power_w, decode_u16(data)),
            Pm5Command::Cadence => set(
                &mut latest.cadence_spm,
                &mut burst.cadence_spm,
                decode_u16(data),
            ),
            Pm5Command::HeartRate => set(
                &mut latest.heart_rate_bpm,
                &mut burst.heart_rate_bpm,
                decode_u8(data),
            ),
            Pm5Command::DragFactor => set(
                &mut latest.drag_factor,
                &mut burst.drag_factor,
                decode_u8(data),
            ),
            Pm5Command::WorkTime => {
                if let Some((value, fraction)) = decode_u32_with_fraction(data) {
                    set(
                        &mut latest.work_time_cs,
                        &mut burst.work_time_cs,
                        Some(value),
                    );
                    set(
                        &mut latest.work_time_fraction,
                        &mut burst.work_time_fraction,
                        fraction,
                    );
                }
            }
            Pm5Command::WorkDistance => {
                if let Some((value, fraction)) = decode_u32_with_fraction(data) {
                    set(
                        &mut latest.work_distance_dm,
                        &mut burst.work_distance_dm,
                        Some(value),
                    );
                    set(
                        &mut latest.work_distance_fraction,
                        &mut burst.work_distance_fraction,
                        fraction,
                    );
                }
            }
            Pm5Command::WorkoutState => set(
                &mut latest.workout_state,
                &mut burst.workout_state,
                decode_u8(data),
            ),
            Pm5Command::StrokeState => set(
                &mut latest.stroke_state,
                &mut burst.stroke_state,
                decode_u8(data),
            ),
            _ => {}
        }
    }

    fn flush_burst(&mut self, out: &mut Vec<Pm5Derived>) {
        if let Some((tick_seq, unix_ns)) = self.burst_tick.take() {
            let scalars = std::mem::take(&mut self.burst);
            if !scalars.is_empty() {
                out.push(Pm5Derived::Status(Pm5StatusRow {
                    unix_ns,
                    tick_seq,
                    scalars,
                }));
            }
        }
    }
}

fn set<T: Copy>(latest: &mut Option<T>, burst: &mut Option<T>, value: Option<T>) {
    if value.is_some() {
        *latest = value;
        *burst = value;
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::pm5::csafe::test_frames::*;
    use crate::pm5::csafe::{Pm5Command, trim_report};
    use uuid::Uuid;

    pub(crate) fn body(
        command: Pm5Command,
        tick: u64,
        response: Option<&[u8]>,
    ) -> UsbHidTransactionBody {
        let request = command.output_report().unwrap();
        let request = trim_report(&request).to_vec();
        let (status, response, read_len) = match response {
            Some(raw) => ("ok", trim_report(raw).to_vec(), raw.len()),
            None => ("timeout", Vec::new(), 0),
        };
        UsbHidTransactionBody {
            operation_id: Uuid::nil(),
            tick_seq: tick,
            command: command.name().to_string(),
            report_id: command.report().0,
            request_monotonic_ns: 0,
            request_b64: base64::engine::general_purpose::STANDARD.encode(&request),
            request_len: request.len() as u32,
            response_status: status.to_string(),
            response_b64: base64::engine::general_purpose::STANDARD.encode(&response),
            response_len: response.len() as u32,
            response_read_len: read_len as u32,
            suppressed_identical_before: 0,
        }
    }

    struct Feed {
        deriver: Pm5Deriver,
        out: Vec<Pm5Derived>,
        mono_ms: u64,
        tick: u64,
    }

    impl Feed {
        fn new() -> Self {
            Self {
                deriver: Pm5Deriver::new(),
                out: Vec::new(),
                mono_ms: 0,
                tick: 0,
            }
        }

        fn send(&mut self, step_ms: u64, body: UsbHidTransactionBody) {
            self.mono_ms += step_ms;
            let tx = Pm5TransactionRef {
                collector_unix_ns: 1_000_000_000_000 + (self.mono_ms as i64) * 1_000_000,
                collector_monotonic_ns: self.mono_ms * 1_000_000,
                body: &body,
            };
            self.deriver.push(tx, &mut self.out).unwrap();
        }

        fn force(&mut self, step_ms: u64, samples: &[u16]) {
            self.tick += 1;
            let tick = self.tick;
            self.send(
                step_ms,
                body(Pm5Command::ForcePlot, tick, Some(&forceplot_reply(samples))),
            );
        }

        fn strokes(&self) -> Vec<&Pm5StrokeRow> {
            self.out
                .iter()
                .filter_map(|row| match row {
                    Pm5Derived::Stroke(row) => Some(row),
                    _ => None,
                })
                .collect()
        }
    }

    #[test]
    fn tracker_starts_and_ends_on_force_gap() {
        let mut tracker = StrokeTracker::default();
        assert_eq!(tracker.since_last_data_ns(5), None);
        assert_eq!(tracker.observe_forceplot(0, 0), TrackerEvent::None);
        assert_eq!(
            tracker.observe_forceplot(10, 3),
            TrackerEvent::Started { stroke_index: 1 }
        );
        assert_eq!(tracker.observe_forceplot(20, 2), TrackerEvent::None);
        assert_eq!(
            tracker.observe_forceplot(20 + STROKE_END_GAP_NS, 0),
            TrackerEvent::None
        );
        assert!(tracker.in_drive());
        assert_eq!(
            tracker.observe_forceplot(21 + STROKE_END_GAP_NS, 0),
            TrackerEvent::Ended { stroke_index: 1 }
        );
        assert_eq!(tracker.force_end(), None);
        tracker.observe_forceplot(1_000_000_000, 1);
        assert_eq!(tracker.since_last_data_ns(1_000_000_005), Some(5));
        assert_eq!(tracker.force_end(), Some(2));
    }

    #[test]
    fn assembles_whole_curve_and_attaches_strokestats() {
        let mut feed = Feed::new();
        feed.force(50, &[]);
        feed.force(50, &[10, 40, 90]);
        feed.force(50, &[130, 120]);
        feed.force(50, &[60, 5]);
        for _ in 0..6 {
            feed.force(50, &[]);
        }
        let stats = sample_stats(7, 13_000);
        feed.send(
            10,
            body(
                Pm5Command::StrokeStats,
                feed.tick,
                Some(&strokestats_reply(&stats)),
            ),
        );
        let strokes = feed.strokes();
        assert_eq!(strokes.len(), 1);
        let stroke = strokes[0];
        assert_eq!(stroke.force_curve, vec![10, 40, 90, 130, 120, 60, 5]);
        assert_eq!(stroke.curve_peak_raw, 130);
        assert_eq!(stroke.stats, Some(stats));
        assert!(stroke.complete);
        assert!(!stroke.starts_mid_drive);
        assert!((stroke.calibration_raw_per_lbf.unwrap() - 1.0).abs() < 1e-9);
        let forces: Vec<_> = feed
            .out
            .iter()
            .filter_map(|row| match row {
                Pm5Derived::Force(row) => Some(row),
                _ => None,
            })
            .collect();
        assert_eq!(forces.len(), 7);
        assert_eq!(forces[6].sample_index_in_stroke, 6);
        assert_eq!(forces[6].offset_in_stroke_ns, 6 * FORCE_SAMPLE_PERIOD_NS);
        assert_eq!(stroke.drive_start_unix_ns, forces[0].poll_unix_ns);
        assert_eq!(stroke.drive_last_force_unix_ns, forces[6].poll_unix_ns);
    }

    #[test]
    fn strokestats_ends_an_unfinished_drive_and_missing_stats_still_emit() {
        let mut feed = Feed::new();
        feed.force(50, &[]);
        feed.force(50, &[5, 6]);
        // Collector read STROKESTATS before this replay saw the closing empty poll.
        let stats = sample_stats(1, 600);
        feed.send(
            10,
            body(
                Pm5Command::StrokeStats,
                feed.tick,
                Some(&strokestats_reply(&stats)),
            ),
        );
        assert_eq!(feed.strokes().len(), 1);
        // Second stroke: STROKESTATS timed out, so the stroke is emitted when the next starts.
        feed.force(500, &[7]);
        for _ in 0..7 {
            feed.force(50, &[]);
        }
        feed.send(10, body(Pm5Command::StrokeStats, feed.tick, None));
        assert_eq!(feed.strokes().len(), 1);
        feed.force(500, &[8]);
        let strokes = feed.strokes();
        assert_eq!(strokes.len(), 2);
        assert_eq!(strokes[1].stats, None);
        assert_eq!(strokes[1].calibration_raw_per_lbf, None);
        assert_eq!(feed.deriver.timeouts, 1);
        // The third stroke is still in progress; finish() emits it as incomplete.
        assert_eq!(feed.deriver.current_stroke().unwrap().stroke_index, 3);
        feed.deriver.finish(&mut feed.out);
        let strokes = feed.strokes();
        assert_eq!(strokes.len(), 3);
        assert!(!strokes[2].complete);
    }

    #[test]
    fn segment_starting_mid_drive_is_flagged() {
        let mut feed = Feed::new();
        feed.force(50, &[300, 200]);
        feed.deriver.finish(&mut feed.out);
        let strokes = feed.strokes();
        assert!(strokes[0].starts_mid_drive);
        assert!(!strokes[0].complete);
    }

    #[test]
    fn groups_scalars_by_tick_into_status_rows_and_tags_strokes() {
        let mut feed = Feed::new();
        let replies = [
            (Pm5Command::Power, vec![0xC8, 0x00, 0x58]),
            (Pm5Command::Cadence, vec![24, 0, 0x54]),
            (Pm5Command::HeartRate, vec![150]),
            (Pm5Command::DragFactor, vec![120]),
            (Pm5Command::WorkTime, vec![0x10, 0x27, 0, 0, 3]),
            (Pm5Command::WorkDistance, vec![0xE8, 0x03, 0, 0, 1]),
            (Pm5Command::WorkoutState, vec![1]),
            (Pm5Command::StrokeState, vec![2]),
        ];
        for (command, data) in &replies {
            feed.send(5, body(*command, 1, Some(&reply(*command, data))));
        }
        // A scalar from another tick closes the first burst.
        feed.send(
            5,
            body(
                Pm5Command::Power,
                2,
                Some(&reply(Pm5Command::Power, &[0x2C, 0x01, 0x58])),
            ),
        );
        feed.send(5, body(Pm5Command::HeartRate, 2, None));
        feed.force(5, &[50]);
        for _ in 0..7 {
            feed.force(50, &[]);
        }
        feed.deriver.finish(&mut feed.out);
        let statuses: Vec<_> = feed
            .out
            .iter()
            .filter_map(|row| match row {
                Pm5Derived::Status(row) => Some(row),
                _ => None,
            })
            .collect();
        assert_eq!(statuses.len(), 2);
        let first = statuses[0].scalars;
        assert_eq!(first.power_w, Some(200));
        assert_eq!(first.cadence_spm, Some(24));
        assert_eq!(first.heart_rate_bpm, Some(150));
        assert_eq!(first.drag_factor, Some(120));
        assert_eq!(first.work_time_cs, Some(10_000));
        assert_eq!(first.work_time_fraction, Some(3));
        assert_eq!(first.work_distance_dm, Some(1_000));
        assert_eq!(first.work_distance_fraction, Some(1));
        assert_eq!(first.workout_state, Some(1));
        assert_eq!(first.stroke_state, Some(2));
        assert_eq!(statuses[1].tick_seq, 2);
        assert_eq!(statuses[1].scalars.power_w, Some(300));
        assert_eq!(statuses[1].scalars.heart_rate_bpm, None);
        let stroke = feed.strokes()[0];
        assert_eq!(stroke.scalars.power_w, Some(300));
        assert_eq!(stroke.scalars.heart_rate_bpm, Some(150));
        assert_eq!(feed.deriver.latest_scalars().drag_factor, Some(120));
    }

    #[test]
    fn counts_bad_frames_and_ignores_unknown_commands() {
        let mut feed = Feed::new();
        let mut bad = body(Pm5Command::ForcePlot, 1, Some(&forceplot_reply(&[1])));
        bad.response_b64 =
            base64::engine::general_purpose::STANDARD.encode([1u8, 0xF1, 0x10, 0xF2]);
        bad.response_len = 4;
        feed.send(5, bad);
        let mut odd = body(Pm5Command::ForcePlot, 1, None);
        odd.response_status = "frame_error".to_string();
        feed.send(5, odd);
        let mut unknown = body(Pm5Command::Power, 1, None);
        unknown.command = "future_command".to_string();
        feed.send(5, unknown);
        feed.send(
            5,
            body(
                Pm5Command::Serial,
                1,
                Some(&reply(Pm5Command::Serial, b"1")),
            ),
        );
        assert_eq!(feed.deriver.frame_errors, 2);
        assert!(feed.out.is_empty());
    }
}
