//! Parquet streams for the Concept2 PM5 and the iHealth BP5S, derived from their WAL sources.
//!
//! | stream       | one row per                                   |
//! |--------------|-----------------------------------------------|
//! | `raw_usb`    | PM5 CSAFE request/response (raw bytes)        |
//! | `pm5_force`  | force-curve sample (64 Hz, raw PM units)      |
//! | `pm5_stroke` | stroke: whole force curve, STROKESTATS, scalars |
//! | `pm5_status` | scalar burst (power, rate, HR, drag, time, distance) |
//! | `bp_reading` | blood-pressure reading (measured or from memory) |
//! | `bp_wave`    | cuff pressure / 50 Hz pulse-channel sample    |

use crate::archive::{common_arrays, common_schema_fields, schema};
use crate::bp5s::derive::Bp5sDerived;
use crate::pm5::derive::{Pm5Derived, Pm5Scalars};
use crate::records::{Derived, RawUsbRecord, RecordMeta, SensorRecord};
use crate::wal::UsbHidTransactionBody;
use anyhow::{Context, Result, anyhow};
use arrow_array::builder::{ListBuilder, UInt16Builder};
use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Field};
use base64::Engine;
use std::sync::Arc;

fn meta_at(meta: &RecordMeta, unix_ns: i64) -> RecordMeta {
    let mut meta = meta.clone();
    meta.collector_unix_ns = u128::try_from(unix_ns).unwrap_or(0);
    meta
}

pub fn raw_usb_record(meta: &RecordMeta, body: &UsbHidTransactionBody) -> Result<SensorRecord> {
    let decode = |encoded: &str, label: &str| {
        base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .with_context(|| format!("decode usb_hid_transaction {label}"))
    };
    Ok(SensorRecord::RawUsb(RawUsbRecord {
        meta: meta.clone(),
        tick_seq: body.tick_seq,
        command: body.command.clone(),
        report_id: body.report_id,
        request_monotonic_ns: body.request_monotonic_ns,
        request: decode(&body.request_b64, "request")?,
        response_status: body.response_status.clone(),
        response: decode(&body.response_b64, "response")?,
        response_read_len: body.response_read_len,
        suppressed_identical_before: body.suppressed_identical_before,
    }))
}

/// PM5 rows to sensor records. Events and battery rows are handled by the caller.
pub fn pm5_record(meta: &RecordMeta, row: Pm5Derived) -> SensorRecord {
    match row {
        Pm5Derived::Force(row) => SensorRecord::Pm5Force(Derived {
            meta: meta_at(meta, row.poll_unix_ns),
            row,
        }),
        Pm5Derived::Stroke(row) => SensorRecord::Pm5Stroke(Derived {
            meta: meta_at(meta, row.drive_start_unix_ns),
            row,
        }),
        Pm5Derived::Status(row) => SensorRecord::Pm5Status(Derived {
            meta: meta_at(meta, row.unix_ns),
            row,
        }),
    }
}

/// BP5S rows that become their own streams; battery and events are returned for the caller.
pub enum Bp5sOutput {
    Record(SensorRecord),
    Battery {
        unix_ns: i64,
        percent: u8,
    },
    Event {
        unix_ns: i64,
        event: String,
        detail: String,
    },
}

pub fn bp5s_output(meta: &RecordMeta, row: Bp5sDerived) -> Bp5sOutput {
    match row {
        Bp5sDerived::Reading(row) => Bp5sOutput::Record(SensorRecord::BpReading(Derived {
            meta: meta_at(meta, row.unix_ns),
            row,
        })),
        Bp5sDerived::Wave(row) => Bp5sOutput::Record(SensorRecord::BpWave(Derived {
            meta: meta_at(meta, row.unix_ns),
            row,
        })),
        Bp5sDerived::Battery { unix_ns, percent } => Bp5sOutput::Battery { unix_ns, percent },
        Bp5sDerived::Event {
            unix_ns,
            event,
            detail,
        } => Bp5sOutput::Event {
            unix_ns,
            event,
            detail,
        },
    }
}

fn pick<'a, T>(
    records: &'a [SensorRecord],
    label: &str,
    f: impl Fn(&'a SensorRecord) -> Option<&'a T>,
) -> Result<Vec<&'a T>> {
    records
        .iter()
        .map(|record| f(record).ok_or_else(|| anyhow!("unexpected record in {label} batch")))
        .collect()
}

fn batch(
    records: &[SensorRecord],
    extra_fields: Vec<Field>,
    extra_arrays: Vec<ArrayRef>,
) -> Result<RecordBatch> {
    let mut fields = common_schema_fields();
    fields.extend(extra_fields);
    let mut arrays = common_arrays(records);
    arrays.extend(extra_arrays);
    Ok(RecordBatch::try_new(schema(fields), arrays)?)
}

fn col<A: arrow_array::Array + 'static>(array: A) -> ArrayRef {
    Arc::new(array)
}

pub fn raw_usb_batch(records: &[SensorRecord]) -> Result<RecordBatch> {
    let rows = pick(records, "raw_usb", |r| match r {
        SensorRecord::RawUsb(row) => Some(row),
        _ => None,
    })?;
    batch(
        records,
        vec![
            Field::new("tick_seq", DataType::UInt64, false),
            Field::new("command", DataType::Utf8, false),
            Field::new("report_id", DataType::UInt8, false),
            Field::new("request_monotonic_ns", DataType::UInt64, false),
            Field::new("request", DataType::Binary, false),
            Field::new("response_status", DataType::Utf8, false),
            Field::new("response", DataType::Binary, false),
            Field::new("response_read_len", DataType::UInt32, false),
            Field::new("suppressed_identical_before", DataType::UInt64, false),
        ],
        vec![
            col(UInt64Array::from_iter_values(
                rows.iter().map(|r| r.tick_seq),
            )),
            col(StringArray::from_iter_values(
                rows.iter().map(|r| r.command.as_str()),
            )),
            col(UInt8Array::from_iter_values(
                rows.iter().map(|r| r.report_id),
            )),
            col(UInt64Array::from_iter_values(
                rows.iter().map(|r| r.request_monotonic_ns),
            )),
            col(BinaryArray::from_iter_values(
                rows.iter().map(|r| r.request.as_slice()),
            )),
            col(StringArray::from_iter_values(
                rows.iter().map(|r| r.response_status.as_str()),
            )),
            col(BinaryArray::from_iter_values(
                rows.iter().map(|r| r.response.as_slice()),
            )),
            col(UInt32Array::from_iter_values(
                rows.iter().map(|r| r.response_read_len),
            )),
            col(UInt64Array::from_iter_values(
                rows.iter().map(|r| r.suppressed_identical_before),
            )),
        ],
    )
}

pub fn pm5_force_batch(records: &[SensorRecord]) -> Result<RecordBatch> {
    let rows = pick(records, "pm5_force", |r| match r {
        SensorRecord::Pm5Force(row) => Some(&row.row),
        _ => None,
    })?;
    batch(
        records,
        vec![
            Field::new("stroke_index", DataType::UInt64, false),
            Field::new("sample_index_in_stroke", DataType::UInt32, false),
            Field::new("offset_in_stroke_ns", DataType::UInt64, false),
            Field::new("force_raw", DataType::UInt16, false),
        ],
        vec![
            col(UInt64Array::from_iter_values(
                rows.iter().map(|r| r.stroke_index),
            )),
            col(UInt32Array::from_iter_values(
                rows.iter().map(|r| r.sample_index_in_stroke),
            )),
            col(UInt64Array::from_iter_values(
                rows.iter().map(|r| r.offset_in_stroke_ns),
            )),
            col(UInt16Array::from_iter_values(
                rows.iter().map(|r| r.force_raw),
            )),
        ],
    )
}

fn scalar_fields() -> Vec<Field> {
    vec![
        Field::new("power_w", DataType::UInt16, true),
        Field::new("cadence_spm", DataType::UInt16, true),
        Field::new("heart_rate_bpm", DataType::UInt8, true),
        Field::new("drag_factor", DataType::UInt8, true),
        Field::new("work_time_cs", DataType::UInt32, true),
        Field::new("work_time_fraction", DataType::UInt8, true),
        Field::new("work_distance_dm", DataType::UInt32, true),
        Field::new("work_distance_fraction", DataType::UInt8, true),
        Field::new("workout_state", DataType::UInt8, true),
        Field::new("stroke_state", DataType::UInt8, true),
    ]
}

fn scalar_arrays(scalars: &[&Pm5Scalars]) -> Vec<ArrayRef> {
    vec![
        col(scalars.iter().map(|s| s.power_w).collect::<UInt16Array>()),
        col(scalars
            .iter()
            .map(|s| s.cadence_spm)
            .collect::<UInt16Array>()),
        col(scalars
            .iter()
            .map(|s| s.heart_rate_bpm)
            .collect::<UInt8Array>()),
        col(scalars
            .iter()
            .map(|s| s.drag_factor)
            .collect::<UInt8Array>()),
        col(scalars
            .iter()
            .map(|s| s.work_time_cs)
            .collect::<UInt32Array>()),
        col(scalars
            .iter()
            .map(|s| s.work_time_fraction)
            .collect::<UInt8Array>()),
        col(scalars
            .iter()
            .map(|s| s.work_distance_dm)
            .collect::<UInt32Array>()),
        col(scalars
            .iter()
            .map(|s| s.work_distance_fraction)
            .collect::<UInt8Array>()),
        col(scalars
            .iter()
            .map(|s| s.workout_state)
            .collect::<UInt8Array>()),
        col(scalars
            .iter()
            .map(|s| s.stroke_state)
            .collect::<UInt8Array>()),
    ]
}

pub fn pm5_status_batch(records: &[SensorRecord]) -> Result<RecordBatch> {
    let rows = pick(records, "pm5_status", |r| match r {
        SensorRecord::Pm5Status(row) => Some(&row.row),
        _ => None,
    })?;
    let mut fields = vec![Field::new("tick_seq", DataType::UInt64, false)];
    fields.extend(scalar_fields());
    let mut arrays = vec![col(UInt64Array::from_iter_values(
        rows.iter().map(|r| r.tick_seq),
    ))];
    arrays.extend(scalar_arrays(
        &rows.iter().map(|r| &r.scalars).collect::<Vec<_>>(),
    ));
    batch(records, fields, arrays)
}

pub fn pm5_stroke_batch(records: &[SensorRecord]) -> Result<RecordBatch> {
    let rows = pick(records, "pm5_stroke", |r| match r {
        SensorRecord::Pm5Stroke(row) => Some(&row.row),
        _ => None,
    })?;
    let mut curves = ListBuilder::new(UInt16Builder::new());
    for row in &rows {
        curves.values().append_slice(&row.force_curve);
        curves.append(true);
    }
    let stats = |f: fn(&crate::pm5::csafe::StrokeStats) -> f64| {
        col(rows
            .iter()
            .map(|r| r.stats.as_ref().map(f))
            .collect::<Float64Array>())
    };
    let mut fields = vec![
        Field::new("stroke_index", DataType::UInt64, false),
        Field::new("drive_start_unix_ns", DataType::Int64, false),
        Field::new("drive_last_force_unix_ns", DataType::Int64, false),
        Field::new("n_force_samples", DataType::UInt32, false),
        Field::new("curve_peak_raw", DataType::UInt16, false),
        Field::new(
            "force_curve",
            DataType::List(Arc::new(Field::new("item", DataType::UInt16, true))),
            false,
        ),
        Field::new("complete", DataType::Boolean, false),
        Field::new("starts_mid_drive", DataType::Boolean, false),
        Field::new("calibration_raw_per_lbf", DataType::Float64, true),
        Field::new("stats_unix_ns", DataType::Int64, true),
        Field::new("pm_stroke_count", DataType::UInt16, true),
        Field::new("work_j", DataType::UInt16, true),
        Field::new("peak_force_lbf", DataType::Float64, true),
        Field::new("avg_force_lbf", DataType::Float64, true),
        Field::new("impulse_lbf_s", DataType::Float64, true),
        Field::new("drive_time_s", DataType::Float64, true),
        Field::new("recovery_time_s", DataType::Float64, true),
        Field::new("drive_length_m", DataType::Float64, true),
        Field::new("stroke_distance_m", DataType::Float64, true),
    ];
    fields.extend(scalar_fields());
    let mut arrays = vec![
        col(UInt64Array::from_iter_values(
            rows.iter().map(|r| r.stroke_index),
        )),
        col(Int64Array::from_iter_values(
            rows.iter().map(|r| r.drive_start_unix_ns),
        )),
        col(Int64Array::from_iter_values(
            rows.iter().map(|r| r.drive_last_force_unix_ns),
        )),
        col(UInt32Array::from_iter_values(rows.iter().map(|r| {
            u32::try_from(r.force_curve.len()).unwrap_or(u32::MAX)
        }))),
        col(UInt16Array::from_iter_values(
            rows.iter().map(|r| r.curve_peak_raw),
        )),
        Arc::new(curves.finish()) as ArrayRef,
        col(BooleanArray::from(
            rows.iter().map(|r| r.complete).collect::<Vec<_>>(),
        )),
        col(BooleanArray::from(
            rows.iter().map(|r| r.starts_mid_drive).collect::<Vec<_>>(),
        )),
        col(rows
            .iter()
            .map(|r| r.calibration_raw_per_lbf)
            .collect::<Float64Array>()),
        col(rows.iter().map(|r| r.stats_unix_ns).collect::<Int64Array>()),
        col(rows
            .iter()
            .map(|r| r.stats.map(|s| s.stroke_count))
            .collect::<UInt16Array>()),
        col(rows
            .iter()
            .map(|r| r.stats.map(|s| s.work_j))
            .collect::<UInt16Array>()),
        stats(|s| f64::from(s.peak_force_centi_lbf) / 100.0),
        stats(|s| f64::from(s.avg_force_centi_lbf) / 100.0),
        stats(|s| f64::from(s.impulse_centi_lbf_s) / 100.0),
        stats(|s| f64::from(s.drive_time_cs) / 100.0),
        stats(|s| f64::from(s.recovery_time_cs) / 100.0),
        stats(|s| f64::from(s.drive_length_cm) / 100.0),
        stats(|s| f64::from(s.stroke_distance_cm) / 100.0),
    ];
    arrays.extend(scalar_arrays(
        &rows.iter().map(|r| &r.scalars).collect::<Vec<_>>(),
    ));
    batch(records, fields, arrays)
}

pub fn bp_reading_batch(records: &[SensorRecord]) -> Result<RecordBatch> {
    let rows = pick(records, "bp_reading", |r| match r {
        SensorRecord::BpReading(row) => Some(&row.row),
        _ => None,
    })?;
    batch(
        records,
        vec![
            Field::new("origin", DataType::Utf8, false),
            Field::new("measurement_index", DataType::UInt64, true),
            Field::new("systolic_mmhg", DataType::UInt16, false),
            Field::new("diastolic_mmhg", DataType::UInt8, false),
            Field::new("pulse_bpm", DataType::UInt8, false),
            Field::new("irregular_heartbeat", DataType::Boolean, false),
            Field::new("hsd", DataType::Boolean, true),
            Field::new("memory_index", DataType::UInt16, true),
            Field::new("device_unix_s", DataType::UInt32, true),
            Field::new("body_movement", DataType::Boolean, true),
        ],
        vec![
            col(StringArray::from_iter_values(
                rows.iter().map(|r| r.origin.as_str()),
            )),
            col(rows
                .iter()
                .map(|r| r.measurement_index)
                .collect::<UInt64Array>()),
            col(UInt16Array::from_iter_values(
                rows.iter().map(|r| r.systolic_mmhg),
            )),
            col(UInt8Array::from_iter_values(
                rows.iter().map(|r| r.diastolic_mmhg),
            )),
            col(UInt8Array::from_iter_values(
                rows.iter().map(|r| r.pulse_bpm),
            )),
            col(BooleanArray::from(
                rows.iter()
                    .map(|r| r.irregular_heartbeat)
                    .collect::<Vec<_>>(),
            )),
            col(BooleanArray::from(
                rows.iter().map(|r| r.hsd).collect::<Vec<_>>(),
            )),
            col(rows.iter().map(|r| r.memory_index).collect::<UInt16Array>()),
            col(rows
                .iter()
                .map(|r| r.device_unix_s)
                .collect::<UInt32Array>()),
            col(BooleanArray::from(
                rows.iter().map(|r| r.body_movement).collect::<Vec<_>>(),
            )),
        ],
    )
}

pub fn bp_wave_batch(records: &[SensorRecord]) -> Result<RecordBatch> {
    let rows = pick(records, "bp_wave", |r| match r {
        SensorRecord::BpWave(row) => Some(&row.row),
        _ => None,
    })?;
    batch(
        records,
        vec![
            Field::new("measurement_index", DataType::UInt64, false),
            Field::new("phase", DataType::Utf8, false),
            Field::new("packet_counter", DataType::UInt8, true),
            Field::new("packet_index", DataType::UInt64, true),
            Field::new("sample_index", DataType::UInt64, true),
            Field::new("pressure_mmhg", DataType::UInt16, false),
            Field::new("pulse_raw", DataType::UInt8, true),
            Field::new("beat", DataType::Boolean, false),
            Field::new("recovered", DataType::Boolean, false),
        ],
        vec![
            col(UInt64Array::from_iter_values(
                rows.iter().map(|r| r.measurement_index),
            )),
            col(StringArray::from_iter_values(
                rows.iter().map(|r| r.phase.as_str()),
            )),
            col(rows
                .iter()
                .map(|r| r.packet_counter)
                .collect::<UInt8Array>()),
            col(rows.iter().map(|r| r.packet_index).collect::<UInt64Array>()),
            col(rows.iter().map(|r| r.sample_index).collect::<UInt64Array>()),
            col(UInt16Array::from_iter_values(
                rows.iter().map(|r| r.pressure_mmhg),
            )),
            col(rows.iter().map(|r| r.pulse_raw).collect::<UInt8Array>()),
            col(BooleanArray::from(
                rows.iter().map(|r| r.beat).collect::<Vec<_>>(),
            )),
            col(BooleanArray::from(
                rows.iter().map(|r| r.recovered).collect::<Vec<_>>(),
            )),
        ],
    )
}

#[cfg(test)]
mod tests {
    use crate::archive::run_wal_archiver;
    use crate::bp5s::protocol::test_support::device_frames;
    use crate::bp5s::protocol::{
        CMD_BATTERY, CMD_ERROR, CMD_PULSE, CMD_RESULT, CMD_START_MEASURE, NOTIFY_UUID,
    };
    use crate::pm5::collector::Pm5Sink;
    use crate::pm5::csafe::Pm5Command;
    use crate::pm5::csafe::test_frames::*;
    use crate::pm5::derive::tests::body;
    use crate::source_wal::SourceWal;
    use crate::wal::{GattNotificationBody, WalBody};
    use arrow_array::cast::AsArray;
    use arrow_array::types::{UInt16Type, UInt64Type};
    use arrow_array::{Array, RecordBatch};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};
    use uuid::Uuid;

    fn read_stream(data_dir: &Path, stream: &str) -> Vec<RecordBatch> {
        let root = data_dir
            .join("archive")
            .join("parquet")
            .join("participant_id=local")
            .join(format!("stream={stream}"));
        let mut batches = Vec::new();
        let mut files = Vec::new();
        collect_parquet(&root, &mut files);
        files.sort();
        for path in files {
            let file = std::fs::File::open(path).unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(file)
                .unwrap()
                .build()
                .unwrap();
            batches.extend(reader.map(Result::unwrap));
        }
        batches
    }

    fn collect_parquet(dir: &Path, out: &mut Vec<PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                collect_parquet(&path, out);
            } else if path.extension().is_some_and(|ext| ext == "parquet") {
                out.push(path);
            }
        }
    }

    fn rows(batches: &[RecordBatch]) -> usize {
        batches.iter().map(RecordBatch::num_rows).sum()
    }

    #[test]
    fn archives_pm5_and_bp5s_wal_into_device_streams() {
        let dir = std::env::temp_dir().join(format!("archive_devices_{}", Uuid::new_v4()));
        let base = crate::source_wal::unix_ns_now();

        let mut pm5 = SourceWal::open(&dir, crate::pm5::PM5_WAL_SOURCE, "test", "t", "{}").unwrap();
        let mut t = 0u64;
        let mut send = |wal: &mut SourceWal, step_ms: u64, b| {
            t += step_ms;
            wal.transaction(base + (t as i64) * 1_000_000, t * 1_000_000, b)
                .unwrap();
        };
        for (command, data) in [
            (Pm5Command::Power, vec![0xC8, 0, 0x58]),
            (Pm5Command::HeartRate, vec![140]),
        ] {
            send(&mut pm5, 5, body(command, 1, Some(&reply(command, &data))));
        }
        send(
            &mut pm5,
            50,
            body(
                Pm5Command::ForcePlot,
                2,
                Some(&forceplot_reply(&[20, 120, 60])),
            ),
        );
        for _ in 0..7 {
            send(
                &mut pm5,
                50,
                body(Pm5Command::ForcePlot, 3, Some(&forceplot_reply(&[]))),
            );
        }
        send(
            &mut pm5,
            10,
            body(
                Pm5Command::StrokeStats,
                3,
                Some(&strokestats_reply(&sample_stats(1, 12_000))),
            ),
        );
        // A second drive is still in progress when the segment closes.
        send(
            &mut pm5,
            50,
            body(Pm5Command::ForcePlot, 4, Some(&forceplot_reply(&[30]))),
        );
        pm5.event("pm5_progress", "debug", "", BTreeMap::new())
            .unwrap();
        pm5.close("done", "").unwrap();

        let mut cuff = SourceWal::open(
            &dir,
            crate::bp5s::session::BP5S_WAL_SOURCE,
            "test",
            "t",
            "{}",
        )
        .unwrap();
        let mut seq = 2u8;
        for (cmd, payload) in [
            (CMD_START_MEASURE, vec![]),
            (CMD_PULSE, vec![0, 0x08, 0x01, 1, 2, 3, 4, 0, 0, 0, 0]),
            (CMD_PULSE, vec![5, 0x08, 0x01, 1, 2, 3, 4, 0, 0, 0, 0]),
            (CMD_RESULT, vec![43, 82, 72, 0, 0]),
            (CMD_BATTERY, vec![90, 0]),
            (CMD_ERROR, vec![4]),
        ] {
            for frame in device_frames(seq, cmd, &payload) {
                cuff.append_now(WalBody::GattNotification(
                    GattNotificationBody::from_payload(NOTIFY_UUID, "bp5s", &frame).unwrap(),
                ))
                .unwrap();
            }
            seq = seq.wrapping_add(8);
        }
        cuff.close("done", "").unwrap();

        let summary = run_wal_archiver(&dir).unwrap();
        assert_eq!(summary.archived_segments, 2);
        // Re-running is idempotent.
        let again = run_wal_archiver(&dir).unwrap();
        assert_eq!(again.skipped_segments, 2);

        let strokes = read_stream(&dir, "pm5_stroke");
        assert_eq!(rows(&strokes), 2);
        let batch = &strokes[0];
        let curve = batch
            .column_by_name("force_curve")
            .unwrap()
            .as_list::<i32>();
        let first = curve.value(0);
        assert_eq!(
            first.as_primitive::<UInt16Type>().values().to_vec(),
            vec![20, 120, 60]
        );
        let work = batch
            .column_by_name("work_j")
            .unwrap()
            .as_primitive::<UInt16Type>();
        assert_eq!(work.value(0), 401);
        assert!(work.is_null(1));
        let complete = batch.column_by_name("complete").unwrap().as_boolean();
        assert!(complete.value(0) && !complete.value(1));
        let power = batch
            .column_by_name("power_w")
            .unwrap()
            .as_primitive::<UInt16Type>();
        assert_eq!(power.value(0), 200);
        assert_eq!(rows(&read_stream(&dir, "pm5_force")), 4);
        assert_eq!(rows(&read_stream(&dir, "pm5_status")), 1);
        assert_eq!(rows(&read_stream(&dir, "raw_usb")), 12);
        let force = read_stream(&dir, "pm5_force");
        let index = force[0]
            .column_by_name("stroke_index")
            .unwrap()
            .as_primitive::<UInt64Type>();
        assert_eq!(index.value(3), 2);

        let readings = read_stream(&dir, "bp_reading");
        assert_eq!(rows(&readings), 1);
        let systolic = readings[0]
            .column_by_name("systolic_mmhg")
            .unwrap()
            .as_primitive::<UInt16Type>();
        assert_eq!(systolic.value(0), 125);
        assert_eq!(rows(&read_stream(&dir, "bp_wave")), 8);
        assert_eq!(rows(&read_stream(&dir, "battery")), 1);
        // The BP5S notifications are also kept as raw GATT rows, and events are archived.
        assert_eq!(rows(&read_stream(&dir, "raw_gatt")), 6);
        let events = read_stream(&dir, "events");
        let names: Vec<String> = events
            .iter()
            .flat_map(|b| {
                let col = b.column_by_name("event").unwrap().as_string::<i32>();
                (0..col.len())
                    .map(|i| col.value(i).to_string())
                    .collect::<Vec<_>>()
            })
            .collect();
        assert!(names.contains(&"bp5s_pulse_gap".to_string()));
        assert!(names.contains(&"bp5s_device_error".to_string()));
        assert!(names.contains(&"pm5_progress".to_string()));
        assert!(!names.contains(&"usb_hid_transaction".to_string()));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
