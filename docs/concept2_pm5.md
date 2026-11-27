# Concept2 PM5 rowing ergometer

OpenPhys reads the Concept2 PM5 monitor over its **USB-B port** using CSAFE, the PM's wired
protocol. USB is used rather than Bluetooth because it exposes the PM's 64 Hz drive-force buffer
while the drive is happening. Bluetooth only sends the force curve once per stroke, during the
recovery. Everything the PM reports goes into the WAL and is derived downstream:

- the **whole force curve of every stroke**, every sample at 64 Hz (one sample per 15.625 ms);
- **STROKESTATS** for every stroke: work per stroke (J), peak, average and impulse drive force,
  drive and recovery time, drive length, stroke distance and the PM's own stroke counter;
- a **status burst** once per second: power, stroke rate, heart rate (from a belt paired to the
  PM), drag factor, work time, work distance, workout state and stroke state.

Code: `src/pm5/` (`csafe.rs` framing and decoding, `collector.rs` polling, `derive.rs` strokes and
rows, `live.rs` live view). It was ported from a standalone prototype that was validated on
hardware (PM5 firmware 168).

## Use it

Plug the PM5 into the Mac with a USB-A to USB-B cable. Close ErgData or any other app that holds
the PM: hidapi opens the device exclusively.

```bash
cargo run -- collect-pm5 --data-dir data      # writes data/wal/participant_id=local/source=rower_pm5
cargo run -- live-pm5 --data-dir data         # http://127.0.0.1:8001: force curve, strokes, status
cargo run -- archive --data-dir data          # Parquet streams, see below
```

`collect-pm5` starts even when the PM is asleep, and connects when you wake the PM by pulling the
handle or pressing a key. If the cable is pulled or the PM sleeps, the session ends; the collector
records `pm5_disconnected` and keeps re-opening the device with back-off. Use `--serial` to choose
between several PMs, and `--status-ms` to change the scalar polling period (minimum 200 ms).
Ctrl-C closes the WAL segment cleanly.

`live-pm5` only reads the WAL, so it can be started, stopped and reloaded without touching
collection. Workout and phase markers use the normal manual-marker API (`training_sensors live`,
`POST /api/marker`).

## Data

### WAL (canonical)

`source=rower_pm5` holds one `usb_hid_transaction` record per CSAFE exchange (`docs/wal_format_v1.md`).
Each record keeps the HID output and input reports up to the CSAFE stop flag, the command name, the
loop tick, request and response times, and the status (`ok`, `timeout` or `frame_error`).
Connects, disconnects, identity (model, hardware and software revision, drag factor) and progress
counters are recorded as `collector_event`s.

While nobody is rowing, the PM keeps answering the force-plot poll with the same empty block. Such
replies are not written more than once per second once the erg has been idle for 2 s.
`suppressed_identical_before` on the next written reply counts the ones skipped. Replies that carry
data, and everything within 2 s of a stroke, are always written.

### Parquet (derived by `archive`)

| stream       | one row per | main columns |
|--------------|-------------|--------------|
| `raw_usb`    | CSAFE exchange | `command`, `request`, `response`, `response_status`, `tick_seq` |
| `pm5_force`  | force sample | `stroke_index`, `sample_index_in_stroke`, `offset_in_stroke_ns`, `force_raw` |
| `pm5_stroke` | stroke | `force_curve` (list), `curve_peak_raw`, `work_j`, `peak_force_lbf`, `avg_force_lbf`, `impulse_lbf_s`, `drive_time_s`, `recovery_time_s`, `drive_length_m`, `stroke_distance_m`, `calibration_raw_per_lbf`, `complete`, `starts_mid_drive`, scalars |
| `pm5_status` | status burst | `power_w`, `cadence_spm`, `heart_rate_bpm`, `drag_factor`, `work_time_cs`, `work_distance_dm`, `workout_state`, `stroke_state` |

Stroke rows also carry the last scalars read before the drive ended. `work_time_cs` and
`work_distance_dm` are the PM's integer counters (0.01 s and 0.1 m). The PM also sends a fractional
byte for each (`*_fraction`); its unit is not documented, so it is kept raw.

Example (Python):

```python
import pandas as pd
strokes = pd.read_parquet("data/archive/parquet/participant_id=local/stream=pm5_stroke")
strokes[["stroke_index", "work_j", "peak_force_lbf", "power_w", "heart_rate_bpm"]]
curve = strokes.iloc[0].force_curve          # raw samples, ~1 lbf each, 15.625 ms apart
```

## How strokes are found

The force-plot reply is **drain-on-read**: every sample is returned exactly once and then removed,
so polling never duplicates or skips samples. A drive starts with the first reply that carries
samples after an idle gap. It ends with the first empty reply more than **250 ms** after the last
sample. The collector then reads STROKESTATS. The collector and the archiver use the same
`StrokeTracker`, so the WAL regenerates exactly the strokes that were seen live.

A WAL segment rotates every 30 minutes. A drive cut by a rotation appears as a stroke with
`complete = false` at the end of one segment and `starts_mid_drive = true` at the start of the
next.

## Protocol notes that cost time to learn

- **Transport:** USB-HID, vendor ID `0x17a4`. Match by vendor only, because the product ID differs
  between PM5 firmware versions. Report `0x01` (21 bytes) carries status and scalar requests; the
  force-plot and STROKESTATS replies need report `0x02` (121 bytes).
- **Framing:** `F1`, contents, XOR checksum, `F2`. Contents and checksum are byte-stuffed
  (`F0..F3` becomes `F3 xx`). Concept2 proprietary reads are wrapped in `0x1A`
  (`CSAFE_SETUSERCFG1`).
- **One write, one read:** reading until the expected command is echoed can throw away a
  force-plot reply, and its samples are then lost. The collector writes once, reads once and
  drains stale replies when it opens the device.
- **Pacing:** 25 ms between writes. The specification asks for 50 ms, but the force buffer must
  be drained back to back.
- **Do not over-poll:** reading extra registers on every loop slowed the force path past the 250 ms
  stroke-end gap and split curves in two. Heavier polling has also wedged the PM: force-plot
  replies stay empty while the scalars keep updating, and only a battery pull recovers it. The
  collector drains force on its own and reads scalars as a 1 Hz burst; keep it that way.
- **STROKESTATS (`0x6E`) is little-endian** although the specification labels it big-endian. The
  scales were confirmed against the calibrated force curve and against work = power x period
  (ratio 0.999). Forces are in 0.01 lbf, work in J.
- **Calibration:** one raw force-curve unit is about 1.00 lbf. The curve peak over the PM's peak
  force was 0.996 +/- 0.002 for drag factors 75 to 219, and is recorded on every stroke as
  `calibration_raw_per_lbf`.
- **Not available on firmware 168:** flywheel speed (`0xEC`) and encoder period (`0xC2`) return an
  empty wrapper, so force against handle position cannot be derived over CSAFE.

References (not redistributed here): Concept2 *PM CSAFE Communication Definition* (rev 0.27) and
*PM5 Bluetooth Smart Interface Definition*, both from Concept2's SDK pages; PyRow and its forks for
USB-HID framing; OpenRowingMonitor for force-curve handling.
