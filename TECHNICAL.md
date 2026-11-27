# OpenPhys technical notes

Rust collectors for the Polar H10, Concept2 PM5 and iHealth BP5S, plus archiver, dashboards and the cloud service. The H10 `collect` is intentionally narrow: BLE ownership, timestamping, raw WAL capture, watchdog/reconnect, and clean shutdown.

## Android app and cloud service

- [`android/`](android/): Kotlin Polar H10 and seca CT331 collector, durable upload queue and guided setup;
  Android 9+.
- [`src/cloud/`](src/cloud/): Rust website (`cargo run -- cloud`), invite-only accounts, device enrollment,
  ingestion and per-user dashboards.
- [`macos/`](macos/README.md): macOS seca CT331 recorder.

The Android and macOS apps currently default to the OpenPhys pilot server; to run your own,
change `DEFAULT_SERVER_URL` in `android/app/build.gradle.kts` (and the App-Link host in
`AndroidManifest.xml` / `AppLinks.kt`) and `RecorderModel.cloud` in the macOS app. Production
deployment tooling for the pilot server is not part of this repository.
This is experimental recording software; it does not provide medical monitoring or emergency alerts.

### Invite and connect a new user

1. Sign in as an administrator and open `/admin` on your server.
2. Enter the user's email in the invitation form. The service emails a one-use link,
   valid for seven days, through which they choose their password. There is no public sign-up.
3. The user signs in on their Android phone, downloads and installs the APK from the account
   page, returns to the page and selects **Connect this phone**.
   Alternatively, **Connect a phone with QR** on a computer guides installation on the phone;
   re-scan the QR after installation. Enrollment links expire after ten minutes.
4. Follow the app's sensor/background-setup wizard, then verify fresh ECG and heart-rate
   data, good contact and uploads on the dashboard. Keep the phone near the wearer.

### Android development

Use JDK 17 and an Android SDK containing platform/build tools for API 34. Set `JAVA_HOME`
and `ANDROID_HOME` for your installation, then run:

```bash
cd android
./gradlew testDebugUnitTest testReleaseUnitTest lintDebug assembleDebug koverVerify koverXmlReport
```

The debug app has the separate package `com.vineyardfinance.sensors.debug`. Production
signing keys, APK artifacts, account credentials and deployment state are intentionally
outside Git; a fresh checkout does not contain or need them for these local checks.

## Scan

```bash
cargo run -- scan --seconds 12
```

## Collect H10 data

Pass your own H10's ID (printed on the device and in its Bluetooth name, e.g. `Polar H10 A1B2C3D4`) with `--target`; `A1B2C3D4` below is a placeholder.

```bash
cargo run -- collect --target A1B2C3D4 --data-dir data
```

New collection writes the first/only durable runtime path as WAL segments:

```text
data/wal/participant_id=local/source=chest_h10/date=YYYY-MM-DD/wal-*.open
data/wal/participant_id=local/source=chest_h10/date=YYYY-MM-DD/wal-*.closed
```

`collect` holds an OS advisory lock at `data/collector.lock` for the lifetime of the process. A second collector using the same `--data-dir` exits before WAL recovery, BLE setup, or scanning; a leftover unlocked lock file does not block restart.

On startup after acquiring the lock, the collector recovers stale `.open` H10 WAL segments and closes them as normal `.closed` files. Stop with Ctrl-C so the collector stops streams/disconnects best-effort and closes the current WAL segment cleanly.

Production `collect` writes raw WAL only. It does not create `data/latest`, `h10_session_*`, collector-owned Parquet output, waveform live JSON, or `live/latest.json`.

The legacy CSV writer is compiled only for Rust tests (`#[cfg(test)]`) so parser/state-machine tests can keep simple fixture assertions; it is not a production runtime sink.

## Archive closed WAL to Parquet

Run a one-shot local archiver pass with:

```bash
cargo run -- archive --data-dir data
```

`archive` holds an OS advisory lock at `data/archive/archiver.lock`, scans only immutable `*.closed` WAL segments, ignores `*.open`, and skips segments with a matching colocated `*.archived.json` sidecar. Derived Parquet files are written via `*.parquet.tmp -> *.parquet` under the WAL-era production layout:

```text
data/archive/parquet/participant_id=local/stream=ecg/date=YYYY-MM-DD/part-START-END-SEGMENT_ID-ecg.parquet
data/archive/parquet/participant_id=local/stream=raw_gatt/date=YYYY-MM-DD/part-START-END-SEGMENT_ID-raw_gatt.parquet
```

There is intentionally no hourly partition in the WAL-era archiver path.

Each successful WAL segment gets a sidecar next to the WAL:

```text
data/wal/participant_id=local/source=chest_h10/date=YYYY-MM-DD/wal-...archived.json
```

The sidecar records the WAL SHA-256/count/time range plus produced Parquet outputs, row counts, sizes, and output checksums. If Parquet finals exist from a previous crash but the sidecar is missing, the archiver verifies row counts and regenerates expected Parquet to compare SHA-256 before writing the sidecar; stale `*.parquet.tmp` files are removed while the archiver lock is held.

## Live dashboard

Serve the WAL-backed Rust dashboard/API with:

```bash
cargo run -- live --data-dir data --port 8000 --live-window-seconds 20 --history-window-hours 10
```

Then open <http://127.0.0.1:8000/>. The live service is optional and separate from `collect`: it reads recent `source=chest_h10` `.open`/`.closed` WAL segments read-only, tails new frames, and never writes, closes, renames, truncates, or recovers sensor WAL files.

The Rust-hosted dashboard intentionally mirrors the previously reviewed Python dashboard: ECG 10 s fixed sweep with R?/S? markers, HR/R-R sweep plots, accelerometer bars/traces with the established axis conventions, RSSI bands, packet delay/drift diagnostics, WAL/live health, manual marker button, and the ~10-hour recent-events pane. Startup is lazy: the server synchronously loads only the critical live window (default 20 s), then loads longer event/metrics history in the background. Browser waveform transport uses incremental SSE batches from `/events`; `/api/latest` remains available for initial state and low-rate/debug snapshots rather than as the main live waveform transport.

The live service may write disposable sparse WAL offset indexes under `data/live_index/...` to make future critical-window startup seek into the newest WAL segment. These indexes are derived caches, can be deleted, and are never canonical archive data.

Marker posting is handled by the live service as canonical WAL records under:

```text
data/wal/participant_id=local/source=manual_events/date=YYYY-MM-DD/wal-*.open
```

When marker posting is enabled, `live` acquires `data/wal/participant_id=local/source=manual_events/writer.lock` and recovers stale `.open` files only for `source=manual_events`. If that lock is already held, the dashboard still runs read-only and `POST /api/marker` is disabled with visible status.

The Python live dashboard has been removed from active scripts. Use `training_sensors live` for WAL-era sessions.

## Concept2 PM5 (USB)

```bash
cargo run -- collect-pm5 --data-dir data [--serial SERIAL] [--status-ms 1000]
cargo run -- live-pm5 --data-dir data --port 8001
```

`collect-pm5` writes every CSAFE request/response to `source=rower_pm5` (record kind
`usb_hid_transaction`), reconnecting with back-off when the PM sleeps or is unplugged. `live-pm5` is a
read-only WAL tail with the live force curve, recent strokes and status. `archive` derives
`raw_usb`, `pm5_force`, `pm5_stroke` and `pm5_status`. Details, data model and protocol hazards:
[docs/concept2_pm5.md](docs/concept2_pm5.md).

## iHealth BP5S (BLE)

```bash
cargo run -- bp5s info --data-dir data
cargo run -- bp5s measure --data-dir data [--delay 10] [--target FRAGMENT]
```

One on-demand session per command, logged raw to `source=arm_bp5s`; `archive` derives `bp_reading`,
`bp_wave` and `battery` rows. See [docs/ihealth_bp5s.md](docs/ihealth_bp5s.md).

## Polar Verity Sense: on-sensor (offline) recording

Online PMD streams are lost while the BLE link is down; the Verity can also record to its own
memory, which survives dropouts. A measurement type cannot stream online and record offline at the
same time, so the collector has three modes (`collect --device verity --verity-offline <mode>`,
studio `--verity-offline <mode>`):

| mode | online (live) | on the sensor |
|---|---|---|
| `off` | PPG, ACC, GYRO, PPI | nothing |
| `backup` (default) | PPG, ACC, GYRO | PPI, HR |
| `full` | nothing (HR service only) | PPG, ACC, PPI, HR; a type whose offline start fails streams online |

The collector (re)starts the on-sensor recordings on every connection and never sends them a stop
until a deliberate Ctrl-C (studio Stop), which ends them so the files are complete. Then, with the
collector stopped:

```bash
cargo run -- verity-offline status|list
cargo run -- verity-offline download [--delete-after]   # to data/verity_offline/<date>/<time>/
cargo run -- verity-offline delete [--force]            # only recordings downloaded and verified
cargo run -- verity-offline start|stop --types ppg,acc,ppi,hr
```

`download` writes each `.REC` file and a `manifest.json` (size, SHA-256, frame count, device-local
start time) after checking it parses; the whole exchange is also logged raw to
`source=arm_verity_offline`. The studio's Verity tab has a **Download sensor recordings** button.
`.REC` frames are byte-identical to online PMD frames. See
[docs/verity_offline_recording.md](docs/verity_offline_recording.md).

## Studio: all devices in one app

```bash
scripts/studio.sh [--data-dir DIR] [--h10-target A1B2C3D4]   # = cargo build --release && training_sensors studio --open
```

`studio` serves one page at <http://127.0.0.1:8780> and supervises each collector as its own child
process, so one failing device cannot stop the others and each keeps its own locks and Ctrl-C
handling:

| device | process | view in the page |
|---|---|---|
| Polar H10 | `collect --target "Polar H10"` (first H10 seen; `--h10-target` or `OPENPHYS_H10_TARGET` picks one) | the `live` dashboard (port 8781), embedded |
| Concept2 PM5 | `collect-pm5` | the `live-pm5` view (port 8782), embedded; power, pace, distance and rate in the status strip |
| seca CT331 | `scripts/seca_bt_capture.py` (Bluetooth, 1-8 kHz) or `scripts/seca_usb_capture.py` (USB, 1-32 kHz), started and stopped from the page (connection, rate, contact detection) | live 12-lead ECG decoded from the capture journal by `src/seca.rs`, box-car averaged to ~500 Hz for display only; block-counter gaps, delivered rate, RX/idle/malformed/decode-error counts, battery, lead-off flags, configuration reply, capture events |
| iHealth BP5S | `bp5s measure` / `bp5s info`, from the page, once or looped | cuff pressure, 50 Hz pulse channel with beats, readings, every raw GATT frame, events |

**Start all devices** (header) starts the H10, Verity Sense and PM5 collectors, a seca capture with
the connection and rate chosen on the seca tab, and, unless unticked, the BP5S loop (one
measurement every 30 s); each device reports its own result and one failure does not stop the
others. **Stop all devices** (two clicks within 4 s) writes an `all_devices_stop` marker, ends the BP
loop and deflates the cuff, puts the seca in standby and stops the collectors; the dashboards keep
running.

The **Overview** tab shows every device at once: the H10 ECG (10 s sweep, decoded in the studio from
the WAL's PMD notifications) with heart rate and packet rates; the PM5 force curve (current drive
over the previous stroke) with power, pace, rate, distance, time, strokes and drag; seca leads II,
V1 and V5 with rate, delivered rate, missing blocks, bad frames and battery; and the BP5S cuff
pressure and pulse channel with the last reading and Measure / Loop / Stop. Test results show as
badges above the grid.

The **Session & test** tab has the **test run**: one button that checks every device end to end in
about two minutes. It starts the H10 and PM5 collectors if needed and waits for H10 ECG, accelerometer and
heart-rate notifications and for a fresh PM5 status burst. It records 10 s from the seca at the
rate chosen on the seca tab, or judges a running capture by its live statistics. It takes one
BP5S measurement (`bp5s measure`; the cuff inflates once) and passes on a valid reading. It also writes a `test_run` marker and checks
for competing recorders and free disk space. Each check reports pass, warn or fail with the reason. **Stop test** cancels a run at once: it stops
only what the test itself started (the 10 s seca capture goes to standby, a BP measurement in
progress deflates), marks unfinished checks cancelled and leaves the collectors running.
The phase buttons (supine rest, seated rest, orthostatic rest, warm-up, rowing start/end, recovery)
write `<phase>_start` / `rowing_end` markers and show the current phase with a timer; the tab lists
every marker of the session.

Collectors and dashboards restart with back-off after an unexpected exit; seca and BP5S sessions
never restart on their own. Ctrl-C sends each child one SIGINT and waits for it (H10 WAL closed,
cuff deflated, seca put in standby), killing only a child that overruns its grace period. Child
output is kept under `DATA_DIR/studio/logs/` and in the page's Processes tab. Markers are written to
`manual_events` through the `live` dashboard; starting/stopping the seca and starting a BP measurement add markers automatically. The
page warns about other processes that would compete for a device (`pm5tool`, another `collect`,
`collect-pm5` or `bp5s`, another seca recorder).

**Loop: measure every 30 s** starts a BP5S measurement 30 s after the previous one started, or as
soon as it has ended if it took longer (a reading itself takes about 30-60 s, plus scan and
handshake), so measurements never overlap and in practice run back to back. Each one is marked.
**Stop / deflate** ends the loop and abandons the current measurement (STOP is sent, the cuff
deflates). A failed session (cuff not found, cuff error) does not stop the loop.

**seca over Bluetooth.** Pair the CT331 once in System Settings > Bluetooth; macOS then exposes it
as a serial port `/dev/cu.<name>`, which the page lists. macOS does not reliably bring that port's
link up by itself (writes succeed, nothing comes back), so the studio opens the SPP/RFCOMM channel
with a small native helper, `macos/SecaBluetoothBridge/main.swift` (built by `scripts/studio.sh`
into `target/macos/seca_rfcomm_bridge`), which relays raw bytes over stdin/stdout
(`seca_bt_capture.py --bridge ...`). `seca_bt_capture.py` follows the Android
collector: standby, rate, gain 6, openlead, a read-back that must confirm them, `mode=run`, and an
empty read query after every 2 s of host silence (the measured workaround for periodic stalls). It
writes the same journal as the USB tool. After a framing error it resynchronises on the next valid
frame and keeps the skipped bytes as one malformed RX record; block-counter gaps stay visible.
Bluetooth delivery is not gap-free: a first 10 s capture at 8 kHz from a Mac delivered about 8,060
samples/s/channel with no decode errors but lost 16 blocks in 4 gaps. Check **Missing blocks**.

On first USB seca use, press **Allow USB access**: it reads only `ecg.txt` so macOS can ask for
removable-volume access before a capture, whose 2 s I/O timeout would not survive the prompt.
Captures go to `DATA_DIR/seca_usb/studio_<time>_<rate>hz/` in the usual journal format;
`--seca-view DIR` shows an existing capture directory. Nothing is uploaded.

## Replay WAL fixtures/sessions

Replay one WAL file or a directory tree of WAL segments as deterministic JSONL parser events:

```bash
cargo run -- replay --from-wal data/wal/participant_id=local/source=chest_h10 --mode batch
```

Useful variants:

```bash
# One summary JSON object for tests/CI logs.
cargo run -- replay --from-wal data/wal --output summary

# Step mode flushes after each WAL frame, without interactive input.
cargo run -- replay --from-wal path/to/wal-....closed --mode step

# Preserve collector_unix_ns timing, accelerated 20x.
cargo run -- replay --from-wal path/to/wal-dir --mode realtime --speed-factor 20

# Explicitly allow tail-tolerant reading of current .open segments.
cargo run -- replay --from-wal data/wal --allow-open
```

Replay reads `*.closed` in strict mode. It includes `*.open` only when `--allow-open` is passed, and then reads only the valid complete prefix without truncating or closing the file. `--speed-factor` is used by `--mode realtime`; batch/step modes are deterministic and do not sleep. Output event types include `raw_gatt`, parsed `ecg`/`acc`/`hr`/`rr`/`pmd_timing`, `battery`, `health`, and diagnostic `event` rows. Replay does not write archive files, serve the dashboard, recover WAL files, or connect to BLE.

## Local checks

Run the standard local quality gate before reporting collector changes as complete:

```bash
scripts/check.sh
```

If the H10 is available and the change touches collector BLE/protocol behavior, run a short live smoke test too:

```bash
scripts/live_h10_smoke.sh
```

Measure first-party Rust unit-test coverage with:

```bash
scripts/coverage.sh
```

Current coverage targets/exemptions are documented in `docs/test_coverage.md`. The vendored CoreBluetooth RSSI patch is documented in `docs/vendored_btleplug_patch.md`.
