# Project Log

Session memory for agents and maintainers. Conventions are in `AGENTS.md` ("Project log"). This
file is public: engineering facts only, no participant or health information.

## Session 1 November 2026

### seca CT331 over Bluetooth: sample rate and keepalive

Setup: macOS, `target/macos/seca_rfcomm_bridge` + `scripts/seca_bt_capture.py`, gain 6, openlead 0.
The H10, PM5 and BP5S collectors kept running throughout, so results reflect normal multi-device
use. The studio seca capture (8 kHz) was stopped through `POST /api/seca/stop` for the tests.
Captures are local only, under ignored `data/seca_usb/ratetest_bt_*` and `katest_bt_*`.

**Live view hides gaps.** The studio live seca trace showed what looked like consecutive T waves
with no QRS between them. Cause: transport loss. `src/studio/seca_live.rs` counts block-counter
gaps into Missing blocks but concatenates the samples on either side, so a gap that covers a QRS
(gaps were 4–144 ms, roughly once a second) splices one beat's T wave onto the next. Cross-checked
against a simultaneous H10 capture: every apparent missing QRS coincided with a seca block-counter
gap. The journal is not affected; every received block keeps its counter, so gaps are exact.

**8 kHz exceeds the Bluetooth link.** Over about 514 s of the 8 kHz studio capture the link
delivered ~44 kB/s against ~47 kB/s needed, i.e. 93.4% of blocks. Over the whole session, 633 gaps
(~5,500 blocks) fell between two valid frames and 141 gaps (~5,300 blocks) sat next to 283 malformed
fragments (bytes lost mid-frame, header with counter and checksum gone). Missing blocks are not
recoverable: no retransmit command is known, and the fragments cannot be verified or placed in
time. RFCOMM retransmits at the link layer, so whole lost bytes point to a buffer overflow in the
seca's radio module or in our bridge/pipe; not yet isolated.

**Rate sweep**, 30 s per rate, keepalive on (block = 32 samples):

| Rate | Run 1 lost | Run 1 longest gap | Run 2 lost | Run 2 longest gap | Received |
|---|---|---|---|---|---|
| 1 kHz | 0.21% | 32 ms | 0.43% | 32 ms | ~9 kB/s |
| 2 kHz | 1.33% | 304 ms | 0.37% | 16 ms | ~17 kB/s |
| 4 kHz | 0.18% | 8 ms | 2.11% | 576 ms | ~29–34 kB/s |
| 8 kHz | 9.24% | 200 ms | 7.64% | 164 ms | ~44–53 kB/s |

The wearer moved a lot during run 1.

**The 2 s keepalive drops one block each time it fires.** During acquisition the capture sends an
empty `R` query after 2 s without host writes (`KEEPALIVE_S`, a workaround for a stall observed on
Android, see `docs/seca_ct331_protocol.md`). At 1–4 kHz nearly every gap was exactly one block, on
2 s boundaries, within 400 ms of a host transmission. A/B with the keepalive disabled (runtime
patch of `KEEPALIVE_S`; no source change):

| Capture | Keepalive | 1-block gaps | Other gaps | Lost |
|---|---|---|---|---|
| 2 kHz, 60 s | off | 0 | 0 | 0.00% |
| 4 kHz, 60 s | off | 0 | 1 burst, 240 ms | 0.40% |
| 4 kHz, 180 s | off | 0 | 3 bursts, longest 632 ms | 0.78% |

No `stream_stall` events in any keepalive-off capture on macOS.

**Remaining loss** is bursty: 240–630 ms gaps with malformed frames, about one a minute at 2 and
4 kHz, with or without the keepalive. Likely the radio path (distance, body shadowing,
interference); not investigated.

**Decisions / recommendations**

- Bluetooth: use 4 kHz or lower. 8 kHz only over USB (USB at 8 kHz not tested this session).
- **Default seca rate is now 2 kHz** (owner decision): the safest Bluetooth rate and ample for
  HF-QRS work (150–250 Hz band). 8 kHz is mainly useful for very fast content such as pacing
  spikes. Changed: `studio --seca-rate` default 8000 → 2000 (`src/main.rs`), the page's fallback
  rate and Bluetooth note (`src/studio/studio.html`), and `seca_bt_capture.py --sample-rate`
  default 8000 → 2000. USB-only `seca_usb_capture.py` keeps its 32 kHz default. Takes effect at the
  next studio launch (`scripts/studio.sh` rebuilds); the running studio still offers 8 kHz.
  Checks: cargo tests (360 passed), clippy, dashboard JS, Python compile and 127 seca unit tests
  pass; the `rg` guard steps of `scripts/check.sh` could not run (ripgrep not installed here).

**Open**

- Make the keepalive configurable and disable it for the macOS bridge; keep it on Android until the
  stall is retested there. Untested alternative: the vendor's periodic LED-status command, which
  might not cost a block.
- Render missing blocks as breaks in the studio live seca trace instead of splicing.
- Isolate where 8 kHz bytes are lost (seca radio vs bridge/pipe).
- Characterise the ~1/min radio bursts over a longer, still capture.
- Restart of the studio seca capture at 4 kHz Bluetooth (the recommended rate, replacing 8 kHz)
  failed: baseband connection failed. The device was idle for ~35 min after the tests and its
  configured `offtime` is 15 min, so it had most likely powered itself off. Seca collection is
  stopped until the device is switched on and restarted from the studio at 2 kHz (new default).

### Polar Verity Sense: ACC timestamps, tap fiducials, clock offset and drift

**Bug fixed: Verity ACC samples were timestamped at 200 Hz.** `PmdParser::new()` (`src/pmd.rs`)
seeded ACC at the H10's 200 Hz and nothing replaced it for the Verity's 52 Hz stream: the start
responses do not echo the rate, and the parser only learned rates from settings responses. Each
~75-sample Verity ACC frame (~1.4 s) was squeezed into 375 ms of 5 ms steps, followed by a fake
~1 s gap, in replay, archive and the live server. Raw WAL payloads were unaffected.

Fix: `PmdParser::note_control_write` reads the sample rate from the PMD start command written to
the control point (live in `src/ble.rs`, and from the WAL's outbound `gatt_write_request` in
`src/archive.rs`, `src/replay.rs`, `src/live_server.rs`). Each stream's nominal period is the
median per-sample period observed between consecutive frames once 3 observations exist, else the
requested rate, else any observation, else the old fallback. The observed period covers rotated
segments, which contain no start command. Limitation: in such a segment the first two Verity
frames (~3 s) are still back-filled at the fallback rate. Tests: 5 unit tests in `src/pmd.rs`, one
WAL-to-replay test in `src/replay.rs`. H10 replay output is byte-identical before and after.

Measured on a real session: Verity ACC "52 Hz" runs at ~53.8 Hz and PPG "55 Hz" at ~55.0 Hz on the
device clock.

**Tap fiducial (5 taps felt by both H10 and Verity accelerometers).** Detector: jerk magnitude
(first difference of the 3-axis ACC), impacts above 2 g/sample (H10) or 1.5 g/sample (Verity),
250 ms refractory, groups split at 1.5 s; Verity offset found by matching the H10 tap times against
Verity impacts. Per-set spread of the Verity-minus-H10 offset across taps: 6-11 ms (Verity ACC
sample interval 18.6 ms). A set taken while the Verity was reconnecting (repeated connect timeouts
and a PMD control-response timeout) was lost: the Polar sensors do not backfill.

**Verity clock.** Verity PMD timestamps ran ~67.36 s ahead of the H10 (whose clock tracks the
collector to ~0.1-0.2 s), although `psftp_set_local_time_success` was logged at every connect.
Over ~39 min the offset grew by 15 ms: drift ~6.4 ppm (Verity vs H10), residuals of a linear fit
to three fiducial sets <= 0.5 ms. Only two well-separated points in time so far.

### Multi-device pulse-timing session (H10 + Verity + BP5S loop): setup and method

**Sensor placement (read before reusing any analysis of this session).** The H10 was worn on the
**back**, because the seca electrodes occupied the front of the chest. The Verity was on the right
upper arm. The BP5S cuff ran a continuous measurement loop on the other arm (inferred: inflation had
no effect on the Verity PPG, see below).

Consequences of the back-worn H10:

- **ECG fully inverted** (P, QRS and T). The dominant negative deflection is the inverted R wave.
  `scg_core.choose_sign` (`training_sensors_seca_usb_tools/experiments/scg_lvet/`) returns -1, which
  aligns beats on that inverted R. `scg_core.ecg_features(..., sign=-1)` assumes an S-nadir alignment
  (front-worn strap, S-dominant ECG) and labels the maximum 75-5 ms earlier as R. Here that is the
  inverted q wave, 28 ms early, so every R-referenced time from that path came out 28 ms too long
  until this was noticed. With a back-worn strap, take R = the fiducial.
- **Accelerometer front-back axis reversed** and recording back-wall vibration. The paper's
  opening-peak rule (front-back z, 5-45 Hz, maximum R+34..114 ms) was set and validated on a
  front-worn lower-chest strap. On this session the two signs give different peaks (about 40 ms
  apart), so **no valve timing (opening, pre-ejection period, opening-to-pulse travel time) can be
  taken from this session**.
- The tap fiducial is unaffected (it uses the jerk magnitude, independent of sign and axis).

**Verity PPG decoding (analysis-only, not in the collector).** Ported from
`src/studio/verity_monitor.rs`: PMD type 1, frame type 0, 4 channels (3 photodiodes + ambient),
22-bit reference samples plus delta blocks. ~4,700 frames in ~54 min; measured rate 55.04 Hz on the
device clock. Samples placed from frame timestamps (last sample = frame timestamp), then mapped onto
the H10 clock with a linear fit to the tap fiducials. Pulse foot per beat: sum of the 3 photodiode
channels, inverted, 0.5-10 Hz zero-phase band-pass, cubic-spline interpolation to 1 ms, intersecting
tangents (maximum upstroke slope with the horizontal through the preceding minimum). Beats kept when
both accelerometers were still (H10 jerk < 150 mg/sample, Verity < 120 mg/sample within +/-1.5 s):
~2,900 of ~4,100. Precision: per-beat interquartile range of R-to-foot ~12 ms; ensemble foot
bootstrap 95% CI about +/-0.5 ms.

Remaining systematic unknowns in R-to-PPG times: the H10 ECG-vs-ACC acquisition lag (still
unmeasured, see the paper's `notes/device_timing.md`), the Verity PPG-vs-ACC lag (undocumented), and
tap-fiducial precision (~3-5 ms per set).

**Cuff on the other arm does not disturb the PPG.** Median R-to-foot and PPG amplitude were flat
(within ~2 ms, amplitude 0.88-0.99 of cuff-free) across 5 s bins of the inflation cycle, except a
few beats during rapid deflation.

**BP5S continuous loop.** The studio logs "loop measurement N (every 30s)", but with `--delay 0`
the real cycle was ~50 s: inflation to result ~45 s (median 45.2 s), then reconnect. The cuff is
pressurised ~85% of the time. Over ~70 min: 53 results and 4 device errors (code 3 twice, code 4
"pressurization slow" twice). Reading-to-reading repeatability: SD of successive differences / sqrt(2)
was 7.1 mmHg systolic and 8.6 mmHg diastolic, about as large as the total spread over the session. So
within a quiet session the readings vary mostly by measurement noise, and testing how pulse timing
depends on pressure needs a deliberate pressure change. 32 of the 53 readings had >= 20 still beats in
their window; the rest fell in Verity dropouts or tapping.

**Next session plan (pressure dependence of pulse timing, supine).** Alternate the right arm between
heart level and raised (supported, not held, to avoid isometric effort raising systemic pressure),
in blocks of ~3 min, after a few minutes of settling supine; record the vertical distance from the
Verity to the mid-axillary line (local pressure change ~0.78 mmHg/cm); cuff arm flat beside the
body; 5-tap sets at start and end; studio markers at each change. For valve timing the H10 must be
worn on the front, where the paper's rule applies (the seca uses Mason-Likar placement: fit the
strap in the band between the V4-V6 row in the 5th intercostal space and the leg electrodes below
the costal margin, pod over the lower sternum, strap edge clear of electrodes and leads; record the
pod-to-xiphoid distance); the same session can then provide the paper's
labelled lying-posture sign check (30-60 s on the back and on the front).

**Back-worn vs front-worn H10 accelerometer (same wearer, 70-85 bpm, upright, still).** Back
session (2,861 beats) against the paper's front-worn reference ensemble (44 days, 75-80 bpm bin,
67,035 beats), both aligned on R. The sign-flipped back ECG matches the front QRS-T shape, which
confirms R = fiducial for the back strap. Front-back (z) RMS over R..R+450 ms: front 4.1 mg, back
0.66 mg; on the back the largest axis is y (2.4 mg). Correlation of the front z waveform with any back
axis and sign is weak (best r 0.3-0.4, at shifts up to 50 ms), so the back signal is not a mirrored
front seismocardiogram. In the physically matching sign (back -z), the maximum in the opening window
falls 4 ms from the front opening peak, and the front closure trough has a back counterpart within a
few ms; but the back average oscillates with peaks ~36 ms apart, several inside the window, so this
is not yet a validated opening marker. On raw single beats (quietest 8 s, upright, 70-85 bpm) the front z axis shows the first and second
heart-sound vibration complexes in every beat (~20-30 mg); the back z axis shows no beat-locked
complexes above its ~2.5 mg noise, so a back-worn H10 is not usable for valve timing. Validation needs simultaneous front and back straps or
matched sequential sessions tracked across heart rate. Figure and scripts are in the ignored
`data/analysis/` folder of this session.

Physiological values from this session (pressures, pulse timings) are kept in an ignored local note
under `data/`, not here.

**Open**

- Why the Verity clock is ~67 s off despite a successful PS-FTP time set.
- Decode Verity PPG, PPI and gyro in `PmdParser` (currently `pmd_data_unhandled_type`).
- More fiducial sets over a longer session to confirm linear drift.
- Verity reconnect churn (connect timeouts, PMD control-response timeouts).
- Make `scg_core.ecg_features` placement-aware (back-worn strap, inverted ECG) or reject inverted
  ECGs, so R is not taken from the q wave.
- Validate any valve-timing rule for a back-worn H10, or require front placement for valve timing.
- Fix the studio BP5S loop label ("every 30s") to report the real cycle, or honour the interval.
- Package the pulse-timing analysis (PPG decode, fiducial mapping, foot detection, cuff pairing) as
  a reusable script before the next session; it currently exists only as one-off scripts.

### Studio: Verity fiducial markers and phase alarms

For the first all-sensor stress test (`src/studio/studio.html`):

- Two marker buttons, `verity_fiducial_1` (leftmost in the marker bar) and `verity_fiducial_2`
  (rightmost), to bracket tap-fiducial sets for the Verity clock offset and drift fit. They are
  plain markers, not phases.
- `recovery_start` button removed; `rowing_end` is now labelled "Rowing end/recovery" (phase name
  "Recovery"). Marker label unchanged.
- Phase buttons can carry `data-alarm-min`. Supine rest and Rowing end/recovery beep (Web Audio,
  880 Hz square, 3 s on/off pattern) once, 10 min after their marker, if still the current phase.
  The alarm only fires within 60 s of its deadline, so reloading the page later stays silent;
  the phase readout shows "10 min reached". Audio unlocks on the first click in the page.
- `src/studio/procs.rs`: the supervisor now waits up to 2 s (`READER_DRAIN`) for a child's
  stdout/stderr readers before recording its exit. Before this, a crashing child's last lines
  could be logged after "exit N" or missed. `one_shot_records_exit_and_output_then_stays_stopped`
  failed reliably under the full `scripts/check.sh` run and passed alone.

`scripts/check.sh` passes.

### Studio: start/stop all devices, Stop test, BP5S battery level

- `POST /api/all/{start,stop}` and header buttons **Start all devices** / **Stop all devices**
  (`src/studio/mod.rs`, `studio.html`). Start: H10, Verity and PM5 collectors, a seca capture with
  the seca tab's connection and rate, and (optional checkbox) the BP5S loop; each device reports its
  own result and one failure does not stop the others. Stop needs two clicks within 4 s; it writes
  an `all_devices_stop` marker, ends the BP loop (cuff deflates), puts the seca in standby and stops
  the collectors; dashboards keep running. Test: `start_all_then_stop_all` (stand-in processes).
- **Stop test** (`POST /api/test/stop`, `test_run::stop`): cancels a running test run, stops only
  the sessions the run started (seca test capture, BP measurement), marks unfinished checks
  cancelled; later updates from still-running check tasks are ignored (run id advances). Test:
  `stop_test_cancels_checks_and_stops_what_the_test_started`.
- BP5S battery: only `bp5s info` read it, so the studio showed no level. `bp5s measure` now reads it
  after the result (bounded to 1.5 s, failure logged as `bp5s_battery_read_failed`, reading
  unaffected), adding nothing before inflation; measured on hardware: inflation starts ~0.1 s after
  identify, battery reply ~0.4 s after the result. The studio also loads the last recorded battery
  from the `arm_bp5s` WAL at startup (`bp5s_live::last_recorded_battery`). Tests:
  `measure_session_is_logged_raw_and_replays_to_the_reading` (battery row),
  `finds_the_last_recorded_battery_across_sessions`.
- Open: `scripts/check.sh` fmt/clippy steps fail in `src/pmd.rs` (another session's in-progress ACC
  frame code: rustfmt diff and `manual_is_multiple_of`); all tests pass.

### Studio: test alarm button, restart

- "Test alarm" button in the top bar (left of "Start all devices") plays the same 3 s phase alarm
  and unlocks page audio.
- Studio restarted onto the new build (SIGINT to the old studio; no collectors were running). The
  studio autostarts the H10, Verity and PM5 collectors on launch; they recorded for about a minute
  and were stopped again through the studio API (all exit 0) to leave them as before the restart.
- Custom marker input and "Mark" moved to the right end of the marker bar, after "Second Verity
  fiducial". Studio restarted again, this time with `--no-h10 --no-verity --no-pm5` so no collector
  started; all collectors stopped before and after.
- Recovery alarm ("Rowing end/recovery") changed from 10 to 20 min; supine rest stays at 10 min.
  Studio restarted with collectors left stopped.
- Seated rest gets a 5 min alarm. The phase readout now shows a countdown ("alarm in m:ss") next to
  the time in phase, then "N min reached". "Phase" label moved to the start of the marker bar.
  Not yet deployed: collectors were recording, so the studio was not rebuilt or restarted.
- Orthostatic rest and warm-up phase buttons removed. Deployed: studio rebuilt and restarted with
  all collectors already stopped (left stopped). Phase buttons are now supine rest (10 min alarm),
  seated rest (5 min), rowing start, rowing end/recovery (20 min).
- The two Verity fiducial markers are now phases too (highlighted when current, time shown, no
  alarm). Deployed with all collectors stopped.

### Studio: start/stop on every device

Owner request: every device must be startable and stoppable from its own view. Before, the H10
and PM5 tabs (embedded `live` / `live-pm5` dashboards) and the H10, Verity and PM5 overview cards
had no controls; those collectors could only be controlled from the Processes tab or Start/Stop all.

- `src/studio/studio.html`: Start/Stop buttons on the H10, Verity and PM5 overview cards, and a
  collector bar with Start/Stop above the embedded H10 and PM5 dashboards. Buttons carry
  `data-proc` / `data-act`, post to the existing `/api/proc/{name}/{start|stop}`, and are
  enabled from each process's `wanted` state on every state poll. No backend change. seca and BP5S
  already had controls on both their tab and card; Verity already had them on its tab.
- Checks: dashboard JS checks and studio Rust tests pass. Verified visually in a sandboxed studio
  (debug build, alternate ports, scratch data dir, all collectors disabled): buttons render on
  the overview and on the H10/PM5 tabs, the enabled/disabled state follows a simulated running H10,
  and there were no console errors. Start was not pressed, to avoid contending with the real
  collectors for the sensors.
- Deployed: release rebuilt and studio restarted with its previous flags
  (`--no-h10 --no-verity --no-pm5`); no collectors were running, so no data was interrupted. The
  page serves the new buttons and the seca default rate is now 2000 Hz.

### BP5S battery budget

- From the studio BP5S log: battery fell 85% -> 55% over 59 completed loop measurements (~0.5%
  per measurement, failed attempts included). The 30 s loop starts about one measurement a minute
  (~50 s measurement + wait). Full protocol with the loop running throughout (35 min rest/recovery
  plus rowing): about 30-35% for a 20 min row. Battery is reported in 5% steps.
- `bp5s info` (no inflation) while the cuff was on its charger reported 100%, ~10 min after a 55%
  reading during measurement: the reading on the charger is not a usable charge level.

### Studio: Run test starts everything and stops nothing; Verity added

Owner decision: Run test should start every device, test whatever it can, and never stop
anything. Before, the seca check was a separate 10 s capture that then ended, Stop test stopped
whatever the test had started (seca test capture, BP measurement), and the Verity was not tested.

- `src/studio/test_run.rs`:
  - New Verity check: starts the collector if needed, passes when PPG and accelerometer arrive
    (45 s), warns if only PPG arrives.
  - The seca check starts the normal capture (as the seca Start button does, up to 24 h, left
    running) when none is running. Whether it started it or found it running, it waits up to 60 s
    for blocks, then judges a 5 s window from counter deltas: pass with no missing or malformed
    blocks, warn with loss (shown as %), fail if no blocks arrive.
  - Stop test only cancels the checks; the `owned` list is gone.
  - Kept: the BP5S check's 210 s backstop that aborts a hung measurement (cuff deflates), because
    a measurement is not a recording.
  - Corrected the BP5S check label, which said "no inflation" although the check measures.
- `src/studio/mod.rs`: the Stop test unit test now asserts that H10, Verity, PM5 and the BP
  measurement all keep running after Stop test.
- Checks: rustfmt, build, 360 cargo tests and clippy pass. The `rg` guard steps could not run
  (ripgrep not installed here). Run test was not exercised live, because it would start every
  sensor and inflate the cuff.
- Deployed: release rebuilt and studio restarted with `--no-h10 --no-verity --no-pm5`; nothing was
  recording, so no data was interrupted.

### Stress test 1: data QC

First all-sensor stress test, ~62 min: supine rest 10.5 min, seated rest ~5 min, ~3 min putting on
shoes before rowing (no marker; inside the marked seated phase), rowing 20.9 min, recovery 20.4 min
to the stop marker, of which ~19.2 min still (the participant then rose and did the second tap set;
H10 ACC). H10, Verity, PM5 and BP5S loop started with Start all devices; seca over
Bluetooth at 2 kHz. Counts from WAL replay (`training_sensors replay`) and the seca journal; one-off
QC scripts and private notes are in ignored `data/analysis/`.

| Sensor | Received | Loss | Notes |
|---|---|---|---|
| H10 ECG | 481,581 samples (129.9 Hz) | ~0% | one connection, no disconnects |
| H10 ACC | 756,396 samples (204.0 Hz) | ~0% | one 0.5 s delivery delay, no samples lost |
| Verity PPG | 82.5% of the window | 17.5% | supine 64%, seated 77%, shoes 100%, rowing 100%, recovery 72% |
| Verity ACC | 76% of the window | 24% | supine 51%, seated 69%, shoes 100%, rowing 100%, recovery 61% |
| seca (BT, 2 kHz) | 231,317 / 232,084 blocks | 0.33% (12.3 s) | 421 single-block gaps, 17 bursts >= 10 blocks, longest 560 ms, 29 malformed frames |
| PM5 (USB) | 127,981 HID transactions | 0 | all ok, 0 frame errors, 0 timeouts, longest tick gap 328 ms, 556 strokes |
| BP5S loop | 48 readings / 93 attempts | — | rowing 0/41 (device fault), rest phases 48/52 |

**Verity reconnect churn: the 2 s ACC watchdog is shorter than a resting Verity ACC frame.** 108
connections, each ended by `acc_watchdog_timeout` (`no_acc_pmd_for_ms=2001`): 38 in supine rest,
11 seated, 0 while putting on shoes, 0 rowing (one 31 min connection), 57 recovery. Verity ACC frames are delta-compressed:
at rest they carry ~97-113 samples (~1.8-2.1 s at 53.8 Hz), while rowing frames carry ~60 (~1.1 s).
So at rest frame intervals reach the 2 s `pmd_stream_watchdog` (`src/config.rs`), and after a
reconnect the first frame often does not arrive before the watchdog fires (31 ACC chunks over 108
connections). Each cycle loses ~4 s of PPG too. Movement keeps the stream alive and rest kills it,
the opposite of what resting pulse-timing work needs. Likely also explains the reconnect churn
recorded in the pulse-timing session above. Proposed fix: a per-stream watchdog sized to the
stream's maximum frame duration (e.g. >= 5 s for Verity ACC), not one 2 s value.

**seca keepalive still costs blocks.** The studio capture sent 1,839 keepalive `R` queries (every
2 s); 421 cost one block each (6.7 s of the 12.3 s lost). The rest were radio bursts.

**BP5S fault during rowing.** From the start of rowing the cuff stayed at low pressure (operator
report) and every loop attempt ended in a cuff error (codes 2 and 3, then 39x code 0 "device
error", ~20-25 s each); the loop kept retrying every 30 s for 21 min with no reading. A device restart at
the end of rowing recovered it (one "went silent for 15 s" error, then normal readings). Whether
rowing motion alone triggers these errors is untested. **Owner decision: the BP loop never stops on
errors**; it always starts the next measurement. Open: log runs of consecutive cuff errors (count,
codes) loudly in the studio without interrupting the loop.

Annotation: the studio's seated-rest phase runs 7.9 min to the rowing marker, but seated rest was
~5 min (to the 5 min alarm); the last ~3 min were spent putting on shoes (operator report, matches
H10 ACC movement). Analyses must split that phase; a "preparation" marker would avoid this.

### Fixes from stress test 1: Verity ACC watchdog, seca keepalive

**Verity: per-stream watchdog.** `PmdStreamSpec::watchdog` is now a `StreamWatchdog`
(`Off` / `Standard` / `LongFrames`, `src/config.rs`). `Standard` keeps
`pmd_stream_watchdog` (2 s) for H10 ECG/ACC and Verity PPG (PPG frames never exceeded 1.1 s
between arrivals). Verity ACC uses `LongFrames`, `pmd_long_frame_watchdog` = 6 s, about 3x the
longest resting frame seen (2.1 s device time; within a connection ACC arrivals were capped at
exactly 2.00 s by the old watchdog). The stream loop (`src/ble.rs`) keeps a window per watched
stream and fires on the earliest deadline. The any-PMD and any-notification 2 s watchdogs are
unchanged (PPG keeps them fed). Tests: `verity_acc_frames_longer_than_standard_window_do_not_reconnect`
(fails with the old window: checked by shrinking it back) and
`verity_acc_watchdog_still_fires_when_acc_stops`; the config tests now assert the per-stream
kinds.

**seca (macOS Bluetooth capture): periodic keepalive off by default.** `scripts/seca_bt_capture.py`
gets `--keepalive-s` (default 0 = off) and records `keepalive_s` in `session.json`. When a stall
starts (no data for 5 s) it sends one `R` query instead. `--keepalive-s 2` restores the old
behaviour. The studio passes no flag, so studio captures run without keepalive from the next seca
start. Android keeps its keepalive until the stall is retested there. Documented in
`docs/seca_ct331_protocol.md`. Tests: `test_no_keepalive_by_default`,
`test_keepalive_read_query_during_acquisition_when_enabled`,
`test_stall_sends_read_nudge_without_keepalive`, `test_rejects_negative_keepalive`.

Checks: rustfmt, cargo build, 362 Rust tests, clippy, dashboard JS, Python compile and seca unit
tests pass; the `rg` guard steps of `scripts/check.sh` could not run (ripgrep not installed).
Release binary rebuilt; the running studio launches collectors from it, so the next Verity start
uses the new watchdog without restarting the studio.

Live test of the new Verity watchdog (Verity collector started and stopped through the studio API,
~110 s; it was stopped before and is stopped again): inconclusive. All 22 connections ended at
stream start with `PMD PPG command rejected: error_code=13`, which in Polar's PMD error table
means the device is on its charger. Nothing streamed, so no watchdog was exercised. Retest at the
next session with the Verity worn and at rest: expect no `acc_watchdog_timeout`. Note: the
studio API rejects POSTs without the `x-openphys-studio` header (CSRF guard); a first attempt
without it changed nothing.
Retest with the Verity worn and the wearer still (collector started and stopped through the studio
API, ~4 min, left stopped as before): **1 connection, 0 watchdog timeouts, 0 reconnects** over
231 s of ACC. Resting ACC frames: median 94 samples, max 102; one inter-arrival of 2.02 s, which
the old 2 s watchdog would have turned into a reconnect. Fix confirmed on hardware.

### BP5S: 60 s measurement limit

Owner decision: a cuff measurement running more than 60 s is cut loose.

- `src/bp5s/session.rs`: `MEASURE_LIMIT` 180 s → 60 s, counted from the start-measurement command
  (after scan/handshake). This applies to every measurement: Run test, Measure and Loop. Past the
  limit the session sends STOP (the cuff deflates) and records `bp5s_measurement_abandoned`, as
  before. The wait for the next message is now capped at the time remaining, so the cut lands at
  60 s instead of up to 15 s later. `docs/ihealth_bp5s.md` updated.
- `src/studio/test_run.rs`: the Run test outer backstop is now 90 s instead of 210 s (connect plus
  the 60 s limit).
- Trade-off: in the studio log, measuring time (start command to result) was mostly 36–49 s, but
  some valid readings took longer, up to 72 s. Those will now be abandoned instead of completing.
- Checks: rustfmt, build, 362 cargo tests and clippy pass (`rg` steps not run: ripgrep missing).
  Deployed: release rebuilt and studio restarted with nothing recording.

### Verity offline (on-sensor) recording

Owner request after stress test 1: a safety net for data lost in BLE dropouts. Proposal and
protocol: `docs/verity_offline_recording.md` (layouts from Polar's Apache-2.0 BLE SDK; no SDK code
used).

**Hardware finding (`verity-offline probe`, collector stopped, ~30 s):** a measurement type cannot
stream online and record offline at the same time. With PPG, ACC or PPI streaming online, the
offline start of the same type returns PMD error 6 and status reports `online`. Mixed types work:
online PPG + ACC with offline PPI; offline HR (PMD type 14) also starts. So a raw PPG/ACC backup
alongside the live stream is impossible on this firmware; the design trades live data for
loss-proof data per type.

**Implemented**

- `src/verity_offline/`: `protocol.rs` (offline start = online start with bit 7 on the type byte,
  status query 0x05, PS-FTP request frames and response reassembly, `PbPFtpDirectory` decoding,
  `/PMDFILES.TXT`, `.REC` parsing), `session.rs` (PMD offline start/stop/status, PS-FTP
  list/get/remove over GATT, every exchange logged raw), `cli.rs`.
- `training_sensors verity-offline status|start|stop|list|download|delete|probe`. Takes the Verity
  collector lock; logs to WAL source `arm_verity_offline`; `download` writes `.REC` files plus
  `manifest.json` (size, SHA-256, frames, device-local start time) under ignored
  `data/verity_offline/`; `delete` removes only recordings whose files all downloaded and verified
  (and refuses while recording) unless `--force`.
- Collector `--verity-offline off|backup|full` (default `backup`; studio passes its own
  `--verity-offline`, default `backup`): `backup` streams PPG, ACC, GYRO online and records PPI
  and HR on the sensor (PPI is no longer live); `full` records PPG, ACC, PPI, HR on the sensor
  with no online PMD stream, and falls back to online for a type whose offline start fails.
  Offline starts run before online streams; the pre-start stop now covers online types only (a
  stop also ends an offline recording); a deliberate Ctrl-C (studio Stop) stops the offline
  recordings so files are complete, other disconnects leave them recording.
- `PmdParser::note_control_write` ignores offline starts.
- Studio: Verity tab **Download sensor recordings** (`POST /api/verity-offline/{download|list|status}`,
  one-shot process `verity_offline`, refused while the collector runs).
- Tests: protocol (SDK byte examples, framing, directory, `.REC`), session against a fake sensor
  with a scripted file system (start/already-recording/stop, busy type fails loudly,
  list via index and via directory walk, download, remove, missing file), collector backup and
  full modes (offline before online, no pre-start stop of offline types, full-mode fallback,
  HR-only liveness), parser, studio args. 379 Rust tests, clippy, rustfmt, dashboard JS pass.

**Hardware round trip:** offline PPG, ACC, PPI, HR for ~3.7 min: no files listed while recording;
after stop, 4 files (PPG 75 kB / 271 frames, ACC 29 kB / 105 frames, PPI, HR) downloaded in ~24 s
including connect and all verified; frames are byte-identical in format to online PMD frames
(PPG compressed type 0, ACC compressed type 1), continuous over 220 s; resting ACC frames reached
2.34 s of device time. `delete` removed all four from the sensor. Then the studio-launched
collector in `backup` mode: one connection, offline PPI and HR started, online PPG, ACC, GYRO
confirmed; studio Stop ended the offline recordings; download fetched and verified PPI and HR.
Collector left stopped, as before.

**Open**

- Decode offline PPI/HR frames and merge offline files into analysis by device timestamp.
- A session-level "Verity full mode" toggle in the studio (currently the studio launch flag).
- PS-FTP downloads use 20-byte request frames; responses are fast but a larger MTU is untested.
- Periodic offline-status check during streaming (the sensor auto-stops recordings below 300 KB
  free); today status is only checked at each connection.

### Stress test 1: offline multi-sensor analysis pipeline (engineering notes)

Analysis-only, no collector or source changes; scripts and outputs in ignored
`data/analysis/stress_test_1_20261101/report/`, physiological results in the private report there.

- **Extraction.** `training_sensors replay` per WAL (write-ahead log) segment for the H10, Verity,
  markers and BP5S (blood-pressure cuff); the seca journal decoded with `scripts/seca_replay.py`
  into a counter-indexed array (gaps kept as missing). PM5 (Concept2 performance monitor)
  strokes, force and status came from `training_sensors archive` run on a scratch copy of the
  `rower_pm5` WAL: the replay JSONL (JSON lines) carries only USB (Universal Serial Bus)
  transaction metadata, not decoded strokes.
- **seca to H10 clock.** The seca Bluetooth receipt clock wanders ±30 ms (lower-envelope fit);
  a straight line from seca sample index to H10 device time leaves ±50 ms of slow wander. A
  smooth mapping (15 s knots) fitted on paired R peaks pairs 5,747 of 6,447 seca beats with
  median residual 0 ms (5-95% about ±2 ms). Beat-to-beat RR (R-to-R interval) agrees to ~1 ms
  at rest.
- **Verity clock this session.** Device time was 39.726 s ahead of the H10 at the first tap set
  and 39.764 s at the second, ~60 min later: drift 10.6 ppm (parts per million). Both sets matched
  5/5 taps (SD (standard deviation) 6 and 9 ms). The drift estimated from receipt clocks alone
  was 6.8 ppm, which would misplace late-session photoplethysmography (PPG) by ~14 ms, so use
  both tap sets. Both accelerometers registered the taps strongly (8-13 g/sample of jerk). Pitfalls:
  near the second marker the H10 also shows a burst of movement before the taps, and the tap
  matcher must use the clean 5-tap cluster, not the first burst.
- **Detection.** A seca QRS detector with a 240 ms refractory period can miss closely following
  beats and mislocates beats next to single-block gaps (zero-filled samples create energy steps; the
  same zero-filling creates needle artefacts in filtered display strips, so interpolate across
  gaps before filtering). The beat-classification screen uses a 200 ms refractory period, masks
  ±40 ms around gaps and compares each QRS with a local ±20-beat template. The back-worn H10 R
  detector produces many false or misplaced R peaks during rowing. Beat-level work during exercise
  needs seca + H10 consensus.
- **Cloud seca chunks.** Earlier seca recordings uploaded from the phone app were fetched from the
  cloud service read-only with per-file SHA-256 manifests; 0 hash mismatches. Cloud chunks use the
  same frame format as local journals (base64 payloads instead of hex), so
  `seca_replay.decode_packet` works unchanged.

### seca: mains interference on USB

Owner observation: with the seca CT331 (12-lead electrocardiograph) connected by USB (Universal
Serial Bus) cable, recordings carry heavy mains (50 Hz) interference; the owner attributes it to a
poorly insulated input cable. Over Bluetooth on battery, mains content is negligible (stress test 1:
50-200 Hz harmonics 1.0-1.1x the neighbouring spectrum). Prefer Bluetooth/battery captures for
waveform analysis; USB captures (e.g. 8-32 kHz) need mains handling before ST-segment or
high-frequency QRS analysis. Root cause (cable shielding vs ground loop via the host) not tested.

## Session 2 November 2026

### Pilot cloud service outage: memory-limit livelock

- **Symptom.** The public site returned HTTP 502 (bad gateway) from the CDN (content delivery
  network). The reverse proxy was up; the Rust `cloud` process was "active" but answered nothing,
  not even on loopback. Its last log line was a failed ingest attempt many hours earlier.
- **Cause (immediate).** The process sat at its systemd `MemoryHigh` limit with swap full. With
  nothing reclaimable, `MemoryHigh` throttles allocations indefinitely without reaching
  `MemoryMax`, so the service hung instead of being killed and restarted.
- **Recovery.** Service restart. The new process quickly grew back to the limit with swap full,
  so more swap was added as a stopgap; latency and memory-stall pressure then returned to normal
  and uploads succeeded.
- **Root cause (open).** Not the 2 h per-user dashboard history: no dashboard or admin-overview
  requests arrived after the restart (only phone H10 and seca batch uploads), and ingest does not
  build dashboard runtimes. Heavy CPU was in Tokio worker threads and the in-process archiver
  held its lock, so startup WAL (write-ahead log) catch-up or archiving after a long backlog is
  the main suspect. Separately, admin-overview builds a dashboard runtime for every user and
  nothing evicts runtimes, which is unbounded growth over days.
- **Follow-ups.** Profile startup/archiver memory; evict idle dashboard runtimes; make the memory
  guard fail loudly (restart) rather than throttle forever; external uptime alerting (the outage
  was found by hand). More swap is a stopgap, not a fix.

### EEG (electroencephalography) eyes-open / eyes-closed protocol runner (exploratory)

Quick tool for an exploratory test of whether the seca CT331 can record posterior alpha (8-13 Hz)
over Bluetooth on battery. `scripts/eeg_eyes_protocol.py` serves `scripts/eeg_eyes_protocol.html`
on port 8790 and proxies the studio API and seca SSE (server-sent events) stream. Leads are
re-referenced to the left mastoid (R electrode): O1 = I, O2 = II, P3/P4/Fz = V1/V2/V4 + (I+II)/3,
EOG (electro-oculogram) = V5 - V6. Protocol: settle 60 s, blink calibration 10 s (5 cued blinks),
recovery 20 s, Run A 12 x 30 s, break 60 s, Run B 12 x 30 s (870 s); within each pair the
open/closed order is randomised and a block with the same state as the previous one has no spoken
cue. Every cue is written as a studio marker (`eeg:A03:closed` etc., manual_events WAL) and to a
local JSON-lines log under `data/eeg_eyes/`. The page shows 1-40 Hz traces, a 4 s spectrum, the
alpha time course, per-block alpha and a threshold predictor fitted on Run A and tested on Run B;
the canonical analysis (logistic regression, whole-block splits) will be offline from the WAL.
Self-test: a synthetic 20 µV 10 Hz sine gives 200 µV² alpha with the peak at 10.0 Hz; one
`eeg:self_test` marker was written to check the marker path (the studio needs the
`x-openphys-studio` header on POSTs).
Trace views added: all electrodes against the left mastoid (O1, O2, P3, P4, right mastoid, Fz,
above/below eye, EOG), the 12 seca leads as recorded, or posterior + EOG. First live look
over Bluetooth at 2 kHz: ~2004 Hz delivered, 0 missing blocks, no lead-off; scalp channels 5-8 µV
RMS (root mean square) after 1-40 Hz filtering, with eye artefacts clearly visible on Fz and the
eye electrodes.
Fix: the cue clock and live analysis now run from a Web Worker timer. Chrome throttles main-thread
timers in hidden or background tabs (seen live: analysis updates about a minute apart in a hidden
tab), which would have delayed cues. Signal check: one seca gap of 32 blocks (~0.5 s at 2 kHz) in
the first minutes over Bluetooth; O1 carried ~25x more 49-51 Hz power than O2 (likely worse
electrode contact; mains is outside the 8-13 Hz band but signals contact quality).
After swapping the O1 electrode for a fresh one, its 49-51 Hz power rose (~40 to ~180-220 µV²,
stable over ~20 s); against the left mastoid: P3 ~300, O1 ~200, right mastoid ~95, Fz ~45, P4
~18, eye electrodes ~12-15, O2 ~2 µV². Mains is outside 8-13 Hz and far from clipping (~15-25 µV
amplitude), so it was judged acceptable for the alpha protocol.
After a nearby device was switched off (no electrode change), 49-51 Hz power dropped to O1 ~4-5, O2 ~3-4, P4 ~1, right mastoid ~3, Fz ~1-2,
P3 ~33 µV² (stable over ~10 s); scalp channels 6-9 µV RMS; stream 2002 Hz, no new gaps, no
lead-off.

### EEG eyes-open / eyes-closed: full protocol run and offline analysis (engineering notes)

Full protocol (870 s, 24 blocks) over Bluetooth at 2 kHz; analysis script and outputs in ignored
`data/analysis/eeg_eyes_20261102/`, physiological results kept there only.

- **Data integrity.** 137,517 blocks decoded from the journal; the only loss was the earlier
  32-block gap, before the protocol; 0 missing samples during the runs. Cue jitter vs schedule
  ≤14 ms with the Web Worker clock. All 36 stage markers reached the manual_events WAL.
- **seca sample clock.** A lower-envelope fit of receipt time vs sample index gives a sample rate
  ~1,434 ppm above nominal against the host clock (~2,002.9 Hz at the 2 kHz setting, consistent
  with the studio's "delivered 2002 Hz"). Over 15 min that is ~1.3 s, so cue/marker alignment
  must use a fitted clock, never `index / 2000`. Envelope residual 5-95% about -60 to +86 ms.
- **Noise.** Quantisation (1.526 µV/count) gives a floor of ~2e-4 µV²/Hz; the observed 30-45 Hz
  floor on scalp channels is ~0.1 µV²/Hz, so effective noise (amplifier plus physiology) is
  ≤ ~2 µV RMS in 1-40 Hz. 49-51 Hz during the runs: ≤3.5 µV² on all channels except P3 (~47).
- **Feasibility.** The seca resolved the expected posterior eyes-closed alpha (8-13 Hz) increase,
  strongest on O1/O2 and weakest frontally, block-level separable in both runs; a threshold
  fitted on Run A and tested on Run B classified 5 s windows well above chance (block-permutation
  p = 1/924). A blink-excised control kept the effect. Eye-channel-only features classify eye
  state almost perfectly, so they stay out of the predictor, as planned. The alpha level shifted
  between runs, so B-trained thresholds transfer worse to A; per-session calibration or
  normalised features are needed.
- **Next.** Run C after removing and reapplying the electrodes, then another day, to test transfer
  across setups.

## Session 3 November 2026

### Stress test 1: arm PPG during rowing (engineering notes)

Analysis-only; scripts `rowing_ppg.py` and `rowing_ppg_fig.py` and outputs in the ignored
`data/analysis/stress_test_1_20261101/report/`; physiological results stay there.

- **Method.** Verity PPG (photoplethysmography, upper arm, ~55 Hz, gapless while rowing) mapped
  to the H10 clock with the two tap sets, resampled to 200 Hz, band-passed 0.3-15 Hz. Decomposed by
  alternating averages into a stroke-locked part (indexed by PM5 (Concept2 performance monitor)
  stroke phase, 200 bins) and a beat-locked part (time since the seca R peak), then per-beat foot
  (intersecting tangents) and amplitude on the signal with the stroke-locked part removed.
  Beats of interest compared with reference beats at the same stroke phase (±0.05) within ±60 s.
- **Signal share while rowing.** Stroke-locked 66% of variance, beat-locked 5%, residual 29%.
  After subtraction the cardiac pulses are visible beat by beat; per-beat R-to-foot IQR
  (interquartile range) ~30 ms.
- **Limits.** Stroke-phase profiles of pulse timing and amplitude are dominated by stroke-to-stroke
  motion noise near the catch and late recovery (per-bin IQR up to ~190 ms), so they cannot
  separate pressure effects from motion; the hydrostatic effect of arm height is inside the
  stroke-locked part and cannot be separated without an arm-height reference. Amplitude is PPG
  volume, not pressure, and overlapping pulses at high heart rate bias peak-minus-foot amplitudes.
  For beats with a different QRS morphology, the R fiducial may sit at a different point of
  activation than for reference beats.
- **Sync and per-beat QC figures** (`sync_check.py`): tap-set residuals after the linear clock fit
  are within ±11 ms per tap (Verity ACC sample interval ~18.6 ms), offset 39.726 s, drift 10.6 ppm.
  Of 3,024 rowing beats, 56% give a plausible R-to-foot (80-160 ms); by stroke-phase decile the share
  is 83-96% from the end of the drive to mid-recovery (0.2-0.5 of the cycle), 82% just before the
  catch, and 9% at 0.7-0.8 (late recovery, body coming
  forward), so per-stroke artefact removal (accelerometer/gyro regression, per-stroke templates)
  is the next step.
- **v2 (`rowing_ppg2.py`, `rowing_peaks.py`, `rowing_v2_html.py`).** Bug in v1: the per-beat
  max-slope search ran to the next R + 120 ms, so at high heart rates it could take the next beat's upstroke
  (values of 460-490 ms). Searches are now bounded to the beat's own pulse. Foot timing by matching
  each beat's upstroke derivative (30-200 ms after R, local trend removed, parabolic sub-step shift)
  to the median upstroke; peaks searched between a beat's foot and the next beat's foot. Plausible
  feet (70-160 ms): 56% (v1) -> 94-96%; median beat-to-beat change of foot time 7.5-8.3 ms; peak
  timing is ~3x noisier (~21 ms), so feet are used for timing and peaks for amplitude.
  Motion template: whole-exercise stroke average (estimated jointly with the beat-locked average)
  vs a per-stroke median of ±10 neighbouring strokes after removing the beat-locked part. Their
  stroke-phase profiles of foot timing agree from 0.25 to 0.85 of the stroke; around the catch and
  in late recovery the whole-exercise template leaves stroke-to-stroke motion residue that inflates
  amplitude and peak-time profiles. An accelerometer regression on top did not improve consistency.
- **Matched pulse-shape comparison (`rowing_bshape.py`).** Each beat of interest is paired with
  reference beats (not adjacent to another beat of interest) at the same stroke phase (±0.03) within
  ±90 s, so motion artefact is matched and the raw PPG can be compared without artefact removal;
  paired differences bootstrapped over beats of interest. Additional matching on the preceding R-R
  interval (±15 ms) was rejected: such reference beats exist only at other times of the session, with different signal level
  and motion, so it is not a like-for-like comparison. Report ECG panels now show the 8 independent
  leads (I, II, V1-V6).

### Verity temple-placement fit check (live)

Verity collector started through the studio API (`POST /api/proc/verity/start`, header
`x-openphys-studio`) for a live check of PPG (photoplethysmography) at the temple; it was not running
before (studio launched with `--no-verity`). Streaming confirmed (PPG ~1.4 packets/s, ACC
(accelerometer) and gyro on); the live waveform is viewed in the studio Verity tab. The wearer stops
the collector from the tab when done.

## Session 27 November 2026

### Stress test 2 setup: H10 (new strap unit) + Verity + PM5

Protocol (owner): 5 taps of the Verity on the H10 for clock alignment, then a 20 min row.
Studio launched with `scripts/studio.sh --h10-target <new H10 ID>`; collectors H10, Verity
(`--verity-offline backup`) and PM5 (Concept2 performance monitor) started at launch.
A **Start all** from the page a few seconds later also started a seca capture (2 kHz, Bluetooth)
and the BP5S (blood-pressure cuff) 30 s loop; both were stopped through the studio API within a
minute because this session is H10 + Verity + PM5 only (an owner decision for this test, not an
error-triggered stop). Two cuff measurements had started: the first ended with cuff error 4
(pressurization slow), the second was stopped (deflated) about 1 s in.
New H10: one 8 s connect timeout, then connected first retry (firmware 5.0.0); ECG (electrocardiogram)
~1.8 packets/s, ACC (accelerometer) ~5.6 packets/s, HR (heart rate) 1/s. Verity: PPG
(photoplethysmography) ~1.4, ACC ~0.6, gyro ~0.6 packets/s, PPI recorded on the sensor (backup).
PM5: USB (Universal Serial Bus) status bursts arriving. Start marker written to `manual_events`.
About a minute after launch the H10, Verity and PM5 collectors were all stopped and restarted
together (one SIGINT, restarts 2-6 s later), before the first tap set; the trigger came from the
page, not from the agent's API calls (which stopped only seca and the BP5S loop).

### Publishing the PM5 / BP5S / Verity-offline / studio work

Privacy pass before the first push of this work: Verity offline test fixtures used a real
recording date and start time in their `/U/0/<date>/R/<time>/` paths and `.REC` start time; they
now use synthetic values (`20240102`, `030405`), tests unchanged otherwise (14 pass). Earlier log
entries were made generic where they described a person's beat findings, exercise heart rate,
production server memory/swap/disk figures or where recordings are stored. Owner decision: the
iHealth BP5S identify key (from the public SDK's native library, the same for every BP5S) is
published in `src/bp5s/protocol.rs`; `scripts/ihealth_resolve_keys.py` reproduces it from the SDK.
Checks: rustfmt, build, 379 Rust tests, clippy and dashboard JavaScript pass; the `rg` guard steps
of `scripts/check.sh` did not run (ripgrep not installed).
