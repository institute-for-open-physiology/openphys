# iHealth BP5S (Neo) blood-pressure monitor

OpenPhys controls the BP5S directly over Bluetooth LE, without the iHealth app. It can take a
measurement on demand, set the cuff clock and read stored readings. During a measurement it
records the live cuff pressure and the cuff's 50 Hz pulse channel. Every GATT write and
notification is logged raw.

Code: `src/bp5s/` (`protocol.rs` framing, handshake and messages, `session.rs` BLE session,
`derive.rs` readings and waveform).

## Use it

```bash
cargo run -- bp5s info --data-dir data                # battery, set clock, list stored readings
cargo run -- bp5s measure --data-dir data --delay 10  # INFLATES THE CUFF after 10 s
cargo run -- archive --data-dir data
```

Wake the cuff with its button if it is not advertising. By default the first device advertising as
`BP5S...` is used; `--target` picks one by peripheral ID or name fragment. One session is one
operation; every session also reads the battery level (a measurement reads it after the result, so it
adds no delay before inflating; a failed read is logged and does not affect the reading). The cuff drops the link afterwards anyway, so to repeat a measurement, run the command
again.

If a measurement is abandoned for any reason (Ctrl-C, the cuff going silent for 15 s, the 60 s
limit, a link error), the host sends STOP so the cuff deflates, and records
`bp5s_measurement_abandoned`. The memory-delete (`0x43`) and queue-clear (`0x47`) commands are never
sent.

### When readings are reliable

The BP5S is a resting, upper-arm, oscillometric monitor. Readings are reliable only with the arm
relaxed, still and supported at heart level. They work once seated after exercise, but not during
exercise, and especially not during arm exercise such as rowing: muscle tension in the cuffed arm
pushes air out and swamps the oscillations. In testing, tension produced cuff error 4
("pressurization slow") and error 1 ("no high pressure").

The pulse channel **cannot be used for pulse arrival time or arterial stiffness**. Aligned with H10
ECG on the host clock, the pulse onset sat anywhere from about 85 to 815 ms after the R peak. It
was beat-locked within each measurement but shifted between measurements: a variable delay inside
the cuff that its data does not expose. For pulse-arrival timing, use the H10 ECG with a
device-timestamped PPG. Cuff heart rate agreed with H10 ECG heart rate to within about 1 bpm.

## Data

`source=arm_bp5s` holds the standard GATT records: `gatt_write_request` / `gatt_write_result` /
`gatt_write_error`, `gatt_notification`, plus scan, connect, subscribe and disconnect records and
`collector_event`s (`bp5s_identified`, `bp5s_clock_set`, `bp5s_result`, `bp5s_device_error`, ...).

`archive` derives:

| stream       | one row per | columns |
|--------------|-------------|---------|
| `bp_reading` | reading | `origin` (`measurement` or `memory`), `systolic_mmhg`, `diastolic_mmhg`, `pulse_bpm`, `irregular_heartbeat`, `hsd`, `measurement_index`, `memory_index`, `device_unix_s`, `body_movement` |
| `bp_wave`    | sample | `phase` (`fill` or `pulse`), `pressure_mmhg`, `pulse_raw`, `packet_index`, `sample_index`, `beat`, `recovered`, `measurement_index` |
| `battery`    | battery reply | `battery_percent`, `reason = bp5s` |
| `raw_gatt`   | write/notification | raw bytes |

The cuff gives its samples no timestamps, only an 8-bit packet counter. Packets arrive every
80.010 ms (measured against the host clock), each carrying 4 new pulse samples: 50 Hz.
`sample_index = packet_index * 4 + k` puts the samples on that clock. Each packet also repeats the
previous packet's 4 samples, so one lost packet is recovered (`recovered = true`). Longer gaps are
recorded as a `bp5s_pulse_gap` event and never filled.

## Protocol

From the public iHealth Android SDK 2.9.4.4 (`BleCommProtocol`, `IdentifyIns`, `A1InsSet_Bp5s`),
verified against a cuff:

- **GATT:** service `636f6d2e-6a69-7561-6e2e-425056323500` (ASCII `com.jiuan.BPV25`). The host
  writes to `rec.jiuan.BPV25` (`7265632e-...`) and the cuff notifies on `sed.jiuan.BPV25`
  (`7365642e-...`). MTU 23.
- **Host frame:** `B0 len state seq A1 <cmd> <data> checksum`. Payloads over 15 bytes must be split
  into **separately framed** chunks of at most 14 bytes, with `state` counting down. A single
  frame chopped at the MTU is silently ignored; this was the original dead end.
- **Cuff frames** start `A0`. 6-byte frames are ACKs. Every other frame with `state != F0` must be
  acknowledged with `B0 03 (A0 | state & 0x0F) seq+1 A1 checksum`.
- **Identify:** the cuff will not respond to commands until it is authenticated. The host sends
  `A1 FA wrev(R1)`, where `R1` is a random challenge. The cuff answers with 48 bytes:
  `device_id | R1' | R2'`. With `Ka = XXTEA(nibbleswap(product_key), nibbleswap("Ch/HQ4LzItYT42s="))`
  and `k = XXTEA(wrev(device_id), Ka)`, the host checks that `XXTEA(wrev(R1'), k) == R1`, which
  proves the cuff knows the key. It then replies `A1 FC wrev(XXTEA(wrev(R2'), k))`, and the cuff
  confirms with `FD`. XXTEA here works on big-endian words; `wrev` reverses each 4-byte word.
- **Product key:** `getKey("BP5S")` from the SDK's native `libiHealth.so`.
  `scripts/ihealth_resolve_keys.py` reproduces the whole product-to-key table from the public SDK
  download.

| command | meaning |
|---|---|
| `A1 20 00 00 00` -> `20 [battery %, status]` | battery |
| `A1 21 <unix u32 BE> <standard-time offset min i16 BE>` -> `21 ...` | function info; **sets the cuff clock** |
| `A1 40 01 00 00` -> `40 [_, n_hi, n_lo]` | number of stored readings |
| `A1 41 01 00 00` -> `41 [_, more, record x 10 B]` | stored readings: `[index u16][unix u32][sys-dia][dia][pulse][flags]` |
| `A1 31 00 00 4B 00 29 00 1B 1E` | start an online measurement (inflates) |
| `30` / `32` (host echoes `A1 32`) | zeroing / zeroing done |
| `3E [p_hi p_lo ...]` | cuff pressure during the initial fill |
| `3C` / `3D [counter p_hi p_lo s0..s3 s4..s7]` | pulse wave: `s0..s3` new, `s4..s7` the previous packet's; `3D` marks a beat |
| `36 [sys-dia, dia, pulse, ihb, hsd]` (host echoes `A1 36`) | result |
| `38 [err]` / `3B` / `37 00 00 00` | cuff error / interrupted by the cuff / host stop |

Pressure conversion: raw to mmHg is `(raw * 300 + 150) / 4096`.

## Tests

`cargo test bp5s` covers framing, ACK and sequence handling, multi-frame reassembly, the identify
handshake (against a synthetic cuff that computes its half from the key), message decoding, the
waveform derivation, and full `info`/`measure` sessions against a scripted fake cuff; each session
test replays the WAL it wrote. A recorded handshake from a real cuff contains a device identifier,
so it stays outside git. To check against one byte for byte, run
`BP5S_GOLDEN_HANDSHAKE=path.json cargo test recorded_handshake_matches -- --include-ignored`.
