# Polar Verity Sense offline recording (on-sensor backup)

Status: implemented (`training_sensors verity-offline`, collector and studio `--verity-offline`,
studio Verity-tab download button). Hardware results are in `PROJECT_LOG.md`.

## Why

The Polar sensors do not buffer online PMD streams: anything sent while the BLE link is down is
lost (stress test 1 lost 17.5% of Verity PPG and 24% of ACC to reconnect churn). The Verity Sense
can also write measurements to its own flash ("offline recording", firmware >= 2.1.0). Those files
survive disconnects and can be downloaded afterwards over PS-FTP, so they are the only way to
recover data from a dropout.

## Protocol (from Polar's Apache-2.0 BLE SDK; no SDK code is used)

- **Start offline**: the online PMD start command with bit 7 set in the measurement-type byte,
  `[0x02, 0x80 | type, settings TLVs...]`. Stop is the online stop `[0x03, type]`. No security
  TLV is sent (recordings are stored unencrypted; the SDK makes encryption optional).
- **Status**: `[0x05]`; each response parameter byte is `state << 6 | type`, state 0 none,
  1 online, 2 offline, 3 both.
- **PMD control errors** used here: 6 already in state, 13 device in charger, 14 disk full.
- **Files**: `/U/0/<yyyyMMdd>/R/<HHmmss>/<TYPE>[n].REC` (device-local time), listed through
  `/PMDFILES.TXT` (`"<size> <path>"` per line) or recursive directory GETs. Large recordings are
  split into `TYPE0.REC`, `TYPE1.REC`, ...; each part is a complete file.
- **PS-FTP request** on `fb005c51`: RFC76 frames (`next | status<<1 | seq<<4` header), message =
  `[len & 0xff, (len >> 8) & 0x7f]` + protobuf `PbPFtpOperation {command=1 (GET 0, REMOVE 3),
  path=2}`. Responses: status 3 = more, 1 = last, 0 = error/empty with a 2-byte LE error code
  (103 no such file, 202 system busy).
- **.REC layout**: security byte (0 = none), 16-byte header (magic `2B 4C 7C 3D`), 20-byte ASCII
  start time, settings (`len` + GET-settings TLVs), security-info length (+ info), then repeated
  `u16 LE length + online-format PMD data frame`. The frames are byte-identical to online PMD
  frames, so the existing PPG/ACC decoders apply.

## Constraint that shapes the design

Polar's SDK documentation states that online streaming and offline recording **cannot run at the
same time for the same measurement type** (the second start returns "already in state"); HR is
the exception because it uses the standard Heart Rate service. Different types can be mixed.
**Confirmed on hardware** (`verity-offline probe`): with PPG, ACC or PPI streaming online, an
offline start of the same type returns error 6 and status reports `online`; online PPG + ACC
alongside offline PPI works, and offline HR runs alongside online streams.

## Design

1. **`training_sensors verity-offline <action>`** (Verity collector must be stopped; it takes the
   Verity collector lock): `status`, `start --types ...`, `stop`, `list`, `download`, `delete`.
   Every GATT write and notification is logged to a separate WAL source `arm_verity_offline`, so
   the downloaded bytes are canonical raw data in the WAL. Downloaded files are also written to
   `data/verity_offline/<date>/<time>/` (ignored) with a `manifest.json` (size, SHA-256, frame
   count, start time) after each file parses as a valid .REC. Recordings are only deleted from
   the sensor by an explicit `delete` (or `download --delete-after` once every file verified).
2. **Collector `--verity-offline <mode>`**:
   - `off`: previous behaviour.
   - `backup` (default): stream PPG, ACC and GYRO online as before; record PPI and HR on the
     sensor (PPI moves from online to offline). On every connection the collector starts them, or
     finds them already recording, before any online stream starts. Online types alone get the
     pre-start stop, because a stop also ends an offline recording.
   - `full`: record PPG and ACC (plus PPI and HR) offline only; no online PMD streams (HR service
     only, for liveness; the any-PMD watchdog is off and the notification watchdog uses the 6 s
     long-frame window). Nothing is lost to the link, at the cost of the live waveform view. A
     type whose offline start fails (disk full, charger) is streamed online instead.
   - A deliberate stop (Ctrl-C, i.e. studio Stop) also stops the offline recordings so the files
     are complete; watchdog or error disconnects leave them recording.
3. Studio: a Verity-tab button to download recordings (runs `verity-offline download` with the
   collector stopped).

## Not covered

- Encrypted recordings (security strategy != 0) are rejected by the parser.
- Offline triggers (record from power-on) are not used: a manually started recording already
  continues through disconnects.
- Merging offline samples into the online WAL streams; the offline files are kept as their own
  source and analysis joins them by device timestamp.

## Practical notes (measured)

- Files appear only once a recording stops (none were listed during a ~3.5 min recording).
- Each type started separately gets its own `/U/0/<date>/R/<time>/` directory.
- Sizes: PPG 55 Hz ~21 kB/min (~1.3 MB/h), ACC 52 Hz ~8.4 kB/min; PPI and HR are tiny.
- Download ran at ~6-7 kB/s with 20-byte request frames (an hour of PPG + ACC ~4-5 min).
- Right after a stop, the next connection once timed out subscribing PMD control; a retry a few
  seconds later worked.
- Resting Verity ACC frames in the files reached 2.34 s of device time, above the old 2 s stream
  watchdog (see the stream-watchdog fix in PROJECT_LOG.md).
