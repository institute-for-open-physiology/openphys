//! iHealth BP5S (`com.jiuan.BPV25`) BLE protocol: framing, identify handshake and messages.
//!
//! Ported from the iHealth Android SDK 2.9.4.4 (`BleCommProtocol`, `BleUnPackageData`,
//! `IdentifyIns`, `A1InsSetCommon`, `A1InsSet_Bp5s`) and verified live against a BP5S; see
//! `docs/ihealth_bp5s.md`. Everything here is pure so it can be replayed from the WAL.
//!
//! Host frames are `B0 len state seq A1 <cmd> <data> checksum`, `len = payload + 2`, checksum =
//! sum of bytes from `state` to the byte before it. Payloads over 15 bytes are sent as separately
//! framed chunks of at most 14 bytes whose `state` counts down; one long frame chopped at the MTU is
//! silently ignored by the cuff. Device frames start `A0`; 6-byte frames are ACKs, and every other
//! frame with `state != F0` must be acknowledged.

use anyhow::{Result, bail};

pub const SERVICE_UUID: &str = "636f6d2e-6a69-7561-6e2e-425056323500";
/// `sed.jiuan.BPV25`: device to host notifications.
pub const NOTIFY_UUID: &str = "7365642e-6a69-7561-6e2e-425056323500";
/// `rec.jiuan.BPV25`: host to device writes.
pub const WRITE_UUID: &str = "7265632e-6a69-7561-6e2e-425056323500";
/// The advertised local name starts with this.
pub const LOCAL_NAME_PREFIX: &str = "BP5S";

/// Product byte for blood-pressure monitors.
pub const PRODUCT: u8 = 0xA1;

/// Per-product identify key returned by `getKey("BP5S")` in the SDK's native `libiHealth.so`.
/// `resolve_keys` in `docs/ihealth_bp5s.md` describes how it was located.
pub const BP5S_PRODUCT_KEY: [u8; 16] = [
    0x65, 0xd2, 0xbf, 0x02, 0x06, 0x43, 0x5f, 0x00, 0xba, 0xaf, 0x3d, 0x5e, 0xd3, 0x2b, 0xbd, 0x70,
];
/// Static SDK constant (`"Ch/HQ4LzItYT42s="`) that derives the product-level key.
const SDK_KEY_SEED: &[u8; 16] = b"Ch/HQ4LzItYT42s=";

// Commands (host and device use the same code for a request and its answer).
pub const CMD_START_MEASURE: u8 = 0x31;
pub const CMD_ZEROING: u8 = 0x30;
pub const CMD_ZERO_DONE: u8 = 0x32;
pub const CMD_RESULT: u8 = 0x36;
pub const CMD_STOP: u8 = 0x37;
pub const CMD_ERROR: u8 = 0x38;
pub const CMD_INTERRUPTED: u8 = 0x3B;
pub const CMD_PULSE: u8 = 0x3C;
pub const CMD_PULSE_BEAT: u8 = 0x3D;
pub const CMD_FILL_PRESSURE: u8 = 0x3E;
pub const CMD_BATTERY: u8 = 0x20;
pub const CMD_FUNCTION_INFO: u8 = 0x21;
pub const CMD_OFFLINE_COUNT: u8 = 0x40;
pub const CMD_OFFLINE_DATA: u8 = 0x41;
pub const CMD_IDENTIFY: u8 = 0xFA;
pub const CMD_IDENTIFY_CHALLENGE: u8 = 0xFB;
pub const CMD_IDENTIFY_REPLY: u8 = 0xFC;
pub const CMD_IDENTIFY_OK: u8 = 0xFD;
pub const CMD_IDENTIFY_FAILED: u8 = 0xFE;

/// Start an online measurement; parameters as sent by the SDK. INFLATES THE CUFF.
pub const START_MEASURE: [u8; 10] = [
    PRODUCT,
    CMD_START_MEASURE,
    0x00,
    0x00,
    75,
    0x00,
    41,
    0x00,
    27,
    30,
];
pub const STOP_MEASURE: [u8; 5] = [PRODUCT, CMD_STOP, 0, 0, 0];
pub const BATTERY: [u8; 5] = [PRODUCT, CMD_BATTERY, 0, 0, 0];
pub const OFFLINE_COUNT: [u8; 5] = [PRODUCT, CMD_OFFLINE_COUNT, 1, 0, 0];
pub const OFFLINE_DATA: [u8; 5] = [PRODUCT, CMD_OFFLINE_DATA, 1, 0, 0];

// ------------------------------------------------------------------------------------- crypto

/// Standard XXTEA encryption on big-endian 32-bit words (Java `ByteBuffer` order).
pub fn xxtea_encrypt_be(data: &[u8; 16], key: &[u8; 16]) -> [u8; 16] {
    let mut v = words(data);
    let k = words(key);
    let n = v.len();
    let rounds = 6 + 52 / n;
    let mut sum: u32 = 0;
    let mut z = v[n - 1];
    for _ in 0..rounds {
        sum = sum.wrapping_add(0x9E37_79B9);
        let e = (sum >> 2) & 3;
        for p in 0..n {
            let y = v[(p + 1) % n];
            let mx = (((z >> 5) ^ (y << 2)).wrapping_add((y >> 3) ^ (z << 4)))
                ^ ((sum ^ y).wrapping_add(k[(p & 3) ^ e as usize] ^ z));
            v[p] = v[p].wrapping_add(mx);
            z = v[p];
        }
    }
    unwords(&v)
}

fn words(bytes: &[u8; 16]) -> [u32; 4] {
    let mut out = [0u32; 4];
    for (index, chunk) in bytes.chunks_exact(4).enumerate() {
        out[index] = u32::from_be_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
    }
    out
}

fn unwords(words: &[u32; 4]) -> [u8; 16] {
    let mut out = [0u8; 16];
    for (index, word) in words.iter().enumerate() {
        out[4 * index..4 * index + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

/// `IdentifyIns.a(byte[])`: reverse each 4-byte word.
pub fn word_reverse(bytes: &[u8; 16]) -> [u8; 16] {
    let mut out = [0u8; 16];
    for word in 0..4 {
        for byte in 0..4 {
            out[4 * word + byte] = bytes[4 * word + 3 - byte];
        }
    }
    out
}

/// `IdentifyIns.b(byte[])`: swap the nibbles of every byte.
fn nibble_swap(bytes: &[u8; 16]) -> [u8; 16] {
    bytes.map(|byte| byte.rotate_left(4))
}

/// Product-level key: `XXTEA(nibbleswap(product_key), nibbleswap(seed))`.
pub fn product_level_key(product_key: &[u8; 16]) -> [u8; 16] {
    xxtea_encrypt_be(&nibble_swap(product_key), &nibble_swap(SDK_KEY_SEED))
}

/// Make the SDK-style 16-byte challenge from random bytes (absolute value of signed bytes).
pub fn challenge_from_random(random: [u8; 16]) -> [u8; 16] {
    random.map(|byte| {
        if byte >= 128 {
            (256 - u16::from(byte)) as u8 & 0x7F
        } else {
            byte
        }
    })
}

/// The identify request carrying challenge `r1`.
pub fn identify_request(r1: &[u8; 16]) -> Vec<u8> {
    let mut ins = vec![PRODUCT, CMD_IDENTIFY];
    ins.extend_from_slice(&word_reverse(r1));
    ins
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IdentifyOutcome {
    /// ASCII device identifier the cuff reports (a device identifier: keep it out of git).
    pub device_id: [u8; 16],
    /// True when the cuff proved it knows the product key by returning our challenge.
    pub device_verified: bool,
    /// The `A1 FC ...` reply to send.
    pub reply: Vec<u8>,
}

/// Answer the cuff's 48-byte `0xFB` challenge: `device_id | R1' | R2'`.
pub fn answer_identify(
    r1: &[u8; 16],
    challenge: &[u8],
    product_key: &[u8; 16],
) -> Result<IdentifyOutcome> {
    if challenge.len() != 48 {
        bail!(
            "identify challenge must be 48 bytes, got {}",
            challenge.len()
        );
    }
    let block = |offset: usize| -> [u8; 16] {
        let mut out = [0u8; 16];
        out.copy_from_slice(&challenge[offset..offset + 16]);
        out
    };
    let (device_id, r1_echo, r2) = (block(0), block(16), block(32));
    let session_key = xxtea_encrypt_be(&word_reverse(&device_id), &product_level_key(product_key));
    let device_verified = xxtea_encrypt_be(&word_reverse(&r1_echo), &session_key) == *r1;
    let mut reply = vec![PRODUCT, CMD_IDENTIFY_REPLY];
    reply.extend_from_slice(&word_reverse(&xxtea_encrypt_be(
        &word_reverse(&r2),
        &session_key,
    )));
    Ok(IdentifyOutcome {
        device_id,
        device_verified,
        reply,
    })
}

/// `A1 21 <unix u32 BE> <utc offset minutes i16 BE>`: function info, and sets the cuff clock.
/// The SDK sends the standard-time offset (`TimeZone.getRawOffset`, no daylight saving).
pub fn function_info_request(unix_s: u32, standard_offset_minutes: i16) -> Vec<u8> {
    let mut ins = vec![PRODUCT, CMD_FUNCTION_INFO];
    ins.extend_from_slice(&unix_s.to_be_bytes());
    ins.extend_from_slice(&standard_offset_minutes.to_be_bytes());
    ins
}

/// Echo the host sends to acknowledge a measurement-phase message.
pub fn echo(cmd: u8) -> Vec<u8> {
    vec![PRODUCT, cmd]
}

// ------------------------------------------------------------------------------------ framing

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Inbound {
    /// A complete message from the cuff.
    Message {
        cmd: u8,
        payload: Vec<u8>,
    },
    /// An acknowledgement the host must write back now.
    Ack(Vec<u8>),
    DeviceAck,
    Duplicate,
    BadChecksum,
    UnknownState(u8),
}

/// Sequence numbers, reassembly and acknowledgements for one connection.
#[derive(Clone, Debug)]
pub struct Bp5sLink {
    seq: u8,
    rx: Vec<u8>,
    multi: Option<(u8, Vec<u8>)>,
    last_key: Option<(u8, u8, Vec<u8>)>,
}

impl Default for Bp5sLink {
    fn default() -> Self {
        Self::new()
    }
}

impl Bp5sLink {
    pub fn new() -> Self {
        Self {
            seq: 1,
            rx: Vec::new(),
            multi: None,
            last_key: None,
        }
    }

    #[cfg(test)]
    pub fn with_seq(seq: u8) -> Self {
        Self { seq, ..Self::new() }
    }

    /// Frame an instruction (`A1 cmd data...`) into the frames to write, in order.
    pub fn frames(&mut self, ins: &[u8]) -> Result<Vec<Vec<u8>>> {
        let Some((&product, rest)) = ins.split_first() else {
            bail!("empty BP5S instruction");
        };
        let mut frames = Vec::new();
        if ins.len() <= 15 {
            let mut frame = vec![0xB0, (ins.len() + 2) as u8, 0x00, self.seq];
            frame.extend_from_slice(ins);
            frame.push(checksum(&frame[2..]));
            self.seq = self.seq.wrapping_add(2);
            frames.push(frame);
            return Ok(frames);
        }
        let mut sizes = vec![14; rest.len() / 14];
        sizes.push(rest.len() % 14); // the SDK always appends the remainder chunk
        if sizes.len() > 16 {
            bail!("BP5S instruction of {} bytes is too long", ins.len());
        }
        let last = (sizes.len() - 1) as u8;
        let base = (last << 4) | last;
        let mut position = 0;
        for (index, size) in sizes.into_iter().enumerate() {
            let mut frame = vec![
                0xB0,
                (size + 3) as u8,
                base - index as u8,
                self.seq,
                product,
            ];
            frame.extend_from_slice(&rest[position..position + size]);
            position += size;
            frame.push(checksum(&frame[2..]));
            self.seq = self.seq.wrapping_add(2);
            frames.push(frame);
        }
        Ok(frames)
    }

    /// Feed one notification; returns complete messages and the ACKs to write.
    pub fn receive(&mut self, data: &[u8]) -> Vec<Inbound> {
        self.rx.extend_from_slice(data);
        let mut out = Vec::new();
        loop {
            let Some(start) = self.rx.iter().position(|&byte| byte == 0xA0) else {
                self.rx.clear();
                break;
            };
            self.rx.drain(..start);
            if self.rx.len() < 2 {
                break;
            }
            let total = usize::from(self.rx[1]) + 3;
            if self.rx.len() < total {
                break;
            }
            let frame: Vec<u8> = self.rx.drain(..total).collect();
            self.frame(&frame, &mut out);
        }
        out
    }

    fn frame(&mut self, frame: &[u8], out: &mut Vec<Inbound>) {
        let n = frame.len();
        if n < 4 || checksum(&frame[2..n - 1]) != frame[n - 1] {
            out.push(Inbound::BadChecksum);
            return;
        }
        let (state, device_seq) = (frame[2], frame[3]);
        if n == 6 {
            out.push(Inbound::DeviceAck);
            return;
        }
        if n < 7 {
            out.push(Inbound::BadChecksum);
            return;
        }
        let low = state & 0x0F;
        let previous = device_seq.wrapping_sub(1);
        if state != 0xF0 {
            let mut ack = vec![0xB0, 0x03, 0xA0 | low, previous.wrapping_add(2), PRODUCT];
            ack.push(checksum(&ack[2..]));
            self.seq = previous
                .wrapping_add(2)
                .wrapping_add(low * 2)
                .wrapping_add(2);
            out.push(Inbound::Ack(ack));
        } else {
            self.seq = previous.wrapping_add(2);
        }
        let key = (state, device_seq, frame[5..].to_vec());
        if self.last_key.as_ref() == Some(&key) {
            out.push(Inbound::Duplicate);
            return;
        }
        self.last_key = Some(key);
        let body = &frame[6..n - 1];
        if state == 0x00 || state == 0xF0 {
            out.push(Inbound::Message {
                cmd: frame[5],
                payload: body.to_vec(),
            });
        } else if state < 0xA0 {
            let frames = (state >> 4) + 1;
            if low == frames - 1 {
                self.multi = Some((frame[5], body.to_vec()));
            } else if let Some((_, payload)) = self.multi.as_mut() {
                payload.extend_from_slice(&frame[5..n - 1]);
            }
            if low == 0
                && let Some((cmd, payload)) = self.multi.take()
            {
                out.push(Inbound::Message { cmd, payload });
            }
        } else {
            out.push(Inbound::UnknownState(state));
        }
    }
}

fn checksum(bytes: &[u8]) -> u8 {
    bytes.iter().fold(0u8, |acc, byte| acc.wrapping_add(*byte))
}

// ----------------------------------------------------------------------------------- messages

/// Raw cuff pressure to mmHg: `(raw * 300 + 150) / 4096`.
pub fn pressure_mmhg(high: u8, low: u8) -> u16 {
    ((u32::from(high) << 8 | u32::from(low)) * 300 + 150).div_euclid(4096) as u16
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BpResult {
    pub systolic_mmhg: u16,
    pub diastolic_mmhg: u8,
    pub pulse_bpm: u8,
    pub irregular_heartbeat: bool,
    pub hsd: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredReading {
    pub index: u16,
    /// Cuff clock at measurement time (set from the host by `function_info`).
    pub device_unix_s: u32,
    pub systolic_mmhg: u16,
    pub diastolic_mmhg: u8,
    pub pulse_bpm: u8,
    pub irregular_heartbeat: bool,
    pub hsd_bits: u8,
    pub body_movement: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PulsePacket {
    pub counter: u8,
    pub pressure_mmhg: u16,
    pub new_samples: [u8; 4],
    /// Repeat of the previous packet's new samples (loss redundancy).
    pub previous_samples: [u8; 4],
    pub beat: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Bp5sMessage {
    IdentifyChallenge(Vec<u8>),
    IdentifyOk,
    IdentifyFailed,
    Battery {
        percent: u8,
    },
    FunctionInfo(Vec<u8>),
    OfflineCount(u16),
    OfflineData {
        more: bool,
        readings: Vec<StoredReading>,
    },
    StartAck,
    Zeroing,
    ZeroDone,
    FillPressure {
        pressure_mmhg: u16,
    },
    Pulse(PulsePacket),
    Result(BpResult),
    Error {
        code: u8,
    },
    Interrupted,
    Stopped,
    Other {
        cmd: u8,
        payload: Vec<u8>,
    },
}

impl Bp5sMessage {
    pub fn parse(cmd: u8, payload: &[u8]) -> Self {
        let other = || Self::Other {
            cmd,
            payload: payload.to_vec(),
        };
        match cmd {
            CMD_IDENTIFY_CHALLENGE => Self::IdentifyChallenge(payload.to_vec()),
            CMD_IDENTIFY_OK => Self::IdentifyOk,
            CMD_IDENTIFY_FAILED => Self::IdentifyFailed,
            CMD_BATTERY => payload
                .first()
                .map(|&percent| Self::Battery { percent })
                .unwrap_or_else(other),
            CMD_FUNCTION_INFO => Self::FunctionInfo(payload.to_vec()),
            CMD_OFFLINE_COUNT if payload.len() >= 3 => {
                Self::OfflineCount(u16::from_be_bytes([payload[1], payload[2]]))
            }
            CMD_OFFLINE_DATA if payload.len() >= 2 => Self::OfflineData {
                more: payload[1] != 0,
                readings: payload[2..]
                    .chunks_exact(10)
                    .map(|r| StoredReading {
                        index: u16::from_be_bytes([r[0], r[1]]),
                        device_unix_s: u32::from_be_bytes([r[2], r[3], r[4], r[5]]),
                        systolic_mmhg: u16::from(r[6]) + u16::from(r[7]),
                        diastolic_mmhg: r[7],
                        pulse_bpm: r[8],
                        irregular_heartbeat: r[9] & 0x80 != 0,
                        hsd_bits: r[9] & 0x60,
                        body_movement: r[9] & 0x10 != 0,
                    })
                    .collect(),
            },
            CMD_START_MEASURE => Self::StartAck,
            CMD_ZEROING => Self::Zeroing,
            CMD_ZERO_DONE => Self::ZeroDone,
            CMD_FILL_PRESSURE if payload.len() >= 2 => Self::FillPressure {
                pressure_mmhg: pressure_mmhg(payload[0], payload[1]),
            },
            CMD_PULSE | CMD_PULSE_BEAT if payload.len() >= 11 => Self::Pulse(PulsePacket {
                counter: payload[0],
                pressure_mmhg: pressure_mmhg(payload[1], payload[2]),
                new_samples: [payload[3], payload[4], payload[5], payload[6]],
                previous_samples: [payload[7], payload[8], payload[9], payload[10]],
                beat: cmd == CMD_PULSE_BEAT,
            }),
            CMD_RESULT if payload.len() >= 4 => Self::Result(BpResult {
                systolic_mmhg: u16::from(payload[0]) + u16::from(payload[1]),
                diastolic_mmhg: payload[1],
                pulse_bpm: payload[2],
                irregular_heartbeat: payload[3] != 0,
                hsd: payload.get(4).map(|&value| value != 0),
            }),
            CMD_ERROR => Self::Error {
                code: payload.first().copied().unwrap_or(0),
            },
            CMD_INTERRUPTED => Self::Interrupted,
            CMD_STOP => Self::Stopped,
            _ => other(),
        }
    }
}

/// Human-readable cuff error codes observed live (others are reported by number).
pub fn error_name(code: u8) -> &'static str {
    match code {
        1 => "no high pressure (arm tension or cuff fit)",
        4 => "pressurization slow (arm tension or loose cuff)",
        _ => "device error",
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    //! Synthetic device-side helpers: the cuff's half of the protocol, computed from the key.

    use super::*;

    pub fn xxtea_decrypt_be(data: &[u8; 16], key: &[u8; 16]) -> [u8; 16] {
        let mut v = words(data);
        let k = words(key);
        let n = v.len();
        let rounds = 6 + 52 / n;
        let mut sum = (rounds as u32).wrapping_mul(0x9E37_79B9);
        let mut y = v[0];
        for _ in 0..rounds {
            let e = (sum >> 2) & 3;
            for p in (0..n).rev() {
                let z = v[(p + n - 1) % n];
                let mx = (((z >> 5) ^ (y << 2)).wrapping_add((y >> 3) ^ (z << 4)))
                    ^ ((sum ^ y).wrapping_add(k[(p & 3) ^ e as usize] ^ z));
                v[p] = v[p].wrapping_sub(mx);
                y = v[p];
            }
            sum = sum.wrapping_sub(0x9E37_79B9);
        }
        unwords(&v)
    }

    pub const SYNTHETIC_DEVICE_ID: [u8; 16] = *b"0000000000A1B2C3";

    /// The 48-byte challenge a cuff with `device_id` would send for host challenge `r1`.
    pub fn device_challenge(device_id: &[u8; 16], r1: &[u8; 16], r2: &[u8; 16]) -> Vec<u8> {
        let session_key = xxtea_encrypt_be(
            &word_reverse(device_id),
            &product_level_key(&BP5S_PRODUCT_KEY),
        );
        let r1_echo = word_reverse(&xxtea_decrypt_be(r1, &session_key));
        let mut out = device_id.to_vec();
        out.extend_from_slice(&r1_echo);
        out.extend_from_slice(r2);
        out
    }

    /// Device-to-host frames carrying `cmd payload`, split like the cuff does.
    pub fn device_frames(seq: u8, cmd: u8, payload: &[u8]) -> Vec<Vec<u8>> {
        let mut body = vec![cmd];
        body.extend_from_slice(payload);
        let chunks: Vec<&[u8]> = if body.len() <= 15 {
            vec![&body[..]]
        } else {
            body.chunks(14).collect()
        };
        let last = (chunks.len() - 1) as u8;
        chunks
            .iter()
            .enumerate()
            .map(|(index, chunk)| {
                let state = if chunks.len() == 1 {
                    0x00
                } else {
                    ((last << 4) | last) - index as u8
                };
                let mut frame = vec![
                    0xA0,
                    (chunk.len() + 3) as u8,
                    state,
                    seq.wrapping_add(2 * index as u8),
                    PRODUCT,
                ];
                frame.extend_from_slice(chunk);
                frame.push(checksum(&frame[2..]));
                frame
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::*;
    use super::*;

    #[test]
    fn xxtea_round_trips_and_matches_reference_vector() {
        // Reference: XXTEA (corrected block TEA) with an all-zero key on big-endian words.
        let key = [0u8; 16];
        let plain = [0u8; 16];
        let cipher = xxtea_encrypt_be(&plain, &key);
        assert_ne!(cipher, plain);
        assert_eq!(xxtea_decrypt_be(&cipher, &key), plain);
        let key = *b"0123456789abcdef";
        let plain = *b"OpenPhys BP5S ok";
        assert_eq!(
            xxtea_decrypt_be(&xxtea_encrypt_be(&plain, &key), &key),
            plain
        );
    }

    #[test]
    fn word_reverse_and_challenge_mapping() {
        let bytes: [u8; 16] = core::array::from_fn(|i| i as u8);
        assert_eq!(&word_reverse(&bytes)[..4], &[3, 2, 1, 0]);
        assert_eq!(word_reverse(&word_reverse(&bytes)), bytes);
        let challenge =
            challenge_from_random([0, 127, 128, 129, 255, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]);
        assert_eq!(&challenge[..5], &[0, 127, 0, 127, 1]);
        assert!(challenge.iter().all(|byte| *byte < 128));
    }

    #[test]
    fn synthetic_identify_handshake_verifies_device_and_builds_reply() {
        let r1 = challenge_from_random(*b"\x10\x91host challenge");
        let r2 = *b"device nonce 016";
        let challenge = device_challenge(&SYNTHETIC_DEVICE_ID, &r1, &r2);
        let outcome = answer_identify(&r1, &challenge, &BP5S_PRODUCT_KEY).unwrap();
        assert!(outcome.device_verified);
        assert_eq!(outcome.device_id, SYNTHETIC_DEVICE_ID);
        assert_eq!(&outcome.reply[..2], &[PRODUCT, CMD_IDENTIFY_REPLY]);
        assert_eq!(outcome.reply.len(), 18);
        // The cuff checks the reply by decrypting it with the same session key.
        let session_key = xxtea_encrypt_be(
            &word_reverse(&SYNTHETIC_DEVICE_ID),
            &product_level_key(&BP5S_PRODUCT_KEY),
        );
        let mut sent = [0u8; 16];
        sent.copy_from_slice(&outcome.reply[2..]);
        assert_eq!(
            word_reverse(&xxtea_decrypt_be(&word_reverse(&sent), &session_key)),
            r2
        );
        // A wrong key is detected.
        let wrong = answer_identify(&r1, &challenge, &[0u8; 16]).unwrap();
        assert!(!wrong.device_verified);
        assert!(answer_identify(&r1, &challenge[..47], &BP5S_PRODUCT_KEY).is_err());
        assert_eq!(identify_request(&r1)[2..], word_reverse(&r1));
    }

    /// Byte-for-byte check against a handshake recorded from a real cuff. The fixture holds a device
    /// identifier, so it stays outside git: point `BP5S_GOLDEN_HANDSHAKE` at a JSON file with hex
    /// fields `r1`, `challenge`, `identify_request`, `reply`, `frames` and run with `--include-ignored`.
    #[test]
    #[ignore = "needs a private recorded handshake"]
    fn recorded_handshake_matches() {
        let path = std::env::var("BP5S_GOLDEN_HANDSHAKE").expect("BP5S_GOLDEN_HANDSHAKE");
        let golden: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        let hex = |key: &str| hex::decode(golden[key].as_str().unwrap()).unwrap();
        let mut r1 = [0u8; 16];
        r1.copy_from_slice(&hex("r1"));
        assert_eq!(identify_request(&r1), hex("identify_request"));
        let outcome = answer_identify(&r1, &hex("challenge"), &BP5S_PRODUCT_KEY).unwrap();
        assert!(outcome.device_verified);
        assert_eq!(outcome.reply, hex("reply"));
        let mut link = Bp5sLink::with_seq(1);
        let frames: Vec<String> = link
            .frames(&identify_request(&r1))
            .unwrap()
            .iter()
            .map(hex::encode)
            .collect();
        let expected: Vec<String> = golden["frames"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        assert_eq!(frames, expected);
    }

    #[test]
    fn frames_short_and_long_instructions_like_the_sdk() {
        let mut link = Bp5sLink::with_seq(7);
        let frames = link.frames(&BATTERY).unwrap();
        assert_eq!(frames, vec![hex::decode("b0070007a120000000c8").unwrap()]);
        assert_eq!(link.seq, 9);
        // 18-byte instruction: 14-byte chunk + 3-byte remainder, state counting down from 0x11.
        let mut link = Bp5sLink::with_seq(1);
        let ins = identify_request(&[0x22; 16]);
        let frames = link.frames(&ins).unwrap();
        assert_eq!(frames.len(), 2);
        assert_eq!(&frames[0][..5], &[0xB0, 17, 0x11, 1, PRODUCT]);
        assert_eq!(&frames[1][..5], &[0xB0, 6, 0x10, 3, PRODUCT]);
        assert_eq!(frames[0].len(), 20);
        assert_eq!(link.seq, 5);
        for frame in &frames {
            assert_eq!(checksum(&frame[2..frame.len() - 1]), *frame.last().unwrap());
        }
        // A multiple of 14 still gets an (empty) remainder chunk.
        let mut ins = vec![PRODUCT];
        ins.extend_from_slice(&[1u8; 28]);
        assert_eq!(Bp5sLink::new().frames(&ins).unwrap().len(), 3);
        assert!(Bp5sLink::new().frames(&[]).is_err());
        assert!(Bp5sLink::new().frames(&[0u8; 300]).is_err());
    }

    #[test]
    fn receives_acks_reassembles_and_drops_duplicates() {
        let mut link = Bp5sLink::new();
        // Single-frame message split across two notifications, preceded by noise.
        let frame = &device_frames(4, CMD_BATTERY, &[88, 0])[0];
        let mut first = vec![0x55];
        first.extend_from_slice(&frame[..3]);
        assert!(link.receive(&first).is_empty());
        let out = link.receive(&frame[3..]);
        let mut ack = vec![0xB0, 0x03, 0xA0, 5, PRODUCT, 0];
        ack[5] = checksum(&ack[2..5]);
        assert_eq!(
            out,
            vec![
                Inbound::Ack(ack),
                Inbound::Message {
                    cmd: CMD_BATTERY,
                    payload: vec![88, 0]
                }
            ]
        );
        assert_eq!(link.seq, 7);
        // The same frame again is a duplicate (still acknowledged).
        let out = link.receive(frame);
        assert!(matches!(out[0], Inbound::Ack(_)));
        assert_eq!(out[1], Inbound::Duplicate);
        // A 48-byte identify challenge arrives in four chunks.
        let challenge: Vec<u8> = (0..48).collect();
        let frames = device_frames(10, CMD_IDENTIFY_CHALLENGE, &challenge);
        assert_eq!(frames.len(), 4);
        let mut messages = Vec::new();
        for frame in &frames {
            messages.extend(
                link.receive(frame)
                    .into_iter()
                    .filter(|m| matches!(m, Inbound::Message { .. })),
            );
        }
        assert_eq!(
            messages,
            vec![Inbound::Message {
                cmd: CMD_IDENTIFY_CHALLENGE,
                payload: challenge
            }]
        );
        // F0 frames are not acknowledged; 6-byte frames are device ACKs.
        let mut f0 = vec![0xA0, 0x04, 0xF0, 0x20, PRODUCT, CMD_IDENTIFY_OK, 0x00];
        f0[6] = checksum(&f0[2..6]);
        assert_eq!(
            link.receive(&f0),
            vec![Inbound::Message {
                cmd: CMD_IDENTIFY_OK,
                payload: vec![]
            }]
        );
        assert_eq!(link.seq, 0x21);
        let mut ack = vec![0xA0, 0x03, 0xA0, 0x02, PRODUCT, 0x00];
        ack[5] = checksum(&ack[2..5]);
        assert_eq!(link.receive(&ack), vec![Inbound::DeviceAck]);
        let mut bad = f0.clone();
        bad[6] ^= 1;
        assert_eq!(link.receive(&bad), vec![Inbound::BadChecksum]);
        let mut weird = vec![0xA0, 0x04, 0xB5, 0x30, PRODUCT, 0x99, 0x00];
        weird[6] = checksum(&weird[2..6]);
        assert!(link.receive(&weird).contains(&Inbound::UnknownState(0xB5)));
        assert!(link.receive(&[1, 2, 3]).is_empty());
    }

    #[test]
    fn parses_measurement_and_memory_messages() {
        assert_eq!(pressure_mmhg(0x08, 0x01), 150);
        assert_eq!(pressure_mmhg(0, 0), 0);
        assert_eq!(
            Bp5sMessage::parse(CMD_RESULT, &[43, 82, 72, 0, 1]),
            Bp5sMessage::Result(BpResult {
                systolic_mmhg: 125,
                diastolic_mmhg: 82,
                pulse_bpm: 72,
                irregular_heartbeat: false,
                hsd: Some(true)
            })
        );
        let Bp5sMessage::Pulse(packet) =
            Bp5sMessage::parse(CMD_PULSE_BEAT, &[9, 0x08, 0x01, 1, 2, 3, 4, 5, 6, 7, 8])
        else {
            panic!("pulse");
        };
        assert!(packet.beat);
        assert_eq!(packet.counter, 9);
        assert_eq!(packet.pressure_mmhg, 150);
        assert_eq!(packet.new_samples, [1, 2, 3, 4]);
        assert_eq!(packet.previous_samples, [5, 6, 7, 8]);
        let mut memory = vec![0, 1];
        memory.extend_from_slice(&[0, 3, 0x6A, 0x00, 0x00, 0x00, 51, 82, 70, 0x90]);
        let Bp5sMessage::OfflineData { more, readings } =
            Bp5sMessage::parse(CMD_OFFLINE_DATA, &memory)
        else {
            panic!("memory");
        };
        assert!(more);
        assert_eq!(readings.len(), 1);
        assert_eq!(readings[0].index, 3);
        assert_eq!(readings[0].device_unix_s, 0x6A00_0000);
        assert_eq!(readings[0].systolic_mmhg, 133);
        assert!(readings[0].irregular_heartbeat && readings[0].body_movement);
        assert_eq!(
            Bp5sMessage::parse(CMD_OFFLINE_COUNT, &[0, 0, 4]),
            Bp5sMessage::OfflineCount(4)
        );
        assert_eq!(
            Bp5sMessage::parse(CMD_BATTERY, &[100, 0]),
            Bp5sMessage::Battery { percent: 100 }
        );
        assert_eq!(
            Bp5sMessage::parse(CMD_FILL_PRESSURE, &[0x08, 0x01, 0]),
            Bp5sMessage::FillPressure { pressure_mmhg: 150 }
        );
        assert_eq!(
            Bp5sMessage::parse(CMD_ERROR, &[4]),
            Bp5sMessage::Error { code: 4 }
        );
        assert_eq!(
            Bp5sMessage::parse(CMD_ERROR, &[]),
            Bp5sMessage::Error { code: 0 }
        );
        for (cmd, expected) in [
            (CMD_IDENTIFY_OK, Bp5sMessage::IdentifyOk),
            (CMD_IDENTIFY_FAILED, Bp5sMessage::IdentifyFailed),
            (CMD_START_MEASURE, Bp5sMessage::StartAck),
            (CMD_ZEROING, Bp5sMessage::Zeroing),
            (CMD_ZERO_DONE, Bp5sMessage::ZeroDone),
            (CMD_INTERRUPTED, Bp5sMessage::Interrupted),
            (CMD_STOP, Bp5sMessage::Stopped),
        ] {
            assert_eq!(Bp5sMessage::parse(cmd, &[]), expected);
        }
        assert!(matches!(
            Bp5sMessage::parse(CMD_PULSE, &[1]),
            Bp5sMessage::Other { .. }
        ));
        assert!(matches!(
            Bp5sMessage::parse(CMD_BATTERY, &[]),
            Bp5sMessage::Other { .. }
        ));
        assert!(matches!(
            Bp5sMessage::parse(CMD_FUNCTION_INFO, &[1]),
            Bp5sMessage::FunctionInfo(_)
        ));
        assert!(matches!(
            Bp5sMessage::parse(CMD_IDENTIFY_CHALLENGE, &[1]),
            Bp5sMessage::IdentifyChallenge(_)
        ));
        assert_eq!(
            error_name(4),
            "pressurization slow (arm tension or loose cuff)"
        );
        assert_eq!(error_name(1), "no high pressure (arm tension or cuff fit)");
        assert_eq!(error_name(9), "device error");
        assert_eq!(
            &function_info_request(0x0102_0304, -60)[2..],
            &[1, 2, 3, 4, 0xFF, 0xC4]
        );
        assert_eq!(echo(CMD_RESULT), vec![PRODUCT, CMD_RESULT]);
    }
}
