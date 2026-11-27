//! Derive blood-pressure readings and the cuff waveform from raw BP5S GATT notifications.
//!
//! The WAL keeps every notification and write; replaying notifications through [`Bp5sLink`]
//! reproduces the messages the collector saw. Pulse packets carry an 8-bit counter, four new
//! 8-bit samples and a repeat of the previous packet's four, so one lost packet is recovered
//! (`recovered = true`); longer gaps are reported, never filled.

use crate::bp5s::protocol::{Bp5sLink, Bp5sMessage, Inbound, NOTIFY_UUID, PulsePacket};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BpReadingRow {
    pub unix_ns: i64,
    /// `measurement` (taken in this session) or `memory` (stored reading read back).
    pub origin: String,
    pub measurement_index: Option<u64>,
    pub systolic_mmhg: u16,
    pub diastolic_mmhg: u8,
    pub pulse_bpm: u8,
    pub irregular_heartbeat: bool,
    pub hsd: Option<bool>,
    pub memory_index: Option<u16>,
    pub device_unix_s: Option<u32>,
    pub body_movement: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BpWaveRow {
    /// Host time of the notification carrying the sample.
    pub unix_ns: i64,
    pub measurement_index: u64,
    /// `fill` (cuff pressure only, initial inflation) or `pulse` (pressure + pulse channel).
    pub phase: String,
    pub packet_counter: Option<u8>,
    /// Packet number within the measurement, counter wraps unwound.
    pub packet_index: Option<u64>,
    /// `packet_index * 4 + k`: position on the cuff's 50 Hz pulse clock.
    pub sample_index: Option<u64>,
    pub pressure_mmhg: u16,
    pub pulse_raw: Option<u8>,
    pub beat: bool,
    pub recovered: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Bp5sDerived {
    Reading(BpReadingRow),
    Wave(BpWaveRow),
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

#[derive(Debug, Default)]
pub struct Bp5sDeriver {
    link: Bp5sLink,
    measurement_index: u64,
    in_measurement: bool,
    last_counter: Option<u8>,
    packet_base: u64,
}

impl Bp5sDeriver {
    pub fn new() -> Self {
        Self::default()
    }

    /// Feed one GATT notification in WAL order.
    pub fn notification(
        &mut self,
        unix_ns: i64,
        characteristic_uuid: &str,
        payload: &[u8],
        out: &mut Vec<Bp5sDerived>,
    ) {
        if !characteristic_uuid.eq_ignore_ascii_case(NOTIFY_UUID) {
            return;
        }
        for inbound in self.link.receive(payload) {
            match inbound {
                Inbound::Message { cmd, payload } => {
                    self.message(unix_ns, Bp5sMessage::parse(cmd, &payload), out)
                }
                Inbound::BadChecksum => out.push(event(unix_ns, "bp5s_bad_checksum", "")),
                Inbound::UnknownState(state) => out.push(event(
                    unix_ns,
                    "bp5s_unknown_frame_state",
                    &format!("state=0x{state:02x}"),
                )),
                Inbound::Ack(_) | Inbound::DeviceAck | Inbound::Duplicate => {}
            }
        }
    }

    fn message(&mut self, unix_ns: i64, message: Bp5sMessage, out: &mut Vec<Bp5sDerived>) {
        match message {
            Bp5sMessage::StartAck => {
                self.measurement_index += 1;
                self.in_measurement = true;
                self.last_counter = None;
                self.packet_base = 0;
                out.push(event(unix_ns, "bp5s_measurement_started", ""));
            }
            Bp5sMessage::FillPressure { pressure_mmhg } => out.push(Bp5sDerived::Wave(BpWaveRow {
                unix_ns,
                measurement_index: self.measurement_index,
                phase: "fill".to_string(),
                packet_counter: None,
                packet_index: None,
                sample_index: None,
                pressure_mmhg,
                pulse_raw: None,
                beat: false,
                recovered: false,
            })),
            Bp5sMessage::Pulse(packet) => self.pulse(unix_ns, &packet, out),
            Bp5sMessage::Result(result) => {
                self.in_measurement = false;
                out.push(Bp5sDerived::Reading(BpReadingRow {
                    unix_ns,
                    origin: "measurement".to_string(),
                    measurement_index: Some(self.measurement_index),
                    systolic_mmhg: result.systolic_mmhg,
                    diastolic_mmhg: result.diastolic_mmhg,
                    pulse_bpm: result.pulse_bpm,
                    irregular_heartbeat: result.irregular_heartbeat,
                    hsd: result.hsd,
                    memory_index: None,
                    device_unix_s: None,
                    body_movement: None,
                }));
            }
            Bp5sMessage::OfflineData { readings, .. } => {
                for reading in readings {
                    out.push(Bp5sDerived::Reading(BpReadingRow {
                        unix_ns,
                        origin: "memory".to_string(),
                        measurement_index: None,
                        systolic_mmhg: reading.systolic_mmhg,
                        diastolic_mmhg: reading.diastolic_mmhg,
                        pulse_bpm: reading.pulse_bpm,
                        irregular_heartbeat: reading.irregular_heartbeat,
                        hsd: Some(reading.hsd_bits != 0),
                        memory_index: Some(reading.index),
                        device_unix_s: Some(reading.device_unix_s),
                        body_movement: Some(reading.body_movement),
                    }));
                }
            }
            Bp5sMessage::Battery { percent } => out.push(Bp5sDerived::Battery { unix_ns, percent }),
            Bp5sMessage::Error { code } => {
                self.in_measurement = false;
                out.push(event(
                    unix_ns,
                    "bp5s_device_error",
                    &format!("code={code} {}", crate::bp5s::protocol::error_name(code)),
                ));
            }
            Bp5sMessage::Interrupted => {
                self.in_measurement = false;
                out.push(event(unix_ns, "bp5s_measurement_interrupted", ""));
            }
            Bp5sMessage::IdentifyOk => out.push(event(unix_ns, "bp5s_identify_ok", "")),
            Bp5sMessage::IdentifyFailed => out.push(event(unix_ns, "bp5s_identify_failed", "")),
            _ => {}
        }
    }

    fn pulse(&mut self, unix_ns: i64, packet: &PulsePacket, out: &mut Vec<Bp5sDerived>) {
        let mut recovered_previous = false;
        if let Some(last) = self.last_counter {
            let step = packet.counter.wrapping_sub(last);
            match step {
                0 => return, // repeated packet
                1 => {}
                2 => recovered_previous = true,
                _ => out.push(event(
                    unix_ns,
                    "bp5s_pulse_gap",
                    &format!("missing_packets={}", step - 1),
                )),
            }
            if packet.counter < last {
                self.packet_base += 256;
            }
        }
        self.last_counter = Some(packet.counter);
        let packet_index = self.packet_base + u64::from(packet.counter);
        if recovered_previous {
            self.push_samples(
                unix_ns,
                packet,
                packet_index - 1,
                packet.previous_samples,
                true,
                out,
            );
        }
        self.push_samples(
            unix_ns,
            packet,
            packet_index,
            packet.new_samples,
            false,
            out,
        );
    }

    fn push_samples(
        &self,
        unix_ns: i64,
        packet: &PulsePacket,
        packet_index: u64,
        samples: [u8; 4],
        recovered: bool,
        out: &mut Vec<Bp5sDerived>,
    ) {
        for (k, sample) in samples.into_iter().enumerate() {
            out.push(Bp5sDerived::Wave(BpWaveRow {
                unix_ns,
                measurement_index: self.measurement_index,
                phase: "pulse".to_string(),
                packet_counter: Some(packet_index as u8),
                packet_index: Some(packet_index),
                sample_index: Some(packet_index * 4 + k as u64),
                pressure_mmhg: packet.pressure_mmhg,
                pulse_raw: Some(sample),
                beat: packet.beat && !recovered,
                recovered,
            }));
        }
    }
}

fn event(unix_ns: i64, name: &str, detail: &str) -> Bp5sDerived {
    Bp5sDerived::Event {
        unix_ns,
        event: name.to_string(),
        detail: detail.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bp5s::protocol::test_support::device_frames;
    use crate::bp5s::protocol::*;

    fn feed(
        deriver: &mut Bp5sDeriver,
        out: &mut Vec<Bp5sDerived>,
        seq: &mut u8,
        cmd: u8,
        payload: &[u8],
    ) {
        for frame in device_frames(*seq, cmd, payload) {
            deriver.notification(1_000, NOTIFY_UUID, &frame, out);
        }
        *seq = seq.wrapping_add(8);
    }

    fn pulse(counter: u8, new: [u8; 4], prev: [u8; 4]) -> Vec<u8> {
        let mut payload = vec![counter, 0x08, 0x01];
        payload.extend_from_slice(&new);
        payload.extend_from_slice(&prev);
        payload
    }

    #[test]
    fn derives_measurement_wave_and_result() {
        let mut deriver = Bp5sDeriver::new();
        let mut out = Vec::new();
        let mut seq = 2;
        feed(&mut deriver, &mut out, &mut seq, CMD_START_MEASURE, &[]);
        feed(
            &mut deriver,
            &mut out,
            &mut seq,
            CMD_FILL_PRESSURE,
            &[0x01, 0x00],
        );
        feed(
            &mut deriver,
            &mut out,
            &mut seq,
            CMD_PULSE,
            &pulse(254, [1, 2, 3, 4], [0; 4]),
        );
        feed(
            &mut deriver,
            &mut out,
            &mut seq,
            CMD_PULSE_BEAT,
            &pulse(255, [5, 6, 7, 8], [1, 2, 3, 4]),
        );
        feed(
            &mut deriver,
            &mut out,
            &mut seq,
            CMD_PULSE_BEAT,
            &pulse(255, [5, 6, 7, 8], [1, 2, 3, 4]),
        );
        // Packet 0 is lost; packet 1 carries its samples as the repeat.
        feed(
            &mut deriver,
            &mut out,
            &mut seq,
            CMD_PULSE,
            &pulse(1, [13, 14, 15, 16], [9, 10, 11, 12]),
        );
        feed(
            &mut deriver,
            &mut out,
            &mut seq,
            CMD_PULSE,
            &pulse(9, [1, 1, 1, 1], [0; 4]),
        );
        feed(
            &mut deriver,
            &mut out,
            &mut seq,
            CMD_RESULT,
            &[43, 82, 72, 0, 0],
        );
        feed(&mut deriver, &mut out, &mut seq, CMD_BATTERY, &[90, 0]);

        let waves: Vec<_> = out
            .iter()
            .filter_map(|row| match row {
                Bp5sDerived::Wave(row) => Some(row),
                _ => None,
            })
            .collect();
        assert_eq!(waves[0].phase, "fill");
        assert_eq!(waves[0].pressure_mmhg, 18);
        let pulses: Vec<_> = waves.iter().filter(|row| row.phase == "pulse").collect();
        assert_eq!(pulses.len(), 4 + 4 + 4 + 4 + 4);
        assert_eq!(pulses[4].sample_index, Some(255 * 4));
        assert!(pulses[4].beat);
        let recovered: Vec<_> = pulses.iter().filter(|row| row.recovered).collect();
        assert_eq!(recovered.len(), 4);
        assert_eq!(recovered[0].packet_index, Some(256));
        assert_eq!(recovered[0].pulse_raw, Some(9));
        assert_eq!(pulses.last().unwrap().packet_index, Some(256 + 9));
        assert!(out.iter().any(|row| matches!(row, Bp5sDerived::Event { event, detail, .. } if event == "bp5s_pulse_gap" && detail == "missing_packets=7")));
        let reading = out
            .iter()
            .find_map(|row| match row {
                Bp5sDerived::Reading(row) => Some(row),
                _ => None,
            })
            .unwrap();
        assert_eq!(
            (
                reading.systolic_mmhg,
                reading.diastolic_mmhg,
                reading.pulse_bpm
            ),
            (125, 82, 72)
        );
        assert_eq!(reading.measurement_index, Some(1));
        assert_eq!(reading.origin, "measurement");
        assert!(out.contains(&Bp5sDerived::Battery {
            unix_ns: 1_000,
            percent: 90
        }));
    }

    #[test]
    fn derives_memory_readings_errors_and_ignores_other_characteristics() {
        let mut deriver = Bp5sDeriver::new();
        let mut out = Vec::new();
        let mut seq = 2;
        let mut memory = vec![0, 0];
        memory.extend_from_slice(&[0, 1, 0x6A, 0, 0, 0, 51, 82, 70, 0x00]);
        memory.extend_from_slice(&[0, 2, 0x6A, 0, 0, 9, 40, 80, 66, 0x80]);
        feed(&mut deriver, &mut out, &mut seq, CMD_OFFLINE_DATA, &memory);
        feed(&mut deriver, &mut out, &mut seq, CMD_ERROR, &[4]);
        feed(&mut deriver, &mut out, &mut seq, CMD_INTERRUPTED, &[]);
        feed(&mut deriver, &mut out, &mut seq, CMD_IDENTIFY_OK, &[]);
        feed(&mut deriver, &mut out, &mut seq, CMD_IDENTIFY_FAILED, &[]);
        let readings: Vec<_> = out
            .iter()
            .filter_map(|row| match row {
                Bp5sDerived::Reading(row) => Some(row),
                _ => None,
            })
            .collect();
        assert_eq!(readings.len(), 2);
        assert_eq!(readings[1].memory_index, Some(2));
        assert_eq!(readings[1].device_unix_s, Some(0x6A00_0009));
        assert!(readings[1].irregular_heartbeat);
        assert_eq!(readings[0].origin, "memory");
        let events: Vec<_> = out
            .iter()
            .filter_map(|row| match row {
                Bp5sDerived::Event { event, .. } => Some(event.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(
            events,
            vec![
                "bp5s_device_error",
                "bp5s_measurement_interrupted",
                "bp5s_identify_ok",
                "bp5s_identify_failed"
            ]
        );
        let before = out.len();
        deriver.notification(1, WRITE_UUID, &[0xA0, 0x01], &mut out);
        assert_eq!(out.len(), before);
        let mut bad = device_frames(80, CMD_BATTERY, &[1, 0]).remove(0);
        *bad.last_mut().unwrap() ^= 0xFF;
        deriver.notification(1, NOTIFY_UUID, &bad, &mut out);
        assert!(
            matches!(out.last(), Some(Bp5sDerived::Event { event, .. }) if event == "bp5s_bad_checksum")
        );
        let mut weird = vec![0xA0, 0x04, 0xB5, 0x30, PRODUCT, 0x99, 0x00];
        weird[6] = weird[2..6].iter().fold(0u8, |a, b| a.wrapping_add(*b));
        deriver.notification(1, NOTIFY_UUID, &weird, &mut out);
        assert!(
            matches!(out.last(), Some(Bp5sDerived::Event { event, .. }) if event == "bp5s_unknown_frame_state")
        );
    }
}
