//! Polar Verity Sense offline recording: the sensor records to its own flash, which survives BLE
//! dropouts; files are downloaded later over PS-FTP. See `docs/verity_offline_recording.md`.

pub mod cli;
pub mod protocol;
pub mod session;
