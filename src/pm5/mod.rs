//! Concept2 PM5 rowing ergometer over USB-HID (CSAFE). See `docs/concept2_pm5.md`.

pub mod collector;
pub mod csafe;
pub mod derive;
pub mod live;

pub use collector::PM5_WAL_SOURCE;
