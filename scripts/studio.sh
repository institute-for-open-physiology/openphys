#!/usr/bin/env bash
# One app for every device: builds the release binary and runs `training_sensors studio`, which
# supervises the Polar H10, Concept2 PM5, seca CT331 (USB) and iHealth BP5S collectors and serves
# a single page at http://127.0.0.1:8780. Extra arguments go to `studio` (see `--help`), e.g.
#   scripts/studio.sh --data-dir data_session --h10-target A1B2C3D4
# Ctrl-C stops every collector cleanly (WAL closed, cuff deflated, seca put in standby).
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build --release
# Native helper that opens the seca's Bluetooth (RFCOMM) channel; rebuilt when its source changes.
bridge=target/macos/seca_rfcomm_bridge
if [[ ! -x "$bridge" || macos/SecaBluetoothBridge/main.swift -nt "$bridge" ]]; then
  mkdir -p target/macos
  swiftc -O -swift-version 5 macos/SecaBluetoothBridge/main.swift -o "$bridge"
fi
exec target/release/training_sensors studio --open "$@"
