#!/usr/bin/env python3
"""Record a seca CT331 over Bluetooth (SPP/RFCOMM serial port) into the USB capture's journal.

macOS exposes a paired seca as a serial port (`/dev/cu.<name>`). This tool follows the
independent Android collector's sequence: standby, rate, gain 6, openlead, a read-back that must
confirm the settings, then `mode=run` with an empty read query every 2 s of host silence (the
measured workaround for periodic stream stalls). Every TX/RX byte is journaled in the same
`records.jsonl` format as `seca_usb_capture.py`, so replay, live view and upload are unchanged.

Bluetooth delivery is not gap-free: block-counter gaps and malformed bytes are kept and reported,
never hidden. After a framing error the reader resynchronises on the next valid frame and keeps
the skipped bytes as one malformed RX record.
"""

from __future__ import annotations

import argparse
import errno
import json
import math
import os
from pathlib import Path
import select
import signal
import sys
import termios
import threading
import time
import tty
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parent))
from seca_usb_capture import (  # noqa: E402
    CaptureError,
    Journal,
    command_packet,
    configuration_reply,
    frame_problem,
)

BT_RATES = (1000, 2000, 4000, 8000)  # 16 and 32 kHz are USB-only (IFU §2.3)
MAX_FRAME = 65535
# Periodic empty R query during acquisition. Off by default: on macOS every query sent while
# streaming cost the seca one 32-sample block about one time in four (421 of 1,839 queries over a
# 62 min 2 kHz capture), while A/B captures without it showed no stalls. It was added as a
# workaround for periodic stalls seen on Android (docs/seca_ct331_protocol.md); pass
# --keepalive-s 2 to restore it. A single R query is still sent when a stall starts.
DEFAULT_KEEPALIVE_S = 0.0
STALL_S = 5.0
STALL_FAIL_S = 20.0


class Framer:
    """Split a byte stream into seca frames; resync on the next plausible frame header."""

    def __init__(self):
        self.pending = bytearray()
        self.resyncs = 0

    def feed(self, data):
        """Return a list of (bytes, ok) where ok=False marks skipped/unframed bytes."""
        self.pending.extend(data)
        out = []
        while len(self.pending) >= 4:
            length = int.from_bytes(self.pending[2:4], "big")
            if self.pending[:2] == b"\x55\xaa" and 11 <= length <= MAX_FRAME:
                if len(self.pending) < length:
                    break
                candidate = bytes(self.pending[:length])
                if frame_problem(candidate) is None:
                    out.append((candidate, True))
                    del self.pending[:length]
                    continue
            # Not a valid frame here: skip to the next header that yields a valid frame (or that
            # could still become one once more bytes arrive).
            cut = self._next_start(1)
            if cut is None:
                # Keep the last byte: it may be the first half of a 0x55 0xaa header.
                cut = max(1, len(self.pending) - 1)
            out.append((bytes(self.pending[:cut]), False))
            del self.pending[:cut]
            self.resyncs += 1
        return out

    def _next_start(self, start):
        index = start
        while True:
            index = self.pending.find(b"\x55\xaa", index)
            if index < 0:
                return None
            if index + 4 > len(self.pending):
                return index  # header not complete yet
            length = int.from_bytes(self.pending[index + 2:index + 4], "big")
            if 11 <= length <= MAX_FRAME:
                if index + length > len(self.pending):
                    return index  # could be valid; wait for the rest
                if frame_problem(bytes(self.pending[index:index + length])) is None:
                    return index
            index += 1

    def remaining(self):
        return bytes(self.pending)


class SerialPort:
    """Raw, non-blocking serial port with bounded writes."""

    def __init__(self, path, open_timeout_s=20.0):
        self.fd = None
        deadline = time.monotonic() + open_timeout_s
        while True:
            try:
                self.fd = os.open(path, os.O_RDWR | os.O_NOCTTY | os.O_NONBLOCK)
                break
            except OSError as exc:
                if exc.errno not in (errno.EBUSY, errno.EAGAIN, errno.EINTR) or time.monotonic() > deadline:
                    raise CaptureError(f"cannot open {path}: {exc.strerror}") from exc
                time.sleep(0.5)
        try:
            tty.setraw(self.fd)
            attrs = termios.tcgetattr(self.fd)
            attrs[2] |= termios.CLOCAL | termios.CREAD
            termios.tcsetattr(self.fd, termios.TCSANOW, attrs)
        except termios.error:
            pass  # pseudo terminals in tests and some virtual ports refuse some attributes

    def write(self, data, timeout_s=3.0):
        view = memoryview(data)
        deadline = time.monotonic() + timeout_s
        while view:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise CaptureError(f"Bluetooth write timed out after {timeout_s:g}s")
            _, writable, _ = select.select([], [self.fd], [], remaining)
            if not writable:
                continue
            try:
                written = os.write(self.fd, view)
            except BlockingIOError:
                continue
            view = view[written:]

    def read(self, timeout_s):
        readable, _, _ = select.select([self.fd], [], [], timeout_s)
        if not readable:
            return b""
        try:
            data = os.read(self.fd, 65536)
        except BlockingIOError:
            return b""
        if not data:
            raise CaptureError("Bluetooth port closed (device disconnected or switched off)")
        return data

    def close(self):
        if self.fd is not None:
            fd, self.fd = self.fd, None
            os.close(fd)


class BridgePort:
    """Bluetooth link through `seca_rfcomm_bridge`, which opens the RFCOMM channel with IOBluetooth.

    macOS does not reliably bring up a paired device's `/dev/cu.*` serial port by itself, so the
    native helper opens the SPP channel and relays bytes over its stdin/stdout.
    """

    def __init__(self, bridge, name="seca", open_timeout_s=25.0):
        import subprocess
        self.status = []
        self.proc = subprocess.Popen([str(bridge), name], stdin=subprocess.PIPE,
                                     stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        threading.Thread(target=self._read_status, daemon=True).start()
        deadline = time.monotonic() + open_timeout_s
        while "open" not in self.status:
            if self.proc.poll() is not None or time.monotonic() > deadline:
                last = self.status[-1] if self.status else "no status"
                self.close()
                raise CaptureError(f"Bluetooth link to the seca not opened: {last}. Is it switched on, "
                                   "in Bluetooth mode (power-cycle after USB use) and not connected to a phone?")
            time.sleep(0.05)
        self.fd = self.proc.stdout.fileno()
        os.set_blocking(self.fd, False)

    def _read_status(self):
        for line in self.proc.stderr:
            self.status.append(line.decode(errors="replace").strip())

    def write(self, data, timeout_s=3.0):
        if self.proc.poll() is not None:
            raise CaptureError(f"Bluetooth bridge exited: {self.status[-1:] or 'no status'}")
        self.proc.stdin.write(data)
        self.proc.stdin.flush()

    def read(self, timeout_s):
        readable, _, _ = select.select([self.fd], [], [], timeout_s)
        if not readable:
            if self.proc.poll() is not None:
                raise CaptureError(f"Bluetooth link closed: {self.status[-1:] or 'no status'}")
            return b""
        try:
            data = os.read(self.fd, 65536)
        except BlockingIOError:
            return b""
        if not data:
            raise CaptureError(f"Bluetooth link closed: {self.status[-1:] or 'no status'}")
        return data

    def close(self):
        import subprocess
        try:
            if self.proc.stdin and not self.proc.stdin.closed:
                self.proc.stdin.close()
        except OSError:
            pass
        try:
            self.proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait(timeout=2)


def run_capture(port_path, output_dir, rate, duration_s, contact_detection=False,
                stop_event=None, port_factory=SerialPort, confirm_timeout_s=8.0,
                command_delay_s=0.2, keepalive_s=DEFAULT_KEEPALIVE_S):
    if rate not in BT_RATES:
        raise ValueError(f"Bluetooth sample rate must be one of {BT_RATES}")
    if not math.isfinite(duration_s) or not 0 < duration_s <= 86400:
        raise ValueError("duration must be in (0, 86400] seconds")
    if not math.isfinite(keepalive_s) or keepalive_s < 0:
        raise ValueError("keepalive must be a finite number of seconds >= 0 (0 disables it)")
    if Path(output_dir).exists():
        raise CaptureError(f"output already exists: {output_dir}")
    stop_event = stop_event or threading.Event()
    errors = []
    reason = "failure"
    counts = dict(received_records=0, received_bytes=0, valid_rx_frames=0,
                  malformed_rx_frames=0, idle_rx_frames=0, framing_resyncs=0)
    journal = port = None
    acquisition = False
    touched = False
    write_lock = threading.Lock()
    last_write = [time.monotonic()]
    expected = {"samplerate": str(rate), "gain": "6", "openlead": "1" if contact_detection else "0"}
    try:
        port = port_factory(port_path)
        journal = Journal(output_dir, dict(
            schema_version=1, session_id=str(uuid.uuid4()), transport="bluetooth",
            requested_sample_rate_hz=rate, gain=6, contact_detection=contact_detection,
            device_info={"port": os.path.basename(str(port_path))},
            start_unix_ns=time.time_ns(), start_monotonic_ns=time.monotonic_ns(),
            requested_duration_s=duration_s, keepalive_s=keepalive_s, observed_config={},
            configuration_confirmed=False))
        journal.event("session_start")
        framer = Framer()
        confirmed = threading.Event()
        observed = {}

        def send(text, kind=b"W"):
            nonlocal touched
            packet = command_packet(text, kind)
            with write_lock:
                journal.wire("tx", packet)
                touched = True
                port.write(packet)
                last_write[0] = time.monotonic()
            if command_delay_s:
                stop_event.wait(command_delay_s)

        def handle(data):
            for chunk, ok in framer.feed(data):
                journal.wire("rx", chunk, acquisition=acquisition)
                counts["received_records"] += 1
                counts["received_bytes"] += len(chunk)
                if not ok:
                    counts["malformed_rx_frames"] += 1
                    journal.event("malformed_frame", problem="unframed_bytes", length=len(chunk))
                    continue
                counts["valid_rx_frames"] += 1
                counts["idle_rx_frames"] += len(chunk) == 11
                fields = configuration_reply(chunk)
                if fields is not None and not acquisition:
                    observed.update(fields)
                    journal.event("config_observed", settings=fields)
                    if all(observed.get(k) == v for k, v in expected.items()) and \
                            observed.get("mode", "standby").lower() == "standby":
                        confirmed.set()

        def pump(seconds):
            end = time.monotonic() + seconds
            while not stop_event.is_set() and time.monotonic() < end:
                data = port.read(min(0.2, max(0.0, end - time.monotonic())))
                if data:
                    handle(data)

        send("mode=standby")
        pump(0.3)
        for key, value in expected.items():
            if stop_event.is_set():
                break
            send(f"{key}={value}")
            pump(0.05)
        if not stop_event.is_set():
            send("", b"R")
            deadline = time.monotonic() + confirm_timeout_s
            next_query = time.monotonic() + 2.0
            while not confirmed.is_set() and not stop_event.is_set() and time.monotonic() < deadline:
                pump(0.2)
                if time.monotonic() >= next_query and not confirmed.is_set():
                    send("", b"R")
                    next_query = time.monotonic() + 2.0
            journal.update_metadata(observed_config=dict(observed), configuration_confirmed=confirmed.is_set())
            if not confirmed.is_set() and not stop_event.is_set() and counts["received_bytes"] == 0:
                raise CaptureError(
                    "no reply from the seca over Bluetooth (0 bytes received). Check that it is switched "
                    "on, was power-cycled after any USB use, is not connected to a phone, and that "
                    "System Settings > Bluetooth can connect to it")
            if not confirmed.is_set() and not stop_event.is_set():
                safe = {k: observed.get(k) for k in list(expected) + ["mode"]}
                raise CaptureError(f"configuration not confirmed over Bluetooth: requested {expected}, observed {safe}")
            if confirmed.is_set():
                journal.event("configuration_confirmed", details={
                    "sample_rate_hz": rate, "gain": 6, "contact_detection": contact_detection})
        if not stop_event.is_set():
            send("mode=run")
            acquisition = True
            journal.event("acquisition_start", requested_sample_rate_hz=rate)
            end = time.monotonic() + duration_s
            last_rx = time.monotonic()
            stalled = False
            while not stop_event.is_set() and time.monotonic() < end:
                data = port.read(0.2)
                now = time.monotonic()
                if data:
                    handle(data)
                    last_rx = now
                    if stalled:
                        journal.event("stream_resumed", after_s=round(now - stall_start, 3))
                        stalled = False
                elif now - last_rx > STALL_S and not stalled:
                    stalled = True
                    stall_start = last_rx
                    journal.event("stream_stall", silent_s=round(now - last_rx, 3))
                    send("", b"R")  # one nudge; the periodic keepalive is off by default
                if stalled and now - last_rx > STALL_FAIL_S:
                    raise CaptureError(f"Bluetooth stream silent for {STALL_FAIL_S:g}s")
                if keepalive_s and now - last_write[0] >= keepalive_s:
                    send("", b"R")  # optional host-traffic workaround for periodic stalls
        reason = "interrupted" if stop_event.is_set() else "duration_elapsed"
    except Exception as exc:  # noqa: BLE001 - every failure is reported in session_end
        errors.append(f"{type(exc).__name__}: {exc}")
    finally:
        if port is not None and touched:
            standby = command_packet("mode=standby")
            try:
                journal.wire("tx", standby)
            except Exception as exc:  # noqa: BLE001
                errors.append(f"standby journal: {exc}")
            try:
                port.write(standby)
                # Drain what is still in flight so it is journaled, not lost.
                drain_end = time.monotonic() + 0.5
                while time.monotonic() < drain_end:
                    data = port.read(0.1)
                    if data:
                        handle(data)
            except Exception as exc:  # noqa: BLE001
                errors.append(f"standby cleanup failed (device state unconfirmed): {exc}")
        if journal is not None:
            tail = framer.remaining() if "framer" in locals() else b""
            if tail:
                journal.wire("rx", tail, acquisition=acquisition)
                counts["received_records"] += 1
                counts["malformed_rx_frames"] += 1
            counts["framing_resyncs"] = framer.resyncs if "framer" in locals() else 0
        if port is not None:
            try:
                port.close()
            except Exception as exc:  # noqa: BLE001
                errors.append(f"port close failed: {exc}")
        summary = dict(success=not errors and reason in ("duration_elapsed", "interrupted"),
                       end_reason="failure" if errors else reason, errors=list(errors),
                       acquisition_evidence="raw_transport_only", transport="bluetooth", **counts)
        if journal is not None:
            try:
                journal.event("session_end", **summary)
                journal.close()
            except Exception as exc:  # noqa: BLE001
                errors.append(f"journal close failed: {exc}")
    if errors:
        raise CaptureError("; ".join(errors))
    return summary


def seca_ports(dev=Path("/dev")):
    """Serial ports that look like a paired seca (macOS names them after the Bluetooth name)."""
    try:
        names = os.listdir(dev)
    except OSError:
        return []
    return sorted(str(dev / n) for n in names if n.startswith("cu.") and "seca" in n.lower())


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", required=True, help="serial port of the paired seca, e.g. /dev/cu.seca...")
    parser.add_argument("--output-dir", type=Path, required=True, help="new directory; parent must exist")
    parser.add_argument("--sample-rate", type=int, choices=BT_RATES, default=2000)
    parser.add_argument("--duration", type=float, default=10.0, help="seconds of acquisition, max 86400")
    parser.add_argument("--contact-detection", action="store_true", help="send openlead=1 (default: 0)")
    parser.add_argument("--bridge", type=Path,
                        help="seca_rfcomm_bridge binary: open the link with IOBluetooth instead of the serial port")
    parser.add_argument("--name", default="seca", help="paired device name fragment for --bridge")
    parser.add_argument("--keepalive-s", type=float, default=DEFAULT_KEEPALIVE_S,
                        help="send an empty R query after this many idle seconds while streaming; "
                             "0 (default) disables it, as each query can cost one block")
    args = parser.parse_args(argv)
    stopped = threading.Event()
    for number in (signal.SIGINT, signal.SIGTERM):
        signal.signal(number, lambda _signal, _frame: stopped.set())
    try:
        factory = SerialPort
        if args.bridge:
            factory = lambda _port: BridgePort(args.bridge, args.name)  # noqa: E731
        result = run_capture(args.port, args.output_dir, args.sample_rate, args.duration,
                             args.contact_detection, stop_event=stopped, port_factory=factory,
                             keepalive_s=args.keepalive_s)
        print(json.dumps({"output_dir": str(args.output_dir.resolve()), **result}, sort_keys=True))
        return 130 if result["end_reason"] == "interrupted" else 0
    except (CaptureError, ValueError, OSError) as exc:
        print(f"capture failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
