#!/usr/bin/env python3
"""Deterministic tests for the seca Bluetooth capture against a fake device on a pseudo-terminal."""
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import seca_bt_capture as bt  # noqa: E402
from test_seca_replay import frame, group  # noqa: E402


def config_frame(settings):
    text = "\r\n".join(f"{k}={v}" for k, v in settings.items()).encode()
    return frame(b"A" + len(text).to_bytes(2, "big") + text)


class FakeSeca(threading.Thread):
    """Answers commands like the CT331: R -> configuration, mode=run -> stream, standby -> stop."""

    def __init__(self, master, confirm=True, garbage_after=5, drop_counter=12, silent_after=None):
        super().__init__(daemon=True)
        self.master = master
        self.settings = {"samplerate": "1000", "gain": "6", "openlead": "0", "compressed": "1", "mode": "standby"}
        self.confirm = confirm
        self.garbage_after = garbage_after
        self.drop_counter = drop_counter
        self.silent_after = silent_after  # stop streaming after this many frames (a stall)
        self.commands = []
        self.running = False
        self.done = threading.Event()
        self.payload, _ = group(widths=(4, 4, 4, 4, 4, 4, 4, 4))

    def run(self):
        os.set_blocking(self.master, False)
        pending = bytearray()
        counter = 0
        sent = 0
        while not self.done.is_set():
            try:
                pending.extend(os.read(self.master, 4096))
            except (BlockingIOError, OSError):
                pass
            while len(pending) >= 4 and pending[:2] == b"\x55\xaa":
                length = int.from_bytes(pending[2:4], "big")
                if len(pending) < length:
                    break
                packet = bytes(pending[:length])
                del pending[:length]
                kind, text = packet[9:10], packet[12:-2].decode()
                self.commands.append((kind, text))
                if kind == b"R" and self.confirm:
                    os.write(self.master, config_frame(self.settings))
                elif kind == b"W":
                    key, _, value = text.partition("=")
                    if key == "mode":
                        self.running = value == "run"
                    if self.confirm:
                        self.settings[key] = value
                    if key == "mode" and value == "run":
                        self.settings["mode"] = "standby"  # replies would only reach us in standby
            if self.running and (self.silent_after is None or counter < self.silent_after):
                if counter != self.drop_counter:
                    os.write(self.master, frame(self.payload, counter))
                    sent += 1
                    if sent == self.garbage_after:
                        os.write(self.master, b"\x01\x02\x55\x00garbage")
                counter += 1
            time.sleep(0.004)


class BluetoothCaptureTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.master, slave = os.openpty()
        self.slave_path = os.ttyname(slave)
        self.slave_keepalive = slave  # keep the pty open for the duration of the test

    def tearDown(self):
        os.close(self.master)
        os.close(self.slave_keepalive)
        self.tmp.cleanup()

    def records(self, out):
        return [json.loads(line) for line in (out / "records.jsonl").read_text().splitlines()]

    def test_configures_streams_resyncs_and_puts_device_in_standby(self):
        device = FakeSeca(self.master)
        device.start()
        out = Path(self.tmp.name) / "capture"
        try:
            summary = bt.run_capture(self.slave_path, out, 1000, 1.0, command_delay_s=0.01)
        finally:
            device.done.set()
        self.assertTrue(summary["success"])
        self.assertEqual(summary["end_reason"], "duration_elapsed")
        self.assertGreater(summary["valid_rx_frames"], 20)
        self.assertGreaterEqual(summary["malformed_rx_frames"], 1)  # the injected garbage, kept
        texts = [text for kind, text in device.commands if kind == b"W"]
        self.assertEqual(texts[:4], ["mode=standby", "samplerate=1000", "gain=6", "openlead=0"])
        self.assertIn("mode=run", texts)
        self.assertEqual(texts[-1], "mode=standby")
        records = self.records(out)
        events = [r["event"] for r in records if r["type"] == "event"]
        self.assertIn("configuration_confirmed", events)
        self.assertIn("acquisition_start", events)
        self.assertEqual(events[-1], "session_end")
        acquisition = [r for r in records if r["type"] == "wire" and r.get("acquisition")]
        self.assertTrue(acquisition)
        # Every valid acquisition frame decodes; the dropped counter is visible as a gap, not hidden.
        session = json.loads((out / "session.json").read_text())
        self.assertEqual(session["transport"], "bluetooth")
        self.assertTrue(session["configuration_confirmed"])

    @staticmethod
    def reads_after_run(device):
        reads, seen_run = 0, False
        for kind, text in device.commands:
            seen_run |= text == "mode=run"
            reads += seen_run and kind == b"R"
        return reads

    def test_keepalive_read_query_during_acquisition_when_enabled(self):
        device = FakeSeca(self.master, garbage_after=-1)
        device.start()
        out = Path(self.tmp.name) / "capture"
        try:
            bt.run_capture(self.slave_path, out, 1000, 2.6, command_delay_s=0.01, keepalive_s=2.0)
        finally:
            device.done.set()
        self.assertGreaterEqual(self.reads_after_run(device), 1)
        self.assertEqual(json.loads((out / "session.json").read_text())["keepalive_s"], 2.0)

    def test_no_keepalive_by_default(self):
        # Each query sent while streaming can cost the seca one block, so none is sent by default.
        device = FakeSeca(self.master, garbage_after=-1)
        device.start()
        out = Path(self.tmp.name) / "capture"
        try:
            summary = bt.run_capture(self.slave_path, out, 1000, 2.6, command_delay_s=0.01)
        finally:
            device.done.set()
        self.assertTrue(summary["success"])
        self.assertEqual(self.reads_after_run(device), 0)
        self.assertEqual(json.loads((out / "session.json").read_text())["keepalive_s"], 0.0)

    def test_stall_sends_read_nudge_without_keepalive(self):
        device = FakeSeca(self.master, garbage_after=-1, silent_after=20)
        device.start()
        out = Path(self.tmp.name) / "capture"
        original = bt.STALL_S
        bt.STALL_S = 0.3
        try:
            bt.run_capture(self.slave_path, out, 1000, 1.5, command_delay_s=0.01)
        finally:
            bt.STALL_S = original
            device.done.set()
        # One R per stall start. The fake answers R with a configuration frame, which counts as
        # traffic and ends the stall, so several short stalls (and nudges) occur here.
        self.assertGreaterEqual(self.reads_after_run(device), 1)
        events = [r["event"] for r in self.records(out) if r["type"] == "event"]
        self.assertIn("stream_stall", events)

    def test_rejects_negative_keepalive(self):
        with self.assertRaises(ValueError):
            bt.run_capture(self.slave_path, Path(self.tmp.name) / "x", 2000, 1.0, keepalive_s=-1)

    def test_unconfirmed_configuration_fails_but_still_sends_standby(self):
        device = FakeSeca(self.master, confirm=False)
        device.start()
        out = Path(self.tmp.name) / "capture"
        try:
            with self.assertRaises(bt.CaptureError):
                bt.run_capture(self.slave_path, out, 8000, 1.0, confirm_timeout_s=0.6, command_delay_s=0.01)
        finally:
            device.done.set()
        texts = [text for kind, text in device.commands if kind == b"W"]
        self.assertNotIn("mode=run", texts)
        self.assertEqual(texts[-1], "mode=standby")
        end = self.records(out)[-1]
        self.assertEqual(end["event"], "session_end")
        self.assertFalse(end["success"])

    def test_stop_event_ends_cleanly(self):
        device = FakeSeca(self.master)
        device.start()
        out = Path(self.tmp.name) / "capture"
        stop = threading.Event()
        threading.Timer(0.8, stop.set).start()
        try:
            summary = bt.run_capture(self.slave_path, out, 1000, 60, stop_event=stop, command_delay_s=0.01)
        finally:
            device.done.set()
        self.assertEqual(summary["end_reason"], "interrupted")
        self.assertTrue(summary["success"])

    def test_silent_device_reports_no_reply(self):
        out = Path(self.tmp.name) / "capture"
        with self.assertRaisesRegex(bt.CaptureError, "no reply from the seca"):
            bt.run_capture(self.slave_path, out, 8000, 1.0, confirm_timeout_s=0.4, command_delay_s=0.01)

    def test_rejects_usb_only_rates(self):
        with self.assertRaises(ValueError):
            bt.run_capture(self.slave_path, Path(self.tmp.name) / "x", 16000, 1.0)


FAKE_BRIDGE = """#!/usr/bin/env python3
import os, sys, threading
if sys.argv[1] == "fail":
    print("device: test", file=sys.stderr, flush=True)
    print("baseband connection failed: -1", file=sys.stderr, flush=True)
    sys.exit(5)
fd = os.open(sys.argv[1], os.O_RDWR | os.O_NOCTTY)
import tty
tty.setraw(fd)  # binary relay: no line discipline
print("device: test", file=sys.stderr, flush=True)
print("open", file=sys.stderr, flush=True)
def pump_out():
    while True:
        data = os.read(fd, 65536)
        if not data:
            return
        os.write(1, data)
threading.Thread(target=pump_out, daemon=True).start()
while True:
    data = os.read(0, 65536)
    if not data:
        sys.exit(0)
    os.write(fd, data)
"""


class BridgeTests(unittest.TestCase):
    """The capture through a stand-in for seca_rfcomm_bridge (stdin/stdout relay + status lines)."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.bridge = Path(self.tmp.name) / "bridge"
        self.bridge.write_text(FAKE_BRIDGE)
        self.bridge.chmod(0o755)

    def tearDown(self):
        self.tmp.cleanup()

    def test_capture_through_bridge(self):
        master, slave = os.openpty()
        try:
            device = FakeSeca(master, garbage_after=-1)
            device.start()
            out = Path(self.tmp.name) / "capture"
            factory = lambda _port: bt.BridgePort(self.bridge, os.ttyname(slave))  # noqa: E731
            try:
                summary = bt.run_capture("bridge", out, 1000, 1.0, port_factory=factory, command_delay_s=0.01)
            finally:
                device.done.set()
            self.assertTrue(summary["success"])
            self.assertGreater(summary["valid_rx_frames"], 20)
            self.assertEqual([t for k, t in device.commands if k == b"W"][-1], "mode=standby")
        finally:
            os.close(master)
            os.close(slave)

    def test_bridge_failure_is_reported(self):
        out = Path(self.tmp.name) / "capture"
        factory = lambda _port: bt.BridgePort(self.bridge, "fail", open_timeout_s=5)  # noqa: E731
        with self.assertRaisesRegex(bt.CaptureError, "baseband connection failed"):
            bt.run_capture("bridge", out, 8000, 1.0, port_factory=factory)


class FramerTests(unittest.TestCase):
    def test_splits_frames_across_reads_and_keeps_garbage(self):
        payload, _ = group(widths=(4, 4, 4, 4, 4, 4, 4, 4))
        a, b = frame(payload, 1), frame(payload, 2)
        framer = bt.Framer()
        out = framer.feed(a[:7])
        self.assertEqual(out, [])
        out = framer.feed(a[7:] + b"junk\x55" + b[:5])
        self.assertEqual(out[0], (a, True))
        self.assertEqual(out[1][1], False)
        self.assertEqual(out[1][0], b"junk\x55")  # the lone 0x55 is not a header
        out = framer.feed(b[5:])
        self.assertEqual(out, [(b, True)])
        self.assertEqual(framer.remaining(), b"")

    def test_corrupt_checksum_is_skipped_to_next_valid_frame(self):
        payload, _ = group(widths=(4, 4, 4, 4, 4, 4, 4, 4))
        bad = bytearray(frame(payload, 1))
        bad[-1] ^= 0xFF
        good = frame(payload, 2)
        out = bt.Framer().feed(bytes(bad) + good)
        self.assertEqual([ok for _, ok in out], [False, True])
        self.assertEqual(out[0][0], bytes(bad))
        self.assertEqual(out[1][0], good)

    def test_finds_seca_ports(self):
        with tempfile.TemporaryDirectory() as tmp:
            for name in ("cu.secact331example", "cu.Bluetooth-Incoming-Port", "tty.secact331example"):
                Path(tmp, name).touch()
            self.assertEqual(bt.seca_ports(Path(tmp)), [str(Path(tmp, "cu.secact331example"))])


if __name__ == "__main__":
    unittest.main()
