#!/usr/bin/env python3
"""Eyes-open / eyes-closed EEG (electroencephalography) protocol runner for the seca CT331.

Serves one page (scripts/eeg_eyes_protocol.html) that runs the cue schedule with spoken
instructions, shows live posterior traces and an alpha-band (8-13 Hz) monitor from the studio's
seca stream, and records every cue twice:

* as a studio marker (manual_events WAL, write-ahead log), on the same host clock as the seca
  journal, so the WAL stays the canonical record;
* in a local JSON-lines session log under DATA_DIR/eeg_eyes/ (ignored by git).

The page talks to the studio (default http://127.0.0.1:8780) through this server's /studio/
proxy, so no CORS (cross-origin resource sharing) changes are needed in the studio.

    python3 scripts/eeg_eyes_protocol.py [--port 8790] [--studio http://127.0.0.1:8780]
"""

from __future__ import annotations

import argparse
import json
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent
PAGE = HERE / "eeg_eyes_protocol.html"
# The studio refuses non-GET requests without this header (cross-site request protection).
STUDIO_ACTION_HEADER = "x-openphys-studio"


class EventLog:
    def __init__(self, directory: Path) -> None:
        directory.mkdir(parents=True, exist_ok=True)
        stamp = time.strftime("%Y%m%d_%H%M%S")
        self.path = directory / f"eeg_eyes_{stamp}.jsonl"
        self.lock = threading.Lock()

    def append(self, record: dict) -> None:
        line = json.dumps(record, separators=(",", ":")) + "\n"
        with self.lock, self.path.open("a", encoding="utf-8") as f:
            f.write(line)
            f.flush()


class Server(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, addr, handler, studio: str, log: EventLog) -> None:
        super().__init__(addr, handler)
        self.studio = studio.rstrip("/")
        self.log = log


class Handler(BaseHTTPRequestHandler):
    server: Server

    def log_message(self, fmt, *args) -> None:  # quiet
        pass

    def _send(self, status: int, body: bytes, ctype: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _json(self, status: int, obj) -> None:
        self._send(status, json.dumps(obj).encode(), "application/json")

    def do_GET(self) -> None:
        if self.path in ("/", "/index.html"):
            self._send(200, PAGE.read_bytes(), "text/html; charset=utf-8")
        elif self.path == "/api/session":
            rel = self.server.log.path.relative_to(REPO) if self.server.log.path.is_relative_to(REPO) else self.server.log.path.name
            self._json(200, {"log": str(rel)})
        elif self.path.startswith("/studio/"):
            self._proxy("GET", None)
        else:
            self._send(404, b"not found", "text/plain")

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        if self.path == "/api/event":
            self._event(body)
        elif self.path.startswith("/studio/"):
            self._proxy("POST", body)
        else:
            self._send(404, b"not found", "text/plain")

    def _event(self, body: bytes) -> None:
        host_ns = time.time_ns()
        try:
            event = json.loads(body or b"{}")
        except json.JSONDecodeError as err:
            self._json(400, {"error": str(err)})
            return
        record = {"host_unix_ns": host_ns, **event}
        marker = event.get("marker")
        marker_result = None
        if marker:
            payload = json.dumps({"label": str(marker.get("label", ""))[:120], "note": marker.get("note")}).encode()
            req = urllib.request.Request(
                self.server.studio + "/api/marker", data=payload, method="POST",
                headers={"Content-Type": "application/json", STUDIO_ACTION_HEADER: "1"},
            )
            try:
                with urllib.request.urlopen(req, timeout=3) as resp:
                    marker_result = {"ok": True, "status": resp.status}
            except urllib.error.HTTPError as err:
                marker_result = {"ok": False, "error": f"HTTP {err.code}: {err.read()[:300].decode(errors='replace')}"}
            except Exception as err:  # noqa: BLE001 - reported to the page and the log
                marker_result = {"ok": False, "error": str(err)}
            record["marker_result"] = marker_result
        self.server.log.append(record)
        self._json(200, {"ok": True, "host_unix_ns": host_ns, "marker": marker_result})

    def _proxy(self, method: str, body: bytes | None) -> None:
        url = self.server.studio + self.path[len("/studio"):]
        headers = {"Content-Type": self.headers.get("Content-Type", "application/json"), STUDIO_ACTION_HEADER: "1"} if body is not None else {}
        req = urllib.request.Request(url, data=body, method=method, headers=headers)
        sse = self.path.startswith("/studio/events/")
        try:
            resp = urllib.request.urlopen(req, timeout=60 if sse else 10)
        except urllib.error.HTTPError as err:
            self._send(err.code, err.read(), err.headers.get("Content-Type", "text/plain"))
            return
        except Exception as err:  # noqa: BLE001
            self._json(502, {"error": f"studio not reachable: {err}"})
            return
        with resp:
            if not sse:
                self._send(resp.status, resp.read(), resp.headers.get("Content-Type", "application/json"))
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            try:
                while True:
                    chunk = resp.read1(65536)
                    if not chunk:
                        break
                    self.wfile.write(chunk)
                    self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, TimeoutError, OSError):
                pass


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--port", type=int, default=8790)
    ap.add_argument("--studio", default="http://127.0.0.1:8780")
    ap.add_argument("--data-dir", default=str(REPO / "data"))
    args = ap.parse_args()
    log = EventLog(Path(args.data_dir) / "eeg_eyes")
    server = Server(("127.0.0.1", args.port), Handler, args.studio, log)
    print(f"EEG eyes protocol: http://127.0.0.1:{args.port}  (studio {args.studio}, log {log.path.name})", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
