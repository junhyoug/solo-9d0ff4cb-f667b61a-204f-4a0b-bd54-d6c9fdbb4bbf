"""Sample log-compression worker used by the ops page.

The worker is deliberately small but has real threads doing compression work so
that a stack dump shows meaningful Python stacks.  Its /ping endpoint can be
switched into an unresponsive mode from the web UI; the admin endpoint remains
on a separate thread so the process can always be told to recover.
"""

from __future__ import annotations

import argparse
import ctypes
import json
import os
import sys
import threading
import time
import zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def _allow_ptrace() -> None:
    """Allow same-uid tools such as py-spy to attach (yama ptrace_scope=1)."""
    try:
        libc = ctypes.CDLL(None, use_errno=True)
        pr_set_ptracer = 0x59616D61
        pr_set_ptracer_any = ctypes.c_ulong(-1).value
        libc.prctl(pr_set_ptracer, pr_set_ptracer_any, 0, 0, 0)
    except Exception:
        pass


def _exit_when_stdin_closes() -> None:
    """Exit if the supervisor goes away.

    PR_SET_PDEATHSIG is not usable here: the parent is multi-threaded, and the
    kernel ties the death signal to the *thread* that forked, so a request
    thread finishing would kill a healthy worker.  Instead the parent keeps our
    stdin pipe open; EOF (parent exit, even SIGKILL) means shut down.
    """

    def watch() -> None:
        try:
            while sys.stdin.buffer.read(4096):
                pass
        except Exception:
            pass
        os._exit(0)

    threading.Thread(target=watch, name="parent-watchdog", daemon=True).start()


class WorkerState:
    def __init__(self) -> None:
        self.responsive = threading.Event()
        self.responsive.set()
        self.stopping = threading.Event()
        self.lock = threading.Lock()
        self.started_at = time.time()
        self.compressions = [0, 0, 0]

    def set_responsive(self, value: bool) -> None:
        if value:
            self.responsive.set()
        else:
            self.responsive.clear()


class CompressionThread(threading.Thread):
    def __init__(self, index: int, state: WorkerState) -> None:
        super().__init__(name=f"compress-{index}", daemon=True)
        self.index = index
        self.state = state

    def run(self) -> None:
        payload = (b"2026-11-29 INFO compression sample line\n" * 256)
        while not self.state.stopping.is_set():
            _ = zlib.compress(payload, level=6)
            with self.state.lock:
                self.state.compressions[self.index] += 1
            self.state.stopping.wait(0.12)


class Handler(BaseHTTPRequestHandler):
    server_version = "CompressionSample/1.0"
    protocol_version = "HTTP/1.0"

    def log_message(self, fmt: str, *args) -> None:
        if os.environ.get("SAMPLE_WORKER_LOG") == "1":
            sys.stderr.write("[worker] " + (fmt % args) + "\n")
            sys.stderr.flush()

    def _json(self, status: int, payload: dict) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
        path, _, query = self.path.partition("?")
        state: WorkerState = self.server.state  # type: ignore[attr-defined]

        if path == "/ping":
            # In unresponsive mode, park the request thread until an operator
            # recovers the sample.  The timeout is only a safety valve for
            # abandoned clients.
            if not state.responsive.is_set():
                state.responsive.wait(timeout=60)
            self._json(
                200,
                {
                    "ok": True,
                    "pid": os.getpid(),
                    "responsive": state.responsive.is_set(),
                    "ts": time.time(),
                },
            )
            return

        if path == "/admin/mode":
            value = "ok"
            for part in query.split("&"):
                key, _, val = part.partition("=")
                if key == "value":
                    value = val
            state.set_responsive(value != "hang")
            self._json(
                200,
                {
                    "ok": True,
                    "pid": os.getpid(),
                    "mode": "responsive" if state.responsive.is_set() else "unresponsive",
                },
            )
            return

        if path == "/admin/state":
            with state.lock:
                compressions = list(state.compressions)
            self._json(
                200,
                {
                    "ok": True,
                    "pid": os.getpid(),
                    "mode": "responsive" if state.responsive.is_set() else "unresponsive",
                    "started_at": state.started_at,
                    "compressions": compressions,
                    "threads": [t.name for t in threading.enumerate()],
                },
            )
            return

        self._json(404, {"ok": False, "error": "not found"})


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, required=True)
    args = parser.parse_args()

    _allow_ptrace()
    _exit_when_stdin_closes()

    state = WorkerState()
    for idx in range(len(state.compressions)):
        CompressionThread(idx, state).start()

    server = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    server.daemon_threads = True
    server.state = state  # type: ignore[attr-defined]
    print(f"WORKER_READY {args.port} pid={os.getpid()}", flush=True)
    try:
        server.serve_forever(poll_interval=0.2)
    finally:
        state.stopping.set()
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
