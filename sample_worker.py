"""Sample log-compression worker used by the ops page.

The worker is deliberately small but has real threads doing compression work so
that a stack dump shows meaningful Python stacks.  Its /ping endpoint can be
switched into an unresponsive mode from the web UI; the admin endpoint remains
on a separate thread so the process can always be told to recover.
"""

from __future__ import annotations

import argparse
import base64
import ctypes
import hashlib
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
        # Self-check state: one round of per-thread sample slots.  A slot is
        # claimed by its compression thread, which compresses the sample,
        # decompresses it and verifies it against the original before
        # reporting.  Unclaimed slots are withdrawn once expires_at passes.
        self.selfcheck_round: dict | None = None
        self.selfcheck_hold = [False, False, False]   # operator: 暂不领样
        self.selfcheck_stall = [0.0, 0.0, 0.0]        # drill: 领样后拖延回报秒数

    # The selfcheck_* methods are called with self.lock held.
    def start_selfcheck(self, round_id: int, samples: list[bytes], expires_at: float) -> None:
        slots = []
        for index, sample in enumerate(samples):
            slots.append(
                {
                    "index": index,
                    "sample_id": f"r{round_id}-t{index}",
                    "sample": sample,
                    "sample_bytes": len(sample),
                    "status": "pending",  # pending | claimed | done | withdrawn
                    "claimed_at": None,
                    "reported_at": None,
                    "ok": None,
                    "error": None,
                    "compressed_bytes": None,
                    "restored_sha256": None,
                }
            )
        # Replacing any previous round: orphaned slots of the old round are no
        # longer exposed, so a stale thread cannot report into the new round.
        self.selfcheck_round = {
            "id": round_id,
            "started_at": time.time(),
            "expires_at": expires_at,
            "closed": False,
            "slots": slots,
        }

    def close_selfcheck(self, round_id: int) -> None:
        sc = self.selfcheck_round
        if sc is None or sc["id"] != round_id:
            return
        sc["closed"] = True
        self.expire_selfcheck(time.time())

    def expire_selfcheck(self, now: float) -> None:
        sc = self.selfcheck_round
        if sc is None or now < sc["expires_at"]:
            return
        for slot in sc["slots"]:
            if slot["status"] == "pending":
                slot["status"] = "withdrawn"

    def snapshot_selfcheck(self) -> dict | None:
        sc = self.selfcheck_round
        if sc is None:
            return None
        return {
            "id": sc["id"],
            "started_at": sc["started_at"],
            "expires_at": sc["expires_at"],
            "closed": sc["closed"],
            "threads": [
                {key: value for key, value in slot.items() if key != "sample"}
                for slot in sc["slots"]
            ],
        }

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
            self._selfcheck_step()
            self.state.stopping.wait(0.12)

    def _selfcheck_step(self) -> None:
        """Claim and work one self-check sample if one is offered.

        A held thread never claims; an expired unclaimed sample is withdrawn
        instead.  The result is written into the very slot that was claimed —
        if the round was replaced meanwhile, the write lands in an orphaned
        slot that is no longer exposed, so a late result can never leak into
        a newer round.
        """
        state = self.state
        with state.lock:
            sc = state.selfcheck_round
            if sc is None:
                return
            now = time.time()
            state.expire_selfcheck(now)
            if sc["closed"]:
                return
            slot = sc["slots"][self.index]
            if slot["status"] != "pending" or state.selfcheck_hold[self.index]:
                return
            slot["status"] = "claimed"
            slot["claimed_at"] = now
            sample = slot["sample"]
            stall = max(0.0, state.selfcheck_stall[self.index])
        # Work outside the lock.  The stall is a drill hook: it simulates a
        # thread that grabbed the sample and then got stuck before reporting.
        if stall > 0:
            state.stopping.wait(stall)
        try:
            compressed = zlib.compress(sample, level=6)
            restored = zlib.decompress(compressed)
            ok = restored == sample
            error = None if ok else "解压结果与原文不一致"
            digest = hashlib.sha256(restored).hexdigest()
        except Exception as exc:
            compressed = b""
            ok = False
            error = f"压缩/校验失败: {exc}"
            digest = None
        with state.lock:
            slot["status"] = "done"
            slot["reported_at"] = time.time()
            slot["ok"] = ok
            slot["error"] = error
            slot["compressed_bytes"] = len(compressed)
            slot["restored_sha256"] = digest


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
                sc = state.snapshot_selfcheck()
                hold = list(state.selfcheck_hold)
                stall = list(state.selfcheck_stall)
            self._json(
                200,
                {
                    "ok": True,
                    "pid": os.getpid(),
                    "mode": "responsive" if state.responsive.is_set() else "unresponsive",
                    "started_at": state.started_at,
                    "compressions": compressions,
                    "threads": [t.name for t in threading.enumerate()],
                    "selfcheck": {
                        "round_id": None if sc is None else sc["id"],
                        "hold": hold,
                        "stall": stall,
                    },
                },
            )
            return

        if path == "/admin/selfcheck/state":
            with state.lock:
                state.expire_selfcheck(time.time())
                snapshot = state.snapshot_selfcheck()
                hold = list(state.selfcheck_hold)
                stall = list(state.selfcheck_stall)
            self._json(
                200,
                {
                    "ok": True,
                    "pid": os.getpid(),
                    "round": snapshot,
                    "hold": hold,
                    "stall": stall,
                },
            )
            return

        if path == "/admin/selfcheck/thread":
            params: dict[str, str] = {}
            for part in query.split("&"):
                key, _, val = part.partition("=")
                if key:
                    params[key] = val
            try:
                thread = int(params.get("thread", "-1"))
            except ValueError:
                thread = -1
            if not 0 <= thread < len(state.compressions):
                self._json(400, {"ok": False, "error": "thread 必须是 0、1、2"})
                return
            with state.lock:
                if "hold" in params:
                    state.selfcheck_hold[thread] = params["hold"] in ("on", "1", "true")
                if "stall" in params:
                    try:
                        state.selfcheck_stall[thread] = min(120.0, max(0.0, float(params["stall"])))
                    except ValueError:
                        pass
                hold = list(state.selfcheck_hold)
                stall = list(state.selfcheck_stall)
            self._json(200, {"ok": True, "pid": os.getpid(), "hold": hold, "stall": stall})
            return

        self._json(404, {"ok": False, "error": "not found"})

    def do_POST(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
        path, _, _query = self.path.partition("?")
        state: WorkerState = self.server.state  # type: ignore[attr-defined]
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = 0
        try:
            body = json.loads(self.rfile.read(length).decode("utf-8")) if length else {}
        except Exception as exc:
            self._json(400, {"ok": False, "error": f"请求体不是合法 JSON: {exc}"})
            return

        if path == "/admin/selfcheck/start":
            try:
                round_id = int(body["round_id"])
                expires_at = float(body["expires_at"])
                samples = [base64.b64decode(item) for item in body["samples_b64"]]
            except (KeyError, TypeError, ValueError) as exc:
                self._json(400, {"ok": False, "error": f"自检请求参数不完整: {exc}"})
                return
            if len(samples) != len(state.compressions):
                self._json(
                    400,
                    {
                        "ok": False,
                        "error": f"需要 {len(state.compressions)} 份样本，收到 {len(samples)} 份",
                    },
                )
                return
            with state.lock:
                state.start_selfcheck(round_id, samples, expires_at)
                snapshot = state.snapshot_selfcheck()
            self._json(200, {"ok": True, "pid": os.getpid(), "round": snapshot})
            return

        if path == "/admin/selfcheck/close":
            try:
                round_id = int(body.get("round_id", -1))
            except (TypeError, ValueError):
                round_id = -1
            with state.lock:
                state.close_selfcheck(round_id)
                state.expire_selfcheck(time.time())
                snapshot = state.snapshot_selfcheck()
            self._json(200, {"ok": True, "pid": os.getpid(), "round": snapshot})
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
