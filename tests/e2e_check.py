"""End-to-end checks against a running ops page.

Start the app with the slow capture wrapper so the checks can drive capture
duration without touching production code:

    PY=/tmp/gsb-venv/bin/python
    echo 0 > /tmp/dump_delay.txt
    PORT=8101 WORKER_PORT=18101 \
    COLLECTION_TIMEOUT_MS=3000 PROBE_TIMEOUT_MS=600 PROBE_INTERVAL_MS=700 \
    INCIDENT_PROBE_INTERVAL_MS=200 RESTART_COOLDOWN_MS=300 \
    PY_SPY_BIN=/tmp/gsb-venv/bin/py-spy \
    DUMP_CMD="$PY -I tests/slow_dump.py --pid {pid} --delay-file /tmp/dump_delay.txt --py-spy /tmp/gsb-venv/bin/py-spy" \
    $PY app.py

    $PY -I tests/e2e_check.py --base http://127.0.0.1:8101

The script drives only the UI-facing HTTP API and the delay file; it treats the
controller as a black box.  Each scenario prints PASS/FAIL.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request

DELAY_FILE = "/tmp/dump_delay.txt"


def set_capture_delay(seconds: float) -> None:
    with open(DELAY_FILE, "w", encoding="utf-8") as handle:
        handle.write(str(seconds))


class Client:
    def __init__(self, base: str) -> None:
        self.base = base.rstrip("/")
        self.failures: list[str] = []

    def _request(self, method: str, path: str, body: dict | None = None):
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(
            self.base + path,
            data=data,
            method=method,
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                return resp.status, json.loads(resp.read().decode())
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode())

    def status(self) -> dict:
        return self._request("GET", "/api/status")[1]

    def mode(self, mode: str) -> dict:
        code, payload = self._request("POST", "/api/sample/mode", {"mode": mode})
        assert code == 200 and payload.get("ok"), payload
        return payload

    def delay(self, seconds: float) -> dict:
        code, payload = self._request("POST", "/api/report-delay", {"seconds": seconds})
        assert code == 200 and payload.get("ok"), payload
        return payload

    def check(self, name: str, condition: bool, detail: str = "") -> None:
        print(f"[{'PASS' if condition else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
        if not condition:
            self.failures.append(name)

    def wait_episode(self, after_id: int, timeout: float) -> dict:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for episode in self.status()["episodes"]:
                if episode["id"] > after_id and episode["pid"] == self._target_pid:
                    return episode
            time.sleep(0.1)
        raise TimeoutError(f"no episode for PID {self._target_pid} within {timeout}s")

    def wait_closed(self, episode_id: int, timeout: float) -> dict:
        terminal = {"kept", "restarted", "restart_failed", "superseded"}
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for episode in self.status()["episodes"]:
                if episode["id"] == episode_id and episode["disposition"] in terminal:
                    return episode
            time.sleep(0.1)
        raise TimeoutError(f"episode #{episode_id} did not reach a terminal state within {timeout}s")

    def wait_worker(self, exclude_pid: int | None = None, timeout: float = 10.0) -> dict:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            worker = self.status().get("worker")
            if worker and worker["alive"] and worker["pid"] != exclude_pid:
                return worker
            time.sleep(0.1)
        raise TimeoutError(f"no live worker within {timeout}s")

    _target_pid: int = 0

    def arm(self) -> tuple[int, int]:
        """Return (pid, newest episode id) and remember the pid."""
        status = self.status()
        assert status["worker"], status
        self._target_pid = status["worker"]["pid"]
        last_id = status["episodes"][0]["id"] if status["episodes"] else 0
        return self._target_pid, last_id


def episode_by_id(status: dict, episode_id: int) -> dict | None:
    for episode in status["episodes"]:
        if episode["id"] == episode_id:
            return episode
    return None


def scenario_a_fast_capture_restart(client: Client) -> None:
    print("\n== 场景 A：探测超时，取栈在时限内成功但进程未恢复 → 重启 ==")
    set_capture_delay(0)
    before_pid, last_id = client.arm()
    client.mode("hang")
    episode = client.wait_episode(last_id, timeout=8)
    client.check("探测超时后为原 PID 开启事件", episode["pid"] == before_pid, f"PID {before_pid}")
    closed = client.wait_closed(episode["id"], timeout=episode["collection_timeout"] + 8)
    client.check("取栈在时限内完成", not closed["timed_out"] and closed["collection_status"] == "done")
    client.check("未确认恢复 → 重启", closed["disposition"] == "restarted", closed["reason"])
    stack = closed["stacks"][0]
    client.check("取得真实线程栈", bool(stack["text"]) and "compress-" in stack["text"],
                 f"{stack['thread_count']} 个线程")
    worker = client.wait_worker(exclude_pid=before_pid)
    client.check("进程号已变化", worker["pid"] != before_pid,
                 f"{before_pid} → {worker['pid']}")
    client.check("新进程存活且代数递增",
                 worker["alive"] and worker["generation"] == closed["generation"] + 1)
    client.mode("ok")


def scenario_b_recover_during_capture(client: Client) -> None:
    print("\n== 场景 B：取栈期间恢复响应 → 保留原进程 ==")
    set_capture_delay(1.2)
    before_pid, last_id = client.arm()
    client.mode("hang")
    episode = client.wait_episode(last_id, timeout=8)
    time.sleep(0.5)
    client.mode("ok")
    print("  … 采集窗口内恢复响应，等待判定")
    closed = client.wait_closed(episode["id"], timeout=episode["collection_timeout"] + 8)
    client.check("采集期间新探测成功 → 保留", closed["disposition"] == "kept", closed["reason"])
    status = client.status()
    client.check("进程号保持不变", status["worker"]["pid"] == before_pid, f"仍为 {before_pid}")
    stack = closed["stacks"][0]
    client.check("线程栈来自原进程", stack["pid"] == before_pid and f"Process {before_pid}:" in (stack["text"] or ""))
    client.check("线程栈在时限内回报", stack["late"] is False)


def scenario_c_capture_timeout(client: Client) -> None:
    print("\n== 场景 C：取栈本身超时（采集进程被限时终止） ==")
    set_capture_delay(30)
    before_pid, last_id = client.arm()
    client.mode("hang")
    episode = client.wait_episode(last_id, timeout=8)
    started = time.monotonic()
    closed = client.wait_closed(episode["id"], timeout=episode["collection_timeout"] + 8)
    elapsed = time.monotonic() - started
    client.check("到时即关闭，不再等待采集", elapsed <= episode["collection_timeout"] + 2.5,
                 f"{elapsed:.1f}s")
    client.check("标记取栈超时", closed["timed_out"] and closed["collection_status"] == "timed_out")
    client.check("超时记录写明已终止采集进程",
                 any("取栈超时" in (s["error"] or "") for s in closed["stacks"]),
                 (closed["stacks"][0]["error"] if closed["stacks"] else "无记录"))
    client.check("取栈超时期间仍在探测", any(not p["ok"] for p in closed["probes"]),
                 f"{len(closed['probes'])} 次探测")
    client.check("未确认恢复 → 重启", closed["disposition"] == "restarted", closed["reason"])
    worker = client.wait_worker(exclude_pid=before_pid)
    client.check("新进程已启动", worker["pid"] != before_pid,
                 f"{before_pid} → {worker['pid']}")
    client.check("超时采集没有残留输出挂到新进程",
                 all(s["pid"] == before_pid for s in closed["stacks"]))
    set_capture_delay(0)
    client.mode("ok")


def scenario_d_late_stack(client: Client) -> None:
    print("\n== 场景 D：取栈回报迟到 → 只归档到原进程，不改变处置 ==")
    set_capture_delay(0)
    client.delay(5.0)  # capture is fast, report is deferred past the 3s deadline
    try:
        before_pid, last_id = client.arm()
        client.mode("hang")
        episode = client.wait_episode(last_id, timeout=8)
        closed = client.wait_closed(episode["id"], timeout=episode["collection_timeout"] + 8)
        client.check("超时关闭（取栈未在时限内回报）", closed["timed_out"], closed["collection_status"])
        client.check("未确认恢复 → 重启", closed["disposition"] == "restarted", closed["reason"])
        worker = client.wait_worker(exclude_pid=before_pid)
        new_pid = worker["pid"]
        client.check("已启动新进程", new_pid != before_pid, f"{before_pid} → {new_pid}")
        deadline = time.monotonic() + 8
        late_stack = None
        while time.monotonic() < deadline and late_stack is None:
            status = client.status()
            again = episode_by_id(status, closed["id"])
            if again and again["stacks"]:
                late_stack = again["stacks"][0]
            time.sleep(0.2)
        client.check("迟到的线程栈仍被归档", late_stack is not None)
        if late_stack:
            client.check("迟到线程栈标记为 late", late_stack["late"] is True)
            client.check("迟到线程栈归属原 PID",
                         late_stack["pid"] == before_pid and late_stack["generation"] == closed["generation"],
                         f"stack PID {late_stack['pid']} / 事件 PID {closed['pid']}")
        status = client.status()
        again = episode_by_id(status, closed["id"])
        client.check("迟到回报未改变处置结果",
                     again["disposition"] == "restarted", again["disposition"])
        client.check("新进程名下没有旧栈",
                     all(s["pid"] != new_pid for e in status["episodes"] for s in e["stacks"]))
    finally:
        client.delay(0.0)
        client.mode("ok")


def scenario_e_no_duplicate_disposal(client: Client) -> None:
    print("\n== 场景 E：持续无响应不会重复处置同一 PID ==")
    set_capture_delay(0.3)
    before_pid, last_id = client.arm()
    client.mode("hang")
    first = client.wait_episode(last_id, timeout=8)
    time.sleep(1.0)
    status = client.status()
    duplicates = [
        e
        for e in status["episodes"]
        if e["id"] > first["id"] and e["pid"] == before_pid
    ]
    client.check("取栈期间不为同一进程重复开事件", not duplicates, f"{len(duplicates)} 个重复")
    closed = client.wait_closed(first["id"], timeout=first["collection_timeout"] + 8)
    client.check("最终只处置一次", closed["disposition"] == "restarted", closed["reason"])
    worker = client.wait_worker(exclude_pid=before_pid)
    status = client.status()
    client.check("旧 PID 只出现一次且已被取代",
                 sum(1 for e in status["episodes"] if e["pid"] == before_pid) == 1
                 and worker["pid"] != before_pid)
    set_capture_delay(0)
    client.mode("ok")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="http://127.0.0.1:8101")
    parser.add_argument("--only", default="")
    args = parser.parse_args()
    client = Client(args.base)
    scenarios = {
        "A": scenario_a_fast_capture_restart,
        "B": scenario_b_recover_during_capture,
        "C": scenario_c_capture_timeout,
        "D": scenario_d_late_stack,
        "E": scenario_e_no_duplicate_disposal,
    }
    try:
        for key in args.only or "ABCDE":
            scenarios[key](client)
    finally:
        try:
            set_capture_delay(0)
            client.mode("ok")
            client.delay(0.0)
        except Exception:
            pass
    print()
    if client.failures:
        print(f"FAILED: {len(client.failures)} check(s): {client.failures}")
        return 1
    print("全部检查通过")
    return 0


if __name__ == "__main__":
    sys.exit(main())
