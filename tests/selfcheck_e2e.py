"""End-to-end checks for the compression-thread self-check, against a live page.

Start the app with fast self-check rounds so the scenarios stay quick:

    PY=/tmp/gsb-venv/bin/python
    PORT=8102 WORKER_PORT=18102 \
    COLLECTION_TIMEOUT_MS=3000 PROBE_TIMEOUT_MS=600 PROBE_INTERVAL_MS=700 \
    INCIDENT_PROBE_INTERVAL_MS=200 RESTART_COOLDOWN_MS=300 \
    SELFCHECK_DURATION_MS=8000 SELFCHECK_POLL_INTERVAL_MS=200 \
    SELFCHECK_LATE_WATCH_MS=25000 \
    PY_SPY_BIN=/tmp/gsb-venv/bin/py-spy \
    $PY app.py

    $PY -I tests/selfcheck_e2e.py --base http://127.0.0.1:8102

The script drives only the UI-facing HTTP API; it treats the controller as a
black box.  Each scenario prints PASS/FAIL.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request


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

    def start_round(self) -> dict:
        code, payload = self._request("POST", "/api/selfcheck/start", {})
        assert code == 200 and payload.get("ok"), payload
        return payload["round"]

    def try_start_round(self):
        return self._request("POST", "/api/selfcheck/start", {})

    def set_thread(self, thread: int, hold=None, stall=None) -> dict:
        body: dict = {"thread": thread}
        if hold is not None:
            body["hold"] = hold
        if stall is not None:
            body["stall"] = stall
        code, payload = self._request("POST", "/api/selfcheck/thread", body)
        assert code == 200 and payload.get("ok"), payload
        return payload["threads"]

    def check(self, name: str, condition: bool, detail: str = "") -> None:
        print(f"[{'PASS' if condition else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
        if not condition:
            self.failures.append(name)

    def round_by_id(self, round_id: int) -> dict | None:
        sc = self.status()["selfcheck"]
        if sc["current"] and sc["current"]["id"] == round_id:
            return sc["current"]
        for r in sc["rounds"]:
            if r["id"] == round_id:
                return r
        return None

    def wait_closed(self, round_id: int, timeout: float) -> dict:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            r = self.round_by_id(round_id)
            if r and r["state"] == "closed":
                return r
            time.sleep(0.15)
        raise TimeoutError(f"round #{round_id} did not close within {timeout}s")

    def wait_late_result(self, round_id: int, timeout: float) -> dict:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            r = self.round_by_id(round_id)
            if r and r["state"] == "closed" and r["late_results"]:
                return r
            time.sleep(0.2)
        raise TimeoutError(f"round #{round_id} got no late result within {timeout}s")

    def wait_worker(self, exclude_pid: int | None = None, timeout: float = 12.0) -> dict:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            worker = self.status().get("worker")
            if worker and worker["alive"] and worker["pid"] != exclude_pid:
                return worker
            time.sleep(0.1)
        raise TimeoutError(f"no live worker within {timeout}s")


def outcomes(r: dict) -> list[str]:
    return [e["outcome"] for e in sorted(r["threads"], key=lambda e: e["index"])]


def scenario_s1_normal_round(client: Client) -> None:
    print("\n== S1：正常一轮 —— 三线程各自领样/压缩/解压核对/逐条回报 ==")
    r = client.start_round()
    client.check("开轮后处于 running", r["state"] == "running")
    client.check("三份样本就位", len(r["threads"]) == 3 and all(e["status"] == "pending" for e in r["threads"]))
    closed = client.wait_closed(r["id"], timeout=r["duration"] + 5)
    client.check("全部回报后提前结束", closed["close_reason"] == "all_done", closed["summary"])
    client.check("远早于限时结束", closed["closed_at"] - closed["started_at"] < closed["duration"],
                 f"{closed['closed_at'] - closed['started_at']:.2f}s / {closed['duration']}s")
    client.check("三线程全部通过", outcomes(closed) == ["reported_ok"] * 3, str(outcomes(closed)))
    for e in closed["threads"]:
        client.check(
            f"线程{e['index']} 解压核对原文一致",
            e["ok"] and e["restored_match"] and e["compressed_bytes"] > 0,
            f"{e['sample_bytes']}B → {e['compressed_bytes']}B",
        )
        client.check(f"线程{e['index']} 在时限内回报", e["reported_at"] <= closed["deadline_at"])
    client.check("无迟到结果", closed["late_results"] == [])


def scenario_s2_held_thread_unclaimed(client: Client) -> None:
    print("\n== S2：指定线程暂不领样 —— 到时区分未领样并撤下；超时后再测 ==")
    client.set_thread(1, hold=True)
    r = client.start_round()
    code, payload = client.try_start_round()
    client.check("同一时间只跑一轮", code == 409 and not payload.get("ok"), payload.get("error", ""))
    time.sleep(1.0)
    status = client.status()
    lp = status.get("last_probe") or {}
    client.check("自检期间健康探测照常", status["phase"] == "healthy" and lp.get("ok") is True,
                 f"phase={status['phase']} probe_ok={lp.get('ok')}")
    closed = client.wait_closed(r["id"], timeout=r["duration"] + 5)
    client.check("到时结束", closed["close_reason"] == "deadline")
    client.check("未领样与正常回报区分正确",
                 outcomes(closed) == ["reported_ok", "unclaimed", "reported_ok"], str(outcomes(closed)))
    t1 = next(e for e in closed["threads"] if e["index"] == 1)
    client.check("未领样本到时撤下（无领样时间）", t1["claimed_at"] is None and t1["reported_at"] is None)
    client.check("该轮无迟到结果", closed["late_results"] == [])
    # 超时后再测：放开领样，新一轮应全部通过
    client.set_thread(1, hold=False)
    again = client.start_round()
    closed2 = client.wait_closed(again["id"], timeout=again["duration"] + 5)
    client.check("超时后再测全部通过", outcomes(closed2) == ["reported_ok"] * 3, closed2["summary"])


def scenario_s3_stuck_thread_late_result(client: Client) -> None:
    print("\n== S3：已开工未回报 —— 到时标记卡住；迟到结果只归档不改写、不算进下一轮 ==")
    round_seconds = client.status()["selfcheck"]["duration"]
    client.set_thread(2, stall=round_seconds + 4)  # 领样后拖延到时限之外
    r = client.start_round()
    closed = client.wait_closed(r["id"], timeout=r["duration"] + 5)
    client.check("到时结束", closed["close_reason"] == "deadline")
    client.check("区分已开工未回报与正常回报",
                 outcomes(closed) == ["reported_ok", "reported_ok", "stuck"], str(outcomes(closed)))
    t2 = next(e for e in closed["threads"] if e["index"] == 2)
    client.check("卡住线程有领样时间、无回报时间",
                 t2["claimed_at"] is not None and t2["reported_at"] is None)
    closed = client.wait_late_result(r["id"], timeout=20)
    late = closed["late_results"][0]
    client.check("迟到结果已归档", late["index"] == 2 and late["late"] is True,
                 f"回报于 {late['reported_at_iso']}")
    client.check("迟到结果本身校验通过", late["ok"] and late["restored_match"])
    t2_after = next(e for e in closed["threads"] if e["index"] == 2)
    client.check("迟到结果不改写已结束的一轮", t2_after["outcome"] == "stuck")
    # 不算进下一轮
    client.set_thread(2, stall=0)
    nxt = client.start_round()
    closed2 = client.wait_closed(nxt["id"], timeout=nxt["duration"] + 5)
    client.check("超时后再测全部通过", outcomes(closed2) == ["reported_ok"] * 3, closed2["summary"])
    client.check("新一轮不带入上一轮的迟到结果", closed2["late_results"] == [])
    t2_next = next(e for e in closed2["threads"] if e["index"] == 2)
    client.check("新一轮线程2结果属于新样本", t2_next["sample_id"] == f"r{nxt['id']}-t2")


def scenario_s4_generation_change_mid_round(client: Client) -> None:
    print("\n== S4：自检中途样例换代 —— 已回报的保留，其余标中断 ==")
    before = client.wait_worker()
    client.set_thread(0, hold=True)  # 让本轮在换代前不会自然结束
    r = client.start_round()
    client.check("自检绑定当前 PID", r["pid"] == before["pid"], f"PID {before['pid']}")
    time.sleep(1.2)  # 线程1/2 已回报，线程0 被按住不领样
    client.mode("hang")
    print("  … 样例失联，等待监管重启（换代）")
    worker = client.wait_worker(exclude_pid=before["pid"], timeout=20)
    closed = client.wait_closed(r["id"], timeout=10)
    client.check("换代后自检轮中断", closed["close_reason"] == "interrupted", closed["close_note"])
    client.check("已回报的保留，其余标中断",
                 outcomes(closed) == ["interrupted", "reported_ok", "reported_ok"], str(outcomes(closed)))
    client.check("中断轮归属旧 PID/旧代数",
                 closed["pid"] == before["pid"] and closed["generation"] == before["generation"],
                 f"gen {closed['generation']} → {worker['generation']}")
    client.mode("ok")
    # 新进程上开关已复位，可以直接再跑一轮
    nxt = client.start_round()
    client.check("新一轮跑在新进程上", nxt["pid"] == worker["pid"] and nxt["pid"] != before["pid"])
    closed2 = client.wait_closed(nxt["id"], timeout=nxt["duration"] + 5)
    client.check("换代后再测全部通过", outcomes(closed2) == ["reported_ok"] * 3, closed2["summary"])


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="http://127.0.0.1:8102")
    parser.add_argument("--only", default="")
    args = parser.parse_args()
    client = Client(args.base)
    scenarios = {
        "1": scenario_s1_normal_round,
        "2": scenario_s2_held_thread_unclaimed,
        "3": scenario_s3_stuck_thread_late_result,
        "4": scenario_s4_generation_change_mid_round,
    }
    try:
        # The controller starts lazily on the first request; wait for the worker.
        client.wait_worker(timeout=15)
        for key in args.only or "1234":
            scenarios[key](client)
    finally:
        try:
            for i in range(3):
                client.set_thread(i, hold=False, stall=0)
            client.mode("ok")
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
