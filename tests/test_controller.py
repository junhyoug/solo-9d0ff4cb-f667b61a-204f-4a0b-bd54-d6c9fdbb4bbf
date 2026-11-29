"""Unit checks for the decision rules that need no live worker.

Run with:  python -I -m unittest discover -s tests -v
"""

from __future__ import annotations

import os
import sys
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import ops_controller as ops  # noqa: E402


class FakeProc:
    def __init__(self, pid: int) -> None:
        self.pid = pid
        self.stdin = None

    def poll(self):
        return None


def make_instance(pid: int, generation: int, monkeypatch=None) -> ops.WorkerInstance:
    return ops.WorkerInstance(
        generation=generation,
        pid=pid,
        port=18080,
        started_at=time.time(),
        proc=FakeProc(pid),
    )


class DecisionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.config = ops.Config(
            worker_script="sample_worker.py",
            probe_timeout=0.05,
            probe_interval=0.01,
            incident_probe_interval=0.01,
            collection_timeout=0.3,
            report_delay=0.0,
            restart_cooldown=0.0,
        )
        self.ctl = ops.OpsController(self.config)

    def test_keep_when_new_probe_succeeded(self) -> None:
        inst = make_instance(100, 1)
        self.ctl._instance = inst
        self.ctl._generation = 1
        ep = self._episode(inst)
        now = time.time()
        ep.probes.append({"started_at": now, "ok": False, "error": "探测超时", "stale": False})
        ep.probes.append({"started_at": now + 0.05, "ok": True, "error": None, "stale": False})
        with mock.patch.object(self.ctl, "_restart_instance") as restart:
            self.ctl._decide(inst, ep)
        restart.assert_not_called()
        self.assertEqual(ep.disposition, "kept")
        self.assertIs(self.ctl._instance, inst)

    def test_restart_when_latest_probe_failed(self) -> None:
        inst = make_instance(100, 1)
        new = make_instance(101, 2)
        self.ctl._instance = inst
        self.ctl._generation = 1
        ep = self._episode(inst)
        now = time.time()
        ep.probes.append({"started_at": now, "ok": True, "error": None, "stale": False})
        ep.probes.append({"started_at": now + 0.05, "ok": False, "error": "探测超时", "stale": False})
        with mock.patch.object(self.ctl, "_restart_instance", return_value=new) as restart:
            self.ctl._decide(inst, ep)
        restart.assert_called_once_with(inst)
        self.assertEqual(ep.disposition, "restarted")

    def test_timed_out_capture_still_keeps_if_new_probe_confirms_recovery(self) -> None:
        # 需求：采集结束或*到时*，只要采集窗口内的新探测确认恢复就保留原进程。
        inst = make_instance(100, 1)
        self.ctl._instance = inst
        self.ctl._generation = 1
        ep = self._episode(inst)
        ep.timed_out = True
        ep.collection_status = "timed_out"
        ep.probes.append({"started_at": ep.triggered_at + 0.1, "ok": True, "error": None, "stale": False})
        with mock.patch.object(self.ctl, "_restart_instance") as restart:
            self.ctl._decide(inst, ep)
        restart.assert_not_called()
        self.assertEqual(ep.disposition, "kept")
        self.assertIs(self.ctl._instance, inst)

    def test_probe_started_after_deadline_is_not_evidence_after_timeout(self) -> None:
        # 到时后才发出的探测不能证明采集窗口内已恢复。
        inst = make_instance(100, 1)
        new = make_instance(101, 2)
        self.ctl._instance = inst
        self.ctl._generation = 1
        ep = self._episode(inst)
        ep.timed_out = True
        ep.probes.append(
            {"started_at": ep.deadline_at + 0.2, "ok": True, "error": None, "stale": False}
        )
        with mock.patch.object(self.ctl, "_restart_instance", return_value=new) as restart:
            self.ctl._decide(inst, ep)
        restart.assert_called_once()
        self.assertEqual(ep.disposition, "restarted")

    def test_timed_out_capture_restarts_without_recovery(self) -> None:
        inst = make_instance(100, 1)
        new = make_instance(101, 2)
        self.ctl._instance = inst
        self.ctl._generation = 1
        ep = self._episode(inst)
        ep.timed_out = True
        ep.probes.append({"started_at": ep.triggered_at + 0.1, "ok": False, "error": "探测超时", "stale": False})
        with mock.patch.object(self.ctl, "_restart_instance", return_value=new) as restart:
            self.ctl._decide(inst, ep)
        restart.assert_called_once()
        self.assertEqual(ep.disposition, "restarted")

    def test_stale_episode_cannot_dispose_new_process(self) -> None:
        old = make_instance(100, 1)
        new = make_instance(101, 2)
        self.ctl._instance = new          # a different process is current
        self.ctl._generation = 2
        ep = self._episode(old)
        ep.probes.append({"started_at": time.time(), "ok": False, "error": "超时", "stale": False})
        with mock.patch.object(self.ctl, "_restart_instance") as restart:
            self.ctl._decide(old, ep)
        restart.assert_not_called()
        self.assertEqual(ep.disposition, "superseded")
        self.assertIs(self.ctl._instance, new)

    def test_superseded_when_restart_raced(self) -> None:
        old = make_instance(100, 1)
        other = make_instance(101, 2)
        self.ctl._instance = old
        self.ctl._generation = 1
        ep = self._episode(old)
        ep.probes.append({"started_at": time.time(), "ok": False, "error": "超时", "stale": False})

        def racing_restart(instance):
            # Another actor restarted between the check and the dispose step.
            self.ctl._instance = other
            self.ctl._generation = 2
            return None

        with mock.patch.object(self.ctl, "_restart_instance", side_effect=racing_restart) as restart:
            self.ctl._decide(old, ep)
        restart.assert_called_once_with(old)
        self.assertEqual(ep.disposition, "superseded")
        self.assertIs(self.ctl._instance, other)

    def test_fresh_probes_exclude_stale_and_pre_trigger(self) -> None:
        inst = make_instance(100, 1)
        ep = self._episode(inst)
        base = ep.triggered_at
        ep.probes.extend(
            [
                {"started_at": base - 1.0, "ok": True, "stale": False},   # old generation's probe
                {"started_at": base + 0.1, "ok": False, "stale": True},   # raced with restart
                {"started_at": base + 0.2, "ok": True, "stale": False},   # valid
            ]
        )
        fresh = self.ctl._fresh_probes(ep)
        self.assertEqual(len(fresh), 1)
        self.assertTrue(fresh[0]["ok"])

    def test_report_delay_bounds(self) -> None:
        self.assertEqual(self.ctl.set_report_delay(1.5), 1.5)
        with self.assertRaises(ops.OpsError):
            self.ctl.set_report_delay(-1)
        with self.assertRaises(ops.OpsError):
            self.ctl.set_report_delay(31)

    def test_kill_capture_terminates_process_group(self) -> None:
        import subprocess

        proc = subprocess.Popen(["sleep", "30"], start_new_session=True)
        try:
            self.ctl._kill_capture(proc)
            proc.wait(timeout=3)
            self.assertIsNotNone(proc.returncode)
        finally:
            if proc.poll() is None:
                proc.kill()

    def _episode(self, inst: ops.WorkerInstance) -> ops.Episode:
        now = time.time()
        mono = time.monotonic()
        return ops.Episode(
            id=1,
            generation=inst.generation,
            pid=inst.pid,
            port=inst.port,
            cause="探测超时",
            triggered_at=now,
            triggered_mono=mono,
            deadline_at=now + self.config.collection_timeout,
            deadline_mono=mono + self.config.collection_timeout,
            collection_timeout=self.config.collection_timeout,
        )


class ConfigTests(unittest.TestCase):
    def test_env_parsing(self) -> None:
        env = {
            "WORKER_PORT": "19000",
            "PROBE_TIMEOUT_MS": "900",
            "COLLECTION_TIMEOUT_MS": "4500",
            "DUMP_CMD": "slow.py --pid {pid} --flag x",
        }
        with mock.patch.dict(os.environ, env, clear=False):
            config = ops.Config.from_env("sample_worker.py")
        self.assertEqual(config.port, 19000)
        self.assertAlmostEqual(config.probe_timeout, 0.9)
        self.assertAlmostEqual(config.collection_timeout, 4.5)
        self.assertEqual(config.dump_command, ["slow.py", "--pid", "{pid}", "--flag", "x"])

    def test_dump_command_pid_substitution(self) -> None:
        config = ops.Config(
            worker_script="sample_worker.py",
            collection_timeout=0.5,
            dump_command=["echo", "pid={pid}"],
        )
        ctl = ops.OpsController(config)
        inst = make_instance(4242, 1)
        ep = ops.Episode(
            id=1, generation=1, pid=4242, port=18080, cause="test",
            triggered_at=time.time(), triggered_mono=time.monotonic(),
            deadline_at=time.time() + 1, deadline_mono=time.monotonic() + 1,
            collection_timeout=1.0,
        )
        ctl._collect_stack(inst, ep)
        self.assertEqual(len(ep.stacks), 1)
        self.assertIn("pid=4242", ep.stacks[0]["text"] or "")


if __name__ == "__main__":
    unittest.main()
