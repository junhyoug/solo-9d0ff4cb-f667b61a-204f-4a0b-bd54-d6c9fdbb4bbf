"""Unit checks for the compression-thread self-check (no live worker needed).

Run with:  python -I -m unittest discover -s tests -v
"""

from __future__ import annotations

import hashlib
import os
import sys
import threading
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import ops_controller as ops  # noqa: E402
import sample_worker as worker  # noqa: E402


class FakeProc:
    def __init__(self, pid: int) -> None:
        self.pid = pid
        self.stdin = None

    def poll(self):
        return None


def make_instance(pid: int, generation: int) -> ops.WorkerInstance:
    return ops.WorkerInstance(
        generation=generation,
        pid=pid,
        port=18080,
        started_at=time.time(),
        proc=FakeProc(pid),
    )


def make_controller(**overrides) -> ops.OpsController:
    config = ops.Config(
        worker_script="sample_worker.py",
        selfcheck_duration=overrides.get("selfcheck_duration", 0.4),
        selfcheck_poll_interval=overrides.get("selfcheck_poll_interval", 0.02),
        selfcheck_late_watch=overrides.get("selfcheck_late_watch", 0.3),
    )
    return ops.OpsController(config)


def make_round(ctl: ops.OpsController, inst: ops.WorkerInstance, round_id: int = 1) -> ops.SelfcheckRound:
    now = time.time()
    mono = time.monotonic()
    samples = [ctl._selfcheck_sample(round_id, i) for i in range(3)]
    return ops.SelfcheckRound(
        id=round_id,
        generation=inst.generation,
        pid=inst.pid,
        port=inst.port,
        started_at=now,
        started_mono=mono,
        deadline_at=now + ctl.config.selfcheck_duration,
        deadline_mono=mono + ctl.config.selfcheck_duration,
        duration=ctl.config.selfcheck_duration,
        threads=[
            {
                "index": i,
                "sample_id": f"r{round_id}-t{i}",
                "sample_bytes": len(samples[i]),
                "sample_sha256": hashlib.sha256(samples[i]).hexdigest(),
                "status": "pending",
                "outcome": None,
                "claimed_at": None,
                "reported_at": None,
                "ok": None,
                "error": None,
                "compressed_bytes": None,
                "restored_sha256": None,
                "restored_match": None,
                "late_result": False,
            }
            for i in range(3)
        ],
    )


def worker_slot(index: int, status: str, **extra) -> dict:
    slot = {
        "index": index,
        "sample_id": f"r1-t{index}",
        "sample_bytes": 100,
        "status": status,
        "claimed_at": None,
        "reported_at": None,
        "ok": None,
        "error": None,
        "compressed_bytes": None,
        "restored_sha256": None,
    }
    slot.update(extra)
    return slot


class AbsorbTests(unittest.TestCase):
    def setUp(self) -> None:
        self.ctl = make_controller()
        self.inst = make_instance(100, 1)
        self.ctl._instance = self.inst
        self.ctl._generation = 1
        self.round = make_round(self.ctl, self.inst)

    def absorb(self, slots: list[dict]) -> None:
        self.ctl._selfcheck_absorb(self.round, {"id": self.round.id, "threads": slots})

    def test_absorb_marks_claimed_and_done(self) -> None:
        entry = self.round.threads[0]
        self.absorb([worker_slot(0, "claimed", claimed_at=time.time())])
        self.assertEqual(entry["status"], "claimed")
        self.assertIsNotNone(entry["claimed_at"])
        digest = entry["sample_sha256"]
        self.absorb(
            [
                worker_slot(
                    0,
                    "done",
                    claimed_at=entry["claimed_at"],
                    reported_at=time.time(),
                    ok=True,
                    compressed_bytes=42,
                    restored_sha256=digest,
                )
            ]
        )
        self.assertEqual(entry["status"], "done")
        self.assertTrue(entry["ok"])
        self.assertTrue(entry["restored_match"])
        self.assertEqual(entry["compressed_bytes"], 42)

    def test_absorb_ignores_other_round_id(self) -> None:
        # The absorb guard lives at the poll level: a snapshot whose round id
        # does not match is never merged (covered in PollOnceTests).  Feeding
        # absorb a foreign snapshot directly is a caller bug — but the round
        # id itself is not consulted here, so this test pins the contract that
        # poll_once is the only absorb caller and does the id check.
        foreign = {"id": 999, "threads": [worker_slot(0, "done", reported_at=time.time(), ok=True)]}
        with mock.patch.object(
            self.ctl, "_http_json", return_value=(True, {"pid": 100, "round": foreign}, None)
        ):
            alive = self.ctl._selfcheck_poll_once(self.round, self.inst)
        self.assertFalse(alive)
        self.assertEqual(self.round.threads[0]["status"], "pending")
        self.assertEqual(self.round.close_reason, "interrupted")

    def test_deadline_outcomes_distinguish_unclaimed_and_stuck(self) -> None:
        now = time.time()
        digest = self.round.threads[0]["sample_sha256"]
        self.absorb(
            [
                worker_slot(0, "done", reported_at=now, ok=True, restored_sha256=digest),
                worker_slot(1, "claimed", claimed_at=now),
                # thread 2 stays pending (never claimed)
            ]
        )
        with self.ctl._lock:
            self.ctl._selfcheck_finish_locked(self.round, "deadline")
        outcomes = [e["outcome"] for e in self.round.threads]
        self.assertEqual(outcomes, ["reported_ok", "stuck", "unclaimed"])
        self.assertEqual(self.round.state, "closed")
        self.assertGreater(self.round.late_watch_until_mono, 0)

    def test_all_done_closes_without_late_watch(self) -> None:
        now = time.time()
        self.absorb(
            [
                worker_slot(
                    i,
                    "done",
                    reported_at=now,
                    ok=True,
                    restored_sha256=self.round.threads[i]["sample_sha256"],
                )
                for i in range(3)
            ]
        )
        with self.ctl._lock:
            self.ctl._selfcheck_finish_locked(self.round, "all_done")
        self.assertEqual([e["outcome"] for e in self.round.threads], ["reported_ok"] * 3)
        self.assertEqual(self.round.late_watch_until_mono, 0)

    def test_digest_mismatch_is_reported_fail(self) -> None:
        self.absorb(
            [worker_slot(0, "done", reported_at=time.time(), ok=True, restored_sha256="0" * 64)]
        )
        with self.ctl._lock:
            self.ctl._selfcheck_finish_locked(self.round, "deadline")
        self.assertEqual(self.round.threads[0]["outcome"], "reported_fail")

    def test_late_result_archived_but_never_rewrites_closed_round(self) -> None:
        now = time.time()
        self.absorb([worker_slot(1, "claimed", claimed_at=now)])
        with self.ctl._lock:
            self.ctl._selfcheck_finish_locked(self.round, "deadline")
        self.assertEqual(self.round.threads[1]["outcome"], "stuck")
        # The stuck thread finally reports, after the deadline.
        digest = self.round.threads[1]["sample_sha256"]
        self.absorb(
            [
                worker_slot(
                    1,
                    "done",
                    reported_at=self.round.deadline_at + 1.0,
                    ok=True,
                    restored_sha256=digest,
                )
            ]
        )
        entry = self.round.threads[1]
        self.assertEqual(entry["outcome"], "stuck", "迟到结果不能改写已结束的一轮")
        self.assertEqual(entry["status"], "claimed")
        self.assertEqual(len(self.round.late_results), 1)
        late = self.round.late_results[0]
        self.assertTrue(late["late"])
        self.assertTrue(late["ok"])
        self.assertEqual(late["index"], 1)
        # And it is archived only once even if the snapshot repeats.
        self.absorb(
            [worker_slot(1, "done", reported_at=self.round.deadline_at + 1.0, ok=True, restored_sha256=digest)]
        )
        self.assertEqual(len(self.round.late_results), 1)

    def test_late_result_not_counted_in_next_round(self) -> None:
        with self.ctl._lock:
            self.ctl._selfcheck_finish_locked(self.round, "deadline")
        digest = self.round.threads[2]["sample_sha256"]
        self.absorb(
            [worker_slot(2, "done", reported_at=self.round.deadline_at + 1.0, ok=True, restored_sha256=digest)]
        )
        self.assertEqual(len(self.round.late_results), 1)
        # A fresh round starts clean: nothing from the old round leaks in.
        nxt = make_round(self.ctl, self.inst, round_id=2)
        self.assertTrue(all(e["status"] == "pending" for e in nxt.threads))
        self.assertEqual(nxt.late_results, [])

    def test_interrupt_keeps_reported_and_marks_rest(self) -> None:
        now = time.time()
        digest = self.round.threads[0]["sample_sha256"]
        self.absorb(
            [
                worker_slot(0, "done", reported_at=now, ok=True, restored_sha256=digest),
                worker_slot(1, "claimed", claimed_at=now),
            ]
        )
        with self.ctl._lock:
            self.ctl._selfcheck_finish_locked(self.round, "interrupted", "换代")
        outcomes = [e["outcome"] for e in self.round.threads]
        self.assertEqual(outcomes, ["reported_ok", "interrupted", "interrupted"])


class PollOnceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.ctl = make_controller()
        self.inst = make_instance(100, 1)
        self.ctl._instance = self.inst
        self.ctl._generation = 1
        self.round = make_round(self.ctl, self.inst)
        self.ctl._sc_current = self.round

    def test_generation_change_interrupts_round(self) -> None:
        self.ctl._instance = make_instance(101, 2)
        self.ctl._generation = 2
        alive = self.ctl._selfcheck_poll_once(self.round, self.inst)
        self.assertFalse(alive)
        self.assertEqual(self.round.state, "closed")
        self.assertEqual(self.round.close_reason, "interrupted")
        self.assertTrue(all(e["outcome"] == "interrupted" for e in self.round.threads))

    def test_dead_process_interrupts_round(self) -> None:
        class DeadProc(FakeProc):
            def poll(self):
                return 1

        self.inst.proc = DeadProc(100)
        alive = self.ctl._selfcheck_poll_once(self.round, self.inst)
        self.assertFalse(alive)
        self.assertEqual(self.round.close_reason, "interrupted")

    def test_pid_mismatch_interrupts_round(self) -> None:
        with mock.patch.object(
            self.ctl, "_http_json", return_value=(True, {"pid": 999, "round": None}, None)
        ):
            alive = self.ctl._selfcheck_poll_once(self.round, self.inst)
        self.assertFalse(alive)
        self.assertEqual(self.round.close_reason, "interrupted")

    def test_missing_round_on_worker_interrupts(self) -> None:
        with mock.patch.object(
            self.ctl,
            "_http_json",
            return_value=(True, {"pid": 100, "round": {"id": 999, "threads": []}}, None),
        ):
            alive = self.ctl._selfcheck_poll_once(self.round, self.inst)
        self.assertFalse(alive)
        self.assertEqual(self.round.close_reason, "interrupted")

    def test_all_done_closes_early(self) -> None:
        snapshot = {
            "pid": 100,
            "round": {
                "id": 1,
                "threads": [
                    worker_slot(
                        i,
                        "done",
                        reported_at=time.time(),
                        ok=True,
                        restored_sha256=self.round.threads[i]["sample_sha256"],
                    )
                    for i in range(3)
                ],
            },
            "hold": [False, False, False],
            "stall": [0.0, 0.0, 0.0],
        }
        with mock.patch.object(self.ctl, "_http_json", return_value=(True, snapshot, None)):
            alive = self.ctl._selfcheck_poll_once(self.round, self.inst)
        self.assertFalse(alive)
        self.assertEqual(self.round.close_reason, "all_done")
        self.assertTrue(all(e["outcome"] == "reported_ok" for e in self.round.threads))

    def test_deadline_closes_and_withdraws(self) -> None:
        self.round.deadline_mono = time.monotonic() - 0.01  # already past due
        closed_snapshot = {
            "id": 1,
            "threads": [
                worker_slot(0, "withdrawn"),
                worker_slot(1, "claimed", claimed_at=time.time()),
                worker_slot(2, "withdrawn"),
            ],
        }
        with mock.patch.object(
            self.ctl, "_http_json", return_value=(False, None, RuntimeError("boom"))
        ), mock.patch.object(
            self.ctl,
            "_http_post_json",
            return_value=(True, {"pid": 100, "round": closed_snapshot}, None),
        ):
            alive = self.ctl._selfcheck_poll_once(self.round, self.inst)
        self.assertTrue(alive)  # monitor stays for the late-watch window
        self.assertEqual(self.round.state, "closed")
        self.assertEqual(self.round.close_reason, "deadline")
        outcomes = [e["outcome"] for e in self.round.threads]
        self.assertEqual(outcomes, ["unclaimed", "stuck", "unclaimed"])

    def test_late_watch_exits_when_nothing_pending(self) -> None:
        with self.ctl._lock:
            self.ctl._selfcheck_finish_locked(self.round, "deadline")
        # No stuck threads -> monitor exits immediately on the next iteration.
        alive = self.ctl._selfcheck_poll_once(self.round, self.inst)
        self.assertFalse(alive)


class StartGuardTests(unittest.TestCase):
    def test_one_round_at_a_time(self) -> None:
        ctl = make_controller(selfcheck_duration=30.0)
        inst = make_instance(100, 1)
        ctl._instance = inst
        ctl._generation = 1
        start_reply = {"pid": 100, "round": {"id": 1, "threads": []}}
        idle_snapshot = {
            "pid": 100,
            "round": {"id": 1, "threads": [worker_slot(i, "pending") for i in range(3)]},
            "hold": [False, False, False],
            "stall": [0.0, 0.0, 0.0],
        }
        with mock.patch.object(ctl, "_http_post_json", return_value=(True, start_reply, None)), mock.patch.object(
            ctl, "_http_json", return_value=(True, idle_snapshot, None)
        ):
            first = ctl.start_selfcheck()
            self.assertEqual(first["state"], "running")
            with self.assertRaises(ops.OpsError):
                ctl.start_selfcheck()
            with ctl._lock:
                ctl._selfcheck_finish_locked(ctl._sc_current, "interrupted", "测试收尾")

    def test_start_fails_without_worker(self) -> None:
        ctl = make_controller()
        with self.assertRaises(ops.OpsError):
            ctl.start_selfcheck()

    def test_thread_switch_validation(self) -> None:
        ctl = make_controller()
        with self.assertRaises(ops.OpsError):
            ctl.set_selfcheck_thread(5, hold=True)
        with self.assertRaises(ops.OpsError):
            ctl.set_selfcheck_thread(0, stall=999)
        with self.assertRaises(ops.OpsError):
            ctl.set_selfcheck_thread(0, hold=True)  # no worker


class WorkerSelfcheckTests(unittest.TestCase):
    """The sample worker's claim/report state machine, driven directly."""

    def make_state(self) -> worker.WorkerState:
        return worker.WorkerState()

    def samples(self) -> list[bytes]:
        return [b"sample-a" * 10, b"sample-b" * 10, b"sample-c" * 10]

    def test_claim_compress_verify_report(self) -> None:
        state = self.make_state()
        samples = self.samples()
        with state.lock:
            state.start_selfcheck(1, samples, time.time() + 5)
        thread = worker.CompressionThread(0, state)  # not started; driven manually
        thread._selfcheck_step()
        slot = state.selfcheck_round["slots"][0]
        self.assertEqual(slot["status"], "done")
        self.assertTrue(slot["ok"])
        self.assertEqual(slot["restored_sha256"], hashlib.sha256(samples[0]).hexdigest())
        self.assertGreater(slot["compressed_bytes"], 0)
        self.assertIsNotNone(slot["claimed_at"])
        self.assertIsNotNone(slot["reported_at"])

    def test_held_thread_does_not_claim(self) -> None:
        state = self.make_state()
        with state.lock:
            state.start_selfcheck(1, self.samples(), time.time() + 5)
            state.selfcheck_hold[1] = True
        thread = worker.CompressionThread(1, state)
        thread._selfcheck_step()
        self.assertEqual(state.selfcheck_round["slots"][1]["status"], "pending")

    def test_expired_unclaimed_sample_is_withdrawn(self) -> None:
        state = self.make_state()
        with state.lock:
            state.start_selfcheck(1, self.samples(), time.time() - 0.01)
        thread = worker.CompressionThread(2, state)
        thread._selfcheck_step()
        self.assertEqual(state.selfcheck_round["slots"][2]["status"], "withdrawn")

    def test_close_withdraws_unclaimed(self) -> None:
        state = self.make_state()
        with state.lock:
            state.start_selfcheck(1, self.samples(), time.time() + 5)
            state.close_selfcheck(1)
        # A closed round is not claimable even before the expiry passes.
        worker.CompressionThread(0, state)._selfcheck_step()
        statuses = [s["status"] for s in state.selfcheck_round["slots"]]
        self.assertTrue(state.selfcheck_round["closed"])
        self.assertEqual(statuses, ["pending", "pending", "pending"])
        # At the deadline the unclaimed samples are withdrawn.
        with state.lock:
            state.expire_selfcheck(time.time() + 10)
        statuses = [s["status"] for s in state.selfcheck_round["slots"]]
        self.assertEqual(statuses, ["withdrawn", "withdrawn", "withdrawn"])

    def test_late_report_lands_in_orphaned_slot_not_next_round(self) -> None:
        state = self.make_state()
        with state.lock:
            state.start_selfcheck(1, self.samples(), time.time() + 5)
            state.selfcheck_stall[0] = 0.3
        done = threading.Event()

        def work() -> None:
            worker.CompressionThread(0, state)._selfcheck_step()
            done.set()

        t = threading.Thread(target=work)
        t.start()
        time.sleep(0.05)  # let it claim round 1's slot and start stalling
        with state.lock:
            state.start_selfcheck(2, self.samples(), time.time() + 5)
        self.assertTrue(done.wait(timeout=3))
        t.join()
        # Round 2's slot is untouched; the late write went to the orphan.
        self.assertEqual(state.selfcheck_round["id"], 2)
        self.assertEqual(state.selfcheck_round["slots"][0]["status"], "pending")

    def test_snapshot_hides_raw_sample(self) -> None:
        state = self.make_state()
        with state.lock:
            state.start_selfcheck(1, self.samples(), time.time() + 5)
            snapshot = state.snapshot_selfcheck()
        self.assertEqual(snapshot["id"], 1)
        self.assertEqual(len(snapshot["threads"]), 3)
        self.assertNotIn("sample", snapshot["threads"][0])


if __name__ == "__main__":
    unittest.main()
