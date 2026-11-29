"""Supervisor for the sample log-compression worker.

The controller implements the anti-pattern guard the ops page is about:

* probe the worker periodically with a short timeout;
* when a probe times out, start one *time-boxed* stack capture and keep probing;
* at the end of the capture (or at its deadline) keep the original process only
  if the newest probe *from the capture window* succeeded, otherwise restart it;
* stacks/probes are tied to a process generation.  A stack that arrives after a
  restart is archived against the original PID, and a probe from an old
  generation can never affect a newer process.
"""

from __future__ import annotations

import json
import os
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Optional


def _iso(ts: Optional[float]) -> Optional[str]:
    if ts is None:
        return None
    return datetime.fromtimestamp(ts).astimezone().isoformat(timespec="milliseconds")


class OpsError(RuntimeError):
    """An operator action could not be completed."""


@dataclass
class Config:
    worker_script: str
    port: int = 18080
    probe_timeout: float = 1.2
    probe_interval: float = 2.0
    incident_probe_interval: float = 0.5
    collection_timeout: float = 6.0
    report_delay: float = 0.0
    restart_cooldown: float = 1.0
    startup_timeout: float = 8.0
    py_spy: str = ""
    # Test/experiment hook.  When set, this command replaces
    # "py-spy dump --pid <pid>" (it is still bounded by the collection deadline).
    dump_command: Optional[list[str]] = None
    max_episodes: int = 20

    @classmethod
    def from_env(cls, worker_script: str) -> "Config":
        def env_float(name: str, default: float) -> float:
            raw = os.environ.get(name)
            if raw is None or raw == "":
                return default
            return float(raw)

        port = int(os.environ.get("WORKER_PORT", "18080"))
        override = os.environ.get("DUMP_CMD", "").strip()
        return cls(
            worker_script=worker_script,
            port=port,
            probe_timeout=env_float("PROBE_TIMEOUT_MS", 1200.0) / 1000.0,
            probe_interval=env_float("PROBE_INTERVAL_MS", 2000.0) / 1000.0,
            incident_probe_interval=env_float("INCIDENT_PROBE_INTERVAL_MS", 500.0) / 1000.0,
            collection_timeout=env_float("COLLECTION_TIMEOUT_MS", 6000.0) / 1000.0,
            report_delay=env_float("REPORT_DELAY_MS", 0.0) / 1000.0,
            restart_cooldown=env_float("RESTART_COOLDOWN_MS", 1000.0) / 1000.0,
            py_spy=os.environ.get("PY_SPY_BIN", ""),
            dump_command=shlex.split(override) if override else None,
        )


@dataclass
class WorkerInstance:
    generation: int
    pid: int
    port: int
    started_at: float
    proc: subprocess.Popen


@dataclass
class Episode:
    id: int
    generation: int
    pid: int
    port: int
    cause: str
    triggered_at: float
    triggered_mono: float
    deadline_at: float
    deadline_mono: float
    collection_timeout: float
    report_delay: float = 0.0
    collection_status: str = "running"
    collection_reported_at: Optional[float] = None
    collection_closed: bool = False
    timed_out: bool = False
    disposition: str = "collecting"
    reason: str = "尚未处置：正在限时取栈并继续探测。"
    probes: list[dict[str, Any]] = field(default_factory=list)
    stacks: list[dict[str, Any]] = field(default_factory=list)
    reported_event: threading.Event = field(default_factory=threading.Event)

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "generation": self.generation,
            "pid": self.pid,
            "port": self.port,
            "cause": self.cause,
            "triggered_at": self.triggered_at,
            "triggered_at_iso": _iso(self.triggered_at),
            "deadline_at": self.deadline_at,
            "deadline_at_iso": _iso(self.deadline_at),
            "collection_timeout": self.collection_timeout,
            "report_delay": self.report_delay,
            "collection_status": self.collection_status,
            "collection_reported_at": self.collection_reported_at,
            "collection_reported_at_iso": _iso(self.collection_reported_at),
            "timed_out": self.timed_out,
            "disposition": self.disposition,
            "reason": self.reason,
            "probes": list(self.probes),
            "stacks": list(self.stacks),
        }


class OpsController:
    def __init__(self, config: Config, *, autostart: bool = False) -> None:
        self.config = config
        self._lock = threading.RLock()
        self._start_lock = threading.Lock()
        self._spawn_lock = threading.Lock()
        self._stop = threading.Event()
        self._supervisor: Optional[threading.Thread] = None
        self._instance: Optional[WorkerInstance] = None
        self._generation = 0
        self._phase = "starting"
        self._last_probe: Optional[dict[str, Any]] = None
        self._last_error: Optional[str] = None
        self._episodes: deque[Episode] = deque(maxlen=config.max_episodes)
        self._next_episode_id = 1
        self._report_delay = max(0.0, float(config.report_delay))
        self._py_spy = config.py_spy or shutil.which("py-spy") or ""
        if autostart:
            self.start()

    # ------------------------------------------------------------------ lifecycle
    def start(self) -> None:
        with self._start_lock:
            if self._supervisor and self._supervisor.is_alive():
                return
            self._stop.clear()
            self._supervisor = threading.Thread(
                target=self._supervise, name="ops-supervisor", daemon=True
            )
            self._supervisor.start()

    def stop(self) -> None:
        self._stop.set()
        sup = self._supervisor
        if sup and sup.is_alive():
            sup.join(timeout=3.0)
        with self._lock:
            inst = self._instance
            self._instance = None
            self._phase = "stopped"
        if inst is not None:
            self._terminate(inst.proc)

    def _set_error(self, message: str) -> None:
        with self._lock:
            self._last_error = message
            self._phase = "error"

    def _ensure_worker(self) -> WorkerInstance:
        with self._lock:
            if (
                self._instance is not None
                and self._instance.proc.poll() is None
                and self._instance.generation == self._generation
            ):
                return self._instance
            if self._instance is not None and self._instance.proc.poll() is not None:
                self._instance = None
        # Spawning happens outside the state lock (startup can take seconds).
        # The spawn lock keeps concurrent callers from creating two workers.
        with self._spawn_lock:
            with self._lock:
                if (
                    self._instance is not None
                    and self._instance.proc.poll() is None
                    and self._instance.generation == self._generation
                ):
                    return self._instance
                self._generation += 1
                generation = self._generation
                self._phase = "starting" if generation == 1 else "restarting"
            instance = self._spawn_worker(generation)
            with self._lock:
                self._instance = instance
                self._phase = "healthy"
                self._last_error = None
            return instance

    def _spawn_worker(self, generation: int) -> WorkerInstance:
        script = os.path.abspath(self.config.worker_script)
        if not os.path.exists(script):
            raise OpsError(f"样例脚本不存在: {script}")
        cmd = [sys.executable, "-u", script, "--port", str(self.config.port)]
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            close_fds=True,
        )
        deadline = time.monotonic() + self.config.startup_timeout
        last_error = "尚未就绪"
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise OpsError(f"样例进程启动即退出，返回码 {proc.returncode}")
            ok, data, err = self._http_json(
                self.config.port, "/admin/state", timeout=0.3
            )
            if ok and data and data.get("pid") == proc.pid:
                return WorkerInstance(
                    generation=generation,
                    pid=proc.pid,
                    port=self.config.port,
                    started_at=time.time(),
                    proc=proc,
                )
            last_error = str(err) if err else "PID 不匹配或服务未就绪"
            time.sleep(0.1)
        self._terminate(proc)
        raise OpsError(f"样例进程 {proc.pid} 在 {self.config.startup_timeout:.1f}s 内未就绪: {last_error}")

    @staticmethod
    def _terminate(proc: subprocess.Popen) -> None:
        try:
            if proc.stdin is not None:
                proc.stdin.close()
        except Exception:
            pass
        if proc.poll() is not None:
            return
        try:
            proc.terminate()
            proc.wait(timeout=3.0)
        except subprocess.TimeoutExpired:
            try:
                proc.kill()
                proc.wait(timeout=2.0)
            except Exception:
                pass
        except Exception:
            pass

    # ------------------------------------------------------------------ probing
    def _http_json(
        self, port: int, path: str, timeout: float
    ) -> tuple[bool, Optional[dict], Optional[BaseException]]:
        url = f"http://127.0.0.1:{port}{path}"
        try:
            with urllib.request.urlopen(url, timeout=timeout) as response:
                payload = response.read()
                return True, json.loads(payload.decode("utf-8")), None
        except Exception as exc:  # network errors, timeouts, bad JSON
            return False, None, exc

    def _probe(self, instance: WorkerInstance, timeout: Optional[float] = None) -> tuple[bool, Optional[str], Optional[int]]:
        timeout = self.config.probe_timeout if timeout is None else max(0.05, timeout)
        ok, data, err = self._http_json(instance.port, "/ping", timeout=timeout)
        if ok and data is not None:
            if data.get("pid") != instance.pid:
                return False, f"探测命中了其他进程（期望 PID {instance.pid}，实际 {data.get('pid')}）", data.get("pid")
            return True, None, instance.pid
        if err is None:
            return False, "探测返回空响应", None
        if isinstance(err, (TimeoutError, socket.timeout)) or "timed out" in str(err).lower():
            return False, f"探测超时（{timeout:.2f}s）", None
        if isinstance(err, urllib.error.URLError) and isinstance(
            err.reason, (TimeoutError, socket.timeout)
        ):
            return False, f"探测超时（{timeout:.2f}s）", None
        return False, f"探测失败: {err}", None

    def _supervise(self) -> None:
        while not self._stop.is_set():
            try:
                instance = self._ensure_worker()
                started = time.time()
                ok, error, answer_pid = self._probe(instance)
                completed = time.time()
                with self._lock:
                    superseded = (
                        self._instance is not instance
                        or instance.generation != self._generation
                    )
                    if not superseded:
                        self._last_probe = {
                            "started_at": started,
                            "started_at_iso": _iso(started),
                            "completed_at": completed,
                            "completed_at_iso": _iso(completed),
                            "ok": ok,
                            "error": error,
                            "pid": answer_pid,
                            "generation": instance.generation,
                        }
                if superseded:
                    # Result belongs to an obsolete process; never let it
                    # influence the current one.  Wait briefly so a failed
                    # chain of restarts cannot spin this loop.
                    self._stop.wait(self.config.probe_interval)
                    continue
                if ok:
                    self._stop.wait(self.config.probe_interval)
                    continue
                self._run_incident(instance, error or "探测失败")
                if self._stop.wait(self.config.restart_cooldown):
                    break
            except Exception as exc:
                self._set_error(f"监管循环异常: {exc}")
                if self._stop.wait(1.0):
                    break

    # ------------------------------------------------------------------ incident
    def _run_incident(self, instance: WorkerInstance, cause: str) -> None:
        now = time.time()
        mono = time.monotonic()
        with self._lock:
            if (
                self._instance is not instance
                or instance.generation != self._generation
            ):
                return
            episode = Episode(
                id=self._next_episode_id,
                generation=instance.generation,
                pid=instance.pid,
                port=instance.port,
                cause=cause,
                triggered_at=now,
                triggered_mono=mono,
                deadline_at=now + self.config.collection_timeout,
                deadline_mono=mono + self.config.collection_timeout,
                collection_timeout=self.config.collection_timeout,
                report_delay=self._report_delay,
            )
            self._next_episode_id += 1
            self._episodes.appendleft(episode)
            self._phase = "collecting"

        collector = threading.Thread(
            target=self._collect_stack,
            args=(instance, episode),
            name=f"stack-collect-{episode.id}",
            daemon=True,
        )
        prober_stop = threading.Event()
        prober = threading.Thread(
            target=self._incident_prober,
            args=(instance, episode, prober_stop),
            name=f"incident-probe-{episode.id}",
            daemon=True,
        )
        collector.start()
        prober.start()

        remaining = max(0.0, episode.deadline_mono - time.monotonic())
        collector.join(timeout=remaining)

        # Close the decision window.  Anything the collector reports after this
        # point is archived on the episode as late evidence and is not used for
        # the keep/restart decision.
        with self._lock:
            if not episode.collection_closed and not episode.reported_event.is_set():
                episode.timed_out = True
                episode.collection_status = "timed_out"
                episode.collection_reported_at = time.time()
            episode.collection_closed = True

        prober_stop.set()
        prober.join(timeout=self.config.probe_timeout + 0.5)

        # If the capture finished before the deadline and no successful probe
        # was seen during the window, use one final fresh probe as the "new
        # probe" required for keeping.  The time box covers stack capture, not
        # this probe, so it gets its full timeout; a spuriously short probe here
        # would restart a worker that had just recovered.
        need_final_probe = False
        with self._lock:
            if self._is_stale(instance, episode):
                episode.disposition = "superseded"
                episode.reason = (
                    f"旧进程 PID {episode.pid} 已被替换；本次探测结果只归档到原进程，"
                    "不会处置当前进程。"
                )
                return
            fresh = self._fresh_probes(episode)
            if not episode.timed_out and (not fresh or not fresh[-1]["ok"]):
                need_final_probe = True

        if need_final_probe:
            # Probe right away, but do not let the closing probe extend the
            # incident indefinitely: give it its normal timeout.
            started = time.time()
            ok, error, answer_pid = self._probe(instance)
            completed = time.time()
            with self._lock:
                stale = self._is_stale(instance, episode)
                episode.probes.append(
                    {
                        "started_at": started,
                        "started_at_iso": _iso(started),
                        "completed_at": completed,
                        "completed_at_iso": _iso(completed),
                        "ok": ok,
                        "error": error,
                        "pid": answer_pid,
                        "stale": stale,
                        "final": True,
                    }
                )

        self._decide(instance, episode)

    def _is_stale(self, instance: WorkerInstance, episode: Episode) -> bool:
        """Caller holds the lock."""
        return (
            self._instance is not instance
            or instance.generation != self._generation
            or episode.generation != instance.generation
        )

    @staticmethod
    def _fresh_probes(episode: Episode, include_after_deadline: bool = True) -> list[dict[str, Any]]:
        """Probes that are new evidence for this incident, oldest first.

        A probe that started before the incident or that raced with a restart is
        excluded.  For a capture that ran out of time, probes that *started*
        after the deadline are excluded too: they prove nothing about the state
        during the capture window (the closing probe used after an early capture
        is only requested on the non-timeout path).
        """
        fresh = [
            probe
            for probe in episode.probes
            if not probe.get("stale") and probe["started_at"] >= episode.triggered_at
        ]
        if not include_after_deadline:
            fresh = [
                probe for probe in fresh if probe["started_at"] <= episode.deadline_at
            ]
        return sorted(fresh, key=lambda probe: probe["started_at"])

    def _decide(self, instance: WorkerInstance, episode: Episode) -> None:
        with self._lock:
            if self._is_stale(instance, episode):
                episode.disposition = "superseded"
                episode.reason = (
                    f"旧进程 PID {episode.pid} 已被替换；迟到的探测/线程栈只归档到原进程，"
                    "不会处置当前进程。"
                )
                return
            fresh = self._fresh_probes(episode, include_after_deadline=not episode.timed_out)
            latest = fresh[-1] if fresh else None
            recovered = bool(latest and latest["ok"])
            timeout_note = (
                f"取栈在 {episode.collection_timeout:.1f}s 时限内未回报，按未取得处理。"
                if episode.timed_out
                else "取栈已结束。"
            )
            if recovered:
                episode.disposition = "kept"
                episode.reason = (
                    f"{timeout_note} 采集期间的新探测成功（PID {episode.pid}），"
                    "判定已恢复，保留原进程，不重启。"
                )
                self._phase = "healthy"
                self._last_probe = {
                    **latest,
                    "generation": instance.generation,
                }
                return
            if latest is None:
                evidence = "采集期间没有取得任何有效的新探测结果"
            else:
                evidence = f"最新新探测未成功：{latest.get('error') or '未知原因'}"
            episode.disposition = "restarting"
            episode.reason = f"{timeout_note} {evidence}，未确认恢复，准备重启。"
            self._phase = "restarting"

        # Resolve a possibly concurrent restart before disposing of anything.
        with self._lock:
            current = self._instance
        if current is not None and current is not instance:
            with self._lock:
                episode.disposition = "superseded"
                episode.reason = (
                    f"旧进程 PID {episode.pid} 已被替换为 PID {current.pid}；"
                    "本次探测结果只归档到原进程，不会处置新进程。"
                )
            return

        new_instance = self._restart_instance(instance)
        with self._lock:
            if new_instance is not None:
                episode.disposition = "restarted"
                episode.reason = (
                    f"{timeout_note} {evidence}，未确认恢复；已终止 PID {episode.pid}，"
                    f"启动新进程 PID {new_instance.pid}。"
                )
                self._phase = "healthy"
            elif self._instance is not None and self._instance is not instance:
                episode.disposition = "superseded"
                episode.reason = (
                    f"旧进程 PID {episode.pid} 已被替换为 PID {self._instance.pid}；"
                    "本次探测结果只归档到原进程，不会处置新进程。"
                )
            else:
                episode.disposition = "restart_failed"
                episode.reason = (
                    f"{timeout_note} {evidence}，未确认恢复；旧进程 PID {episode.pid} "
                    f"已处置，但新进程启动失败：{self._last_error or '未知错误'}。"
                )

    def _restart_instance(self, instance: WorkerInstance) -> Optional[WorkerInstance]:
        with self._lock:
            if self._instance is not instance or instance.generation != self._generation:
                return None
            # Invalidate every in-flight probe/stack of the old process before
            # doing anything slow.  From here on the old generation is stale.
            self._generation += 1
            generation = self._generation
            self._instance = None
            self._phase = "restarting"
        self._terminate(instance.proc)
        try:
            fresh = self._spawn_worker(generation)
        except Exception as exc:
            self._set_error(f"重启样例进程失败: {exc}")
            return None
        with self._lock:
            self._instance = fresh
            self._last_error = None
            self._last_probe = None
            self._phase = "healthy"
        return fresh

    # ------------------------------------------------------------------ stack capture
    def _collect_stack(self, instance: WorkerInstance, episode: Episode) -> None:
        started_mono = time.monotonic()
        started_at = time.time()
        timeout = max(0.1, episode.deadline_mono - started_mono)
        text: Optional[str] = None
        error: Optional[str] = None
        captured_at: Optional[float] = None
        thread_count = 0

        if self.config.dump_command is not None:
            cmd = [part.replace("{pid}", str(instance.pid)) for part in self.config.dump_command]
        elif self._py_spy:
            cmd = [self._py_spy, "dump", "--pid", str(instance.pid)]
        else:
            cmd = []
            error = "未找到 py-spy，无法取得线程栈"

        if cmd:
            proc: Optional[subprocess.Popen] = None
            try:
                proc = subprocess.Popen(
                    cmd,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    errors="replace",
                    start_new_session=True,
                )
                try:
                    output, _ = proc.communicate(timeout=timeout)
                except subprocess.TimeoutExpired:
                    # Kill the whole capture group (a wrapper may have spawned
                    # children) so nothing keeps writing after we give up.
                    self._kill_capture(proc)
                    output, _ = proc.communicate(timeout=2.0)
                    captured_at = time.time()
                    error = (
                        f"取栈超时：{timeout:.2f}s 内未完成，已终止采集进程"
                        + (f"（部分输出 {len(output)} 字节）" if output else "")
                    )
                    output = None
                if output is not None:
                    captured_at = time.time()
                    if proc.returncode == 0 and output.strip():
                        text = output
                        thread_count = sum(
                            1 for line in output.splitlines() if line.startswith("Thread ")
                        )
                    else:
                        error = (
                            f"取栈进程退出码 {proc.returncode}: "
                            f"{output.strip()[-800:] or '无输出'}"
                        )
            except Exception as exc:
                captured_at = time.time()
                error = f"取栈失败: {exc}"
            finally:
                if proc is not None and proc.poll() is None:
                    self._kill_capture(proc)

        # Reporting delay is applied *after* capture on purpose: the UI can
        # delay the report to exercise the deadline and late-stack paths.  It
        # is the value captured when the incident opened, not the live setting,
        # so an operator changing the delay mid-incident does not move this
        # capture's report time.
        if episode.report_delay > 0:
            time.sleep(episode.report_delay)

        reported_at = time.time()
        with self._lock:
            # "late" means: arrived after the decision window closed, or the
            # episode belongs to a process generation that no longer exists.
            late = (
                episode.collection_closed
                or episode.disposition != "collecting"
                or self._generation != episode.generation
            )
            entry: dict[str, Any] = {
                "pid": episode.pid,
                "generation": episode.generation,
                "captured_at": captured_at,
                "captured_at_iso": _iso(captured_at),
                "reported_at": reported_at,
                "reported_at_iso": _iso(reported_at),
                "duration": (captured_at or reported_at) - started_at,
                "late": late,
                "thread_count": thread_count,
                "text": text,
                "error": error,
            }
            episode.stacks.append(entry)
            if not episode.collection_closed and not episode.reported_event.is_set():
                episode.collection_status = "error" if error else "done"
                episode.collection_reported_at = reported_at
                episode.reported_event.set()

    @staticmethod
    def _kill_capture(proc: subprocess.Popen) -> None:
        """Terminate a capture process and anything it spawned."""
        if proc.poll() is not None:
            return
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            try:
                proc.kill()
            except Exception:
                pass

    # ------------------------------------------------------------------ prober
    def _incident_prober(
        self, instance: WorkerInstance, episode: Episode, stop_event: threading.Event
    ) -> None:
        while not stop_event.is_set():
            with self._lock:
                if self._is_stale(instance, episode):
                    return
            started = time.time()
            ok, error, answer_pid = self._probe(instance)
            completed = time.time()
            with self._lock:
                stale = self._is_stale(instance, episode)
                episode.probes.append(
                    {
                        "started_at": started,
                        "started_at_iso": _iso(started),
                        "completed_at": completed,
                        "completed_at_iso": _iso(completed),
                        "ok": ok,
                        "error": error,
                        "pid": answer_pid,
                        "stale": stale,
                    }
                )
                if stale:
                    return
            stop_event.wait(self.config.incident_probe_interval)

    # ------------------------------------------------------------------ operator API
    def current_instance(self) -> Optional[WorkerInstance]:
        with self._lock:
            return self._instance

    def set_sample_mode(self, mode: str) -> dict[str, Any]:
        if mode not in ("hang", "ok"):
            raise OpsError("mode 只能是 hang 或 ok")
        with self._lock:
            instance = self._instance
            generation = self._generation
        if instance is None:
            raise OpsError("样例进程当前不可用")
        value = "hang" if mode == "hang" else "ok"
        ok, data, err = self._http_json(
            instance.port, f"/admin/mode?value={value}", timeout=2.0
        )
        if not ok or data is None:
            raise OpsError(f"无法切换样例响应状态: {err}")
        if data.get("pid") != instance.pid:
            raise OpsError("样例进程已变化，请刷新后重试")
        with self._lock:
            if self._generation != generation or self._instance is not instance:
                raise OpsError("样例进程已重启，操作未作用于新进程，请重试")
        return data

    def set_report_delay(self, seconds: float) -> float:
        if seconds < 0 or seconds > 30:
            raise OpsError("取栈回报延迟必须在 0 到 30 秒之间")
        with self._lock:
            self._report_delay = float(seconds)
        return self._report_delay

    def status(self) -> dict[str, Any]:
        with self._lock:
            instance = self._instance
            episodes = [episode.to_dict() for episode in self._episodes]
            return {
                "phase": self._phase,
                "generation": self._generation,
                "worker": (
                    None
                    if instance is None
                    else {
                        "pid": instance.pid,
                        "generation": instance.generation,
                        "port": instance.port,
                        "started_at": instance.started_at,
                        "started_at_iso": _iso(instance.started_at),
                        "alive": instance.proc.poll() is None,
                    }
                ),
                "last_probe": self._last_probe,
                "last_error": self._last_error,
                "report_delay": self._report_delay,
                "config": {
                    "probe_timeout": self.config.probe_timeout,
                    "probe_interval": self.config.probe_interval,
                    "incident_probe_interval": self.config.incident_probe_interval,
                    "collection_timeout": self.config.collection_timeout,
                    "restart_cooldown": self.config.restart_cooldown,
                    "py_spy": self._py_spy or None,
                    "worker_script": os.path.basename(self.config.worker_script),
                },
                "episodes": episodes,
                "server_time": time.time(),
            }
