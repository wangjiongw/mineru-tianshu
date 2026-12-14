"""Unified backoff- and drain-aware supervision engine for MinerU Tianshu.

Consolidates legacy watchdog + supervise loops behind a single exclusive instance
lock so conflicting supervisors cannot race on the same instance.
"""

from __future__ import annotations

import errno
import fcntl
import json
import os
import socket
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Optional

from ops.config import TianshuConfig
from ops.process import ProcessInspector


@dataclass(frozen=True)
class BackoffPolicy:
    """Exponential restart backoff policy."""

    initial_seconds: float = 1.0
    max_seconds: float = 60.0
    multiplier: float = 2.0
    reset_after_healthy_seconds: float = 120.0

    def delay_for_attempt(self, attempt: int) -> float:
        """Compute delay in seconds for a 1-based restart attempt."""
        if attempt <= 0:
            return 0.0
        delay = self.initial_seconds * (self.multiplier ** (attempt - 1))
        return min(self.max_seconds, delay)


class SupervisorLockError(RuntimeError):
    """Raised when another supervisor already holds the exclusive instance lock."""


class SupervisorLock:
    """Single unified non-blocking flock guard preventing dual watchdog/supervise modes."""

    def __init__(self, lock_path: Path, mode: str = "unified"):
        self.lock_path = Path(lock_path)
        self.mode = mode
        self._handle: Optional[Any] = None

    @property
    def is_held(self) -> bool:
        return self._handle is not None

    def acquire(self) -> None:
        if self._handle is not None:
            return
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        handle = self.lock_path.open("a+", encoding="utf-8")
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            holder = ""
            if exc.errno in (errno.EACCES, errno.EAGAIN):
                try:
                    handle.seek(0)
                    holder = handle.read().strip()
                except OSError:
                    holder = ""
            handle.close()
            raise SupervisorLockError(
                f"Supervisor lock already held at {self.lock_path} (holder={holder or 'unknown'})"
            ) from exc

        payload = {
            "pid": os.getpid(),
            "mode": self.mode,
            "host": socket.gethostname(),
            "acquired_at": time.time(),
        }
        handle.seek(0)
        handle.truncate()
        handle.write(json.dumps(payload, sort_keys=True) + "\n")
        handle.flush()
        self._handle = handle

    def release(self) -> None:
        if self._handle is None:
            return
        try:
            fcntl.flock(self._handle.fileno(), fcntl.LOCK_UN)
        finally:
            self._handle.close()
            self._handle = None

    def __enter__(self) -> "SupervisorLock":
        self.acquire()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()


@dataclass
class SupervisorTarget:
    """Declarative supervision unit (API, Worker, Compute pair, Scheduler, Reconciler, Storage)."""

    name: str
    kind: str
    index: Optional[int] = None
    port: Optional[int] = None
    pid_file: Optional[Path] = None
    drain_file: Optional[Path] = None
    disabled_file: Optional[Path] = None
    health_failure_threshold: int = 3
    restart_cooldown_seconds: float = 0.0
    is_alive: Callable[[], bool] = field(default=lambda: False, repr=False)
    health_check: Optional[Callable[[], bool]] = field(default=None, repr=False)
    start: Optional[Callable[[], bool]] = field(default=None, repr=False)
    stop: Optional[Callable[[], bool]] = field(default=None, repr=False)

    def is_draining(self) -> bool:
        return self.drain_file is not None and self.drain_file.exists()

    def is_disabled(self) -> bool:
        return self.disabled_file is not None and self.disabled_file.exists()

    def to_plan_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "kind": self.kind,
            "index": self.index,
            "port": self.port,
            "pid_file": str(self.pid_file) if self.pid_file else None,
            "drain_file": str(self.drain_file) if self.drain_file else None,
            "disabled_file": str(self.disabled_file) if self.disabled_file else None,
            "draining": self.is_draining(),
            "disabled": self.is_disabled(),
            "health_failure_threshold": self.health_failure_threshold,
            "restart_cooldown_seconds": self.restart_cooldown_seconds,
        }


@dataclass
class TargetRuntimeState:
    """Mutable supervision state tracked per target."""

    status: str = "unknown"
    consecutive_health_failures: int = 0
    restart_attempts: int = 0
    next_retry_at: float = 0.0
    last_restart_at: float = 0.0
    last_healthy_at: float = 0.0
    last_reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "consecutive_health_failures": self.consecutive_health_failures,
            "restart_attempts": self.restart_attempts,
            "next_retry_at": self.next_retry_at,
            "last_restart_at": self.last_restart_at,
            "last_healthy_at": self.last_healthy_at,
            "last_reason": self.last_reason,
        }


@dataclass(frozen=True)
class SupervisorEvent:
    """Structured audit record emitted by UnifiedSupervisor."""

    timestamp: float
    target: str
    action: str
    reason: str
    backoff_seconds: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "timestamp": self.timestamp,
            "target": self.target,
            "action": self.action,
            "reason": self.reason,
            "backoff_seconds": self.backoff_seconds,
        }


class UnifiedSupervisor:
    """Drain-aware, backoff-controlled unified supervision engine."""

    def __init__(
        self,
        config: TianshuConfig,
        targets: Optional[list[SupervisorTarget]] = None,
        *,
        mode: str = "unified",
        backoff: Optional[BackoffPolicy] = None,
        dry_run: bool = False,
        lock_path: Optional[Path] = None,
        clock: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
        inspector: Optional[ProcessInspector] = None,
    ):
        self.config = config
        self.mode = mode
        self.backoff = backoff or BackoffPolicy()
        self.dry_run = dry_run
        self.clock = clock
        self.sleep_fn = sleep_fn
        self.inspector = inspector or ProcessInspector()
        self.lock_path = lock_path or (Path(config.worker_runtime_dir) / "supervisor.lock")
        self.lock = SupervisorLock(self.lock_path, mode=mode)
        self.targets: list[SupervisorTarget] = (
            list(targets)
            if targets is not None
            else self.build_default_targets(config, mode=mode, inspector=self.inspector)
        )
        self.states: dict[str, TargetRuntimeState] = {
            target.name: TargetRuntimeState() for target in self.targets
        }
        self._stop_requested = False

    @classmethod
    def build_default_targets(
        cls,
        config: TianshuConfig,
        *,
        mode: str = "unified",
        inspector: Optional[ProcessInspector] = None,
    ) -> list[SupervisorTarget]:
        """Construct the default supervision target graph for a TianshuConfig."""
        insp = inspector or ProcessInspector()
        log_root = Path(config.log_dir)
        runtime_root = Path(config.worker_runtime_dir)
        targets: list[SupervisorTarget] = []

        def _pid_alive(pid_file: Path, pattern: str, port: Optional[int] = None) -> Callable[[], bool]:
            def _check() -> bool:
                return (
                    insp.pid_file_owns_instance(
                        pid_file,
                        pattern,
                        instance_id=config.instance_id,
                        database_path=config.database_path,
                        output_path=config.output_path,
                        expected_port=port,
                    )
                    is not None
                )

            return _check

        include_control = mode in {"unified", "control", "node"}
        include_compute = mode in {"unified", "compute", "node"}

        if include_control:
            api_pid = log_root / "api" / "api.pid"
            targets.append(
                SupervisorTarget(
                    name="api",
                    kind="api",
                    port=config.api_port,
                    pid_file=api_pid,
                    health_failure_threshold=2,
                    restart_cooldown_seconds=300.0,
                    is_alive=_pid_alive(api_pid, r"python.*api_server\.py"),
                )
            )
            sched_pid = log_root / "scheduler" / "scheduler.pid"
            targets.append(
                SupervisorTarget(
                    name="scheduler",
                    kind="control",
                    pid_file=sched_pid,
                    health_failure_threshold=2,
                    is_alive=_pid_alive(sched_pid, r"python.*task_scheduler\.py"),
                )
            )
            merge_pid = log_root / "parent_merge" / "reconciler.pid"
            targets.append(
                SupervisorTarget(
                    name="reconciler",
                    kind="control",
                    pid_file=merge_pid,
                    health_failure_threshold=2,
                    is_alive=_pid_alive(merge_pid, r"python.*reconcile_parent_merges\.py"),
                )
            )
            if config.storage_enabled:
                storage_dir = Path(config.mineru_storage_dir)
                storage_pid = storage_dir / "service.pid"
                targets.append(
                    SupervisorTarget(
                        name="storage",
                        kind="storage",
                        pid_file=storage_pid,
                        disabled_file=storage_dir / "disabled",
                        health_failure_threshold=2,
                        is_alive=lambda p=storage_pid: insp.pid_matches(
                            insp.read_pid_file(p), r"storage_service\.py"
                        ),
                    )
                )

        if include_compute:
            for idx in config.active_index_list:
                worker_port = config.worker_base_port + idx
                worker_pid = log_root / "worker" / f"worker_{idx}.pid"
                targets.append(
                    SupervisorTarget(
                        name=f"worker-{idx}",
                        kind="worker",
                        index=idx,
                        port=worker_port,
                        pid_file=worker_pid,
                        drain_file=runtime_root / f"worker_{idx}.drain",
                        disabled_file=runtime_root / f"worker_{idx}.disabled",
                        health_failure_threshold=3,
                        is_alive=_pid_alive(
                            worker_pid, r"python.*litserve_worker\.py", port=worker_port
                        ),
                    )
                )
                if not config.external_vllm_enabled:
                    vllm_port = config.vllm_base_port + idx
                    vllm_pid = log_root / "vllm" / f"vllm_npu{idx}.pid"
                    targets.append(
                        SupervisorTarget(
                            name=f"vllm-{idx}",
                            kind="compute",
                            index=idx,
                            port=vllm_port,
                            pid_file=vllm_pid,
                            drain_file=runtime_root / f"worker_{idx}.drain",
                            disabled_file=runtime_root / f"worker_{idx}.disabled",
                            health_failure_threshold=3,
                            is_alive=_pid_alive(vllm_pid, r"vllm", port=vllm_port),
                        )
                    )

        return targets

    def request_stop(self) -> None:
        self._stop_requested = True

    def reconcile_once(self) -> list[SupervisorEvent]:
        """Run one supervision pass over all targets and return emitted events."""
        now = self.clock()
        events: list[SupervisorEvent] = []

        for target in self.targets:
            state = self.states.setdefault(target.name, TargetRuntimeState())

            # 1. Respect explicit user drain/disabled markers — never override pause/drain!
            if target.is_disabled():
                state.status = "disabled"
                state.consecutive_health_failures = 0
                state.last_reason = "disabled marker present"
                events.append(SupervisorEvent(now, target.name, "skip_disabled", state.last_reason))
                continue

            if target.is_draining():
                state.status = "draining"
                state.consecutive_health_failures = 0
                state.last_reason = "drain marker present"
                events.append(SupervisorEvent(now, target.name, "skip_draining", state.last_reason))
                continue

            # 2. Process liveness check
            alive = False
            try:
                alive = bool(target.is_alive())
            except Exception as exc:
                state.last_reason = f"liveness check error: {exc}"
                alive = False

            restart_reason: Optional[str] = None
            if not alive:
                restart_reason = "process not running"
            elif target.health_check is not None:
                healthy = False
                try:
                    healthy = bool(target.health_check())
                except Exception as exc:
                    state.last_reason = f"health probe error: {exc}"
                    healthy = False

                if healthy:
                    state.consecutive_health_failures = 0
                    state.status = "healthy"
                    if state.last_healthy_at == 0.0:
                        state.last_healthy_at = now
                    elif (
                        state.restart_attempts > 0
                        and (now - state.last_healthy_at) >= self.backoff.reset_after_healthy_seconds
                    ):
                        state.restart_attempts = 0
                    state.last_reason = "ok"
                    events.append(SupervisorEvent(now, target.name, "healthy", "ok"))
                    continue

                state.consecutive_health_failures += 1
                state.last_healthy_at = 0.0
                if state.consecutive_health_failures < target.health_failure_threshold:
                    state.status = "degraded"
                    state.last_reason = (
                        f"health probe failed ({state.consecutive_health_failures}/"
                        f"{target.health_failure_threshold})"
                    )
                    events.append(SupervisorEvent(now, target.name, "health_degraded", state.last_reason))
                    continue
                restart_reason = (
                    f"{state.consecutive_health_failures} consecutive health probe failures"
                )
            else:
                state.consecutive_health_failures = 0
                state.status = "healthy"
                if state.last_healthy_at == 0.0:
                    state.last_healthy_at = now
                elif (
                    state.restart_attempts > 0
                    and (now - state.last_healthy_at) >= self.backoff.reset_after_healthy_seconds
                ):
                    state.restart_attempts = 0
                state.last_reason = "alive"
                events.append(SupervisorEvent(now, target.name, "healthy", "alive"))
                continue

            # 3. Backoff & cooldown gating
            if now < state.next_retry_at:
                remaining = max(0.0, state.next_retry_at - now)
                state.status = "backoff"
                state.last_reason = f"backoff active ({remaining:.1f}s remaining)"
                events.append(
                    SupervisorEvent(now, target.name, "backoff_wait", state.last_reason, remaining)
                )
                continue

            if (
                target.restart_cooldown_seconds > 0
                and state.last_restart_at > 0.0
                and (now - state.last_restart_at) < target.restart_cooldown_seconds
            ):
                remaining = target.restart_cooldown_seconds - (now - state.last_restart_at)
                state.status = "backoff"
                state.last_reason = f"cooldown active ({remaining:.1f}s remaining)"
                events.append(
                    SupervisorEvent(now, target.name, "cooldown_wait", state.last_reason, remaining)
                )
                continue

            # 4. Perform or simulate restart
            state.restart_attempts += 1
            delay = self.backoff.delay_for_attempt(state.restart_attempts)
            state.last_healthy_at = 0.0

            if self.dry_run:
                state.status = "would_restart"
                state.last_reason = restart_reason or "unhealthy"
                events.append(
                    SupervisorEvent(now, target.name, "would_restart", state.last_reason, delay)
                )
                continue

            state.status = "restarting"
            if alive and target.stop is not None:
                try:
                    target.stop()
                except Exception:
                    pass

            started = False
            if target.start is not None:
                try:
                    started = bool(target.start())
                except Exception as exc:
                    state.last_reason = f"start error: {exc}"
                    started = False

            state.last_restart_at = now
            if started:
                state.consecutive_health_failures = 0
                state.status = "healthy"
                state.next_retry_at = 0.0
                state.last_reason = f"restarted ({restart_reason})"
                events.append(
                    SupervisorEvent(now, target.name, "restarted", state.last_reason, 0.0)
                )
            else:
                state.status = "backoff"
                state.next_retry_at = now + delay
                state.last_reason = f"restart failed ({restart_reason}); backoff {delay:.1f}s"
                events.append(
                    SupervisorEvent(now, target.name, "restart_failed", state.last_reason, delay)
                )

        return events

    def plan_summary(self) -> dict[str, Any]:
        """Return a machine-readable supervision plan and current state snapshot."""
        return {
            "instance_id": self.config.instance_id,
            "mode": self.mode,
            "dry_run": self.dry_run,
            "lock_path": str(self.lock_path),
            "backoff": {
                "initial_seconds": self.backoff.initial_seconds,
                "max_seconds": self.backoff.max_seconds,
                "multiplier": self.backoff.multiplier,
                "reset_after_healthy_seconds": self.backoff.reset_after_healthy_seconds,
            },
            "targets": [
                {
                    **target.to_plan_dict(),
                    "runtime": self.states.get(target.name, TargetRuntimeState()).to_dict(),
                }
                for target in self.targets
            ],
        }

    def run(
        self,
        *,
        max_cycles: Optional[int] = None,
        poll_interval: float = 5.0,
    ) -> list[SupervisorEvent]:
        """Run the supervision loop under the unified exclusive lock (skipped in dry_run)."""
        all_events: list[SupervisorEvent] = []
        cycles = 0

        def _loop() -> None:
            nonlocal cycles
            while not self._stop_requested:
                all_events.extend(self.reconcile_once())
                cycles += 1
                if max_cycles is not None and cycles >= max_cycles:
                    break
                self.sleep_fn(poll_interval)

        if self.dry_run:
            _loop()
            return all_events

        with self.lock:
            _loop()
        return all_events
