"""/proc-based process identity, ownership, port allocation, and log rotation helpers.

Implements the same safety invariants as scripts/tianshu.sh:
- Reject zombie processes (`State: Z`) even when cmdline matches.
- Verify process ownership via UID and instance data environment variables.
- Avoid port conflicts while refusing to silently relocate API when live dependents exist.
- Rotate large logs atomically by timestamp instead of truncating in place.
"""

from __future__ import annotations

import os
import re
import socket
import subprocess
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Optional

from ops.config import TianshuConfig


@dataclass(frozen=True)
class ProcessIdentity:
    """Snapshot of a Linux process parsed from /proc/<pid>."""

    pid: int
    state: Optional[str]
    uid: Optional[int]
    start_time: Optional[str]
    cmdline: str
    environ: dict[str, str] = field(default_factory=dict)

    @property
    def is_zombie(self) -> bool:
        return self.state == "Z"


class ProcessInspector:
    """Inspect process identity and instance ownership using /proc (or TIANSHU_PROC_ROOT)."""

    def __init__(self, proc_root: Optional[Path] = None):
        if proc_root is None:
            proc_root = Path(os.environ.get("TIANSHU_PROC_ROOT", "/proc"))
        self.proc_root = Path(proc_root)

    def _pid_dir(self, pid: int) -> Path:
        return self.proc_root / str(pid)

    @staticmethod
    def _coerce_pid(pid: int | str | None) -> Optional[int]:
        if pid is None or isinstance(pid, bool):
            return None
        raw = str(pid).strip()
        if not raw.isdigit():
            return None
        val = int(raw)
        return val if val > 0 else None

    def read_state(self, pid: int | str | None) -> Optional[str]:
        pid_int = self._coerce_pid(pid)
        if pid_int is None:
            return None
        status_path = self._pid_dir(pid_int) / "status"
        try:
            for line in status_path.read_text(encoding="utf-8", errors="replace").splitlines():
                if line.startswith("State:"):
                    parts = line.split()
                    return parts[1] if len(parts) >= 2 else None
        except OSError:
            return None
        return None

    def read_uid(self, pid: int | str | None) -> Optional[int]:
        pid_int = self._coerce_pid(pid)
        if pid_int is None:
            return None
        status_path = self._pid_dir(pid_int) / "status"
        try:
            for line in status_path.read_text(encoding="utf-8", errors="replace").splitlines():
                if line.startswith("Uid:"):
                    parts = line.split()
                    if len(parts) >= 2 and parts[1].isdigit():
                        return int(parts[1])
        except OSError:
            return None
        return None

    def read_start_time(self, pid: int | str | None) -> Optional[str]:
        pid_int = self._coerce_pid(pid)
        if pid_int is None:
            return None
        stat_path = self._pid_dir(pid_int) / "stat"
        try:
            content = stat_path.read_text(encoding="utf-8", errors="replace").strip()
        except OSError:
            return None
        # Field 2 is (comm) which may contain spaces; everything after last ')' starts at field 3.
        rparen = content.rfind(")")
        if rparen == -1:
            return None
        rest = content[rparen + 1 :].split()
        # Field 22 in /proc/<pid>/stat is index 19 after field 2 (22 - 3 = 19)
        if len(rest) > 19:
            return rest[19]
        return None

    def read_cmdline(self, pid: int | str | None) -> Optional[str]:
        pid_int = self._coerce_pid(pid)
        if pid_int is None:
            return None
        cmdline_path = self._pid_dir(pid_int) / "cmdline"
        try:
            raw = cmdline_path.read_bytes()
        except OSError:
            return None
        if not raw:
            return None
        return raw.replace(b"\x00", b" ").decode("utf-8", errors="replace").strip()

    def read_environ(self, pid: int | str | None) -> dict[str, str]:
        pid_int = self._coerce_pid(pid)
        if pid_int is None:
            return {}
        env_path = self._pid_dir(pid_int) / "environ"
        try:
            raw = env_path.read_bytes()
        except OSError:
            return {}
        result: dict[str, str] = {}
        for chunk in raw.split(b"\x00"):
            if not chunk or b"=" not in chunk:
                continue
            k, v = chunk.split(b"=", 1)
            result[k.decode("utf-8", errors="replace")] = v.decode("utf-8", errors="replace")
        return result

    def inspect(self, pid: int | str | None) -> Optional[ProcessIdentity]:
        pid_int = self._coerce_pid(pid)
        if pid_int is None or not self._pid_dir(pid_int).is_dir():
            return None
        cmdline = self.read_cmdline(pid_int) or ""
        return ProcessIdentity(
            pid=pid_int,
            state=self.read_state(pid_int),
            uid=self.read_uid(pid_int),
            start_time=self.read_start_time(pid_int),
            cmdline=cmdline,
            environ=self.read_environ(pid_int),
        )

    def is_owned_by_user(self, pid: int | str | None, uid: Optional[int] = None) -> bool:
        expected_uid = os.getuid() if uid is None else uid
        actual_uid = self.read_uid(pid)
        return actual_uid is not None and actual_uid == expected_uid

    def pid_identity_matches(self, pid: int | str | None, expected_start_time: str) -> bool:
        if not expected_start_time:
            return False
        start_time = self.read_start_time(pid)
        if start_time != expected_start_time:
            return False
        state = self.read_state(pid)
        return bool(state) and state != "Z"

    def pid_matches(
        self,
        pid: int | str | None,
        expected_pattern: str,
        expected_port: Optional[int] = None,
    ) -> bool:
        pid_int = self._coerce_pid(pid)
        if pid_int is None:
            return False
        state = self.read_state(pid_int)
        if state is None or state == "Z":
            return False
        cmdline = self.read_cmdline(pid_int)
        if not cmdline:
            return False
        if not re.search(expected_pattern, cmdline):
            return False
        if expected_port is not None:
            port_re = rf"(^|\s)--port[=\s]{expected_port}($|\s)"
            if not re.search(port_re, cmdline):
                return False
        return True

    def owns_instance_data(
        self,
        pid: int | str | None,
        *,
        instance_id: str,
        database_path: str,
        output_path: str,
        uid: Optional[int] = None,
    ) -> bool:
        if not self.is_owned_by_user(pid, uid=uid):
            return False
        env = self.read_environ(pid)
        return (
            env.get("INSTANCE_ID") == instance_id
            and env.get("DATABASE_PATH") == database_path
            and env.get("OUTPUT_PATH") == output_path
        )

    def read_pid_file(self, pid_file: Path) -> Optional[int]:
        try:
            text = pid_file.read_text(encoding="utf-8").strip()
        except OSError:
            return None
        return self._coerce_pid(text)

    def pid_file_owns_instance(
        self,
        pid_file: Path,
        expected_pattern: str,
        *,
        instance_id: str,
        database_path: str,
        output_path: str,
        expected_port: Optional[int] = None,
        uid: Optional[int] = None,
    ) -> Optional[int]:
        pid = self.read_pid_file(pid_file)
        if pid is None:
            return None
        if not self.pid_matches(pid, expected_pattern, expected_port=expected_port):
            return None
        if not self.owns_instance_data(
            pid,
            instance_id=instance_id,
            database_path=database_path,
            output_path=output_path,
            uid=uid,
        ):
            return None
        return pid


def default_port_in_use(port: int, host: str = "127.0.0.1") -> bool:
    """Check whether a local TCP port already has a listener."""
    try:
        res = subprocess.run(
            ["ss", "-ltn"],
            capture_output=True,
            text=True,
            timeout=3,
            check=False,
        )
        if res.returncode == 0:
            suffix = f":{port}"
            for line in res.stdout.splitlines():
                fields = line.split()
                if len(fields) >= 4 and fields[3].endswith(suffix):
                    return True
            return False
    except OSError:
        pass

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(0.2)
        return sock.connect_ex((host, port)) == 0


class PortAllocationError(RuntimeError):
    """Raised when no safe non-conflicting port can be allocated."""


class PortAllocator:
    """Port reservation, conflict detection, and safe API port auto-selection."""

    MAX_SCAN_WINDOW = 100

    @staticmethod
    def port_map(config: TianshuConfig) -> dict[str, object]:
        """Return a structured map of all configured ports for an instance."""
        indices = config.active_index_list
        vllm_ports = (
            {}
            if config.external_vllm_enabled
            else {str(idx): config.vllm_base_port + idx for idx in indices}
        )
        worker_ports = {str(idx): config.worker_base_port + idx for idx in indices}
        return {
            "api": config.api_port,
            "mcp": config.mcp_port,
            "frontend": config.frontend_port,
            "redis": config.redis_port,
            "vllm": vllm_ports,
            "worker": worker_ports,
        }

    @staticmethod
    def reserved_non_api_ports(config: TianshuConfig) -> set[int]:
        """Ports reserved by non-API components that API auto-selection must skip."""
        reserved = {config.mcp_port, config.frontend_port, config.redis_port}
        for idx in config.active_index_list:
            reserved.add(config.worker_base_port + idx)
            if not config.external_vllm_enabled:
                reserved.add(config.vllm_base_port + idx)
        return reserved

    @classmethod
    def find_static_conflicts(cls, config: TianshuConfig) -> list[str]:
        """Detect overlapping port assignments inside a single TianshuConfig."""
        owners: dict[int, list[str]] = {}

        def _claim(port: int, label: str) -> None:
            owners.setdefault(port, []).append(label)

        _claim(config.api_port, "api")
        _claim(config.mcp_port, "mcp")
        if config.frontend_mode == "dev":
            _claim(config.frontend_port, "frontend")
        if config.redis_enabled:
            _claim(config.redis_port, "redis")
        for idx in config.active_index_list:
            _claim(config.worker_base_port + idx, f"worker-{idx}")
            if not config.external_vllm_enabled:
                _claim(config.vllm_base_port + idx, f"vllm-{idx}")

        conflicts: list[str] = []
        for port, labels in sorted(owners.items()):
            if len(labels) > 1:
                conflicts.append(f"port {port} assigned to multiple services: {', '.join(labels)}")
        return conflicts

    @staticmethod
    def load_api_port_record(runtime_config_dir: Path) -> Optional[tuple[int, int]]:
        """Read and validate runtime_config/api-port (`<requested> <selected>`)."""
        record_file = runtime_config_dir / "api-port"
        if not record_file.is_file():
            return None
        parts = record_file.read_text(encoding="utf-8").strip().split()
        if len(parts) != 2 or not all(p.isdigit() for p in parts):
            raise PortAllocationError(f"无效 API 端口记录: {record_file}")
        requested, selected = int(parts[0]), int(parts[1])
        if not (1 <= requested <= 65535 and 1 <= selected <= 65535):
            raise PortAllocationError(f"API 端口记录越界: {record_file}")
        return requested, selected

    @staticmethod
    def save_api_port_record(runtime_config_dir: Path, requested: int, selected: int) -> Path:
        """Atomically persist `<requested> <selected>` into runtime_config/api-port."""
        runtime_config_dir.mkdir(parents=True, exist_ok=True)
        target = runtime_config_dir / "api-port"
        fd, tmp_name = tempfile.mkstemp(prefix="api-port.", dir=str(runtime_config_dir))
        tmp_path = Path(tmp_name)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(f"{requested} {selected}\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, target)
        except Exception:
            tmp_path.unlink(missing_ok=True)
            raise
        return target

    @classmethod
    def select_api_port(
        cls,
        config: TianshuConfig,
        *,
        port_in_use_fn: Optional[Callable[[int], bool]] = None,
        inspector: Optional[ProcessInspector] = None,
        api_pid_file: Optional[Path] = None,
        has_owned_api_listener: bool = False,
        has_live_dependents: bool = False,
    ) -> int:
        """Select a conflict-free API port respecting scripts/tianshu.sh safety invariants."""
        probe = port_in_use_fn or default_port_in_use
        insp = inspector or ProcessInspector()

        # 1. Reuse already-running owned API process on its active port
        if api_pid_file is not None:
            owned_pid = insp.pid_file_owns_instance(
                api_pid_file,
                r"python.*api_server\.py",
                instance_id=config.instance_id,
                database_path=config.database_path,
                output_path=config.output_path,
            )
            if owned_pid is not None:
                env = insp.read_environ(owned_pid)
                running_port_raw = env.get("API_PORT", "")
                if running_port_raw.isdigit():
                    running_port = int(running_port_raw)
                    if 1 <= running_port <= 65535:
                        return running_port

        # 2. Reuse owned listener on configured port
        if has_owned_api_listener:
            return config.api_port

        original = config.api_port
        reserved = cls.reserved_non_api_ports(config)
        max_candidate = min(65535, original + cls.MAX_SCAN_WINDOW - 1)
        chosen: Optional[int] = None

        for candidate in range(original, max_candidate + 1):
            if candidate not in reserved and not probe(candidate):
                chosen = candidate
                break
            if not config.api_port_auto:
                raise PortAllocationError(
                    f"API 端口 {original} 被占用或与组件配置冲突（API_PORT_AUTO=false）"
                )

        if chosen is None:
            raise PortAllocationError(
                f"API 端口 {original} 起的 {cls.MAX_SCAN_WINDOW} 个候选内无可用端口"
            )

        if chosen != original and has_live_dependents:
            raise PortAllocationError(
                "API 端口冲突，但依赖组件仍在运行；请先 stop 整个实例，再 start 自动选端口"
            )

        return chosen


def rotate_log_if_large(
    log_file: Path | str,
    max_bytes: int = 104_857_600,
    *,
    timestamp: Optional[str] = None,
    keep_backups: int = 0,
) -> Optional[Path]:
    """Archive a log file by renaming it with a timestamp when size >= max_bytes.

    Preserves historical log contents instead of truncating in place.
    """
    path = Path(log_file)
    if max_bytes <= 0 or not path.is_file():
        return None
    try:
        size = path.stat().st_size
    except OSError:
        return None
    if size < max_bytes:
        return None

    ts = timestamp or time.strftime("%Y%m%d_%H%M%S")
    archived = path.with_name(f"{path.name}.{ts}")
    suffix = 1
    while archived.exists():
        archived = path.with_name(f"{path.name}.{ts}.{suffix}")
        suffix += 1
    os.replace(path, archived)

    if keep_backups > 0:
        backups = sorted(
            path.parent.glob(f"{path.name}.*"),
            key=lambda p: p.stat().st_mtime if p.exists() else 0.0,
            reverse=True,
        )
        for stale in backups[keep_backups:]:
            stale.unlink(missing_ok=True)

    return archived
