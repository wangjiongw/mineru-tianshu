"""Externalized configuration loader and validator for MinerU Tianshu ops."""

from __future__ import annotations

import json
import os
import re
import shlex
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping, Optional
from urllib.parse import urlsplit, urlunsplit

try:
    import tomllib  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover - Python < 3.11
    try:
        import tomli as tomllib  # type: ignore[import-not-found]
    except ImportError:  # pragma: no cover
        tomllib = None  # type: ignore[assignment]


DEFAULT_INSTANCE_ID = "mineru-runner-worker-0"
DEFAULT_DATA_ROOT = "/share/wangjiong/databases/mineru_database"
DEFAULT_VLLM_MODEL_PATH = (
    "/share/wangjiong/model_zoo/modelscope/models/OpenDataLab/MinerU2___5-Pro-2605-1___2B"
)
DEFAULT_PYTHON_BIN = "/data/miniconda3/envs/mineru/bin/python"
DEFAULT_STORAGE_TOOLS = "/share/wangjiong/databases/mineru_database/catalog_tools"
DEFAULT_STORAGE_PYTHON = DEFAULT_PYTHON_BIN
DEFAULT_MODELSCOPE_CACHE = "/share/wangjiong/model_zoo/modelscope"

_VALID_INDEX_RE = re.compile(r"^(0|[1-9][0-9]*)(,(0|[1-9][0-9]*))*$")
_ENV_ASSIGN_RE = re.compile(r"^(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)=(.*)$")
_SECRET_PLACEHOLDER = "***"


def _parse_bool(value: Any, default: bool = False) -> bool:
    if value is None or value == "":
        return default
    if isinstance(value, bool):
        return value
    raw = str(value).strip().lower()
    if raw in {"1", "true", "yes", "on"}:
        return True
    if raw in {"0", "false", "no", "off"}:
        return False
    return default


def _parse_int(value: Any, default: int) -> int:
    if value is None or value == "":
        return default
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return default


def _parse_float(value: Any, default: float) -> float:
    if value is None or value == "":
        return default
    try:
        return float(str(value).strip())
    except (TypeError, ValueError):
        return default


def _redact_url_password(url: str) -> str:
    if not url or "://" not in url:
        return url
    parts = urlsplit(url)
    if parts.password is None:
        return url
    username = parts.username or ""
    host = parts.hostname or ""
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    port = f":{parts.port}" if parts.port is not None else ""
    netloc = f"{username}:{_SECRET_PLACEHOLDER}@{host}{port}"
    return urlunsplit((parts.scheme, netloc, parts.path, parts.query, parts.fragment))


def parse_env_file(path: Path) -> dict[str, str]:
    """Safely parse a shell-style KEY=VALUE / `export KEY=VALUE` file without executing it."""
    if not path.is_file():
        return {}
    result: dict[str, str] = {}
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("unset "):
            for token in line[len("unset ") :].split():
                if token.startswith("#"):
                    break
                result.pop(token, None)
            continue
        match = _ENV_ASSIGN_RE.match(line)
        if not match:
            continue
        key, raw_value = match.group(1), match.group(2).strip()
        if not raw_value:
            result[key] = ""
            continue
        try:
            tokens = shlex.split(raw_value, comments=True, posix=True)
            value = tokens[0] if tokens else ""
        except ValueError:
            value = raw_value.split("#", 1)[0].strip().strip("'\"")
        result[key] = value
    return result


def _fallback_parse_toml(text: str) -> dict[str, Any]:
    """Minimal TOML parser for flat keys and [section] tables when tomllib/tomli are absent."""
    data: dict[str, Any] = {}
    current: dict[str, Any] = data
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("[") and line.endswith("]"):
            section = line[1:-1].strip()
            target = data
            for part in section.split("."):
                target = target.setdefault(part.strip(), {})
            current = target
            continue
        if "=" not in line:
            continue
        key, raw_val = line.split("=", 1)
        key = key.strip()
        val = raw_val.split("#", 1)[0].strip()
        if (val.startswith('"') and val.endswith('"')) or (val.startswith("'") and val.endswith("'")):
            current[key] = val[1:-1]
        elif val.lower() in {"true", "false"}:
            current[key] = val.lower() == "true"
        else:
            try:
                current[key] = int(val)
            except ValueError:
                try:
                    current[key] = float(val)
                except ValueError:
                    current[key] = val
    return data


def _flatten_toml_to_env(data: Mapping[str, Any]) -> dict[str, str]:
    """Flatten TOML tables into uppercase environment variable names."""
    flat: dict[str, str] = {}

    def _visit(node: Mapping[str, Any], prefix: str = "") -> None:
        for key, value in node.items():
            if isinstance(value, Mapping):
                # Special [env] table maps keys directly without prefix.
                next_prefix = "" if (not prefix and key.lower() in {"env", "tianshu"}) else (
                    f"{prefix}_{key}" if prefix else key
                )
                _visit(value, next_prefix)
            else:
                env_key = f"{prefix}_{key}".upper() if prefix else key.upper()
                if isinstance(value, bool):
                    flat[env_key] = "true" if value else "false"
                elif isinstance(value, list):
                    flat[env_key] = json.dumps(value) if env_key.endswith("_LIST") else ",".join(
                        str(item) for item in value
                    )
                else:
                    flat[env_key] = str(value)

    _visit(data)
    return flat


def parse_toml_file(path: Path) -> dict[str, str]:
    """Load an optional config/tianshu.toml file into an uppercase env-key dictionary."""
    if not path.is_file():
        return {}
    raw_text = path.read_text(encoding="utf-8")
    if tomllib is not None:
        parsed = tomllib.loads(raw_text)
    else:  # pragma: no cover
        parsed = _fallback_parse_toml(raw_text)
    return _flatten_toml_to_env(parsed)


def normalize_active_indices(
    active_indices_raw: Optional[str],
    vllm_num_raw: Optional[str],
    worker_num_raw: Optional[str],
    external_vllm: bool = False,
) -> tuple[str, int, int, list[str]]:
    """Normalize active instance indices and counts matching scripts/tianshu.sh rules."""
    errors: list[str] = []
    active_raw = (active_indices_raw or "").strip()
    vllm_str = str(vllm_num_raw).strip() if vllm_num_raw not in (None, "") else ""
    worker_str = str(worker_num_raw).strip() if worker_num_raw not in (None, "") else ""

    if not active_raw:
        count_str = vllm_str or worker_str or "4"
        if not re.fullmatch(r"[1-9][0-9]*", count_str):
            errors.append(f"实例数量必须为正整数: {count_str}")
            return "0,1,2,3", 4, 4, errors
        if vllm_str and worker_str and vllm_str != worker_str and not external_vllm:
            errors.append("按数量启动时 VLLM_NUM_INSTANCES 与 WORKER_NUM_INSTANCES 必须一致")
        count = int(count_str)
        active_raw = ",".join(str(i) for i in range(count))

    if not _VALID_INDEX_RE.fullmatch(active_raw):
        errors.append(f"MINERU_ACTIVE_INSTANCE_INDICES 格式无效: {active_raw}")
        return active_raw, _parse_int(vllm_str, 4), _parse_int(worker_str, 4), errors

    indices = [int(tok) for tok in active_raw.split(",")]
    max_idx = max(indices)

    vllm_num_str = vllm_str or str(max_idx + 1)
    worker_num_str = worker_str or str(max_idx + 1)
    if not re.fullmatch(r"[1-9][0-9]*", vllm_num_str) or not re.fullmatch(r"[1-9][0-9]*", worker_num_str):
        errors.append("VLLM_NUM_INSTANCES / WORKER_NUM_INSTANCES 必须为正整数")
        return active_raw, _parse_int(vllm_num_str, max_idx + 1), _parse_int(worker_num_str, max_idx + 1), errors

    vllm_num = int(vllm_num_str)
    worker_num = int(worker_num_str)

    seen: set[int] = set()
    for idx in indices:
        if idx in seen:
            errors.append(f"MINERU_ACTIVE_INSTANCE_INDICES 包含重复编号: {idx}")
        seen.add(idx)
        if idx >= worker_num:
            errors.append(f"Worker 编号 {idx} 超出 WORKER_NUM_INSTANCES={worker_num}")
        if not external_vllm and idx >= vllm_num:
            errors.append(f"vLLM 编号 {idx} 超出 VLLM_NUM_INSTANCES={vllm_num}")

    return active_raw, vllm_num, worker_num, errors


@dataclass
class ConfigValidationResult:
    """Result of validating a TianshuConfig instance."""

    ok: bool
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "errors": list(self.errors),
            "warnings": list(self.warnings),
        }


@dataclass
class TianshuConfig:
    """Structured configuration for MinerU Tianshu operations."""

    # Identity & base directories
    instance_id: str = DEFAULT_INSTANCE_ID
    project_root: str = ""
    data_root: str = DEFAULT_DATA_ROOT
    instance_data_dir: str = ""
    runtime_config_dir: str = ""
    tianshu_env_file: str = ""
    tianshu_env_exists: bool = False
    tianshu_toml_file: str = ""
    tianshu_toml_exists: bool = False

    # Data & log paths
    database_path: str = ""
    database_url: str = ""
    output_path: str = ""
    upload_path: str = ""
    log_dir: str = ""
    worker_runtime_dir: str = ""
    triton_cache_root: str = ""
    vllm_cache_root: str = ""
    vllm_tmp_root: str = ""
    modelscope_cache: str = DEFAULT_MODELSCOPE_CACHE

    # Compute & vLLM
    python_bin: str = DEFAULT_PYTHON_BIN
    vllm_bin: str = ""
    vllm_model_path: str = DEFAULT_VLLM_MODEL_PATH
    mineru_vllm_api_list: str = ""
    vllm_endpoint_strategy: str = "local"
    active_indices: str = "0,1,2,3"
    vllm_num_instances: int = 4
    worker_num_instances: int = 4
    vllm_gpu_memory_utilization: float = 0.60
    vllm_performance_mode: str = "throughput"
    vllm_max_num_batched_tokens: int = 4096
    max_concurrent_tasks: int = 8
    vllm_docker_controller_enabled: bool = False

    # Ports & Frontend
    vllm_base_port: int = 30025
    worker_base_port: int = 8101
    api_port: int = 8000
    api_port_auto: bool = True
    mcp_port: int = 8002
    frontend_mode: str = "static"
    frontend_port: int = 3000
    frontend_dist_dir: str = ""
    serve_static_frontend: str = "false"

    # Redis & Queue
    redis_enabled: bool = True
    redis_host: str = "localhost"
    redis_port: int = 6379
    redis_db: int = 0
    redis_password: str = "redis123"
    redis_bind: str = "127.0.0.1"
    redis_appendonly: str = "no"
    sqlite_queue_fallback: bool = False
    redis_task_timeout: int = 3600

    # Storage & Lifecycle (externalized)
    mineru_storage_tools: str = DEFAULT_STORAGE_TOOLS
    mineru_storage_python: str = DEFAULT_STORAGE_PYTHON
    mineru_storage_dir: str = ""
    mineru_storage_config: str = ""
    mineru_pdf_ledger: str = ""
    storage_remote_prefix: str = ""
    storage_rclone_bwlimit: str = ""
    rustfs_enabled: bool = False
    rustfs_endpoint: str = ""
    rustfs_access_key: str = ""
    rustfs_secret_key: str = ""
    rustfs_bucket: str = "ts-img"
    rustfs_public_url: str = ""

    # Ingest, Engines, Auth & Logs
    allowed_local_input_roots: str = ""
    enabled_engines: str = "mineru,markitdown"
    log_rotate_max_bytes: int = 104_857_600
    jwt_secret_key: str = ""
    jwt_expire_minutes: int = 43200

    # Scheduler & PDF Split
    pdf_split_enabled: bool = True
    pdf_split_threshold_pages: int = 50
    pdf_split_chunk_size: int = 50
    scheduler_monitor_interval: int = 300
    scheduler_health_interval: int = 900
    scheduler_stale_timeout: int = 60
    scheduler_cleanup_days: int = 0
    scheduler_orphan_recovery_apply: bool = True
    min_free_disk_gb: int = 10

    # Raw normalization errors carried from load()
    _load_errors: list[str] = field(default_factory=list, repr=False, compare=False)

    @property
    def active_index_list(self) -> list[int]:
        if not self.active_indices or not _VALID_INDEX_RE.fullmatch(self.active_indices):
            return []
        return [int(tok) for tok in self.active_indices.split(",")]

    @property
    def storage_enabled(self) -> bool:
        return bool(self.mineru_pdf_ledger)

    @property
    def external_vllm_enabled(self) -> bool:
        return bool(self.mineru_vllm_api_list.strip())

    @property
    def allowed_local_roots_list(self) -> list[str]:
        if not self.allowed_local_input_roots.strip():
            return []
        return [item.strip() for item in self.allowed_local_input_roots.split(",") if item.strip()]

    @classmethod
    def load(
        cls,
        environ: Optional[Mapping[str, str]] = None,
        *,
        project_root: Optional[Path] = None,
        toml_path: Optional[Path] = None,
        env_file: Optional[Path] = None,
    ) -> "TianshuConfig":
        """Load configuration with precedence: explicit env > runtime_config/tianshu.env > config/tianshu.toml > defaults."""
        explicit_env = dict(os.environ if environ is None else environ)
        resolved_project_root = Path(
            project_root
            or explicit_env.get("PROJECT_ROOT")
            or Path(__file__).resolve().parents[2]
        )

        # 1. Optional TOML config
        toml_candidate = (
            Path(toml_path)
            if toml_path is not None
            else Path(
                explicit_env.get("TIANSHU_CONFIG_TOML")
                or (resolved_project_root / "config" / "tianshu.toml")
            )
        )
        toml_values = parse_toml_file(toml_candidate)
        toml_exists = toml_candidate.is_file()

        # Bootstrap lookup (explicit env > toml > default) to find runtime_config/tianshu.env
        def _bootstrap(key: str, default: str) -> str:
            if key in explicit_env and explicit_env[key] != "":
                return explicit_env[key]
            if key in toml_values and toml_values[key] != "":
                return toml_values[key]
            return default

        boot_instance = _bootstrap("TIANSHU_INSTANCE_ID", DEFAULT_INSTANCE_ID)
        boot_data_root = _bootstrap("DATA_ROOT", DEFAULT_DATA_ROOT)
        boot_runtime_dir = _bootstrap(
            "RUNTIME_CONFIG_DIR", f"{boot_data_root}/{boot_instance}/runtime_config"
        )

        # 2. Persistent runtime_config/tianshu.env
        env_candidate = (
            Path(env_file) if env_file is not None else Path(boot_runtime_dir) / "tianshu.env"
        )
        env_file_values = parse_env_file(env_candidate)

        # 3. Merge with strict precedence: explicit env > tianshu.env > tianshu.toml
        merged: dict[str, str] = {}
        merged.update(toml_values)
        merged.update(env_file_values)
        merged.update(explicit_env)

        def _get(key: str, default: str = "") -> str:
            val = merged.get(key)
            if val is None or val == "":
                return default
            return str(val)

        # Instance identity: TIANSHU_INSTANCE_ID is authoritative (generic INSTANCE_ID is ignored
        # unless TIANSHU_INSTANCE_ID is unset and INSTANCE_ID was NOT set externally in a conflicting way).
        instance_id = _get("TIANSHU_INSTANCE_ID", DEFAULT_INSTANCE_ID)
        data_root = _get("DATA_ROOT", DEFAULT_DATA_ROOT)
        instance_data_dir = _get("INSTANCE_DATA_DIR", f"{data_root}/{instance_id}")
        runtime_config_dir = _get("RUNTIME_CONFIG_DIR", f"{instance_data_dir}/runtime_config")
        final_env_file = env_candidate if env_file is not None else Path(runtime_config_dir) / "tianshu.env"
        final_env_exists = final_env_file.is_file()

        # Re-read if runtime_config_dir changed via tianshu.toml/env and env_file wasn't explicitly pinned
        if env_file is None and final_env_file != env_candidate and final_env_exists:
            extra_env = parse_env_file(final_env_file)
            merged_retry = {}
            merged_retry.update(toml_values)
            merged_retry.update(extra_env)
            merged_retry.update(explicit_env)
            merged = merged_retry
            instance_id = _get("TIANSHU_INSTANCE_ID", DEFAULT_INSTANCE_ID)
            data_root = _get("DATA_ROOT", DEFAULT_DATA_ROOT)
            instance_data_dir = _get("INSTANCE_DATA_DIR", f"{data_root}/{instance_id}")
            runtime_config_dir = _get("RUNTIME_CONFIG_DIR", f"{instance_data_dir}/runtime_config")

        uid = os.getuid() if hasattr(os, "getuid") else 0
        mineru_vllm_api_list = _get("MINERU_VLLM_API_LIST", "")
        external_vllm = bool(mineru_vllm_api_list.strip())
        default_strategy = "ring3" if external_vllm else "local"

        active_indices, vllm_num, worker_num, norm_errors = normalize_active_indices(
            merged.get("MINERU_ACTIVE_INSTANCE_INDICES"),
            merged.get("VLLM_NUM_INSTANCES"),
            merged.get("WORKER_NUM_INSTANCES"),
            external_vllm=external_vllm,
        )

        # Check persisted runtime_config/api-port if API_PORT was not explicitly set
        api_port_val = _parse_int(merged.get("API_PORT"), 8000)
        if "API_PORT" not in explicit_env and "API_PORT" not in env_file_values:
            api_port_file = Path(runtime_config_dir) / "api-port"
            if api_port_file.is_file():
                parts = api_port_file.read_text(encoding="utf-8").strip().split()
                if len(parts) == 2 and parts[1].isdigit():
                    port_num = int(parts[1])
                    if 1 <= port_num <= 65535:
                        api_port_val = port_num

        database_path = _get("DATABASE_PATH", f"{instance_data_dir}/mineru_tianshu.db")
        log_dir = _get("LOG_DIR", f"{instance_data_dir}/mineru_logs")
        project_root_str = _get("PROJECT_ROOT", str(resolved_project_root))

        return cls(
            instance_id=instance_id,
            project_root=project_root_str,
            data_root=data_root,
            instance_data_dir=instance_data_dir,
            runtime_config_dir=runtime_config_dir,
            tianshu_env_file=str(final_env_file),
            tianshu_env_exists=final_env_exists,
            tianshu_toml_file=str(toml_candidate),
            tianshu_toml_exists=toml_exists,
            database_path=database_path,
            database_url=_get("DATABASE_URL", f"sqlite:///{database_path}"),
            output_path=_get("OUTPUT_PATH", f"{instance_data_dir}/mineru_outputs"),
            upload_path=_get("UPLOAD_PATH", f"{instance_data_dir}/mineru_uploads"),
            log_dir=log_dir,
            worker_runtime_dir=_get("WORKER_RUNTIME_DIR", f"/tmp/mineru_tianshu/{instance_id}"),
            triton_cache_root=_get("TRITON_CACHE_ROOT", f"/tmp/mineru-{uid}/triton"),
            vllm_cache_root=_get("VLLM_CACHE_ROOT", f"/tmp/mineru-{uid}/vllm_cache"),
            vllm_tmp_root=_get("VLLM_TMP_ROOT", f"/tmp/mineru-{uid}/vllm_tmp"),
            modelscope_cache=_get("MODELSCOPE_CACHE", DEFAULT_MODELSCOPE_CACHE),
            python_bin=_get("PYTHON_BIN", DEFAULT_PYTHON_BIN),
            vllm_bin=_get("VLLM_BIN", ""),
            vllm_model_path=_get("VLLM_MODEL_PATH", DEFAULT_VLLM_MODEL_PATH),
            mineru_vllm_api_list=mineru_vllm_api_list,
            vllm_endpoint_strategy=_get("VLLM_ENDPOINT_STRATEGY", default_strategy),
            active_indices=active_indices,
            vllm_num_instances=vllm_num,
            worker_num_instances=worker_num,
            vllm_gpu_memory_utilization=_parse_float(merged.get("VLLM_GPU_MEMORY_UTILIZATION"), 0.60),
            vllm_performance_mode=_get("VLLM_PERFORMANCE_MODE", "throughput"),
            vllm_max_num_batched_tokens=_parse_int(merged.get("VLLM_MAX_NUM_BATCHED_TOKENS"), 4096),
            max_concurrent_tasks=_parse_int(merged.get("MAX_CONCURRENT_TASKS"), 8),
            vllm_docker_controller_enabled=_parse_bool(merged.get("VLLM_DOCKER_CONTROLLER_ENABLED"), False),
            vllm_base_port=_parse_int(merged.get("VLLM_BASE_PORT"), 30025),
            worker_base_port=_parse_int(merged.get("WORKER_BASE_PORT"), 8101),
            api_port=api_port_val,
            api_port_auto=_parse_bool(merged.get("API_PORT_AUTO"), True),
            mcp_port=_parse_int(merged.get("MCP_PORT"), 8002),
            frontend_mode=_get("FRONTEND_MODE", "static"),
            frontend_port=_parse_int(merged.get("FRONTEND_PORT"), 3000),
            frontend_dist_dir=_get("FRONTEND_DIST_DIR", f"{project_root_str}/frontend/dist"),
            serve_static_frontend=_get("SERVE_STATIC_FRONTEND", "false"),
            redis_enabled=_parse_bool(merged.get("REDIS_QUEUE_ENABLED"), True),
            redis_host=_get("REDIS_HOST", "localhost"),
            redis_port=_parse_int(merged.get("REDIS_PORT"), 6379),
            redis_db=_parse_int(merged.get("REDIS_DB"), 0),
            redis_password=_get("REDIS_PASSWORD", "redis123"),
            redis_bind=_get("REDIS_BIND", "127.0.0.1"),
            redis_appendonly=_get("REDIS_APPENDONLY", "no").lower(),
            sqlite_queue_fallback=_parse_bool(merged.get("SQLITE_QUEUE_FALLBACK"), False),
            redis_task_timeout=_parse_int(merged.get("REDIS_TASK_TIMEOUT"), 3600),
            mineru_storage_tools=_get("MINERU_STORAGE_TOOLS", DEFAULT_STORAGE_TOOLS),
            mineru_storage_python=_get("MINERU_STORAGE_PYTHON", _get("PYTHON_BIN", DEFAULT_STORAGE_PYTHON)),
            mineru_storage_dir=_get("MINERU_STORAGE_DIR", f"{instance_data_dir}/storage"),
            mineru_storage_config=_get("MINERU_STORAGE_CONFIG", f"{runtime_config_dir}/storage.json"),
            mineru_pdf_ledger=_get("MINERU_PDF_LEDGER", ""),
            storage_remote_prefix=_get("STORAGE_REMOTE_PREFIX", ""),
            storage_rclone_bwlimit=_get("STORAGE_RCLONE_BWLIMIT", ""),
            rustfs_enabled=_parse_bool(merged.get("RUSTFS_ENABLED"), False),
            rustfs_endpoint=_get("RUSTFS_ENDPOINT", ""),
            rustfs_access_key=_get("RUSTFS_ACCESS_KEY", ""),
            rustfs_secret_key=_get("RUSTFS_SECRET_KEY", ""),
            rustfs_bucket=_get("RUSTFS_BUCKET", "ts-img"),
            rustfs_public_url=_get("RUSTFS_PUBLIC_URL", ""),
            allowed_local_input_roots=_get("ALLOWED_LOCAL_INPUT_ROOTS", ""),
            enabled_engines=_get("TIANSHU_ENABLED_ENGINES", "mineru,markitdown"),
            log_rotate_max_bytes=_parse_int(merged.get("LOG_ROTATE_MAX_BYTES"), 104_857_600),
            jwt_secret_key=_get("JWT_SECRET_KEY", ""),
            jwt_expire_minutes=_parse_int(merged.get("JWT_EXPIRE_MINUTES"), 43200),
            pdf_split_enabled=_parse_bool(merged.get("PDF_SPLIT_ENABLED"), True),
            pdf_split_threshold_pages=_parse_int(merged.get("PDF_SPLIT_THRESHOLD_PAGES"), 50),
            pdf_split_chunk_size=_parse_int(merged.get("PDF_SPLIT_CHUNK_SIZE"), 50),
            scheduler_monitor_interval=_parse_int(merged.get("SCHEDULER_MONITOR_INTERVAL"), 300),
            scheduler_health_interval=_parse_int(merged.get("SCHEDULER_HEALTH_INTERVAL"), 900),
            scheduler_stale_timeout=_parse_int(merged.get("SCHEDULER_STALE_TIMEOUT"), 60),
            scheduler_cleanup_days=_parse_int(merged.get("SCHEDULER_CLEANUP_DAYS"), 0),
            scheduler_orphan_recovery_apply=_parse_bool(merged.get("SCHEDULER_ORPHAN_RECOVERY_APPLY"), True),
            min_free_disk_gb=_parse_int(merged.get("MIN_FREE_DISK_GB"), 10),
            _load_errors=norm_errors,
        )

    def to_dict(self, *, redact_secrets: bool = True) -> dict[str, Any]:
        """Serialize configuration to a dictionary preserving legacy tianshu.sh JSON keys."""
        redis_pw = (
            _SECRET_PLACEHOLDER if (redact_secrets and self.redis_password) else self.redis_password
        )
        jwt_secret = (
            _SECRET_PLACEHOLDER if (redact_secrets and self.jwt_secret_key) else self.jwt_secret_key
        )
        rustfs_access = (
            _SECRET_PLACEHOLDER if (redact_secrets and self.rustfs_access_key) else self.rustfs_access_key
        )
        rustfs_secret = (
            _SECRET_PLACEHOLDER if (redact_secrets and self.rustfs_secret_key) else self.rustfs_secret_key
        )
        db_url = _redact_url_password(self.database_url) if redact_secrets else self.database_url

        return {
            # Legacy keys required by scripts/tianshu.sh & tests/test_p0_optimizations.py
            "instance_id": self.instance_id,
            "project_root": self.project_root,
            "data_root": self.data_root,
            "instance_data_dir": self.instance_data_dir,
            "runtime_config_dir": self.runtime_config_dir,
            "tianshu_env_file": self.tianshu_env_file,
            "tianshu_env_exists": self.tianshu_env_exists,
            "database_path": self.database_path,
            "output_path": self.output_path,
            "upload_path": self.upload_path,
            "log_dir": self.log_dir,
            "active_indices": self.active_indices,
            "vllm_model_path": self.vllm_model_path,
            "vllm_base_port": self.vllm_base_port,
            "worker_base_port": self.worker_base_port,
            "api_port": self.api_port,
            "api_port_auto": "true" if self.api_port_auto else "false",
            "mcp_port": self.mcp_port,
            "frontend_mode": self.frontend_mode,
            "frontend_port": self.frontend_port,
            "frontend_dist_dir": self.frontend_dist_dir,
            "redis_enabled": "true" if self.redis_enabled else "false",
            "redis_host": self.redis_host,
            "redis_port": self.redis_port,
            "enabled_engines": self.enabled_engines,
            "log_rotate_max_bytes": self.log_rotate_max_bytes,
            "storage_enabled": self.storage_enabled,
            # P2 extended externalized configuration keys
            "tianshu_toml_file": self.tianshu_toml_file,
            "tianshu_toml_exists": self.tianshu_toml_exists,
            "database_url": db_url,
            "worker_runtime_dir": self.worker_runtime_dir,
            "python_bin": self.python_bin,
            "vllm_bin": self.vllm_bin,
            "vllm_num_instances": self.vllm_num_instances,
            "worker_num_instances": self.worker_num_instances,
            "vllm_endpoint_strategy": self.vllm_endpoint_strategy,
            "mineru_vllm_api_list": self.mineru_vllm_api_list,
            "redis_db": self.redis_db,
            "redis_bind": self.redis_bind,
            "redis_appendonly": self.redis_appendonly,
            "redis_password": redis_pw,
            "sqlite_queue_fallback": self.sqlite_queue_fallback,
            "mineru_storage_tools": self.mineru_storage_tools,
            "mineru_storage_python": self.mineru_storage_python,
            "mineru_storage_dir": self.mineru_storage_dir,
            "mineru_storage_config": self.mineru_storage_config,
            "mineru_pdf_ledger": self.mineru_pdf_ledger,
            "storage_remote_prefix": self.storage_remote_prefix,
            "storage_rclone_bwlimit": self.storage_rclone_bwlimit,
            "rustfs_enabled": self.rustfs_enabled,
            "rustfs_endpoint": self.rustfs_endpoint,
            "rustfs_access_key": rustfs_access,
            "rustfs_secret_key": rustfs_secret,
            "rustfs_bucket": self.rustfs_bucket,
            "rustfs_public_url": self.rustfs_public_url,
            "allowed_local_input_roots": self.allowed_local_input_roots,
            "jwt_secret_key": jwt_secret,
            "jwt_expire_minutes": self.jwt_expire_minutes,
            "pdf_split_enabled": self.pdf_split_enabled,
            "pdf_split_threshold_pages": self.pdf_split_threshold_pages,
            "pdf_split_chunk_size": self.pdf_split_chunk_size,
            "scheduler_monitor_interval": self.scheduler_monitor_interval,
            "scheduler_stale_timeout": self.scheduler_stale_timeout,
            "scheduler_cleanup_days": self.scheduler_cleanup_days,
            "scheduler_orphan_recovery_apply": self.scheduler_orphan_recovery_apply,
            "min_free_disk_gb": self.min_free_disk_gb,
        }

    def discover_vllm_bins(self) -> list[Path]:
        """Discover executable /usr/local/python*/bin/vllm candidates matching tianshu.sh."""
        if self.vllm_bin:
            path = Path(self.vllm_bin)
            return [path] if path.is_file() and os.access(path, os.X_OK) else []
        candidates: list[Path] = []
        base = Path("/usr/local")
        if base.is_dir():
            for child in sorted(base.glob("python*/bin/vllm")):
                if child.is_file() and os.access(child, os.X_OK):
                    candidates.append(child)
        return candidates

    def validate(self, *, check_filesystem: bool = True) -> ConfigValidationResult:
        """Validate configuration invariants, ports, indices, and optional filesystem dependencies."""
        errors: list[str] = list(self._load_errors)
        warnings: list[str] = []

        # Re-validate active indices in case the dataclass was mutated post-load
        if not self._load_errors:
            _, _, _, idx_errors = normalize_active_indices(
                self.active_indices,
                str(self.vllm_num_instances),
                str(self.worker_num_instances),
                external_vllm=self.external_vllm_enabled,
            )
            errors.extend(idx_errors)

        # Port range checks
        port_fields = {
            "api_port": self.api_port,
            "mcp_port": self.mcp_port,
            "frontend_port": self.frontend_port,
            "redis_port": self.redis_port,
            "vllm_base_port": self.vllm_base_port,
            "worker_base_port": self.worker_base_port,
        }
        for name, port in port_fields.items():
            if not (1 <= port <= 65535):
                errors.append(f"端口超出范围 (1-65535): {name}={port}")

        for idx in self.active_index_list:
            if not self.external_vllm_enabled and (self.vllm_base_port + idx) > 65535:
                errors.append(f"vLLM #{idx} 端口超出 65535: {self.vllm_base_port + idx}")
            if (self.worker_base_port + idx) > 65535:
                errors.append(f"Worker #{idx} 端口超出 65535: {self.worker_base_port + idx}")

        # Redis appendonly validation
        if self.redis_appendonly not in {"yes", "no"}:
            errors.append(f"REDIS_APPENDONLY 必须为 yes 或 no，当前为: {self.redis_appendonly}")

        # Frontend mode validation
        if self.frontend_mode not in {"static", "dev"}:
            errors.append(f"FRONTEND_MODE 必须为 static 或 dev，当前为: {self.frontend_mode}")

        # Log rotation threshold
        if self.log_rotate_max_bytes < 0:
            errors.append(f"LOG_ROTATE_MAX_BYTES 不能为负数: {self.log_rotate_max_bytes}")

        # External vLLM list validation
        if self.external_vllm_enabled:
            try:
                parsed_urls = json.loads(self.mineru_vllm_api_list)
                if not isinstance(parsed_urls, list) or not parsed_urls:
                    errors.append("MINERU_VLLM_API_LIST 必须是非空 JSON 数组")
                else:
                    for item in parsed_urls:
                        if not isinstance(item, str) or not item.startswith(("http://", "https://")):
                            errors.append(f"MINERU_VLLM_API_LIST 包含无效 URL: {item!r}")
            except json.JSONDecodeError as exc:
                errors.append(f"MINERU_VLLM_API_LIST JSON 解析失败: {exc}")

        # Allowed local input roots must be absolute paths
        for root_str in self.allowed_local_roots_list:
            root_path = Path(root_str)
            if not root_path.is_absolute():
                errors.append(f"ALLOWED_LOCAL_INPUT_ROOTS 必须为绝对路径: {root_str}")
            elif check_filesystem and not root_path.exists():
                warnings.append(f"ALLOWED_LOCAL_INPUT_ROOTS 路径尚不存在: {root_str}")

        # Filesystem & executable dependency checks
        if check_filesystem:
            if not self.project_root or not Path(self.project_root).is_dir():
                errors.append(f"PROJECT_ROOT 不存在: {self.project_root}")
            python_path = Path(self.python_bin)
            if not (python_path.is_file() and os.access(python_path, os.X_OK)):
                errors.append(f"PYTHON_BIN 不可执行: {self.python_bin}")
            if not self.external_vllm_enabled:
                if self.vllm_bin:
                    vb = Path(self.vllm_bin)
                    if not (vb.is_file() and os.access(vb, os.X_OK)):
                        errors.append(f"VLLM_BIN 不可执行: {self.vllm_bin}")
                else:
                    discovered = self.discover_vllm_bins()
                    if len(discovered) != 1:
                        errors.append(f"无法发现唯一有效 VLLM_BIN（发现 {len(discovered)} 个候选）")
                if not Path(self.vllm_model_path).exists():
                    errors.append(f"VLLM_MODEL_PATH 不存在: {self.vllm_model_path}")
            if self.frontend_mode != "dev":
                dist_index = Path(self.frontend_dist_dir) / "index.html"
                if not dist_index.is_file():
                    warnings.append(
                        f"静态前端未构建: {dist_index}（可在 frontend/ 执行 npm run build）"
                    )
            if self.storage_enabled:
                if not Path(self.mineru_pdf_ledger).is_file():
                    warnings.append(f"MINERU_PDF_LEDGER 文件不存在: {self.mineru_pdf_ledger}")
                if not Path(self.mineru_storage_config).is_file():
                    warnings.append(f"MINERU_STORAGE_CONFIG 文件不存在: {self.mineru_storage_config}")

        return ConfigValidationResult(ok=len(errors) == 0, errors=errors, warnings=warnings)

    def render_env_template(self) -> str:
        """Render a clean, portable deployment environment template (`tianshu.env`)."""
        return "\n".join(
            [
                "# ============================================================================",
                "# MinerU Tianshu - Portable Runtime Environment Template (tianshu.env)",
                "# ============================================================================",
                "# Place this file at: ${DATA_ROOT}/${TIANSHU_INSTANCE_ID}/runtime_config/tianshu.env",
                "# Precedence: explicit shell environment > runtime_config/tianshu.env > config/tianshu.toml > defaults",
                "",
                "# --- Instance & Data Paths ---",
                f"export TIANSHU_INSTANCE_ID={self.instance_id}",
                f"export DATA_ROOT={self.data_root}",
                f"# export DATABASE_PATH={self.data_root}/{self.instance_id}/mineru_tianshu.db",
                "# Optional PostgreSQL target URL (for future PG adapter / schema tooling):",
                "# export DATABASE_URL=postgresql://tianshu:CHANGE_ME@127.0.0.1:5432/mineru_tianshu",
                f"# export WORKER_RUNTIME_DIR=/tmp/mineru_tianshu/{self.instance_id}",
                "",
                "# --- Compute, Python & vLLM ---",
                f"export PYTHON_BIN={self.python_bin}",
                f"export VLLM_MODEL_PATH={self.vllm_model_path}",
                "# Set VLLM_BIN explicitly when multiple /usr/local/python*/bin/vllm binaries exist:",
                f"# export VLLM_BIN={self.vllm_bin or '/usr/local/python3.12.13/bin/vllm'}",
                f"export MINERU_ACTIVE_INSTANCE_INDICES={self.active_indices}",
                f"export VLLM_NUM_INSTANCES={self.vllm_num_instances}",
                f"export WORKER_NUM_INSTANCES={self.worker_num_instances}",
                f"export VLLM_GPU_MEMORY_UTILIZATION={self.vllm_gpu_memory_utilization:.2f}",
                f"export VLLM_PERFORMANCE_MODE={self.vllm_performance_mode}",
                f"export VLLM_MAX_NUM_BATCHED_TOKENS={self.vllm_max_num_batched_tokens}",
                f"export MAX_CONCURRENT_TASKS={self.max_concurrent_tasks}",
                "# Uncomment to use externally managed OpenAI-compatible vLLM endpoints (disables local vLLM):",
                '# export MINERU_VLLM_API_LIST=\'["http://vllm-0:8000/v1","http://vllm-1:8000/v1"]\'',
                f"export VLLM_ENDPOINT_STRATEGY={self.vllm_endpoint_strategy}",
                f"export VLLM_DOCKER_CONTROLLER_ENABLED={'true' if self.vllm_docker_controller_enabled else 'false'}",
                "",
                "# --- Ports & Frontend ---",
                f"export API_PORT={self.api_port}",
                f"export API_PORT_AUTO={'true' if self.api_port_auto else 'false'}",
                f"export MCP_PORT={self.mcp_port}",
                f"export VLLM_BASE_PORT={self.vllm_base_port}",
                f"export WORKER_BASE_PORT={self.worker_base_port}",
                f"export FRONTEND_MODE={self.frontend_mode}",
                f"export FRONTEND_PORT={self.frontend_port}",
                f"export SERVE_STATIC_FRONTEND={self.serve_static_frontend}",
                "",
                "# --- Redis Queue ---",
                f"export REDIS_QUEUE_ENABLED={'true' if self.redis_enabled else 'false'}",
                f"export REDIS_HOST={self.redis_host}",
                f"export REDIS_PORT={self.redis_port}",
                f"export REDIS_DB={self.redis_db}",
                f"export REDIS_BIND={self.redis_bind}",
                "# Set to 'yes' for AOF durability or 'no' for in-memory queue (SQLite remains source of truth):",
                f"export REDIS_APPENDONLY={self.redis_appendonly}",
                "export REDIS_PASSWORD=CHANGE_ME_REDIS_PASSWORD",
                f"export SQLITE_QUEUE_FALLBACK={'true' if self.sqlite_queue_fallback else 'false'}",
                "",
                "# --- Engines, Ingest & Logs ---",
                f"export TIANSHU_ENABLED_ENGINES={self.enabled_engines}",
                "# Comma-separated absolute directories allowed for zero-copy local submission (empty = disabled):",
                f"export ALLOWED_LOCAL_INPUT_ROOTS={self.allowed_local_input_roots}",
                f"export LOG_ROTATE_MAX_BYTES={self.log_rotate_max_bytes}",
                "# export JWT_SECRET_KEY=CHANGE_ME_JWT_SECRET",
                f"export JWT_EXPIRE_MINUTES={self.jwt_expire_minutes}",
                "",
                "# --- Storage & Lifecycle (Externalized) ---",
                f"export MINERU_STORAGE_TOOLS={self.mineru_storage_tools}",
                f"export MINERU_STORAGE_PYTHON={self.mineru_storage_python}",
                "# Uncomment to enable managed PDF/result lifecycle archiving:",
                f"# export MINERU_PDF_LEDGER={self.mineru_pdf_ledger or '/path/to/pdf_ledger.sqlite'}",
                f"# export MINERU_STORAGE_DIR={self.data_root}/{self.instance_id}/storage",
                f"# export MINERU_STORAGE_CONFIG={self.data_root}/{self.instance_id}/runtime_config/storage.json",
                f"# export STORAGE_REMOTE_PREFIX={self.storage_remote_prefix or 'ceph:mineru-archive/prod'}",
                f"# export STORAGE_RCLONE_BWLIMIT={self.storage_rclone_bwlimit or '50M'}",
                f"export RUSTFS_ENABLED={'true' if self.rustfs_enabled else 'false'}",
                "",
                "# --- Scheduler & PDF Split ---",
                f"export PDF_SPLIT_ENABLED={'true' if self.pdf_split_enabled else 'false'}",
                f"export PDF_SPLIT_THRESHOLD_PAGES={self.pdf_split_threshold_pages}",
                f"export PDF_SPLIT_CHUNK_SIZE={self.pdf_split_chunk_size}",
                f"export SCHEDULER_MONITOR_INTERVAL={self.scheduler_monitor_interval}",
                f"export SCHEDULER_STALE_TIMEOUT={self.scheduler_stale_timeout}",
                f"export SCHEDULER_CLEANUP_DAYS={self.scheduler_cleanup_days}",
                f"export SCHEDULER_ORPHAN_RECOVERY_APPLY={'true' if self.scheduler_orphan_recovery_apply else 'false'}",
                f"export MIN_FREE_DISK_GB={self.min_free_disk_gb}",
                "",
            ]
        )


def load_config(
    environ: Optional[Mapping[str, str]] = None,
    *,
    project_root: Optional[Path] = None,
    toml_path: Optional[Path] = None,
    env_file: Optional[Path] = None,
) -> TianshuConfig:
    """Convenience wrapper for TianshuConfig.load()."""
    return TianshuConfig.load(
        environ=environ,
        project_root=project_root,
        toml_path=toml_path,
        env_file=env_file,
    )
