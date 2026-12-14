"""P2 architecture tests: modular Python ops control plane, repository abstraction, and tianshu.sh delegation."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
BACKEND = REPO / "backend"
SCRIPT = REPO / "scripts" / "tianshu.sh"
ENV_EXAMPLE = REPO / "config" / "tianshu.env.example"

if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))

from ops import (  # noqa: E402
    BackoffPolicy,
    PortAllocationError,
    PortAllocator,
    ProcessInspector,
    SupervisorLock,
    SupervisorLockError,
    SupervisorTarget,
    TianshuConfig,
    UnifiedSupervisor,
    parse_env_file,
    rotate_log_if_large,
)
from redis_queue import RedisTaskQueue  # noqa: E402
from repositories import (  # noqa: E402
    CATALOG_TOOLS_REQUIRED_COLUMNS,
    POSTGRES_SCHEMA_STATEMENTS,
    BatchRepository,
    MergeRepositoryProtocol,
    QueueCoordinatorProtocol,
    SQLiteTaskRepository,
    TaskRepositoryProtocol,
    create_repository,
    render_postgres_ddl,
    verify_catalog_tools_contract,
)


def _make_fake_proc(
    proc_root: Path,
    pid: int,
    *,
    state: str = "S",
    argv: list[str],
    uid: int | None = None,
    environ: dict[str, str] | None = None,
    start_time: int | None = None,
) -> None:
    pdir = proc_root / str(pid)
    pdir.mkdir(parents=True, exist_ok=True)
    effective_uid = os.getuid() if uid is None else uid
    (pdir / "status").write_text(
        f"Name:\ttest\nState:\t{state} (test)\nUid:\t{effective_uid}\t{effective_uid}\t{effective_uid}\t{effective_uid}\n",
        encoding="utf-8",
    )
    (pdir / "cmdline").write_bytes(b"\0".join(a.encode() for a in argv) + b"\0")
    env_map = environ or {}
    (pdir / "environ").write_bytes(
        b"\0".join(f"{k}={v}".encode() for k, v in env_map.items()) + (b"\0" if env_map else b"")
    )
    st = pid * 100 if start_time is None else start_time
    (pdir / "stat").write_text(
        f"{pid} (test proc) {state} " + " ".join(["0"] * 18) + f" {st}\n",
        encoding="utf-8",
    )


# ---------------------------------------------------------------------------
# 1. TianshuConfig layering, externalized settings, redaction & validation
# ---------------------------------------------------------------------------


def test_config_layering_explicit_env_beats_env_file_beats_toml(tmp_path: Path) -> None:
    toml_file = tmp_path / "tianshu.toml"
    toml_file.write_text(
        "\n".join(
            [
                "[env]",
                f'DATA_ROOT = "{tmp_path / "toml-data"}"',
                'API_PORT = 8200',
                'REDIS_PORT = 6380',
                'REDIS_APPENDONLY = "yes"',
                'STORAGE_REMOTE_PREFIX = "ceph:toml-prefix"',
                'STORAGE_RCLONE_BWLIMIT = "25M"',
                'TIANSHU_ENABLED_ENGINES = "mineru,watermark"',
                'ALLOWED_LOCAL_INPUT_ROOTS = "/srv/input_a,/srv/input_b"',
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    runtime_dir = tmp_path / "runtime_config"
    runtime_dir.mkdir()
    env_file = runtime_dir / "tianshu.env"
    env_file.write_text(
        "\n".join(
            [
                f"export DATA_ROOT={tmp_path / 'env-data'}",
                "export API_PORT=8210",
                "export STORAGE_REMOTE_PREFIX=ceph:env-prefix",
                "export REDIS_PASSWORD=super-secret-redis",
                "export JWT_SECRET_KEY=super-secret-jwt",
                "export DATABASE_URL=postgresql://tsuser:topsecret@127.0.0.1:5432/tianshu",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    cfg = TianshuConfig.load(
        environ={
            "TIANSHU_INSTANCE_ID": "p2-inst",
            "RUNTIME_CONFIG_DIR": str(runtime_dir),
            "API_PORT": "8222",
            "STORAGE_RCLONE_BWLIMIT": "80M",
        },
        project_root=tmp_path,
        toml_path=toml_file,
    )

    # Explicit env wins over tianshu.env and tianshu.toml
    assert cfg.api_port == 8222
    assert cfg.storage_rclone_bwlimit == "80M"
    # tianshu.env wins over tianshu.toml
    assert cfg.data_root == str(tmp_path / "env-data")
    assert cfg.storage_remote_prefix == "ceph:env-prefix"
    # tianshu.toml fills remaining keys
    assert cfg.redis_port == 6380
    assert cfg.redis_appendonly == "yes"
    assert cfg.enabled_engines == "mineru,watermark"
    assert cfg.allowed_local_roots_list == ["/srv/input_a", "/srv/input_b"]

    redacted = cfg.to_dict(redact_secrets=True)
    assert redacted["redis_password"] == "***"
    assert redacted["jwt_secret_key"] == "***"
    assert "topsecret" not in redacted["database_url"]
    assert "tsuser:***@" in redacted["database_url"]
    assert redacted["data_root"] == str(tmp_path / "env-data")
    assert redacted["api_port"] == 8222

    unredacted = cfg.to_dict(redact_secrets=False)
    assert unredacted["redis_password"] == "super-secret-redis"
    assert unredacted["jwt_secret_key"] == "super-secret-jwt"
    assert "topsecret" in unredacted["database_url"]


def test_config_validate_catches_invalid_values_and_accepts_valid(tmp_path: Path) -> None:
    bad = TianshuConfig.load(
        environ={
            "TIANSHU_INSTANCE_ID": "bad-inst",
            "MINERU_ACTIVE_INSTANCE_INDICES": "0,0",
            "REDIS_APPENDONLY": "maybe",
            "FRONTEND_MODE": "invalid",
            "API_PORT": "99999",
            "ALLOWED_LOCAL_INPUT_ROOTS": "relative/path",
            "LOG_ROTATE_MAX_BYTES": "-1",
        },
        project_root=tmp_path,
    )
    res_bad = bad.validate(check_filesystem=False)
    assert res_bad.ok is False
    assert any("重复" in e for e in res_bad.errors)
    assert any("REDIS_APPENDONLY" in e for e in res_bad.errors)
    assert any("FRONTEND_MODE" in e for e in res_bad.errors)
    assert any("api_port" in e for e in res_bad.errors)
    assert any("ALLOWED_LOCAL_INPUT_ROOTS" in e for e in res_bad.errors)
    assert any("LOG_ROTATE_MAX_BYTES" in e for e in res_bad.errors)

    model_dir = tmp_path / "model"
    model_dir.mkdir()
    fake_vllm = tmp_path / "vllm"
    fake_vllm.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_vllm.chmod(0o755)
    dist_dir = tmp_path / "frontend" / "dist"
    dist_dir.mkdir(parents=True)
    (dist_dir / "index.html").write_text("<html></html>", encoding="utf-8")

    good = TianshuConfig.load(
        environ={
            "TIANSHU_INSTANCE_ID": "good-inst",
            "PYTHON_BIN": sys.executable,
            "VLLM_BIN": str(fake_vllm),
            "VLLM_MODEL_PATH": str(model_dir),
            "FRONTEND_DIST_DIR": str(dist_dir),
            "MINERU_ACTIVE_INSTANCE_INDICES": "0,1",
            "REDIS_APPENDONLY": "no",
        },
        project_root=tmp_path,
    )
    res_good = good.validate(check_filesystem=True)
    assert res_good.ok is True, res_good.errors
    assert res_good.errors == []


def test_env_template_and_config_example_are_portable_and_parseable(tmp_path: Path) -> None:
    assert ENV_EXAMPLE.is_file()
    parsed_example = parse_env_file(ENV_EXAMPLE)
    for key in (
        "DATA_ROOT",
        "VLLM_MODEL_PATH",
        "MINERU_STORAGE_TOOLS",
        "REDIS_APPENDONLY",
        "TIANSHU_ENABLED_ENGINES",
        "API_PORT",
    ):
        assert key in parsed_example

    rendered = TianshuConfig.load(environ={"TIANSHU_INSTANCE_ID": "tpl-test"}, project_root=tmp_path).render_env_template()
    tpl_path = tmp_path / "rendered.env"
    tpl_path.write_text(rendered, encoding="utf-8")
    parsed_tpl = parse_env_file(tpl_path)
    assert parsed_tpl["TIANSHU_INSTANCE_ID"] == "tpl-test"
    assert "STORAGE_REMOTE_PREFIX" in rendered
    assert "STORAGE_RCLONE_BWLIMIT" in rendered
    assert "ALLOWED_LOCAL_INPUT_ROOTS" in rendered
    assert "REDIS_APPENDONLY" in rendered


# ---------------------------------------------------------------------------
# 2. Process inspection, port allocation, and log rotation
# ---------------------------------------------------------------------------


def test_process_inspector_identity_zombie_port_and_ownership(tmp_path: Path) -> None:
    proc_root = tmp_path / "proc"
    inst_dir = str(tmp_path / "inst")
    env_ok = {
        "INSTANCE_ID": "p2-inst",
        "DATABASE_PATH": f"{inst_dir}/mineru_tianshu.db",
        "OUTPUT_PATH": f"{inst_dir}/mineru_outputs",
        "API_PORT": "8011",
    }

    _make_fake_proc(proc_root, 1001, state="S", argv=["/env/python", "litserve_worker.py", "--port", "8103"], environ=env_ok)
    _make_fake_proc(proc_root, 1002, state="Z", argv=["/env/python", "litserve_worker.py", "--port", "8103"], environ=env_ok)
    _make_fake_proc(proc_root, 1003, state="S", argv=["/env/python", "litserve_worker.py", "--port", "8104"], environ=env_ok)
    _make_fake_proc(proc_root, 1004, state="S", argv=["/env/python", "api_server.py"], uid=os.getuid() + 1000, environ=env_ok)

    insp = ProcessInspector(proc_root=proc_root)
    assert insp.pid_matches(1001, r"python.*litserve_worker\.py", expected_port=8103) is True
    assert insp.pid_matches(1002, r"python.*litserve_worker\.py", expected_port=8103) is False  # zombie
    assert insp.pid_matches(1003, r"python.*litserve_worker\.py", expected_port=8103) is False  # wrong port
    assert insp.pid_identity_matches(1001, "100100") is True
    assert insp.pid_identity_matches(1001, "999999") is False
    assert insp.pid_identity_matches(1002, "100200") is False  # zombie

    pid_file = tmp_path / "worker_2.pid"
    pid_file.write_text("1001\n", encoding="utf-8")
    assert (
        insp.pid_file_owns_instance(
            pid_file,
            r"python.*litserve_worker\.py",
            instance_id="p2-inst",
            database_path=env_ok["DATABASE_PATH"],
            output_path=env_ok["OUTPUT_PATH"],
            expected_port=8103,
        )
        == 1001
    )

    # Foreign UID process must be rejected
    assert (
        insp.owns_instance_data(
            1004,
            instance_id="p2-inst",
            database_path=env_ok["DATABASE_PATH"],
            output_path=env_ok["OUTPUT_PATH"],
        )
        is False
    )


def test_port_allocator_skips_busy_and_reserved_and_protects_dependents(tmp_path: Path) -> None:
    cfg = TianshuConfig.load(
        environ={
            "TIANSHU_INSTANCE_ID": "port-inst",
            "API_PORT": "8000",
            "MCP_PORT": "8002",
            "FRONTEND_PORT": "8003",
            "REDIS_PORT": "6379",
            "VLLM_BASE_PORT": "30025",
            "WORKER_BASE_PORT": "8101",
            "MINERU_ACTIVE_INSTANCE_INDICES": "0,1",
        },
        project_root=tmp_path,
    )

    # 8000 and 8001 busy, 8002=MCP, 8003=Frontend -> selects 8004
    selected = PortAllocator.select_api_port(cfg, port_in_use_fn=lambda p: p in {8000, 8001})
    assert selected == 8004

    # Persist and reload record atomically
    PortAllocator.save_api_port_record(tmp_path, 8000, selected)
    assert PortAllocator.load_api_port_record(tmp_path) == (8000, 8004)

    # Refuse to relocate when live dependents exist
    with pytest.raises(PortAllocationError, match="依赖组件"):
        PortAllocator.select_api_port(
            cfg,
            port_in_use_fn=lambda p: p == 8000,
            has_live_dependents=True,
        )

    # API_PORT_AUTO=false rejects busy port
    cfg.api_port_auto = False
    with pytest.raises(PortAllocationError, match="API_PORT_AUTO=false"):
        PortAllocator.select_api_port(cfg, port_in_use_fn=lambda p: p == 8000)

    # Static conflict detection
    cfg_conflict = TianshuConfig.load(
        environ={"TIANSHU_INSTANCE_ID": "conf", "API_PORT": "8002", "MCP_PORT": "8002"},
        project_root=tmp_path,
    )
    conflicts = PortAllocator.find_static_conflicts(cfg_conflict)
    assert len(conflicts) == 1
    assert "8002" in conflicts[0]


def test_rotate_log_if_large_preserves_content_and_limits_backups(tmp_path: Path) -> None:
    log_file = tmp_path / "api.log"
    log_file.write_bytes(b"A" * 2048)

    # Disabled when max_bytes == 0
    assert rotate_log_if_large(log_file, max_bytes=0) is None
    assert log_file.exists()

    # Rotates preserving full bytes
    first = rotate_log_if_large(log_file, max_bytes=1024, timestamp="20261214_120000")
    assert first is not None
    assert first.read_bytes() == b"A" * 2048
    assert not log_file.exists()

    # Same-second collision creates distinct suffixed archive
    log_file.write_bytes(b"B" * 2048)
    second = rotate_log_if_large(log_file, max_bytes=1024, timestamp="20261214_120000")
    assert second is not None and second != first
    assert second.read_bytes() == b"B" * 2048


# ---------------------------------------------------------------------------
# 3. UnifiedSupervisor: single lock, drain awareness, backoff & dry-run
# ---------------------------------------------------------------------------


def test_supervisor_lock_prevents_dual_supervision(tmp_path: Path) -> None:
    lock_path = tmp_path / "supervisor.lock"
    lock1 = SupervisorLock(lock_path, mode="unified")
    lock2 = SupervisorLock(lock_path, mode="watchdog")

    with lock1:
        assert lock1.is_held
        with pytest.raises(SupervisorLockError):
            lock2.acquire()

    # Re-acquirable after release
    with lock2:
        assert lock2.is_held


def test_unified_supervisor_drain_threshold_backoff_and_dry_run(tmp_path: Path) -> None:
    cfg = TianshuConfig.load(
        environ={"TIANSHU_INSTANCE_ID": "sup-test", "WORKER_RUNTIME_DIR": str(tmp_path)},
        project_root=tmp_path,
    )
    now = [100.0]

    def clock() -> float:
        return now[0]

    drain_marker = tmp_path / "worker_0.drain"
    drain_marker.touch()

    starts: list[str] = []
    stops: list[str] = []
    health_ok = [False]
    start_succeeds = [False]

    targets = [
        SupervisorTarget(
            name="worker-0",
            kind="worker",
            drain_file=drain_marker,
            is_alive=lambda: False,
            start=lambda: starts.append("worker-0") or True,
        ),
        SupervisorTarget(
            name="api",
            kind="api",
            health_failure_threshold=2,
            is_alive=lambda: True,
            health_check=lambda: health_ok[0],
            stop=lambda: stops.append("api") or True,
            start=lambda: (starts.append("api"), start_succeeds[0])[1],
        ),
    ]

    sup = UnifiedSupervisor(
        cfg,
        targets=targets,
        backoff=BackoffPolicy(initial_seconds=2.0, max_seconds=16.0, multiplier=2.0, reset_after_healthy_seconds=30.0),
        clock=clock,
        sleep_fn=lambda _: None,
        lock_path=tmp_path / "supervisor.lock",
    )

    # Pass 1: worker-0 skipped due to drain; api fails 1/2 -> degraded, no restart yet
    ev1 = {e.target: e for e in sup.reconcile_once()}
    assert ev1["worker-0"].action == "skip_draining"
    assert ev1["api"].action == "health_degraded"
    assert starts == []

    # Pass 2: api fails 2/2 -> stop + start attempted, fails -> backoff 2s
    now[0] += 5.0
    ev2 = {e.target: e for e in sup.reconcile_once()}
    assert ev2["api"].action == "restart_failed"
    assert ev2["api"].backoff_seconds == 2.0
    assert stops == ["api"]
    assert starts == ["api"]

    # Pass 3: during backoff window -> backoff_wait (no extra restart)
    now[0] += 1.0
    ev3 = {e.target: e for e in sup.reconcile_once()}
    assert ev3["api"].action == "backoff_wait"
    assert len(starts) == 1

    # Pass 4: after backoff expires, start succeeds immediately on retry
    now[0] += 2.0
    start_succeeds[0] = True
    ev4 = {e.target: e for e in sup.reconcile_once()}
    assert ev4["api"].action == "restarted"
    assert len(starts) == 2

    # Dry-run never mutates or invokes start()
    dry_starts: list[str] = []
    dry_sup = UnifiedSupervisor(
        cfg,
        targets=[
            SupervisorTarget(
                name="scheduler",
                kind="control",
                is_alive=lambda: False,
                start=lambda: dry_starts.append("scheduler") or True,
            )
        ],
        dry_run=True,
        clock=clock,
        sleep_fn=lambda _: None,
    )
    dry_events = dry_sup.run(max_cycles=1, poll_interval=0.0)
    assert dry_events[0].action == "would_restart"
    assert dry_starts == []


# ---------------------------------------------------------------------------
# 4. Repository Abstraction & PostgreSQL Readiness
# ---------------------------------------------------------------------------


def test_sqlite_adapter_conforms_to_protocols_and_wraps_task_db(tmp_path: Path) -> None:
    db_file = tmp_path / "tasks.db"
    repo = create_repository(f"sqlite:///{db_file}")

    assert isinstance(repo, SQLiteTaskRepository)
    assert isinstance(repo, TaskRepositoryProtocol)
    assert isinstance(repo, MergeRepositoryProtocol)
    assert repo.ping() is True

    created = repo.create_task(
        file_name="sample.pdf",
        file_path=str(tmp_path / "sample.pdf"),
        backend="hybrid-auto-engine",
        priority=5,
        user_id="u-1",
    )
    task_id = created["task_id"]
    fetched = repo.get_task(task_id)
    assert fetched is not None
    assert fetched["file_name"] == "sample.pdf"
    assert fetched["status"] == "pending"

    stats = repo.get_queue_stats()
    assert stats["pending"] >= 1
    assert repo.storage_health()["level"] in {"ok", "warning", "critical"}


def test_queue_coordinator_protocol_matches_redis_task_queue() -> None:
    for method in (
        "is_available",
        "enqueue",
        "claim",
        "dequeue",
        "remove_pending",
        "complete",
        "fail",
        "heartbeat",
        "get_stats",
        "set_claim_maintenance",
        "clear_claim_maintenance",
        "is_claim_maintenance",
    ):
        assert hasattr(RedisTaskQueue, method)
    q = RedisTaskQueue.__new__(RedisTaskQueue)
    assert isinstance(q, QueueCoordinatorProtocol)


def test_postgres_schema_ddl_catalog_tools_contract_and_factory(tmp_path: Path) -> None:
    ddl = render_postgres_ddl()
    assert BatchRepository is not None
    assert len(POSTGRES_SCHEMA_STATEMENTS) >= 10
    assert "CREATE TABLE IF NOT EXISTS batches" in ddl
    assert "status TEXT NOT NULL DEFAULT 'active'" in ddl
    assert "CREATE TABLE IF NOT EXISTS tasks" in ddl
    assert "CREATE OR REPLACE VIEW catalog_tools_tasks_v" in ddl
    assert "idx_tasks_batch_status" in ddl
    assert "idx_task_dedup" in ddl
    assert verify_catalog_tools_contract(ddl) is True
    for col in CATALOG_TOOLS_REQUIRED_COLUMNS:
        assert col in ddl

    assert verify_catalog_tools_contract("CREATE TABLE tasks (task_id TEXT, status TEXT);") is False

    # Default factory -> SQLite
    repo_plain = create_repository(str(tmp_path / "plain.db"))
    assert isinstance(repo_plain, SQLiteTaskRepository)

    # PostgreSQL URL raises clear NotImplementedError pointing to DDL
    with pytest.raises(NotImplementedError, match="render_postgres_ddl"):
        create_repository("postgresql://user:pass@127.0.0.1:5432/tianshu")

    # Unknown scheme raises ValueError
    with pytest.raises(ValueError, match="Unsupported repository backend URL scheme"):
        create_repository("mysql://user:pass@127.0.0.1:3306/tianshu")


# ---------------------------------------------------------------------------
# 5. CLI (`python -m ops.cli`) & scripts/tianshu.sh Delegation
# ---------------------------------------------------------------------------


def test_ops_cli_commands_work_standalone(tmp_path: Path) -> None:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(BACKEND)
    env["TIANSHU_INSTANCE_ID"] = "cli-test"
    env["DATA_ROOT"] = str(tmp_path / "data")
    env["RUNTIME_CONFIG_DIR"] = str(tmp_path / "runtime")
    env["WORKER_RUNTIME_DIR"] = str(tmp_path / "worker_rt")
    env["API_PORT"] = "8155"
    env["REDIS_APPENDONLY"] = "yes"
    env["ALLOWED_LOCAL_INPUT_ROOTS"] = str(tmp_path)

    # config show --json
    r_show = subprocess.run(
        [sys.executable, "-m", "ops.cli", "config", "show", "--json"],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    cfg_json = json.loads(r_show.stdout)
    assert cfg_json["instance_id"] == "cli-test"
    assert cfg_json["api_port"] == 8155
    assert cfg_json["redis_appendonly"] == "yes"
    assert cfg_json["allowed_local_input_roots"] == str(tmp_path)
    assert cfg_json["redis_password"] == "***"

    # config validate --json --no-fs-check
    r_val = subprocess.run(
        [sys.executable, "-m", "ops.cli", "config", "validate", "--json", "--no-fs-check"],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    val_json = json.loads(r_val.stdout)
    assert val_json["ok"] is True

    # config template
    r_tpl = subprocess.run(
        [sys.executable, "-m", "ops.cli", "config", "template"],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "TIANSHU_INSTANCE_ID=cli-test" in r_tpl.stdout
    assert "STORAGE_REMOTE_PREFIX" in r_tpl.stdout

    # ports --json
    r_ports = subprocess.run(
        [sys.executable, "-m", "ops.cli", "ports", "--json"],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    ports_json = json.loads(r_ports.stdout)
    assert ports_json["ok"] is True
    assert ports_json["ports"]["api"] == 8155

    # supervise --dry-run --json
    r_sup = subprocess.run(
        [sys.executable, "-m", "ops.cli", "supervise", "--dry-run", "--json"],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    sup_json = json.loads(r_sup.stdout)
    assert sup_json["dry_run"] is True
    assert sup_json["instance_id"] == "cli-test"
    assert any(t["name"] == "api" for t in sup_json["targets"])
    assert any(t["name"] == "worker-0" for t in sup_json["targets"])


def test_tianshu_sh_config_delegates_and_preserves_fallback(tmp_path: Path) -> None:
    runtime = tmp_path / "runtime"
    runtime.mkdir()
    (runtime / "tianshu.env").write_text(
        "\n".join(
            [
                f"export DATA_ROOT={tmp_path / 'data'}",
                "export API_PORT=8177",
                "export REDIS_PORT=6391",
                "export REDIS_APPENDONLY=yes",
                "export STORAGE_REMOTE_PREFIX=ceph:p2-test",
                "export STORAGE_RCLONE_BWLIMIT=40M",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    env = dict(os.environ)
    for k in (
        "DATA_ROOT",
        "API_PORT",
        "REDIS_PORT",
        "REDIS_APPENDONLY",
        "STORAGE_REMOTE_PREFIX",
        "STORAGE_RCLONE_BWLIMIT",
    ):
        env.pop(k, None)
    env.update(
        TIANSHU_INSTANCE_ID="sh-delegation",
        RUNTIME_CONFIG_DIR=str(runtime),
        PYTHON_BIN=sys.executable,
    )

    # Delegated config show --json
    res = subprocess.run(
        ["bash", str(SCRIPT), "config", "show", "--json"],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    data = json.loads(res.stdout)
    assert data["api_port"] == 8177
    assert data["redis_port"] == 6391
    assert data["redis_appendonly"] == "yes"
    assert data["storage_remote_prefix"] == "ceph:p2-test"
    assert data["storage_rclone_bwlimit"] == "40M"

    # Delegated config template
    tpl = subprocess.run(
        ["bash", str(SCRIPT), "config", "template"],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "TIANSHU_INSTANCE_ID=sh-delegation" in tpl.stdout

    # Delegated config validate --json --no-fs-check
    val = subprocess.run(
        ["bash", str(SCRIPT), "config", "validate", "--json", "--no-fs-check"],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert json.loads(val.stdout)["ok"] is True

    # Fallback when ops/cli.py is absent
    empty_backend = tmp_path / "empty_backend"
    empty_backend.mkdir()
    fb = subprocess.run(
        [
            "bash",
            "-c",
            'TIANSHU_SH_SOURCE_ONLY=1 source "$1"; BACKEND_DIR="$2"; cmd_config show --json',
            "test",
            str(SCRIPT),
            str(empty_backend),
        ],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    fb_data = json.loads(fb.stdout)
    assert fb_data["api_port"] == 8177
    assert fb_data["redis_port"] == 6391
