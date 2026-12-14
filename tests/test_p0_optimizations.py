"""P0 optimization tests: healthz, queue stats, pause/resume Redis sync, static UI, lazy engines, and tianshu.sh."""

import asyncio
import json
import os
import subprocess
import sys
from pathlib import Path

from fastapi.testclient import TestClient

REPO = Path(__file__).resolve().parents[1]
BACKEND = REPO / "backend"
SCRIPT = REPO / "scripts" / "tianshu.sh"
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))


class FakeRedisQueue:
    def __init__(self, *, available: bool = True, fail_enqueue: bool = False):
        self.available = available
        self.fail_enqueue = fail_enqueue
        self.pending: dict[str, int] = {}
        self.removed: list[str] = []

    def is_available(self) -> bool:
        return self.available

    def enqueue(self, task_id: str, priority: int = 0, task_data=None) -> bool:
        if self.fail_enqueue:
            return False
        self.pending[task_id] = priority
        return True

    def remove_pending(self, task_id: str) -> bool:
        self.removed.append(task_id)
        return self.pending.pop(task_id, None) is not None


def test_split_queue_stats_excludes_redis_metadata_and_handles_error_strings():
    import api_server

    raw = {
        "pending": 5,
        "processing": 2,
        "completed": 100,
        "failed": 3,
        "_redis_enabled": True,
        "_redis_pending": 5,
        "_redis_processing": 2,
        "_redis_error": "connection refused",
    }
    counts, redis_meta = api_server._split_queue_stats(raw)
    assert counts == {"pending": 5, "processing": 2, "completed": 100, "failed": 3}
    assert sum(counts.values()) == 110
    assert redis_meta == {
        "enabled": True,
        "pending": 5,
        "processing": 2,
        "error": "connection refused",
    }


def test_queue_stats_cache_and_invalidation(monkeypatch):
    import api_server

    calls = 0

    class CountingDB:
        @staticmethod
        def get_queue_stats():
            nonlocal calls
            calls += 1
            return {"pending": calls, "_redis_enabled": True, "_redis_pending": calls}

    monkeypatch.setenv("QUEUE_STATS_CACHE_TTL_SECONDS", "10")
    monkeypatch.setattr(api_server, "db", CountingDB())
    api_server._invalidate_queue_stats_cache()

    first = api_server._get_cached_queue_stats()
    second = api_server._get_cached_queue_stats()
    assert calls == 1
    assert first == second

    api_server._invalidate_queue_stats_cache()
    third = api_server._get_cached_queue_stats()
    assert calls == 2
    assert third["pending"] == 2


def test_healthz_lightweight_db_and_redis_checks(monkeypatch):
    import api_server

    class HealthyDB:
        @staticmethod
        def ping():
            return True

    monkeypatch.setattr(api_server, "db", HealthyDB())
    monkeypatch.setenv("REDIS_QUEUE_ENABLED", "false")
    res = api_server.healthz_check()
    assert res["status"] == "ok"
    assert res["database"] == "connected"
    assert res["redis"] == "disabled"

    monkeypatch.setenv("REDIS_QUEUE_ENABLED", "true")
    monkeypatch.setenv("SQLITE_QUEUE_FALLBACK", "false")
    monkeypatch.setattr(api_server, "REDIS_QUEUE_AVAILABLE", True)
    monkeypatch.setattr(api_server, "get_redis_queue", lambda: FakeRedisQueue(available=False))
    unhealthy = api_server.healthz_check()
    assert unhealthy.status_code == 503

    monkeypatch.setattr(api_server, "get_redis_queue", lambda: FakeRedisQueue(available=True))
    res_redis = api_server.healthz_check()
    assert res_redis["status"] == "ok"
    assert res_redis["redis"] == "connected"


def test_list_tasks_excludes_data_and_filters_top_level_vs_children(monkeypatch, tmp_path):
    import api_server
    from auth import User
    from task_db import TaskDB

    task_db = TaskDB(str(tmp_path / "tasks.db"))
    monkeypatch.setattr(api_server, "db", task_db)

    with task_db.get_cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO tasks (task_id, file_name, status, backend, user_id, data, is_parent, parent_task_id)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            ("parent-1", "book.pdf", "processing", "hybrid-auto-engine", "u1", '{"huge": "payload"}', 1, None),
        )
        cursor.execute(
            """
            INSERT INTO tasks (task_id, file_name, status, backend, user_id, data, is_parent, parent_task_id)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            ("child-1", "book_part1.pdf", "pending", "hybrid-auto-engine", "u1", '{"huge": "child"}', 0, "parent-1"),
        )

    admin = User(
        user_id="admin-1",
        username="admin",
        email="admin@tianshu.org",
        role="admin",
        created_at="2026-01-01T00:00:00",
    )

    top_only = api_server.list_tasks(
        status=None,
        limit=100,
        page=1,
        page_size=20,
        backend=None,
        search=None,
        top_level_only=True,
        parent_task_id=None,
        current_user=admin,
    )
    assert top_only["total"] == 1
    assert [t["task_id"] for t in top_only["tasks"]] == ["parent-1"]
    assert "data" not in top_only["tasks"][0]

    all_rows = api_server.list_tasks(
        status=None,
        limit=100,
        page=1,
        page_size=20,
        backend=None,
        search=None,
        top_level_only=False,
        parent_task_id=None,
        current_user=admin,
    )
    assert all_rows["total"] == 2
    assert all("data" not in t for t in all_rows["tasks"])

    children_only = api_server.list_tasks(
        status=None,
        limit=100,
        page=1,
        page_size=20,
        backend=None,
        search=None,
        top_level_only=True,
        parent_task_id="parent-1",
        current_user=admin,
    )
    assert children_only["total"] == 1
    assert [t["task_id"] for t in children_only["tasks"]] == ["child-1"]


def test_pause_and_resume_sync_with_redis_and_parent_children(monkeypatch, tmp_path):
    import task_db as task_db_module
    from task_db import TaskDB

    db = TaskDB(str(tmp_path / "tasks.db"))
    fake_redis = FakeRedisQueue()
    monkeypatch.setattr(task_db_module, "REDIS_QUEUE_AVAILABLE", True)
    monkeypatch.setattr(task_db_module, "get_redis_queue", lambda: fake_redis)
    monkeypatch.setenv("SQLITE_QUEUE_FALLBACK", "false")

    with db.get_cursor() as cursor:
        cursor.execute(
            "INSERT INTO tasks (task_id, file_name, status, priority, backend, is_parent) VALUES (?, ?, ?, ?, ?, ?)",
            ("p1", "big.pdf", "processing", 5, "hybrid-auto-engine", 1),
        )
        cursor.execute(
            "INSERT INTO tasks (task_id, file_name, status, priority, backend, parent_task_id) VALUES (?, ?, ?, ?, ?, ?)",
            ("c1", "big_1.pdf", "pending", 5, "hybrid-auto-engine", "p1"),
        )
        cursor.execute(
            "INSERT INTO tasks (task_id, file_name, status, priority, backend, parent_task_id) VALUES (?, ?, ?, ?, ?, ?)",
            ("c2", "big_2.pdf", "completed", 5, "hybrid-auto-engine", "p1"),
        )
    fake_redis.pending["c1"] = 5

    assert db.pause_task("p1") is True
    assert db.get_task("c1")["status"] == "paused"
    assert db.get_task("c2")["status"] == "completed"
    assert "c1" not in fake_redis.pending
    assert "c1" in fake_redis.removed

    # Simulate Redis enqueue failure under strict mode: SQLite must roll back to paused.
    fake_redis.fail_enqueue = True
    assert db.resume_task("p1") is False
    assert db.get_task("c1")["status"] == "paused"

    # When Redis accepts enqueue, task resumes and returns to Redis queue.
    fake_redis.fail_enqueue = False
    assert db.resume_task("p1") is True
    assert db.get_task("c1")["status"] == "pending"
    assert fake_redis.pending["c1"] == 5


def test_static_frontend_serving_preserves_json_root_and_api_404(monkeypatch, tmp_path):
    import api_server

    dist = tmp_path / "dist"
    (dist / "assets").mkdir(parents=True)
    (dist / "index.html").write_text("<!doctype html><html><body>Tianshu UI</body></html>", encoding="utf-8")
    (dist / "assets" / "app.js").write_text("console.log('ok');", encoding="utf-8")

    monkeypatch.setenv("SERVE_STATIC_FRONTEND", "true")
    monkeypatch.setenv("FRONTEND_DIST_DIR", str(dist))

    # Direct async call (without Request) still returns JSON metadata
    direct = asyncio.run(api_server.root())
    assert direct["service"] == "MinerU Tianshu"

    client = TestClient(api_server.app)
    r_json = client.get("/", headers={"Accept": "application/json"})
    assert r_json.status_code == 200
    assert r_json.json()["service"] == "MinerU Tianshu"

    r_html = client.get("/", headers={"Accept": "text/html"})
    assert r_html.status_code == 200
    assert "Tianshu UI" in r_html.text

    r_spa = client.get("/tasks/123")
    assert r_spa.status_code == 200
    assert "Tianshu UI" in r_spa.text

    r_asset = client.get("/assets/app.js")
    assert r_asset.status_code == 200
    assert "console.log('ok')" in r_asset.text

    r_api_404 = client.get("/api/v1/does-not-exist")
    assert r_api_404.status_code == 404


def test_worker_parse_enabled_engines_defaults_to_mineru():
    import litserve_worker

    assert litserve_worker.parse_enabled_engines("mineru") == {"mineru"}
    assert litserve_worker.parse_enabled_engines("mineru, watermark") == {"mineru", "watermark"}
    assert "paddleocr" in litserve_worker.parse_enabled_engines("all")
    assert "audio" in litserve_worker.parse_enabled_engines("*")


def test_tianshu_sh_env_overrides_config_show_rotation_and_healthz(tmp_path):
    runtime = tmp_path / "runtime"
    runtime.mkdir()
    (runtime / "tianshu.env").write_text(
        "\n".join(
            [
                f"export DATA_ROOT={tmp_path / 'data'}",
                f"export VLLM_MODEL_PATH={tmp_path / 'model'}",
                "export REDIS_PORT=6389",
                "export REDIS_PASSWORD=custompass",
                "export TIANSHU_ENABLED_ENGINES=mineru,watermark",
                "export API_PORT=8123",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    env = dict(os.environ)
    for key in (
        "DATA_ROOT",
        "VLLM_MODEL_PATH",
        "REDIS_PORT",
        "REDIS_PASSWORD",
        "TIANSHU_ENABLED_ENGINES",
        "API_PORT",
        "MINERU_PDF_LEDGER",
        "MINERU_STORAGE_DIR",
    ):
        env.pop(key, None)
    env.update(
        TIANSHU_INSTANCE_ID="p0-test",
        RUNTIME_CONFIG_DIR=str(runtime),
        PYTHON_BIN=sys.executable,
    )

    res = subprocess.run(
        ["bash", str(SCRIPT), "config", "show", "--json"],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    cfg = json.loads(res.stdout)
    assert cfg["data_root"] == str(tmp_path / "data")
    assert cfg["vllm_model_path"] == str(tmp_path / "model")
    assert cfg["redis_port"] == 6389
    assert cfg["enabled_engines"] == "mineru,watermark"
    assert cfg["api_port"] == 8123

    # Test rotate_log_if_large preserves old log instead of truncating
    log_file = tmp_path / "api.log"
    log_file.write_bytes(b"x" * 2048)
    rot = subprocess.run(
        [
            "bash",
            "-c",
            'TIANSHU_SH_SOURCE_ONLY=1 source "$1"; LOG_ROTATE_MAX_BYTES=1024 rotate_log_if_large "$2"',
            "test",
            str(SCRIPT),
            str(log_file),
        ],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert rot.returncode == 0
    assert not log_file.exists()
    rotated = list(tmp_path.glob("api.log.*"))
    assert len(rotated) == 1 and rotated[0].stat().st_size == 2048

    # Test api_http_ready rejects 503 without falling back to /docs, but falls back on 404
    probe_script = """
TIANSHU_SH_SOURCE_ONLY=1 source "$1"
curl() {
  case "$*" in
    *"-w %{http_code}"*) echo "$MOCK_CODE"; return 0 ;;
    *"/api/v1/healthz"*) [ "$MOCK_CODE" = "200" ] && return 0 || return 22 ;;
    *"/docs"*) return 0 ;;
  esac
}
MOCK_CODE=200 api_http_ready 8001 || exit 10
MOCK_CODE=503 api_http_ready 8001 && exit 11
MOCK_CODE=404 api_http_ready 8001 || exit 12
"""
    probe = subprocess.run(
        ["bash", "-c", probe_script, "test", str(SCRIPT)],
        env=env,
        capture_output=True,
        text=True,
    )
    assert probe.returncode == 0, probe.stdout + probe.stderr
