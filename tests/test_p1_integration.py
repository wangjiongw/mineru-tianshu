"""Wave 2 end-to-end integration tests against the mounted FastAPI `api_server.app`."""

import csv
import io
import sys
import time
from pathlib import Path

from fastapi.testclient import TestClient

REPO = Path(__file__).resolve().parents[1]
BACKEND = REPO / "backend"
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))

import api_server  # noqa: E402
import routes_batches  # noqa: E402
import routes_ingest  # noqa: E402
import routes_workers  # noqa: E402
import task_db as task_db_module  # noqa: E402
from auth import AuthDB, UserRole, create_access_token  # noqa: E402
from auth.dependencies import get_auth_db  # noqa: E402
from auth.models import UserCreate  # noqa: E402
from task_db import TaskDB  # noqa: E402


class FakeIntegrationRedisQueue:
    """In-memory Redis queue double covering enqueue/remove/cancel/workers."""

    def __init__(self):
        self.pending: dict[str, int] = {}
        self.removed: list[str] = []
        self.cancel_requested: list[str] = []
        self.workers: list[dict] = [
            {
                "worker_id": "worker-0",
                "pid": 12345,
                "port": 9001,
                "npu_index": 0,
                "vllm_urls": ["http://127.0.0.1:30000"],
                "state": "busy",
                "current_task_id": "task-live-1",
                "current_file_name": "paper.pdf",
                "pages_per_min": 42.5,
                "updated_at": time.time(),
            }
        ]

    def is_available(self) -> bool:
        return True

    def enqueue(self, task_id: str, priority: int = 0, task_data=None) -> bool:
        self.pending[task_id] = priority
        return True

    def remove_pending(self, task_id: str) -> bool:
        self.removed.append(task_id)
        return self.pending.pop(task_id, None) is not None

    def request_cancel(self, task_id: str) -> bool:
        self.cancel_requested.append(task_id)
        return True

    def list_worker_statuses(self, max_age_seconds: int = 60) -> list[dict]:
        return list(self.workers)


def _setup_mounted_env(tmp_path, monkeypatch):
    db_path = str(tmp_path / "integration.db")
    test_task_db = TaskDB(db_path)
    test_auth_db = AuthDB(db_path)
    upload_dir = tmp_path / "uploads"
    upload_dir.mkdir(parents=True, exist_ok=True)
    worker_runtime_dir = tmp_path / "worker_runtime"
    worker_runtime_dir.mkdir(parents=True, exist_ok=True)

    fake_redis = FakeIntegrationRedisQueue()
    monkeypatch.setattr(api_server, "db", test_task_db)
    monkeypatch.setattr(api_server, "auth_db", test_auth_db)
    monkeypatch.setattr(api_server, "UPLOAD_DIR", upload_dir)
    monkeypatch.setattr(task_db_module, "REDIS_QUEUE_AVAILABLE", True)
    monkeypatch.setattr(task_db_module, "get_redis_queue", lambda: fake_redis)
    monkeypatch.setattr("repositories.batch_repo.REDIS_QUEUE_AVAILABLE", True)
    monkeypatch.setattr("repositories.batch_repo.get_redis_queue", lambda: fake_redis)
    monkeypatch.setattr(routes_workers, "get_redis_queue", lambda: fake_redis)
    monkeypatch.setenv("WORKER_RUNTIME_DIR", str(worker_runtime_dir))
    monkeypatch.setenv("WORKER_COUNT", "2")

    # Snapshot subrouter globals in monkeypatch for automatic teardown restoration,
    # then re-bind cleanly so earlier tests cannot leak stale fake DB bindings.
    monkeypatch.setattr(routes_batches, "_task_db", routes_batches._task_db)
    monkeypatch.setattr(routes_batches, "_batch_repo", routes_batches._batch_repo)
    monkeypatch.setattr(routes_batches, "_invalidate_cache_fn", routes_batches._invalidate_cache_fn)
    monkeypatch.setattr(routes_workers, "_task_db", routes_workers._task_db)
    monkeypatch.setattr(routes_workers, "_invalidate_cache_fn", routes_workers._invalidate_cache_fn)
    monkeypatch.setattr(routes_ingest, "_task_db", routes_ingest._task_db)
    monkeypatch.setattr(routes_ingest, "_upload_dir", routes_ingest._upload_dir)
    monkeypatch.setattr(routes_ingest, "_invalidate_cache_fn", routes_ingest._invalidate_cache_fn)
    api_server._bind_p1_subrouters()

    api_server._invalidate_queue_stats_cache()
    api_server.app.dependency_overrides[get_auth_db] = lambda: test_auth_db

    admin = test_auth_db.get_user_by_username("admin")
    assert admin is not None
    alice = test_auth_db.create_user(
        UserCreate(username="alice_e2e", email="alice_e2e@example.com", password="password123", role=UserRole.USER)
    )
    return test_task_db, test_auth_db, fake_redis, upload_dir, worker_runtime_dir, admin, alice


def test_p1_end_to_end_api_keys_batches_submit_local_workers_cancel_metrics(tmp_path, monkeypatch):
    test_task_db, _auth_db, fake_redis, upload_dir, worker_runtime_dir, admin, alice = _setup_mounted_env(
        tmp_path, monkeypatch
    )
    local_root = tmp_path / "local_input"
    local_root.mkdir(parents=True, exist_ok=True)
    local_pdf = local_root / "report.pdf"
    local_pdf.write_bytes(b"%PDF-1.4\n%local zero-copy payload\n")
    outside_pdf = tmp_path / "outside.pdf"
    outside_pdf.write_bytes(b"%PDF-1.4\n%outside\n")
    monkeypatch.setenv("ALLOWED_LOCAL_INPUT_ROOTS", str(local_root))

    admin_jwt = {"Authorization": f"Bearer {create_access_token(admin.user_id, admin.username, admin.role)}"}
    alice_jwt = {"Authorization": f"Bearer {create_access_token(alice.user_id, alice.username, alice.role)}"}

    try:
        client = TestClient(api_server.app)

        # 1. Create scoped API key via /api/v1/auth/api-keys and verify X-API-Key auth
        key_res = client.post(
            "/api/v1/auth/api-keys",
            json={"name": "e2e-runner", "scopes": ["tasks:submit", "tasks:read"], "expires_days": 30},
            headers=alice_jwt,
        )
        assert key_res.status_code == 201
        raw_key = key_res.json()["api_key"]
        assert raw_key.startswith("ts_")
        api_key_headers = {"X-API-Key": raw_key}

        # 2. Create batch via POST /api/v1/batches using X-API-Key
        batch_res = client.post(
            "/api/v1/batches",
            json={"name": "E2E Batch", "source_root": str(local_root), "default_options": {"lang": "ch"}},
            headers=api_key_headers,
        )
        assert batch_res.status_code == 200
        batch_id = batch_res.json()["batch"]["batch_id"]

        # 3. Upload task via POST /api/v1/tasks/submit with batch_id
        upload_res = client.post(
            "/api/v1/tasks/submit",
            data={"backend": "pipeline", "lang": "en", "method": "auto", "batch_id": batch_id},
            files={"file": ("uploaded.pdf", b"%PDF-1.4\n%uploaded\n", "application/pdf")},
            headers=api_key_headers,
        )
        assert upload_res.status_code == 200
        upload_body = upload_res.json()
        assert upload_body["success"] is True
        assert upload_body["batch_id"] == batch_id
        uploaded_task_id = upload_body["task_id"]

        # Also create a task outside the batch to verify batch_id filter on /api/v1/queue/tasks
        other_res = client.post(
            "/api/v1/tasks/submit",
            data={"backend": "pipeline", "lang": "en", "method": "auto"},
            files={"file": ("unbatched.pdf", b"%PDF-1.4\n%other\n", "application/pdf")},
            headers=api_key_headers,
        )
        assert other_res.status_code == 200
        unbatched_task_id = other_res.json()["task_id"]

        # 4. Zero-copy local submit via POST /api/v1/tasks/submit-local into same batch
        forbidden_local = client.post(
            "/api/v1/tasks/submit-local",
            json={"local_path": str(outside_pdf), "batch_id": batch_id},
            headers=api_key_headers,
        )
        assert forbidden_local.status_code == 403

        local_res = client.post(
            "/api/v1/tasks/submit-local",
            json={"local_path": str(local_pdf), "backend": "pipeline", "batch_id": batch_id, "link_mode": "hardlink"},
            headers=api_key_headers,
        )
        assert local_res.status_code == 200
        local_body = local_res.json()
        assert local_body["success"] is True
        assert local_body["ingest_mode"] == "hardlink"
        local_task_id = local_body["task_id"]
        assert test_task_db.get_task(local_task_id)["batch_id"] == batch_id
        assert any(upload_dir.iterdir())

        # 5. Filter /api/v1/queue/tasks?batch_id=...
        filtered = client.get(f"/api/v1/queue/tasks?batch_id={batch_id}", headers=api_key_headers)
        assert filtered.status_code == 200
        filtered_body = filtered.json()
        assert filtered_body["total"] == 2
        assert {t["task_id"] for t in filtered_body["tasks"]} == {uploaded_task_id, local_task_id}
        assert all(t["batch_id"] == batch_id for t in filtered_body["tasks"])

        all_alice = client.get("/api/v1/queue/tasks", headers=api_key_headers)
        assert all_alice.status_code == 200
        assert all_alice.json()["total"] == 3
        assert unbatched_task_id in {t["task_id"] for t in all_alice.json()["tasks"]}

        # 6. Check batch detail & CSV export
        detail = client.get(f"/api/v1/batches/{batch_id}", headers=api_key_headers)
        assert detail.status_code == 200
        assert detail.json()["batch"]["progress"]["total"] == 2
        assert detail.json()["batch"]["progress"]["pending"] == 2

        csv_res = client.get(f"/api/v1/batches/{batch_id}/summary.csv", headers=api_key_headers)
        assert csv_res.status_code == 200
        assert csv_res.headers["content-type"].startswith("text/csv")
        csv_rows = list(csv.DictReader(io.StringIO(csv_res.text)))
        assert len(csv_rows) == 2

        # 7. Workers monitoring & pause/resume via /api/v1/workers
        workers_res = client.get("/api/v1/workers", headers=api_key_headers)
        assert workers_res.status_code == 200
        workers_body = workers_res.json()
        assert workers_body["success"] is True
        assert workers_body["summary"]["total"] == 2
        assert workers_body["summary"]["busy"] == 1
        assert workers_body["summary"]["offline"] == 1

        # Regular user cannot pause worker (403); admin CAN pause & resume
        assert client.post("/api/v1/workers/0/pause", headers=api_key_headers).status_code == 403
        assert client.post("/api/v1/workers/0/pause", headers=admin_jwt).status_code == 200
        assert (worker_runtime_dir / "worker_0.drain").exists()
        assert client.post("/api/v1/workers/0/resume", headers=admin_jwt).status_code == 200
        assert not (worker_runtime_dir / "worker_0.drain").exists()

        # 8. Cancel task via POST /api/v1/tasks/{task_id}/cancel
        cancel_res = client.post(f"/api/v1/tasks/{uploaded_task_id}/cancel", headers=alice_jwt)
        assert cancel_res.status_code == 200
        assert cancel_res.json()["success"] is True
        assert test_task_db.get_task(uploaded_task_id)["status"] == "cancelled"
        assert uploaded_task_id in fake_redis.removed

        # 9. Prometheus metrics at BOTH /api/v1/metrics and /metrics
        for path in ("/api/v1/metrics", "/metrics"):
            metrics_res = client.get(path)
            assert metrics_res.status_code == 200
            assert "text/plain" in metrics_res.headers["content-type"]
            assert 'tianshu_tasks_total{status="pending"} 2' in metrics_res.text
            assert 'tianshu_tasks_total{status="cancelled"} 1' in metrics_res.text
            assert 'tianshu_workers_total{state="busy"} 1' in metrics_res.text
            assert "tianshu_pages_per_minute 42.5" in metrics_res.text
    finally:
        api_server.app.dependency_overrides.clear()


def test_p1_static_ui_routes_and_metrics_guard(tmp_path, monkeypatch):
    _setup_mounted_env(tmp_path, monkeypatch)
    dist_dir = tmp_path / "frontend_dist"
    assets_dir = dist_dir / "assets"
    assets_dir.mkdir(parents=True, exist_ok=True)
    (dist_dir / "index.html").write_text("<html><body>Tianshu SPA</body></html>", encoding="utf-8")
    (assets_dir / "app.js").write_text("console.log('tianshu');", encoding="utf-8")

    monkeypatch.setenv("FRONTEND_DIST_DIR", str(dist_dir))
    monkeypatch.setenv("SERVE_STATIC_FRONTEND", "auto")

    try:
        client = TestClient(api_server.app)

        # Browser HTML request at / serves SPA index.html
        root_html = client.get("/", headers={"Accept": "text/html,application/xhtml+xml"})
        assert root_html.status_code == 200
        assert "Tianshu SPA" in root_html.text

        # JSON client at / still gets JSON service info
        root_json = client.get("/", headers={"Accept": "application/json"})
        assert root_json.status_code == 200
        assert root_json.json()["service"] == "MinerU Tianshu"

        # SPA history route (/batches) falls back to index.html
        spa_batches = client.get("/batches")
        assert spa_batches.status_code == 200
        assert "Tianshu SPA" in spa_batches.text

        # Static asset served directly
        asset = client.get("/assets/app.js")
        assert asset.status_code == 200
        assert "console.log('tianshu')" in asset.text

        # /metrics still serves Prometheus exposition (NOT SPA index.html)
        metrics_res = client.get("/metrics")
        assert metrics_res.status_code == 200
        assert "tianshu_tasks_total" in metrics_res.text
        assert "Tianshu SPA" not in metrics_res.text

        # Unknown /api/* still returns 404 (not SPA HTML)
        unknown_api = client.get("/api/v1/does-not-exist")
        assert unknown_api.status_code == 404
    finally:
        api_server.app.dependency_overrides.clear()
