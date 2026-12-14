"""P1 Track A tests: Long-lived Scoped API Keys and Platform-native Batch Management."""

import csv
import hashlib
import io
import sqlite3
import sys
from datetime import datetime, timedelta
from pathlib import Path

from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient
import pytest

REPO = Path(__file__).resolve().parents[1]
BACKEND = REPO / "backend"
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))

import routes_batches  # noqa: E402
import task_db as task_db_module  # noqa: E402
from auth import (  # noqa: E402
    AuthDB,
    Permission,
    User,
    UserRole,
    create_access_token,
    require_permission,
    require_scope,
)
from auth.dependencies import get_auth_db  # noqa: E402
from auth.models import UserCreate  # noqa: E402
from auth.routes import router as auth_router  # noqa: E402
from repositories.batch_repo import BatchRepository  # noqa: E402
from task_db import TaskDB  # noqa: E402


class FakeRedisQueue:
    """In-memory Redis queue double (never touches live Redis)."""

    def __init__(self):
        self.pending: dict[str, int] = {}
        self.removed: list[str] = []
        self.enqueued: list[tuple[str, int, dict | None]] = []
        self.cancel_requested: list[str] = []

    def is_available(self) -> bool:
        return True

    def enqueue(self, task_id: str, priority: int = 0, task_data=None) -> bool:
        self.pending[task_id] = priority
        self.enqueued.append((task_id, priority, task_data))
        return True

    def remove_pending(self, task_id: str) -> bool:
        self.removed.append(task_id)
        return self.pending.pop(task_id, None) is not None

    def request_cancel(self, task_id: str) -> bool:
        self.cancel_requested.append(task_id)
        return True


@pytest.fixture(autouse=True)
def _restore_routes_batches_bindings():
    prev_task_db = routes_batches._task_db
    prev_batch_repo = routes_batches._batch_repo
    prev_invalidate = routes_batches._invalidate_cache_fn
    try:
        yield
    finally:
        routes_batches._task_db = prev_task_db
        routes_batches._batch_repo = prev_batch_repo
        routes_batches._invalidate_cache_fn = prev_invalidate


def _build_test_app(auth_db: AuthDB, task_db: TaskDB):
    cache_invalidations = {"count": 0}

    def invalidate_cache():
        cache_invalidations["count"] += 1

    routes_batches.bind_dependencies(task_db, invalidate_cache)

    app = FastAPI()
    app.dependency_overrides[get_auth_db] = lambda: auth_db
    app.include_router(auth_router)
    app.include_router(routes_batches.router, prefix="/api/v1")

    @app.get("/api/v1/_test/submit-check")
    async def submit_check(user: User = Depends(require_permission(Permission.TASK_SUBMIT))):
        return {"user_id": user.user_id, "role": user.role.value}

    @app.get("/api/v1/_test/read-check")
    async def read_check(user: User = Depends(require_permission(Permission.TASK_VIEW_OWN))):
        return {"user_id": user.user_id}

    @app.get("/api/v1/_test/queue-manage-check")
    async def queue_manage_check(user: User = Depends(require_permission(Permission.QUEUE_MANAGE))):
        return {"user_id": user.user_id}

    @app.get("/api/v1/_test/scope-read-only")
    async def scope_read_only(user: User = Depends(require_scope("tasks:read"))):
        return {"user_id": user.user_id}

    return app, cache_invalidations


def _create_users(auth_db: AuthDB):
    admin = auth_db.get_user_by_username("admin")
    assert admin is not None
    alice = auth_db.create_user(
        UserCreate(username="alice", email="alice@example.com", password="password123", role=UserRole.USER)
    )
    bob = auth_db.create_user(
        UserCreate(username="bob", email="bob@example.com", password="password123", role=UserRole.USER)
    )
    manager = auth_db.create_user(
        UserCreate(username="mgr", email="mgr@example.com", password="password123", role=UserRole.MANAGER)
    )
    return admin, alice, bob, manager


def _jwt_headers(user: User) -> dict[str, str]:
    token = create_access_token(user.user_id, user.username, user.role)
    return {"Authorization": f"Bearer {token}"}


# ============================================================================
# Part 1: Long-lived Scoped API Keys
# ============================================================================


def test_api_keys_schema_and_legacy_migration(tmp_path):
    db_path = tmp_path / "legacy_auth.db"
    # Simulate a pre-P1 legacy api_keys table without key_hash/key_prefix/scopes/revoked_at/last_used_at
    conn = sqlite3.connect(db_path)
    conn.execute(
        """
        CREATE TABLE users (
            user_id TEXT PRIMARY KEY,
            username TEXT UNIQUE NOT NULL,
            email TEXT UNIQUE NOT NULL,
            password_hash TEXT,
            full_name TEXT,
            role TEXT DEFAULT 'user',
            is_active BOOLEAN DEFAULT 1,
            is_sso BOOLEAN DEFAULT 0,
            sso_provider TEXT,
            sso_subject TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            last_login TIMESTAMP
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE api_keys (
            key_id TEXT PRIMARY KEY,
            user_id TEXT NOT NULL,
            api_key_hash TEXT NOT NULL,
            name TEXT NOT NULL,
            prefix TEXT NOT NULL,
            is_active BOOLEAN DEFAULT 1,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            expires_at TIMESTAMP,
            last_used TIMESTAMP
        )
        """
    )
    conn.execute(
        "INSERT INTO users (user_id, username, email, role) VALUES ('u-legacy', 'legacy', 'legacy@example.com', 'admin')"
    )
    legacy_raw = "sk-legacy-token-1234567890"
    legacy_hash = hashlib.sha256(legacy_raw.encode("utf-8")).hexdigest()
    conn.execute(
        "INSERT INTO api_keys (key_id, user_id, api_key_hash, name, prefix) VALUES ('k-legacy', 'u-legacy', ?, 'old', ?)",
        (legacy_hash, legacy_raw[:10]),
    )
    conn.commit()
    conn.close()

    auth_db = AuthDB(str(db_path))

    with auth_db.get_cursor() as cursor:
        cursor.execute("PRAGMA table_info(api_keys)")
        cols = {row["name"] for row in cursor.fetchall()}

    expected_cols = {
        "key_id",
        "key_hash",
        "key_prefix",
        "name",
        "user_id",
        "scopes",
        "expires_at",
        "revoked_at",
        "created_at",
        "last_used_at",
    }
    assert expected_cols.issubset(cols)

    # Legacy key still verifies cleanly after migration
    verified_legacy = auth_db.verify_api_key(legacy_raw)
    assert verified_legacy is not None
    assert verified_legacy.user_id == "u-legacy"
    assert verified_legacy.api_key_scopes is None  # legacy unrestricted

    # New scoped ts_ key can also be inserted into migrated DB without NOT NULL failures
    created = auth_db.create_api_key("u-legacy", "new-key", expires_days=30, scopes=["tasks:read"])
    assert created["api_key"].startswith("ts_")
    assert created["key_prefix"].startswith("ts_")
    verified_new = auth_db.verify_api_key(created["api_key"])
    assert verified_new is not None
    assert verified_new.api_key_scopes == ["tasks:read"]


def test_api_keys_crud_auth_headers_scopes_expiry_and_revocation(tmp_path):
    db_file = str(tmp_path / "tianshu.db")
    task_db = TaskDB(db_file)
    auth_db = AuthDB(db_file)
    admin, alice, bob, _ = _create_users(auth_db)

    app, _ = _build_test_app(auth_db, task_db)
    client = TestClient(app)

    # 1. Invalid scope rejected
    bad_res = client.post(
        "/api/v1/auth/api-keys",
        json={"name": "bad", "scopes": ["tasks:read", "super:root"]},
        headers=_jwt_headers(alice),
    )
    assert bad_res.status_code == 400

    # 2. Create read-only scoped API key for Alice
    create_res = client.post(
        "/api/v1/auth/api-keys",
        json={"name": "alice-readonly", "scopes": ["tasks:read"], "expires_days": 30},
        headers=_jwt_headers(alice),
    )
    assert create_res.status_code == 201
    body = create_res.json()
    assert body["api_key"].startswith("ts_")
    assert body["key_prefix"] == body["api_key"][:11]
    assert body["name"] == "alice-readonly"
    assert body["scopes"] == ["tasks:read"]
    assert body["expires_at"] is not None
    assert body["created_at"] is not None
    read_key_id = body["key_id"]
    read_raw_key = body["api_key"]

    # Raw key must NEVER be stored in SQLite
    with auth_db.get_cursor() as cursor:
        cursor.execute("SELECT key_hash FROM api_keys WHERE key_id = ?", (read_key_id,))
        row = cursor.fetchone()
        assert row["key_hash"] == hashlib.sha256(read_raw_key.encode("utf-8")).hexdigest()
        assert row["key_hash"] != read_raw_key

    # 3. GET /api/v1/auth/api-keys returns list without raw key or hash
    list_res = client.get("/api/v1/auth/api-keys", headers=_jwt_headers(alice))
    assert list_res.status_code == 200
    list_body = list_res.json()
    assert len(list_body["keys"]) == 1
    listed = list_body["keys"][0]
    assert listed["key_id"] == read_key_id
    assert listed["key_prefix"] == body["key_prefix"]
    assert listed["scopes"] == ["tasks:read"]
    assert "api_key" not in listed
    assert "key_hash" not in listed

    # 4. Authenticate via X-API-Key: ts_... AND Authorization: Bearer ts_...
    assert client.get("/api/v1/_test/read-check", headers={"X-API-Key": read_raw_key}).status_code == 200
    assert (
        client.get("/api/v1/_test/read-check", headers={"Authorization": f"Bearer {read_raw_key}"}).status_code == 200
    )
    assert (
        client.get("/api/v1/_test/scope-read-only", headers={"X-API-Key": read_raw_key}).status_code == 200
    )

    # JWT fallback still works for non-ts_ bearer tokens
    assert client.get("/api/v1/_test/submit-check", headers=_jwt_headers(alice)).status_code == 200

    # 5. Scope enforcement: read-only key cannot access submit or queue:manage endpoints
    assert client.get("/api/v1/_test/submit-check", headers={"X-API-Key": read_raw_key}).status_code == 403
    assert (
        client.get("/api/v1/_test/queue-manage-check", headers={"Authorization": f"Bearer {read_raw_key}"}).status_code
        == 403
    )

    # last_used_at should now be populated
    list_after = client.get("/api/v1/auth/api-keys", headers=_jwt_headers(alice)).json()
    assert list_after["keys"][0]["last_used_at"] is not None

    # 6. RBAC cannot be escalated by requesting queue:manage scope on a regular USER
    alice_mgr_key = client.post(
        "/api/v1/auth/api-keys",
        json={"name": "alice-qm", "scopes": ["queue:manage"]},
        headers=_jwt_headers(alice),
    ).json()["api_key"]
    assert client.get("/api/v1/_test/queue-manage-check", headers={"X-API-Key": alice_mgr_key}).status_code == 403

    # Admin with queue:manage key CAN access queue:manage, but NOT without that scope
    admin_read_key = client.post(
        "/api/v1/auth/api-keys",
        json={"name": "admin-read", "scopes": ["tasks:read"]},
        headers=_jwt_headers(admin),
    ).json()["api_key"]
    admin_qm_key = client.post(
        "/api/v1/auth/api-keys",
        json={"name": "admin-qm", "scopes": ["queue:manage"]},
        headers=_jwt_headers(admin),
    ).json()["api_key"]
    assert client.get("/api/v1/_test/queue-manage-check", headers={"X-API-Key": admin_read_key}).status_code == 403
    assert client.get("/api/v1/_test/queue-manage-check", headers={"X-API-Key": admin_qm_key}).status_code == 200

    # 7. Expiry check: force key expiration in DB -> 401
    expiring = client.post(
        "/api/v1/auth/api-keys",
        json={"name": "expiring", "scopes": ["tasks:read"], "expires_days": 1},
        headers=_jwt_headers(alice),
    ).json()
    past_iso = (datetime.utcnow() - timedelta(minutes=5)).isoformat()
    with auth_db.get_cursor() as cursor:
        cursor.execute("UPDATE api_keys SET expires_at = ? WHERE key_id = ?", (past_iso, expiring["key_id"]))
    assert client.get("/api/v1/_test/read-check", headers={"X-API-Key": expiring["api_key"]}).status_code == 401
    assert (
        client.get("/api/v1/_test/read-check", headers={"Authorization": f"Bearer {expiring['api_key']}"}).status_code
        == 401
    )

    # 8. Cross-user isolation on revoke: Bob cannot revoke Alice's key
    bob_revoke = client.delete(f"/api/v1/auth/api-keys/{read_key_id}", headers=_jwt_headers(bob))
    assert bob_revoke.status_code == 404

    # 9. Alice revokes her own key -> 200 {success: True}, disappears from active list, immediately 401
    del_res = client.delete(f"/api/v1/auth/api-keys/{read_key_id}", headers=_jwt_headers(alice))
    assert del_res.status_code == 200
    assert del_res.json()["success"] is True
    assert client.get("/api/v1/_test/read-check", headers={"X-API-Key": read_raw_key}).status_code == 401
    assert (
        client.get("/api/v1/_test/read-check", headers={"Authorization": f"Bearer {read_raw_key}"}).status_code == 401
    )

    active_ids = [k["key_id"] for k in client.get("/api/v1/auth/api-keys", headers=_jwt_headers(alice)).json()["keys"]]
    assert read_key_id not in active_ids

    with auth_db.get_cursor() as cursor:
        cursor.execute("SELECT revoked_at, is_active FROM api_keys WHERE key_id = ?", (read_key_id,))
        revoked_row = cursor.fetchone()
        assert revoked_row["revoked_at"] is not None
        assert revoked_row["is_active"] == 0


# ============================================================================
# Part 2: Platform-native Batch Management
# ============================================================================


def test_task_db_batch_schema_and_readonly_contract(tmp_path):
    db_file = tmp_path / "tasks.db"
    db = TaskDB(str(db_file))

    with db.get_cursor() as cursor:
        # batches table columns
        cursor.execute("PRAGMA table_info(batches)")
        batch_cols = {row["name"] for row in cursor.fetchall()}
        assert {
            "batch_id",
            "name",
            "user_id",
            "source_root",
            "output_root",
            "default_options",
            "status",
            "created_at",
            "completed_at",
        }.issubset(batch_cols)

        # tasks table preserves read-only catalog_tools contract + adds nullable batch_id
        cursor.execute("PRAGMA table_info(tasks)")
        task_cols = {row["name"] for row in cursor.fetchall()}
        assert {"task_id", "file_path", "status", "result_path", "batch_id"}.issubset(task_cols)

        # index idx_tasks_batch_status exists
        cursor.execute("PRAGMA index_list(tasks)")
        index_names = {row["name"] for row in cursor.fetchall()}
        assert "idx_tasks_batch_status" in index_names

    # create_task works with and without batch_id
    t_no_batch = db.create_task("plain.pdf", "/tmp/plain.pdf")
    t_with_batch = db.create_task("batched.pdf", "/tmp/batched.pdf", batch_id="batch-123")
    assert db.get_task(t_no_batch["task_id"])["batch_id"] is None
    assert db.get_task(t_with_batch["task_id"])["batch_id"] == "batch-123"

    # Read-only SQLite URI query matching external catalog_tools contract
    ro_conn = sqlite3.connect(db_file.as_uri() + "?mode=ro", uri=True)
    ro_rows = ro_conn.execute("SELECT task_id, file_path, status, result_path FROM tasks").fetchall()
    ro_conn.close()
    assert len(ro_rows) == 2


def test_batch_repository_lifecycle_progress_redis_and_csv(tmp_path, monkeypatch):
    fake_redis = FakeRedisQueue()
    monkeypatch.setattr(task_db_module, "REDIS_QUEUE_AVAILABLE", True)
    monkeypatch.setattr(task_db_module, "get_redis_queue", lambda: fake_redis)
    monkeypatch.setattr("repositories.batch_repo.REDIS_QUEUE_AVAILABLE", True)
    monkeypatch.setattr("repositories.batch_repo.get_redis_queue", lambda: fake_redis)

    db = TaskDB(str(tmp_path / "batch_repo.db"))
    repo = BatchRepository(db)

    batch = repo.create_batch(
        name="OA-2026-Q4",
        user_id="user-1",
        source_root="/data/in",
        output_root="/data/out",
        default_options={"backend": "hybrid-auto-engine", "lang": "ch"},
    )
    batch_id = batch["batch_id"]
    assert batch["status"] == "active"
    assert batch["default_options"] == {"backend": "hybrid-auto-engine", "lang": "ch"}
    assert batch["progress"]["total"] == 0

    # Create tasks in various statuses inside the batch
    t_pending = db.create_task("a.pdf", "/data/in/a.pdf", user_id="user-1", batch_id=batch_id)["task_id"]
    t_processing = db.create_task("b.pdf", "/data/in/b.pdf", user_id="user-1", batch_id=batch_id)["task_id"]
    t_completed = db.create_task("c.pdf", "/data/in/c.pdf", user_id="user-1", batch_id=batch_id)["task_id"]
    t_failed = db.create_task("d.pdf", "/data/in/d.pdf", user_id="user-1", batch_id=batch_id)["task_id"]
    t_parent = db.create_task("big.pdf", "/data/in/big.pdf", user_id="user-1", batch_id=batch_id)["task_id"]

    # Simulate processing / completed / failed / split parent with child
    with db.get_cursor() as cursor:
        cursor.execute("UPDATE tasks SET status = 'processing' WHERE task_id = ?", (t_processing,))
        cursor.execute(
            """
            UPDATE tasks
            SET status = 'completed', page_count = 20, processing_seconds = 4.5,
                result_path = '/data/out/c', completed_at = CURRENT_TIMESTAMP
            WHERE task_id = ?
            """,
            (t_completed,),
        )
        cursor.execute(
            "UPDATE tasks SET status = 'failed', error_message = 'OOM', completed_at = CURRENT_TIMESTAMP WHERE task_id = ?",
            (t_failed,),
        )
        cursor.execute(
            "UPDATE tasks SET status = 'merging', is_parent = 1, child_count = 1, page_count = 50, processing_seconds = 10.5 WHERE task_id = ?",
            (t_parent,),
        )
        # Child task should NOT be double-counted in batch top-level progress even if batch_id is set
        cursor.execute(
            """
            INSERT INTO tasks (task_id, parent_task_id, file_name, file_path, status, batch_id)
            VALUES ('child-1', ?, 'big_p1.pdf', '/data/in/big_p1.pdf', 'completed', ?)
            """,
            (t_parent, batch_id),
        )

    progress = repo.get_batch_progress(batch_id)
    assert progress == {
        "total": 5,
        "pending": 1,
        "processing": 1,
        "merging": 1,
        "completed": 1,
        "failed": 1,
        "paused": 0,
        "cancelled": 0,
        "total_pages": 70,
        "avg_processing_seconds": 7.5,
    }

    # Pause batch -> pending task becomes paused and is removed from Redis pending
    pause_res = repo.pause_batch(batch_id)
    assert pause_res["paused_count"] == 1
    assert pause_res["paused_task_ids"] == [t_pending]
    assert db.get_task(t_pending)["status"] == "paused"
    assert t_pending in fake_redis.removed
    assert repo.get_batch(batch_id)["status"] == "paused"

    # Resume batch -> paused task returns to pending and is re-enqueued to Redis
    resume_res = repo.resume_batch(batch_id)
    assert resume_res["resumed_count"] == 1
    assert resume_res["resumed_task_ids"] == [t_pending]
    assert db.get_task(t_pending)["status"] == "pending"
    assert t_pending in fake_redis.pending
    assert repo.get_batch(batch_id)["status"] == "active"

    # Retry failed -> failed task returns to pending and is re-enqueued
    retry_res = repo.retry_failed(batch_id)
    assert retry_res["retried_count"] == 1
    assert retry_res["retried_task_ids"] == [t_failed]
    assert db.get_task(t_failed)["status"] == "pending"
    assert t_failed in fake_redis.pending

    # CSV export
    csv_text = repo.export_summary_csv(batch_id)
    rows = list(csv.DictReader(io.StringIO(csv_text)))
    assert len(rows) == 5
    by_id = {r["task_id"]: r for r in rows}
    assert by_id[t_completed]["page_count"] == "20"
    assert by_id[t_completed]["result_path"] == "/data/out/c"
    assert by_id[t_completed]["batch_id"] == batch_id

    # Cancel batch -> pending, processing, merging cancelled; completed untouched; running cancel signaled in Redis
    cancel_res = repo.cancel_batch(batch_id)
    assert cancel_res["status"] == "cancelled"
    assert cancel_res["cancelled_count"] == 4
    assert db.get_task(t_completed)["status"] == "completed"
    assert db.get_task(t_pending)["status"] == "cancelled"
    assert db.get_task(t_processing)["status"] == "cancelled"
    assert db.get_task(t_parent)["status"] == "cancelled"
    assert t_processing in fake_redis.cancel_requested

    # Delete batch unlinks tasks without deleting them
    assert repo.delete_batch(batch_id) is True
    assert repo.get_batch(batch_id) is None
    assert db.get_task(t_completed)["batch_id"] is None


def test_batch_routes_rbac_scopes_and_endpoints(tmp_path, monkeypatch):
    fake_redis = FakeRedisQueue()
    monkeypatch.setattr(task_db_module, "REDIS_QUEUE_AVAILABLE", True)
    monkeypatch.setattr(task_db_module, "get_redis_queue", lambda: fake_redis)
    monkeypatch.setattr("repositories.batch_repo.REDIS_QUEUE_AVAILABLE", True)
    monkeypatch.setattr("repositories.batch_repo.get_redis_queue", lambda: fake_redis)

    db_file = str(tmp_path / "routes_batches.db")
    task_db = TaskDB(db_file)
    auth_db = AuthDB(db_file)
    admin, alice, bob, manager = _create_users(auth_db)

    app, cache_invalidations = _build_test_app(auth_db, task_db)
    client = TestClient(app)

    # Create API keys for Alice with different scopes
    alice_submit_key = auth_db.create_api_key(alice.user_id, "submit-only", scopes=["tasks:submit"])["api_key"]
    alice_read_key = auth_db.create_api_key(alice.user_id, "read-only", scopes=["tasks:read"])["api_key"]
    admin_full_key = auth_db.create_api_key(
        admin.user_id, "admin-full", scopes=["tasks:submit", "tasks:read", "queue:manage"]
    )["api_key"]

    # 1. POST /api/v1/batches with read-only API key -> 403
    assert (
        client.post("/api/v1/batches", json={"name": "denied"}, headers={"X-API-Key": alice_read_key}).status_code
        == 403
    )

    # 2. POST /api/v1/batches with submit API key (Bearer ts_...) -> 200
    r_alice = client.post(
        "/api/v1/batches",
        json={"name": "Alice Batch", "source_root": "/src/alice", "default_options": {"lang": "ch"}},
        headers={"Authorization": f"Bearer {alice_submit_key}"},
    )
    assert r_alice.status_code == 200
    alice_batch_id = r_alice.json()["batch"]["batch_id"]
    assert r_alice.json()["success"] is True

    # Bob creates his own batch via JWT
    r_bob = client.post(
        "/api/v1/batches",
        json={"name": "Bob Batch"},
        headers=_jwt_headers(bob),
    )
    assert r_bob.status_code == 200
    bob_batch_id = r_bob.json()["batch"]["batch_id"]

    # Seed tasks in Alice's batch
    t1 = task_db.create_task("doc1.pdf", "/src/alice/doc1.pdf", user_id=alice.user_id, batch_id=alice_batch_id)[
        "task_id"
    ]
    t2 = task_db.create_task("doc2.pdf", "/src/alice/doc2.pdf", user_id=alice.user_id, batch_id=alice_batch_id)[
        "task_id"
    ]
    with task_db.get_cursor() as cursor:
        cursor.execute(
            "UPDATE tasks SET status = 'failed', error_message = 'parse error' WHERE task_id = ?",
            (t2,),
        )

    # 3. GET /api/v1/batches respects TASK_VIEW_ALL vs own user AND API key scope
    # submit-only key cannot list batches
    assert client.get("/api/v1/batches", headers={"X-API-Key": alice_submit_key}).status_code == 403

    # Alice (via read-only key) sees ONLY her batch
    alice_list = client.get("/api/v1/batches?page=1&page_size=10", headers={"X-API-Key": alice_read_key})
    assert alice_list.status_code == 200
    alice_list_body = alice_list.json()
    assert alice_list_body["success"] is True
    assert alice_list_body["total"] == 1
    assert alice_list_body["page"] == 1
    assert alice_list_body["page_size"] == 10
    assert [b["batch_id"] for b in alice_list_body["batches"]] == [alice_batch_id]

    # Manager (has TASK_VIEW_ALL) and Admin see BOTH batches
    mgr_list = client.get("/api/v1/batches", headers=_jwt_headers(manager))
    assert mgr_list.status_code == 200
    assert mgr_list.json()["total"] == 2
    admin_list = client.get("/api/v1/batches", headers={"X-API-Key": admin_full_key})
    assert admin_list.status_code == 200
    assert admin_list.json()["total"] == 2

    # 4. GET /api/v1/batches/{batch_id}
    assert client.get(f"/api/v1/batches/{bob_batch_id}", headers=_jwt_headers(alice)).status_code == 403
    assert client.get("/api/v1/batches/does-not-exist", headers=_jwt_headers(admin)).status_code == 404

    detail_res = client.get(f"/api/v1/batches/{alice_batch_id}", headers={"X-API-Key": alice_read_key})
    assert detail_res.status_code == 200
    detail = detail_res.json()
    assert detail["success"] is True
    assert detail["batch"]["progress"]["total"] == 2
    assert detail["batch"]["progress"]["pending"] == 1
    assert detail["batch"]["progress"]["failed"] == 1
    assert len(detail["tasks"]) == 2
    assert all("data" not in t for t in detail["tasks"])

    # 5. POST /api/v1/batches/{batch_id}/retry-failed
    assert (
        client.post(f"/api/v1/batches/{alice_batch_id}/retry-failed", headers={"X-API-Key": alice_read_key}).status_code
        == 403
    )
    retry_res = client.post(f"/api/v1/batches/{alice_batch_id}/retry-failed", headers={"X-API-Key": alice_submit_key})
    assert retry_res.status_code == 200
    assert retry_res.json()["success"] is True
    assert retry_res.json()["retried_count"] == 1
    assert cache_invalidations["count"] == 1

    # 6. POST /api/v1/batches/{batch_id}/pause, /resume, /cancel
    # Bob cannot pause Alice's batch
    assert client.post(f"/api/v1/batches/{alice_batch_id}/pause", headers=_jwt_headers(bob)).status_code == 403
    # Alice read-only key cannot pause
    assert (
        client.post(f"/api/v1/batches/{alice_batch_id}/pause", headers={"X-API-Key": alice_read_key}).status_code == 403
    )

    # Alice via JWT CAN pause & resume her own batch
    pause_res = client.post(f"/api/v1/batches/{alice_batch_id}/pause", headers=_jwt_headers(alice))
    assert pause_res.status_code == 200
    assert pause_res.json()["success"] is True
    assert pause_res.json()["paused_count"] == 2
    assert cache_invalidations["count"] == 2

    resume_res = client.post(f"/api/v1/batches/{alice_batch_id}/resume", headers=_jwt_headers(alice))
    assert resume_res.status_code == 200
    assert resume_res.json()["success"] is True
    assert resume_res.json()["resumed_count"] == 2
    assert cache_invalidations["count"] == 3

    # Admin with queue:manage key CAN cancel Alice's batch
    cancel_res = client.post(f"/api/v1/batches/{alice_batch_id}/cancel", headers={"X-API-Key": admin_full_key})
    assert cancel_res.status_code == 200
    assert cancel_res.json()["success"] is True
    assert cancel_res.json()["cancelled_count"] == 2
    assert cache_invalidations["count"] == 4

    # 7. GET /api/v1/batches/{batch_id}/summary.csv
    assert client.get(f"/api/v1/batches/{alice_batch_id}/summary.csv", headers=_jwt_headers(bob)).status_code == 403
    csv_res = client.get(f"/api/v1/batches/{alice_batch_id}/summary.csv", headers={"X-API-Key": alice_read_key})
    assert csv_res.status_code == 200
    assert csv_res.headers["content-type"].startswith("text/csv")
    parsed_csv = list(csv.DictReader(io.StringIO(csv_res.text)))
    assert len(parsed_csv) == 2
    assert {row["task_id"] for row in parsed_csv} == {t1, t2}
    assert all(row["status"] == "cancelled" for row in parsed_csv)
