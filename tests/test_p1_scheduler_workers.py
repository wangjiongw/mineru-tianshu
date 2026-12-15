"""Tests for P1 Track B: capability queues, fair scheduling, cancellation, worker telemetry & observability APIs."""

from __future__ import annotations

import asyncio
import importlib
import json
import sys
import time
import types
from pathlib import Path

from fastapi import FastAPI
from fastapi.testclient import TestClient

REPO = Path(__file__).resolve().parents[1]
BACKEND = REPO / "backend"
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))

import redis_queue as redis_queue_module
from auth import User, UserRole, get_current_active_user
from redis_queue import (
    QueueClaim,
    RedisConfig,
    RedisTaskQueue,
    capability_for_backend,
    extract_group_id,
)
import routes_workers
from task_db import TaskDB
from task_scheduler import TaskScheduler


class _FakePipeline:
    def __init__(self, client: "InMemoryRedisClient"):
        self._client = client
        self._ops = []

    def __getattr__(self, name):
        fn = getattr(self._client, name)

        def _queued(*args, **kwargs):
            self._ops.append((fn, args, kwargs))
            return self

        return _queued

    def execute(self):
        results = [fn(*args, **kwargs) for fn, args, kwargs in self._ops]
        self._ops.clear()
        return results


class InMemoryRedisClient:
    """In-memory Redis double supporting sorted sets, hashes, sets, strings, pipelines, and claim Lua."""

    def __init__(self):
        self.zsets: dict[str, dict[str, float]] = {}
        self.hashes: dict[str, dict[str, str]] = {}
        self.sets: dict[str, set[str]] = {}
        self.strings: dict[str, str] = {}
        self.expirations: dict[str, int] = {}

    def ping(self) -> bool:
        return True

    def pipeline(self) -> _FakePipeline:
        return _FakePipeline(self)

    def zadd(self, key: str, mapping: dict[str, float]) -> int:
        bucket = self.zsets.setdefault(key, {})
        added = sum(1 for member in mapping if member not in bucket)
        bucket.update({str(k): float(v) for k, v in mapping.items()})
        return added

    def zrem(self, key: str, member: str) -> int:
        return 1 if self.zsets.get(key, {}).pop(str(member), None) is not None else 0

    def zcard(self, key: str) -> int:
        return len(self.zsets.get(key, {}))

    def zrange(self, key: str, start: int, end: int) -> list[str]:
        items = sorted(self.zsets.get(key, {}).items(), key=lambda kv: (kv[1], kv[0]))
        members = [k for k, _ in items]
        if end < 0:
            end = len(members) + end
        return members[start : end + 1]

    def hset(self, key: str, name=None, value=None, mapping=None) -> int:
        bucket = self.hashes.setdefault(key, {})
        if mapping is not None:
            for k, v in mapping.items():
                bucket[str(k)] = str(v)
            return len(mapping)
        bucket[str(name)] = str(value)
        return 1

    def hget(self, key: str, field: str):
        return self.hashes.get(key, {}).get(str(field))

    def hgetall(self, key: str) -> dict[str, str]:
        return dict(self.hashes.get(key, {}))

    def hscan(self, key: str, cursor: int = 0, count: int = 100):
        items = sorted(self.hashes.get(key, {}).items(), key=lambda kv: kv[0])
        start = int(cursor)
        end = min(start + count, len(items))
        next_cursor = 0 if end >= len(items) else end
        return next_cursor, dict(items[start:end])

    def hdel(self, key: str, *fields: str) -> int:
        bucket = self.hashes.get(key, {})
        removed = 0
        for field in fields:
            if bucket.pop(str(field), None) is not None:
                removed += 1
        return removed

    def hlen(self, key: str) -> int:
        return len(self.hashes.get(key, {}))

    def hincrby(self, key: str, field: str, amount: int = 1) -> int:
        bucket = self.hashes.setdefault(key, {})
        new_val = int(bucket.get(str(field), "0")) + int(amount)
        bucket[str(field)] = str(new_val)
        return new_val

    def sadd(self, key: str, *values: str) -> int:
        bucket = self.sets.setdefault(key, set())
        before = len(bucket)
        bucket.update(str(v) for v in values)
        return len(bucket) - before

    def sismember(self, key: str, value: str) -> bool:
        return str(value) in self.sets.get(key, set())

    def srem(self, key: str, *values: str) -> int:
        bucket = self.sets.get(key, set())
        removed = 0
        for value in values:
            if str(value) in bucket:
                bucket.remove(str(value))
                removed += 1
        return removed

    def set(self, key: str, value: str) -> bool:
        self.strings[key] = str(value)
        return True

    def get(self, key: str):
        return self.strings.get(key)

    def delete(self, *keys: str) -> int:
        deleted = 0
        for key in keys:
            found = False
            for store in (self.zsets, self.hashes, self.sets, self.strings):
                if key in store:
                    del store[key]
                    found = True
            if found:
                deleted += 1
        return deleted

    def expire(self, key: str, seconds: int) -> bool:
        self.expirations[key] = int(seconds)
        return True

    def keys(self, pattern: str) -> list[str]:
        prefix = pattern[:-1] if pattern.endswith("*") else pattern
        all_keys = set(self.zsets) | set(self.hashes) | set(self.sets) | set(self.strings)
        return sorted(k for k in all_keys if k.startswith(prefix))

    def script_load(self, _script: str) -> str:
        return "fake-claim-sha"

    def evalsha(
        self,
        _sha: str,
        _numkeys: int,
        queue_key: str,
        processing_key: str,
        maintenance_key: str,
        pause_key: str,
        processing_data: str,
        now: str,
        worker_id: str,
    ):
        if self.get(pause_key):
            return ["maintenance", None]
        items = sorted(self.zsets.get(queue_key, {}).items(), key=lambda kv: (kv[1], kv[0]))
        if not items:
            return ["empty", None]
        task_id, _score = items[0]
        self.zrem(queue_key, task_id)
        self.hset(processing_key, task_id, processing_data)
        self.hset(maintenance_key, mapping={"last_claimed_at": now, "last_worker_id": worker_id})
        return ["claimed", task_id]


def make_fake_queue(
    *,
    instance_id: str = "test-inst",
    capability_routing: bool = False,
    max_inflight: int = 3,
) -> RedisTaskQueue:
    cfg = RedisConfig(
        instance_id=instance_id,
        capability_routing=capability_routing,
        fair_scheduler_max_inflight_per_group=max_inflight,
        queue_key=f"tianshu:task_queue:{instance_id}",
        processing_key=f"tianshu:processing:{instance_id}",
        claim_maintenance_key=f"tianshu:claim_maintenance:{instance_id}",
        claim_pause_key=f"tianshu:claim_pause:{instance_id}",
    )
    queue = RedisTaskQueue(cfg)
    queue._client = InMemoryRedisClient()
    queue._connected = True
    return queue


def _import_litserve_worker():
    """Import backend.litserve_worker safely with lightweight stubs if litserve is absent."""
    if "backend.litserve_worker" in sys.modules:
        return sys.modules["backend.litserve_worker"]
    try:
        import litserve  # noqa: F401
    except ImportError:
        ls = types.ModuleType("litserve")

        class _LitAPI:
            def __init__(self, *args, **kwargs):
                pass

        class _LitServer:
            def __init__(self, *args, **kwargs):
                pass

            def run(self, *args, **kwargs):
                pass

        ls.LitAPI = _LitAPI
        ls.LitServer = _LitServer
        ls_mcp = types.ModuleType("litserve.mcp")
        ls.mcp = ls_mcp
        conn = types.ModuleType("litserve.connector")
        conn.check_cuda_with_nvidia_smi = lambda: 0
        sys.modules.setdefault("litserve", ls)
        sys.modules.setdefault("litserve.mcp", ls_mcp)
        sys.modules.setdefault("litserve.connector", conn)
    return importlib.import_module("backend.litserve_worker")


# =============================================================================
# 1. Redis Capability Queues, Fair Scheduling, Cancel & Worker Registry Tests
# =============================================================================


def test_capability_for_backend_mapping():
    assert capability_for_backend("hybrid-auto-engine") == "mineru-hybrid"
    assert capability_for_backend("hybrid-http-client") == "mineru-hybrid"
    assert capability_for_backend("vlm-auto-engine") == "mineru-vlm"
    assert capability_for_backend("vlm-http-client") == "mineru-vlm"
    assert capability_for_backend("pipeline") == "mineru-pipeline"
    assert capability_for_backend("mineru-pipeline") == "mineru-pipeline"
    assert capability_for_backend("auto") == "default"
    assert capability_for_backend("sensevoice") == "default"
    assert capability_for_backend("paddleocr-vl-vllm") == "default"
    assert capability_for_backend(None) == "default"


def test_capability_routing_disabled_by_default_and_enabled_when_configured(monkeypatch):
    monkeypatch.delenv("REDIS_CAPABILITY_ROUTING", raising=False)
    monkeypatch.setenv("TIANSHU_INSTANCE_ID", "inst-default")
    cfg = RedisConfig.from_env()
    assert cfg.capability_routing is False
    assert cfg.cancel_key == "tianshu:cancel:inst-default"
    assert cfg.workers_key == "tianshu:workers:inst-default"
    assert cfg.fair_scheduler_max_inflight_per_group == 3

    # Backward compatible mode: all tasks go to base queue_key
    q_legacy = make_fake_queue(capability_routing=False)
    assert q_legacy.enqueue("t-hyb", priority=5, task_data={"backend": "hybrid-auto-engine"}) is True
    assert q_legacy.enqueue("t-pip", priority=1, task_data={"backend": "pipeline"}) is True
    assert q_legacy.client.zcard(q_legacy.config.queue_key) == 2
    assert q_legacy.claim("w0", timeout=0) == QueueClaim(status="claimed", task_id="t-hyb")

    # Capability routing enabled: tasks route to {queue_key}:{capability}
    q_cap = make_fake_queue(capability_routing=True)
    assert q_cap.enqueue("t-hyb", priority=10, task_data={"backend": "hybrid-auto-engine"}) is True
    assert q_cap.enqueue("t-vlm", priority=8, task_data={"backend": "vlm-auto-engine"}) is True
    assert q_cap.enqueue("t-pip", priority=1, task_data={"backend": "pipeline"}) is True

    assert q_cap.client.zcard(f"{q_cap.config.queue_key}:mineru-hybrid") == 1
    assert q_cap.client.zcard(f"{q_cap.config.queue_key}:mineru-vlm") == 1
    assert q_cap.client.zcard(f"{q_cap.config.queue_key}:mineru-pipeline") == 1

    # Pipeline worker only claims from mineru-pipeline
    claim_pip = q_cap.claim("w-cpu", timeout=0, capabilities=["mineru-pipeline"])
    assert claim_pip == QueueClaim(status="claimed", task_id="t-pip")
    assert q_cap.claim("w-cpu", timeout=0, capabilities=["mineru-pipeline"]).status == "empty"

    # Fail with requeue returns task back to its original capability queue
    assert q_cap.fail("t-pip", "w-cpu", requeue=True) is True
    assert q_cap.client.zcard(f"{q_cap.config.queue_key}:mineru-pipeline") == 1

    stats = q_cap.get_stats()
    assert stats["pending"] == 3
    assert stats["by_capability"]["mineru-hybrid"] == 1
    assert stats["by_capability"]["mineru-vlm"] == 1
    assert stats["by_capability"]["mineru-pipeline"] == 1

    # remove_pending removes from capability queue
    assert q_cap.remove_pending("t-vlm") is True
    assert q_cap.client.zcard(f"{q_cap.config.queue_key}:mineru-vlm") == 0


def test_fair_scheduling_prevents_starvation_of_other_groups():
    assert extract_group_id({"batch_id": "b1", "user_id": "u1"}) == "b1"
    assert extract_group_id({"user_id": "u2"}) == "u2"
    assert extract_group_id({}) is None

    queue = make_fake_queue(max_inflight=3)
    # Large split PDF batch A has 5 high-priority tasks
    for idx in range(5):
        queue.enqueue(f"a-{idx}", priority=10, task_data={"batch_id": "batch-A", "backend": "hybrid-auto-engine"})
    # Single short task from user B has lower priority
    queue.enqueue("b-0", priority=1, task_data={"user_id": "user-B", "backend": "hybrid-auto-engine"})

    # First 3 claims pick batch-A up to quota=3
    claimed_first_three = [queue.claim(f"w-{i}", timeout=0).task_id for i in range(3)]
    assert claimed_first_three == ["a-0", "a-1", "a-2"]
    assert queue.get_group_inflight("batch-A") == 3
    assert queue.is_group_saturated("batch-A") is True

    # 4th claim MUST bypass saturated batch-A and claim user-B's task!
    fourth = queue.claim("w-3", timeout=0)
    assert fourth == QueueClaim(status="claimed", task_id="b-0")
    assert queue.get_group_inflight("user-B") == 1

    # With only saturated batch-A tasks left, 5th claim defers (empty)
    fifth = queue.claim("w-4", timeout=0)
    assert fifth.status == "empty"

    # Completing one batch-A task frees a slot so a-3 can now be claimed
    assert queue.complete("a-0", "w-0") is True
    assert queue.get_group_inflight("batch-A") == 2
    assert queue.is_group_saturated("batch-A") is False
    sixth = queue.claim("w-0", timeout=0)
    assert sixth == QueueClaim(status="claimed", task_id="a-3")


def test_cancel_primitives_and_worker_telemetry_registry():
    queue = make_fake_queue(instance_id="prod-0")

    assert queue.is_cancel_requested("task-1") is False
    assert queue.request_cancel("task-1") is True
    assert queue.is_cancel_requested("task-1") is True
    assert queue.client.sismember("tianshu:cancel:prod-0", "task-1") is True
    assert queue.clear_cancel("task-1") is True
    assert queue.is_cancel_requested("task-1") is False

    now = time.time()
    assert queue.report_worker_status(
        "worker-0",
        {"npu_index": 0, "port": 8001, "state": "busy", "pages_per_min": 42.5, "updated_at": now},
        ttl=60,
    )
    assert queue.report_worker_status(
        "worker-stale",
        {"npu_index": 1, "port": 8002, "state": "idle", "updated_at": now - 180},
        ttl=60,
    )

    fresh = queue.list_worker_statuses(max_age_seconds=60)
    assert [w["worker_id"] for w in fresh] == ["worker-0"]
    assert fresh[0]["pages_per_min"] == 42.5

    assert queue.remove_worker_status("worker-0") is True
    assert queue.list_worker_statuses(max_age_seconds=60) == []


# =============================================================================
# 2. Worker Telemetry & Live Cancellation Tests (backend/litserve_worker.py)
# =============================================================================


def test_worker_heartbeat_telemetry_and_live_cancellation(tmp_path, monkeypatch):
    worker_mod = _import_litserve_worker()
    fake_queue = make_fake_queue(instance_id="worker-test")
    monkeypatch.setattr(redis_queue_module, "get_redis_queue", lambda: fake_queue)

    db = TaskDB(str(tmp_path / "tasks.db"))
    created = db.create_task("report.pdf", str(tmp_path / "report.pdf"), backend="hybrid-auto-engine")
    task_id = created["task_id"]
    with db.get_cursor() as cursor:
        cursor.execute(
            "UPDATE tasks SET status = 'processing', worker_id = 'w-0' WHERE task_id = ?",
            (task_id,),
        )
    fake_queue.client.hset(
        fake_queue.config.processing_key,
        task_id,
        json.dumps({"worker_id": "w-0", "claimed_at": time.time()}),
    )

    api = worker_mod.MinerUWorkerAPI(
        enable_worker_loop=False,
        worker_group_index=2,
        mineru_vllm_api_list=["http://127.0.0.1:30025/v1"],
        port=8003,
    )
    api.worker_id = "w-0"
    api.task_db = db
    api.mineru_vllm_api = "http://127.0.0.1:30025/v1"
    api._record_throughput(page_count=30, processing_seconds=60.0)

    # Active task telemetry
    api._begin_task_activity(task_id, file_name="report.pdf")
    hb = api._heartbeat_once(ttl=60)
    assert hb["cancelled"] is False
    telemetry = hb["telemetry"]
    for required_field in (
        "worker_id",
        "pid",
        "port",
        "npu_index",
        "vllm_urls",
        "state",
        "current_task_id",
        "current_file_name",
        "started_at",
        "pages_per_min",
        "build_id",
        "updated_at",
    ):
        assert required_field in telemetry
    assert telemetry["state"] == "busy"
    assert telemetry["npu_index"] == 2
    assert telemetry["port"] == 8003
    assert telemetry["vllm_urls"] == ["http://127.0.0.1:30025/v1"]
    assert telemetry["current_task_id"] == task_id
    assert telemetry["current_file_name"] == "report.pdf"
    assert telemetry["pages_per_min"] == 30.0

    # Drain file while busy -> state becomes draining
    drain_file = tmp_path / "worker_2.drain"
    drain_file.write_text("drain", encoding="utf-8")
    api.worker_drain_file = str(drain_file)
    assert api._current_worker_state() == "draining"

    # Simulate active subprocess & live cancel request
    class DummyProc:
        def __init__(self):
            self.terminated = False
            self.killed = False
            self._rc = None

        def poll(self):
            return self._rc

        def terminate(self):
            self.terminated = True
            self._rc = -15

        def wait(self, timeout=None):
            return self._rc

        def kill(self):
            self.killed = True
            self._rc = -9

    proc = DummyProc()
    api._register_active_subprocess(proc)
    assert fake_queue.request_cancel(task_id) is True

    hb_cancel = api._heartbeat_once(ttl=60)
    assert hb_cancel["cancelled"] is True
    assert proc.terminated is True
    assert fake_queue.is_cancel_requested(task_id) is False
    assert fake_queue.client.hget(fake_queue.config.processing_key, task_id) is None

    row = db.get_task(task_id)
    assert row["status"] == "cancelled"
    assert row["error_message"] == "Cancelled by user"

    api._finish_task_activity()
    assert api._current_worker_state() == "paused"


# =============================================================================
# 3. Multi-Worker Health Check Tests (backend/task_scheduler.py)
# =============================================================================


class _FakeHTTPResponse:
    def __init__(self, status: int, payload=None, text_body: str = "ok"):
        self.status = status
        self._payload = payload
        self._text = text_body

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def json(self):
        if self._payload is None:
            raise ValueError("not json")
        return self._payload

    async def text(self):
        return self._text


class _FakeHTTPSession:
    def __init__(self, responses: dict[str, _FakeHTTPResponse]):
        self.responses = responses
        self.get_urls: list[str] = []
        self.post_urls: list[str] = []

    def get(self, url: str, timeout=None):
        self.get_urls.append(url)
        return self.responses.get(url, _FakeHTTPResponse(503, {"status": "down"}))

    def post(self, url: str, json=None, timeout=None):
        self.post_urls.append(url)
        return self.responses.get(url, _FakeHTTPResponse(503, {"status": "down"}))


def test_scheduler_check_worker_health_multi_worker_and_fallback(tmp_path, monkeypatch):
    monkeypatch.setenv("DATABASE_PATH", str(tmp_path / "sched.db"))
    fake_queue = make_fake_queue(instance_id="sched-test")
    monkeypatch.setattr(redis_queue_module, "get_redis_queue", lambda: fake_queue)

    scheduler = TaskScheduler(litserve_url="http://localhost:8001/predict")

    # 1) Empty Redis registry -> fallback to self.litserve_url
    fallback_session = _FakeHTTPSession(
        {"http://localhost:8001/health": _FakeHTTPResponse(200, {"status": "healthy"})}
    )
    fallback_res = asyncio.run(scheduler.check_worker_health(fallback_session))
    assert fallback_res == {"status": "healthy"}
    assert fallback_session.get_urls == ["http://localhost:8001/health"]

    # 2) Registered multi-worker + vLLM endpoints -> probes all workers and deduplicated vLLM /health
    now = time.time()
    fake_queue.report_worker_status(
        "w-0",
        {"npu_index": 0, "port": 8001, "state": "busy", "vllm_urls": ["http://127.0.0.1:30025/v1"], "updated_at": now},
    )
    fake_queue.report_worker_status(
        "w-1",
        {
            "npu_index": 1,
            "port": 8002,
            "state": "idle",
            "vllm_urls": ["http://127.0.0.1:30025/v1", "http://127.0.0.1:30026/v1"],
            "updated_at": now,
        },
    )

    multi_session = _FakeHTTPSession(
        {
            "http://localhost:8001/health": _FakeHTTPResponse(200, {"status": "ok"}),
            "http://localhost:8002/health": _FakeHTTPResponse(200, {"status": "ok"}),
            "http://127.0.0.1:30025/health": _FakeHTTPResponse(200, {"status": "ok"}),
            "http://127.0.0.1:30026/health": _FakeHTTPResponse(503, {"status": "down"}),
        }
    )
    multi_res = asyncio.run(scheduler.check_worker_health(multi_session))
    assert multi_res["status"] == "degraded"
    assert multi_res["healthy"] is False
    assert multi_res["summary"] == {
        "workers_total": 2,
        "workers_healthy": 2,
        "vllm_total": 2,
        "vllm_healthy": 1,
    }
    assert "http://127.0.0.1:30025/health" in multi_session.get_urls
    assert "http://127.0.0.1:30026/health" in multi_session.get_urls


# =============================================================================
# 4. Worker Control, Cancel, SSE & Prometheus Router Tests (routes_workers.py)
# =============================================================================


def _make_user(user_id: str, username: str, role: UserRole) -> User:
    return User(
        user_id=user_id,
        username=username,
        email=f"{username}@tianshu.org",
        role=role,
        is_active=True,
        created_at="2026-01-01T00:00:00",
    )


def _build_test_client(monkeypatch, task_db: TaskDB, current_user_box: dict, cache_invalidations: list):
    app = FastAPI()
    monkeypatch.setattr(routes_workers, "_task_db", routes_workers._task_db)
    monkeypatch.setattr(routes_workers, "_invalidate_cache_fn", routes_workers._invalidate_cache_fn)
    routes_workers.bind_dependencies(task_db, lambda: cache_invalidations.append(1))
    app.include_router(routes_workers.router, prefix="/api/v1")
    app.dependency_overrides[get_current_active_user] = lambda: current_user_box["user"]
    return TestClient(app)


def test_workers_list_pause_resume_and_permissions(tmp_path, monkeypatch):
    runtime_dir = tmp_path / "runtime"
    monkeypatch.setenv("WORKER_RUNTIME_DIR", str(runtime_dir))
    monkeypatch.setenv("WORKER_COUNT", "4")

    fake_queue = make_fake_queue(instance_id="api-test")
    monkeypatch.setattr(routes_workers, "get_redis_queue", lambda: fake_queue)

    now = time.time()
    fake_queue.report_worker_status(
        "tianshu-host-0",
        {
            "npu_index": 0,
            "pid": 1001,
            "port": 8001,
            "state": "busy",
            "current_task_id": "task-active",
            "current_file_name": "book.pdf",
            "pages_per_min": 40.0,
            "vllm_urls": ["http://127.0.0.1:30025/v1"],
            "build_id": "2.0.0+abc",
            "started_at": now - 300,
            "updated_at": now,
        },
    )
    fake_queue.report_worker_status(
        "tianshu-host-1",
        {
            "npu_index": 1,
            "pid": 1002,
            "port": 8002,
            "state": "idle",
            "pages_per_min": 15.5,
            "started_at": now - 300,
            "updated_at": now,
        },
    )

    db = TaskDB(str(tmp_path / "tasks.db"))
    admin = _make_user("admin-1", "admin", UserRole.ADMIN)
    normal_user = _make_user("user-1", "alice", UserRole.USER)
    user_box = {"user": normal_user}
    invalidations: list[int] = []
    client = _build_test_client(monkeypatch, db, user_box, invalidations)

    # Regular user can view workers, but CANNOT pause/resume (requires QUEUE_MANAGE)
    resp = client.get("/api/v1/workers")
    assert resp.status_code == 200
    body = resp.json()
    assert body["success"] is True
    assert body["summary"]["total"] == 4
    assert body["summary"]["busy"] == 1
    assert body["summary"]["idle"] == 1
    assert body["summary"]["paused"] == 0
    assert body["summary"]["offline"] == 2

    assert client.post("/api/v1/workers/0/pause").status_code == 403
    assert client.post("/api/v1/workers/0/resume").status_code == 403

    # Admin pauses worker 0 (busy -> draining) and worker 1 (idle -> paused)
    user_box["user"] = admin
    pause0 = client.post("/api/v1/workers/0/pause")
    assert pause0.status_code == 200
    assert (runtime_dir / "worker_0.drain").is_file()
    assert not list(runtime_dir.glob("*.tmp"))

    pause1 = client.post("/api/v1/workers/1/pause")
    assert pause1.status_code == 200
    (runtime_dir / "worker_1.disabled").write_text("disabled", encoding="utf-8")

    after_pause = client.get("/api/v1/workers").json()
    by_idx = {w["npu_index"]: w for w in after_pause["workers"]}
    assert by_idx[0]["state"] == "draining"
    assert by_idx[0]["draining"] is True
    assert by_idx[1]["state"] == "paused"
    assert by_idx[1]["disabled"] is True
    assert after_pause["summary"]["paused"] == 1
    assert after_pause["summary"]["busy"] == 1

    # Admin resumes worker 1 -> removes both .drain and .disabled
    resume1 = client.post("/api/v1/workers/1/resume")
    assert resume1.status_code == 200
    assert not (runtime_dir / "worker_1.drain").exists()
    assert not (runtime_dir / "worker_1.disabled").exists()

    after_resume = client.get("/api/v1/workers").json()
    by_idx = {w["npu_index"]: w for w in after_resume["workers"]}
    assert by_idx[1]["state"] == "idle"


def test_task_cancel_single_and_parent_cascade_and_authz(tmp_path, monkeypatch):
    fake_queue = make_fake_queue(instance_id="cancel-test")
    monkeypatch.setattr(routes_workers, "get_redis_queue", lambda: fake_queue)

    db = TaskDB(str(tmp_path / "tasks.db"))
    alice = _make_user("user-alice", "alice", UserRole.USER)
    bob = _make_user("user-bob", "bob", UserRole.USER)
    admin = _make_user("admin-1", "admin", UserRole.ADMIN)
    user_box = {"user": bob}
    invalidations: list[int] = []
    client = _build_test_client(monkeypatch, db, user_box, invalidations)

    # Seed tasks owned by alice
    with db.get_cursor() as cursor:
        cursor.execute(
            "INSERT INTO tasks (task_id, file_name, status, user_id) VALUES (?, ?, ?, ?)",
            ("t-pending", "a.pdf", "pending", alice.user_id),
        )
        cursor.execute(
            "INSERT INTO tasks (task_id, file_name, status, user_id) VALUES (?, ?, ?, ?)",
            ("t-proc", "b.pdf", "processing", alice.user_id),
        )
        cursor.execute(
            "INSERT INTO tasks (task_id, file_name, status, user_id) VALUES (?, ?, ?, ?)",
            ("t-done", "c.pdf", "completed", alice.user_id),
        )
        cursor.execute(
            "INSERT INTO tasks (task_id, file_name, status, user_id, is_parent, child_count) VALUES (?, ?, ?, ?, 1, 3)",
            ("p-1", "big.pdf", "processing", alice.user_id),
        )
        cursor.execute(
            "INSERT INTO tasks (task_id, file_name, status, user_id, parent_task_id) VALUES (?, ?, ?, ?, ?)",
            ("c-pend", "big_1.pdf", "pending", alice.user_id, "p-1"),
        )
        cursor.execute(
            "INSERT INTO tasks (task_id, file_name, status, user_id, parent_task_id) VALUES (?, ?, ?, ?, ?)",
            ("c-proc", "big_2.pdf", "processing", alice.user_id, "p-1"),
        )
        cursor.execute(
            "INSERT INTO tasks (task_id, file_name, status, user_id, parent_task_id) VALUES (?, ?, ?, ?, ?)",
            ("c-done", "big_3.pdf", "completed", alice.user_id, "p-1"),
        )
    fake_queue.enqueue("t-pending", priority=1)
    fake_queue.enqueue("c-pend", priority=1)

    # Bob cannot cancel Alice's task
    assert client.post("/api/v1/tasks/t-pending/cancel").status_code == 403

    # Alice cancels her own pending task
    user_box["user"] = alice
    res_pend = client.post("/api/v1/tasks/t-pending/cancel")
    assert res_pend.status_code == 200
    assert res_pend.json()["status"] == "cancelled"
    assert db.get_task("t-pending")["status"] == "cancelled"
    assert db.get_task("t-pending")["error_message"] == "Cancelled by user"
    assert fake_queue.client.zcard(fake_queue.config.queue_key) == 1  # only c-pend remains

    # Alice cancels her own processing task -> signals Redis cancel set
    res_proc = client.post("/api/v1/tasks/t-proc/cancel")
    assert res_proc.status_code == 200
    assert res_proc.json()["status"] == "cancelling"
    assert fake_queue.is_cancel_requested("t-proc") is True

    # Completed task cannot be cancelled
    assert client.post("/api/v1/tasks/t-done/cancel").status_code == 409

    # Admin cancels parent task -> cascades to children
    user_box["user"] = admin
    res_parent = client.post("/api/v1/tasks/p-1/cancel")
    assert res_parent.status_code == 200
    payload = res_parent.json()
    assert payload["success"] is True
    assert "c-pend" in payload["cancelled_task_ids"]
    assert "p-1" in payload["cancelled_task_ids"]
    assert "c-proc" in payload["cancel_requested_task_ids"]
    assert db.get_task("p-1")["status"] == "cancelled"
    assert db.get_task("c-pend")["status"] == "cancelled"
    assert db.get_task("c-done")["status"] == "completed"
    assert fake_queue.is_cancel_requested("c-proc") is True
    assert fake_queue.client.zcard(fake_queue.config.queue_key) == 0
    assert len(invalidations) >= 3


def test_sse_events_stream_and_prometheus_metrics(tmp_path, monkeypatch):
    runtime_dir = tmp_path / "runtime"
    monkeypatch.setenv("WORKER_RUNTIME_DIR", str(runtime_dir))
    monkeypatch.setenv("WORKER_COUNT", "2")
    monkeypatch.delenv("METRICS_AUTH_TOKEN", raising=False)

    fake_queue = make_fake_queue(instance_id="obs-test")
    monkeypatch.setattr(routes_workers, "get_redis_queue", lambda: fake_queue)

    now = time.time()
    fake_queue.report_worker_status(
        "worker-0",
        {"npu_index": 0, "port": 8001, "state": "busy", "pages_per_min": 25.5, "updated_at": now},
    )

    db = TaskDB(str(tmp_path / "tasks.db"))
    with db.get_cursor() as cursor:
        cursor.execute("INSERT INTO tasks (task_id, file_name, status) VALUES ('t1', '1.pdf', 'pending')")
        cursor.execute("INSERT INTO tasks (task_id, file_name, status) VALUES ('t2', '2.pdf', 'completed')")

    admin = _make_user("admin-1", "admin", UserRole.ADMIN)
    client = _build_test_client(monkeypatch, db, {"user": admin}, [])

    # SSE stream with max_events=2
    sse_resp = client.get("/api/v1/events/stream?max_events=2&interval=0.05")
    assert sse_resp.status_code == 200
    assert "text/event-stream" in sse_resp.headers["content-type"]
    data_lines = [line[len("data: ") :] for line in sse_resp.text.splitlines() if line.startswith("data: ")]
    assert len(data_lines) == 2
    first_event = json.loads(data_lines[0])
    assert first_event["queue"]["pending"] == 1
    assert first_event["queue"]["completed"] == 1
    assert first_event["worker_summary"]["busy"] == 1
    assert first_event["worker_summary"]["offline"] == 1

    # Prometheus metrics
    metrics_resp = client.get("/api/v1/metrics")
    assert metrics_resp.status_code == 200
    text = metrics_resp.text
    assert 'tianshu_tasks_total{status="pending"} 1' in text
    assert 'tianshu_tasks_total{status="completed"} 1' in text
    assert 'tianshu_workers_total{state="busy"} 1' in text
    assert 'tianshu_workers_total{state="offline"} 1' in text
    assert "tianshu_pages_per_minute 25.5" in text


def test_litserve_worker_instance_is_picklable_for_spawn(tmp_path):
    import io
    from multiprocessing.reduction import ForkingPickler
    import pickle
    import litserve_worker

    worker = litserve_worker.MinerUWorkerAPI(
        output_dir=str(tmp_path / "out"),
        mineru_vllm_api_list=["http://localhost:30025/v1"],
    )
    # multiprocessing.Value can only be pickled inside an active spawn Popen; clear it to verify all other attrs.
    worker._global_worker_counter = None
    buf = io.BytesIO()
    ForkingPickler(buf).dump(worker)
    restored = pickle.loads(buf.getvalue())
    assert restored._active_subprocess is None
    assert restored._active_subprocess_lock is not None
    assert restored._cancel_event is not None and not restored._cancel_event.is_set()
    assert restored._throughput_lock is not None

