"""
MinerU Tianshu - Worker Monitoring, Control, Cancellation, SSE & Prometheus Metrics Routes
天枢 Worker 监控控制、任务取消、实时事件流与 Prometheus 指标路由
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Dict, List, Optional, Tuple

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import PlainTextResponse, StreamingResponse
from loguru import logger

from auth import Permission, User, get_current_active_user, require_permission

try:
    import redis_queue as _redis_queue_module
except ImportError:
    _redis_queue_module = None

router = APIRouter(tags=["Worker监控与控制"])

_task_db = None
_invalidate_cache_fn: Optional[Callable[[], None]] = None

_MARKER_PATTERN = re.compile(r"^worker_(\d+)\.(drain|disabled)$")
_STANDARD_TASK_STATUSES = (
    "pending",
    "processing",
    "merging",
    "completed",
    "failed",
    "paused",
    "cancelled",
)
_STANDARD_WORKER_STATES = ("busy", "idle", "draining", "paused", "offline")


def bind_dependencies(task_db, invalidate_cache_fn: Optional[Callable[[], None]] = None) -> None:
    """Bind TaskDB instance and optional queue-stats cache invalidator from api_server."""
    global _task_db, _invalidate_cache_fn
    _task_db = task_db
    _invalidate_cache_fn = invalidate_cache_fn


def _get_task_db():
    if _task_db is None:
        raise HTTPException(status_code=500, detail="Worker routes not initialized: task_db not bound")
    return _task_db


def _invalidate_cache() -> None:
    if callable(_invalidate_cache_fn):
        try:
            _invalidate_cache_fn()
        except Exception as exc:
            logger.debug(f"Cache invalidation skipped: {exc}")


def get_redis_queue():
    """Indirection wrapper so unit tests can patch either routes_workers or redis_queue."""
    if _redis_queue_module is None:
        return None
    try:
        return _redis_queue_module.get_redis_queue()
    except Exception:
        return None


def _get_worker_runtime_dir() -> Path:
    configured = os.getenv("WORKER_RUNTIME_DIR")
    if configured:
        return Path(configured)
    instance_id = (
        os.getenv("TIANSHU_INSTANCE_ID")
        or os.getenv("INSTANCE_ID")
        or "default"
    ).strip() or "default"
    return Path(tempfile.gettempdir()) / "mineru_tianshu" / instance_id


def _get_expected_worker_count() -> int:
    for env_name in ("WORKER_COUNT", "COMPUTE_WORKER_COUNT", "NPU_COUNT"):
        raw = os.getenv(env_name)
        if raw and raw.strip():
            try:
                return max(int(raw.strip()), 0)
            except ValueError:
                continue
    return 0


def _format_iso_timestamp(value) -> Optional[str]:
    if value is None or value == "":
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return datetime.fromtimestamp(float(value), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return str(value)


def _scan_worker_markers(runtime_dir: Path) -> Tuple[set[int], set[int]]:
    drained: set[int] = set()
    disabled: set[int] = set()
    if not runtime_dir.is_dir():
        return drained, disabled
    try:
        for entry in runtime_dir.iterdir():
            match = _MARKER_PATTERN.match(entry.name)
            if not match:
                continue
            idx = int(match.group(1))
            kind = match.group(2)
            if kind == "drain":
                drained.add(idx)
            elif kind == "disabled":
                disabled.add(idx)
    except OSError as exc:
        logger.debug(f"Failed scanning worker markers in {runtime_dir}: {exc}")
    return drained, disabled


def _collect_workers_snapshot(max_age_seconds: Optional[float] = None) -> Tuple[List[Dict], Dict[str, int]]:
    if max_age_seconds is None:
        try:
            max_age_seconds = float(os.getenv("WORKER_HEARTBEAT_TTL_SECONDS", "60"))
        except ValueError:
            max_age_seconds = 60.0

    runtime_dir = _get_worker_runtime_dir()
    drained_indices, disabled_indices = _scan_worker_markers(runtime_dir)

    raw_workers: List[Dict] = []
    rq = get_redis_queue()
    if rq and hasattr(rq, "list_worker_statuses"):
        try:
            raw_workers = rq.list_worker_statuses(max_age_seconds=max_age_seconds) or []
        except Exception as exc:
            logger.warning(f"⚠️ Failed to read worker telemetry from Redis: {exc}")

    workers: List[Dict] = []
    seen_indices: set[int] = set()

    for record in raw_workers:
        npu_index = record.get("npu_index")
        if npu_index is not None:
            try:
                npu_index = int(npu_index)
                seen_indices.add(npu_index)
            except (TypeError, ValueError):
                npu_index = None

        is_draining = npu_index in drained_indices if npu_index is not None else False
        is_disabled = npu_index in disabled_indices if npu_index is not None else False
        current_task_id = record.get("current_task_id")
        reported_state = str(record.get("state") or ("busy" if current_task_id else "idle")).lower()

        if is_draining or is_disabled:
            effective_state = "draining" if current_task_id else "paused"
        elif reported_state in ("busy", "idle", "draining", "paused", "offline"):
            effective_state = reported_state
        else:
            effective_state = "busy" if current_task_id else "idle"

        try:
            pages_per_min = float(record.get("pages_per_min") or 0.0)
        except (TypeError, ValueError):
            pages_per_min = 0.0

        workers.append(
            {
                "worker_id": record.get("worker_id") or (f"worker-{npu_index}" if npu_index is not None else "worker"),
                "worker_index": npu_index,
                "npu_index": npu_index,
                "pid": record.get("pid"),
                "port": record.get("port"),
                "vllm_urls": list(record.get("vllm_urls") or []),
                "state": effective_state,
                "draining": is_draining or effective_state == "draining",
                "disabled": is_disabled,
                "current_task_id": current_task_id,
                "current_file_name": record.get("current_file_name"),
                "started_at": _format_iso_timestamp(record.get("started_at")),
                "pages_per_min": round(pages_per_min, 2),
                "build_id": record.get("build_id"),
                "updated_at": _format_iso_timestamp(record.get("updated_at")),
            }
        )

    expected_count = _get_expected_worker_count()
    known_indices = set(range(expected_count)) | drained_indices | disabled_indices
    for idx in sorted(known_indices - seen_indices):
        is_draining = idx in drained_indices
        is_disabled = idx in disabled_indices
        workers.append(
            {
                "worker_id": f"worker-{idx}",
                "worker_index": idx,
                "npu_index": idx,
                "pid": None,
                "port": None,
                "vllm_urls": [],
                "state": "paused" if (is_draining or is_disabled) else "offline",
                "draining": is_draining,
                "disabled": is_disabled,
                "current_task_id": None,
                "current_file_name": None,
                "started_at": None,
                "pages_per_min": 0.0,
                "build_id": None,
                "updated_at": None,
            }
        )

    workers.sort(
        key=lambda item: (
            item["npu_index"] if isinstance(item.get("npu_index"), int) else 999,
            str(item.get("worker_id", "")),
        )
    )

    summary = {
        "total": len(workers),
        "busy": sum(1 for w in workers if w["state"] in ("busy", "draining")),
        "idle": sum(1 for w in workers if w["state"] == "idle"),
        "paused": sum(1 for w in workers if w["state"] == "paused"),
        "draining": sum(1 for w in workers if w["state"] == "draining"),
        "offline": sum(1 for w in workers if w["state"] == "offline"),
    }
    return workers, summary


def _extract_task_counts(task_db) -> Dict[str, int]:
    raw_stats = task_db.get_queue_stats() if task_db is not None else {}
    counts: Dict[str, int] = {status: 0 for status in _STANDARD_TASK_STATUSES}
    for key, value in (raw_stats or {}).items():
        if key.startswith("_"):
            continue
        if isinstance(value, int) and not isinstance(value, bool):
            counts[key] = value
    return counts


def _escape_prom_label(value: str) -> str:
    return str(value).replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


@router.get("/workers")
def list_workers(
    current_user: User = Depends(require_permission(Permission.QUEUE_VIEW)),
):
    """获取所有 Worker 实时状态（融合 Redis 遥测与 WORKER_RUNTIME_DIR 的 .drain/.disabled 标记）。"""
    workers, summary = _collect_workers_snapshot()
    return {
        "success": True,
        "workers": workers,
        "summary": summary,
    }


@router.post("/workers/{worker_index}/pause")
def pause_worker(
    worker_index: int,
    current_user: User = Depends(require_permission(Permission.QUEUE_MANAGE)),
):
    """原子写入 worker_{idx}.drain 标记文件，通知指定 Worker 停止领取新任务。"""
    if worker_index < 0:
        raise HTTPException(status_code=400, detail="worker_index must be non-negative")

    runtime_dir = _get_worker_runtime_dir()
    runtime_dir.mkdir(parents=True, exist_ok=True)
    drain_path = runtime_dir / f"worker_{worker_index}.drain"
    tmp_path = runtime_dir / f".worker_{worker_index}.drain.{os.getpid()}.{uuid.uuid4().hex}.tmp"
    payload = {
        "worker_index": worker_index,
        "requested_by": current_user.username,
        "requested_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    try:
        tmp_path.write_text(json.dumps(payload, ensure_ascii=False) + "\n", encoding="utf-8")
        os.replace(tmp_path, drain_path)
    except Exception as exc:
        tmp_path.unlink(missing_ok=True)
        logger.error(f"❌ Failed to write drain marker {drain_path}: {exc}")
        raise HTTPException(status_code=500, detail=f"Failed to pause worker {worker_index}: {exc}") from exc

    logger.info(f"⏸️ Worker {worker_index} pause/drain requested by {current_user.username}: {drain_path}")
    return {
        "success": True,
        "worker_index": worker_index,
        "drain_file": str(drain_path),
        "message": f"Worker {worker_index} drain requested",
    }


@router.post("/workers/{worker_index}/resume")
def resume_worker(
    worker_index: int,
    current_user: User = Depends(require_permission(Permission.QUEUE_MANAGE)),
):
    """移除 worker_{idx}.drain 与 worker_{idx}.disabled 标记文件，恢复指定 Worker 领取任务。"""
    if worker_index < 0:
        raise HTTPException(status_code=400, detail="worker_index must be non-negative")

    runtime_dir = _get_worker_runtime_dir()
    removed: List[str] = []
    for suffix in ("drain", "disabled"):
        marker_path = runtime_dir / f"worker_{worker_index}.{suffix}"
        if marker_path.exists():
            try:
                marker_path.unlink(missing_ok=True)
                removed.append(marker_path.name)
            except OSError as exc:
                logger.error(f"❌ Failed to remove worker marker {marker_path}: {exc}")
                raise HTTPException(status_code=500, detail=f"Failed to resume worker {worker_index}: {exc}") from exc

    logger.info(f"▶️ Worker {worker_index} resumed by {current_user.username} (removed={removed})")
    return {
        "success": True,
        "worker_index": worker_index,
        "removed": removed,
        "message": f"Worker {worker_index} resumed",
    }


@router.post("/tasks/{task_id}/cancel")
def cancel_task(
    task_id: str,
    current_user: User = Depends(get_current_active_user),
):
    """取消任务：pending/paused 直接落库取消并移出 Redis；processing 发送运行中取消信号；父任务级联取消子分片。"""
    db = _get_task_db()
    task = db.get_task(task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    if not current_user.has_permission(Permission.TASK_DELETE_ALL):
        if task.get("user_id") != current_user.user_id:
            raise HTTPException(status_code=403, detail="Permission denied")

    status = str(task.get("status") or "").lower()
    is_parent = bool(task.get("is_parent"))
    rq = get_redis_queue()

    cancelled_ids: List[str] = []
    cancel_requested_ids: List[str] = []
    redis_pending_removals: List[str] = []
    redis_cancel_signals: List[str] = []

    def _cancel_rows_in_db(cursor, ids: List[str]) -> List[str]:
        if not ids:
            return []
        placeholders = ",".join("?" for _ in ids)
        cursor.execute(
            f"""
            UPDATE tasks
            SET status = 'cancelled',
                error_message = 'Cancelled by user',
                completed_at = COALESCE(completed_at, CURRENT_TIMESTAMP)
            WHERE task_id IN ({placeholders})
              AND status IN ('pending', 'paused', 'processing', 'merging')
            """,
            ids,
        )
        return list(ids)

    if is_parent:
        children = db.get_child_tasks(task_id) if hasattr(db, "get_child_tasks") else []
        pending_child_ids = [c["task_id"] for c in children if c.get("status") in ("pending", "paused")]
        running_child_ids = [c["task_id"] for c in children if c.get("status") in ("processing", "merging")]

        if status in ("completed", "failed", "cancelled") and not pending_child_ids and not running_child_ids:
            raise HTTPException(status_code=409, detail=f"Task cannot be cancelled in status '{status}'")

        direct_db_cancel_ids: List[str] = list(pending_child_ids)
        redis_pending_removals.extend(pending_child_ids)

        if status in ("pending", "paused"):
            direct_db_cancel_ids.append(task_id)
            redis_pending_removals.append(task_id)
        elif status in ("processing", "merging"):
            direct_db_cancel_ids.append(task_id)
            redis_pending_removals.append(task_id)
            redis_cancel_signals.append(task_id)

        if running_child_ids:
            if rq and hasattr(rq, "request_cancel"):
                redis_cancel_signals.extend(running_child_ids)
                cancel_requested_ids.extend(running_child_ids)
            else:
                direct_db_cancel_ids.extend(running_child_ids)

        with db.get_cursor() as cursor:
            cancelled_ids.extend(_cancel_rows_in_db(cursor, direct_db_cancel_ids))
    else:
        if status in ("completed", "failed", "cancelled"):
            raise HTTPException(status_code=409, detail=f"Task cannot be cancelled in status '{status}'")

        if status in ("pending", "paused"):
            with db.get_cursor() as cursor:
                cursor.execute(
                    """
                    UPDATE tasks
                    SET status = 'cancelled',
                        error_message = 'Cancelled by user',
                        completed_at = COALESCE(completed_at, CURRENT_TIMESTAMP)
                    WHERE task_id = ? AND status IN ('pending', 'paused')
                    """,
                    (task_id,),
                )
                if cursor.rowcount > 0:
                    cancelled_ids.append(task_id)
            redis_pending_removals.append(task_id)
        elif status in ("processing", "merging"):
            if rq and hasattr(rq, "request_cancel"):
                redis_cancel_signals.append(task_id)
                cancel_requested_ids.append(task_id)
            else:
                with db.get_cursor() as cursor:
                    cancelled_ids.extend(_cancel_rows_in_db(cursor, [task_id]))
        else:
            raise HTTPException(status_code=409, detail=f"Task cannot be cancelled in status '{status}'")

    if rq:
        for tid in redis_pending_removals:
            if hasattr(rq, "remove_pending"):
                try:
                    rq.remove_pending(tid)
                except Exception as exc:
                    logger.warning(f"⚠️ Failed to remove pending task {tid} from Redis: {exc}")
        for tid in redis_cancel_signals:
            if hasattr(rq, "request_cancel"):
                try:
                    rq.request_cancel(tid)
                except Exception as exc:
                    logger.warning(f"⚠️ Failed to signal cancel for task {tid} in Redis: {exc}")

    _invalidate_cache()
    result_status = "cancelled" if task_id in cancelled_ids and not cancel_requested_ids else "cancelling"
    logger.info(
        f"🛑 Task cancel requested: task_id={task_id} by={current_user.username} "
        f"cancelled={len(cancelled_ids)} signal_sent={len(cancel_requested_ids)}"
    )
    return {
        "success": True,
        "task_id": task_id,
        "status": result_status,
        "cancelled_task_ids": cancelled_ids,
        "cancel_requested_task_ids": cancel_requested_ids,
        "message": (
            "Task cancelled"
            if result_status == "cancelled"
            else "Cancellation requested for running task(s)"
        ),
    }


@router.get("/events/stream")
async def stream_events(
    request: Request,
    max_events: Optional[int] = Query(None, ge=1, le=1000, description="最多推送事件数（用于测试）"),
    interval: float = Query(2.0, ge=0.05, le=60.0, description="事件推送间隔（秒）"),
    current_user: User = Depends(require_permission(Permission.QUEUE_VIEW)),
):
    """SSE 实时事件流，周期推送队列状态与 Worker 遥测快照。"""
    db = _get_task_db()

    async def event_generator():
        sent = 0
        while True:
            if await request.is_disconnected():
                break

            queue_counts = _extract_task_counts(db)
            workers, worker_summary = _collect_workers_snapshot()
            payload = {
                "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "queue": queue_counts,
                "workers": workers,
                "worker_summary": worker_summary,
            }
            yield f"event: snapshot\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n"
            sent += 1
            if max_events is not None and sent >= max_events:
                break
            await asyncio.sleep(interval)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@router.get("/metrics")
def prometheus_metrics(request: Request):
    """Prometheus 文本格式指标暴露。"""
    expected_token = os.getenv("METRICS_AUTH_TOKEN")
    if expected_token:
        auth_header = request.headers.get("authorization", "")
        if auth_header != f"Bearer {expected_token}":
            raise HTTPException(status_code=401, detail="Invalid metrics bearer token")

    db = _get_task_db()
    task_counts = _extract_task_counts(db)
    workers, _summary = _collect_workers_snapshot()

    worker_state_counts: Dict[str, int] = {state: 0 for state in _STANDARD_WORKER_STATES}
    total_pages_per_min = 0.0
    for worker in workers:
        w_state = worker.get("state") or "offline"
        worker_state_counts[w_state] = worker_state_counts.get(w_state, 0) + 1
        if w_state != "offline":
            try:
                total_pages_per_min += float(worker.get("pages_per_min") or 0.0)
            except (TypeError, ValueError):
                pass

    lines = [
        "# HELP tianshu_tasks_total Total number of tasks by status.",
        "# TYPE tianshu_tasks_total gauge",
    ]
    for status_name in sorted(task_counts.keys()):
        lines.append(f'tianshu_tasks_total{{status="{_escape_prom_label(status_name)}"}} {task_counts[status_name]}')

    lines.extend(
        [
            "# HELP tianshu_workers_total Total number of workers by state.",
            "# TYPE tianshu_workers_total gauge",
        ]
    )
    for state_name in _STANDARD_WORKER_STATES:
        lines.append(f'tianshu_workers_total{{state="{_escape_prom_label(state_name)}"}} {worker_state_counts[state_name]}')

    lines.extend(
        [
            "# HELP tianshu_pages_per_minute Aggregate recent worker throughput in pages per minute.",
            "# TYPE tianshu_pages_per_minute gauge",
            f"tianshu_pages_per_minute {round(total_pages_per_min, 2)}",
        ]
    )

    body = "\n".join(lines) + "\n"
    return PlainTextResponse(content=body, media_type="text/plain; version=0.0.4; charset=utf-8")
