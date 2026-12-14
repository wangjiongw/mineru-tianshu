"""
MinerU Tianshu - Batch Repository
平台原生批次管理仓储层

提供批次 CRUD、任务进度聚合、批量重试/暂停/恢复/取消及 CSV 汇总导出。
"""

import csv
import io
import json
import uuid
from typing import Any, Dict, List, Optional

from loguru import logger

try:
    from task_db import REDIS_QUEUE_AVAILABLE, get_redis_queue
except ImportError:
    REDIS_QUEUE_AVAILABLE = False

    def get_redis_queue():
        return None


BATCH_TASK_COLUMNS = (
    "task_id, file_name, file_path, status, priority, backend, options, result_path, "
    "error_message, created_at, started_at, completed_at, worker_id, shared_read, "
    "file_hash, lang, method, preserve_all_artifacts, retry_count, parent_task_id, "
    "is_parent, child_count, child_completed, user_id, page_count, processing_seconds, "
    "worker_group_index, worker_child_index, batch_id"
)

CSV_SUMMARY_FIELDS = (
    "batch_id",
    "task_id",
    "file_name",
    "status",
    "backend",
    "priority",
    "page_count",
    "processing_seconds",
    "retry_count",
    "created_at",
    "started_at",
    "completed_at",
    "result_path",
    "error_message",
)


def _empty_progress() -> Dict[str, Any]:
    return {
        "total": 0,
        "pending": 0,
        "processing": 0,
        "merging": 0,
        "completed": 0,
        "failed": 0,
        "paused": 0,
        "cancelled": 0,
        "total_pages": 0,
        "avg_processing_seconds": 0.0,
    }


def _derive_batch_status(stored_status: str, progress: Dict[str, Any]) -> str:
    """结合显式状态与任务进度推导批次有效状态（不产生写锁）"""
    if stored_status in ("paused", "cancelled"):
        return stored_status
    total = int(progress.get("total") or 0)
    if total == 0:
        return stored_status or "active"
    active_count = (
        int(progress.get("pending") or 0)
        + int(progress.get("processing") or 0)
        + int(progress.get("merging") or 0)
        + int(progress.get("paused") or 0)
    )
    if active_count > 0:
        return "active"
    failed = int(progress.get("failed") or 0)
    completed = int(progress.get("completed") or 0)
    cancelled = int(progress.get("cancelled") or 0)
    if failed > 0:
        return "failed"
    if completed > 0:
        return "completed"
    if cancelled == total:
        return "cancelled"
    return stored_status or "active"


def _row_to_batch(row: Any, progress: Optional[Dict[str, Any]] = None, max_completed_at: Optional[str] = None) -> Dict[str, Any]:
    raw_options = row["default_options"]
    parsed_options: Dict[str, Any] = {}
    if raw_options:
        try:
            loaded = json.loads(raw_options)
            if isinstance(loaded, dict):
                parsed_options = loaded
        except (TypeError, ValueError):
            parsed_options = {}

    item: Dict[str, Any] = {
        "batch_id": row["batch_id"],
        "name": row["name"],
        "user_id": row["user_id"],
        "source_root": row["source_root"],
        "output_root": row["output_root"],
        "default_options": parsed_options,
        "status": row["status"] or "active",
        "created_at": row["created_at"],
        "completed_at": row["completed_at"],
    }
    if progress is not None:
        item["progress"] = progress
        derived_status = _derive_batch_status(item["status"], progress)
        item["status"] = derived_status
        if derived_status in ("completed", "failed", "cancelled") and not item["completed_at"] and max_completed_at:
            item["completed_at"] = max_completed_at
    return item


class BatchRepository:
    """平台原生批次管理仓储类"""

    def __init__(self, task_db):
        self.task_db = task_db

    def create_batch(
        self,
        name: str,
        user_id: Optional[str] = None,
        source_root: Optional[str] = None,
        output_root: Optional[str] = None,
        default_options: Optional[Dict[str, Any]] = None,
        batch_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """创建新批次"""
        clean_name = (name or "").strip()
        if not clean_name:
            raise ValueError("Batch name must not be empty")
        bid = batch_id or str(uuid.uuid4())
        options_json = json.dumps(default_options or {}, ensure_ascii=False)

        with self.task_db.get_cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO batches (
                    batch_id, name, user_id, source_root, output_root, default_options, status
                )
                VALUES (?, ?, ?, ?, ?, ?, 'active')
                """,
                (bid, clean_name, user_id, source_root, output_root, options_json),
            )

        return self.get_batch(bid)

    def _aggregate_progress_map(self, cursor, batch_ids: List[str]) -> Dict[str, tuple[Dict[str, Any], Optional[str]]]:
        """批量聚合多个批次的顶层任务进度（避免 N+1 查询）"""
        if not batch_ids:
            return {}
        placeholders = ",".join("?" for _ in batch_ids)
        cursor.execute(
            f"""
            SELECT
                batch_id,
                COUNT(*) AS total,
                SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END) AS pending,
                SUM(CASE WHEN status = 'processing' THEN 1 ELSE 0 END) AS processing,
                SUM(CASE WHEN status = 'merging' THEN 1 ELSE 0 END) AS merging,
                SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) AS completed,
                SUM(CASE WHEN status IN ('failed', 'timeout') THEN 1 ELSE 0 END) AS failed,
                SUM(CASE WHEN status = 'paused' THEN 1 ELSE 0 END) AS paused,
                SUM(CASE WHEN status = 'cancelled' THEN 1 ELSE 0 END) AS cancelled,
                COALESCE(SUM(COALESCE(page_count, 0)), 0) AS total_pages,
                AVG(CASE WHEN processing_seconds IS NOT NULL THEN processing_seconds END) AS avg_processing_seconds,
                MAX(completed_at) AS max_completed_at
            FROM tasks
            WHERE batch_id IN ({placeholders})
              AND parent_task_id IS NULL
            GROUP BY batch_id
            """,
            batch_ids,
        )
        result: Dict[str, tuple[Dict[str, Any], Optional[str]]] = {}
        for row in cursor.fetchall():
            avg_sec = row["avg_processing_seconds"]
            progress = {
                "total": int(row["total"] or 0),
                "pending": int(row["pending"] or 0),
                "processing": int(row["processing"] or 0),
                "merging": int(row["merging"] or 0),
                "completed": int(row["completed"] or 0),
                "failed": int(row["failed"] or 0),
                "paused": int(row["paused"] or 0),
                "cancelled": int(row["cancelled"] or 0),
                "total_pages": int(row["total_pages"] or 0),
                "avg_processing_seconds": round(float(avg_sec), 3) if avg_sec is not None else 0.0,
            }
            result[row["batch_id"]] = (progress, row["max_completed_at"])
        return result

    def get_batch_progress(self, batch_id: str) -> Dict[str, Any]:
        """获取单个批次的聚合进度"""
        with self.task_db.get_cursor() as cursor:
            agg = self._aggregate_progress_map(cursor, [batch_id])
        if batch_id in agg:
            return agg[batch_id][0]
        return _empty_progress()

    def get_batch(self, batch_id: str, include_progress: bool = True) -> Optional[Dict[str, Any]]:
        """获取批次详情"""
        with self.task_db.get_cursor() as cursor:
            cursor.execute("SELECT * FROM batches WHERE batch_id = ?", (batch_id,))
            row = cursor.fetchone()
            if not row:
                return None
            if not include_progress:
                return _row_to_batch(row)
            agg = self._aggregate_progress_map(cursor, [batch_id])
            progress, max_completed_at = agg.get(batch_id, (_empty_progress(), None))
            return _row_to_batch(row, progress=progress, max_completed_at=max_completed_at)

    def list_batches(
        self,
        user_id: Optional[str] = None,
        status: Optional[str] = None,
        page: int = 1,
        page_size: int = 20,
    ) -> Dict[str, Any]:
        """分页列出批次（含实时进度聚合）"""
        page = max(int(page), 1)
        page_size = max(min(int(page_size), 200), 1)
        offset = (page - 1) * page_size

        where_parts: List[str] = []
        params: List[Any] = []
        if user_id is not None:
            where_parts.append("user_id = ?")
            params.append(user_id)
        where_sql = f"WHERE {' AND '.join(where_parts)}" if where_parts else ""

        with self.task_db.get_cursor() as cursor:
            if not status:
                cursor.execute(f"SELECT COUNT(*) AS cnt FROM batches {where_sql}", params)
                total = int(cursor.fetchone()["cnt"])
                cursor.execute(
                    f"""
                    SELECT * FROM batches
                    {where_sql}
                    ORDER BY created_at DESC, batch_id DESC
                    LIMIT ? OFFSET ?
                    """,
                    [*params, page_size, offset],
                )
                rows = cursor.fetchall()
                batch_ids = [row["batch_id"] for row in rows]
                agg_map = self._aggregate_progress_map(cursor, batch_ids)
                batches = []
                for row in rows:
                    progress, max_completed_at = agg_map.get(row["batch_id"], (_empty_progress(), None))
                    batches.append(_row_to_batch(row, progress=progress, max_completed_at=max_completed_at))
                return {
                    "total": total,
                    "page": page,
                    "page_size": page_size,
                    "batches": batches,
                }

            # 按有效状态筛选时，在聚合后过滤并分页，确保派生完成/失败状态准确匹配
            cursor.execute(
                f"SELECT * FROM batches {where_sql} ORDER BY created_at DESC, batch_id DESC",
                params,
            )
            all_rows = cursor.fetchall()
            all_ids = [row["batch_id"] for row in all_rows]
            agg_map = self._aggregate_progress_map(cursor, all_ids)
            filtered = []
            for row in all_rows:
                progress, max_completed_at = agg_map.get(row["batch_id"], (_empty_progress(), None))
                item = _row_to_batch(row, progress=progress, max_completed_at=max_completed_at)
                if item["status"] == status:
                    filtered.append(item)
            total = len(filtered)
            return {
                "total": total,
                "page": page,
                "page_size": page_size,
                "batches": filtered[offset : offset + page_size],
            }

    def update_batch(self, batch_id: str, **kwargs: Any) -> Optional[Dict[str, Any]]:
        """更新批次元数据"""
        allowed = {"name", "source_root", "output_root", "default_options", "status", "completed_at"}
        updates: Dict[str, Any] = {}
        for key, value in kwargs.items():
            if key not in allowed:
                continue
            if key == "default_options" and value is not None:
                updates[key] = json.dumps(value, ensure_ascii=False)
            else:
                updates[key] = value
        if not updates:
            return self.get_batch(batch_id)

        set_clause = ", ".join(f"{k} = ?" for k in updates.keys())
        values = [*updates.values(), batch_id]
        with self.task_db.get_cursor() as cursor:
            cursor.execute(f"UPDATE batches SET {set_clause} WHERE batch_id = ?", values)
            if cursor.rowcount == 0:
                return None
        return self.get_batch(batch_id)

    def delete_batch(self, batch_id: str) -> bool:
        """删除批次元数据并将关联任务的 batch_id 置空（不删除任务历史与文件）"""
        with self.task_db.get_cursor() as cursor:
            cursor.execute("UPDATE tasks SET batch_id = NULL WHERE batch_id = ?", (batch_id,))
            cursor.execute("DELETE FROM batches WHERE batch_id = ?", (batch_id,))
            return cursor.rowcount > 0

    def list_batch_tasks(
        self,
        batch_id: str,
        status: Optional[str] = None,
        top_level_only: bool = True,
        limit: int = 200,
        offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """列出批次内的任务（排除大字段 data）"""
        where_parts = ["batch_id = ?"]
        params: List[Any] = [batch_id]
        if top_level_only:
            where_parts.append("parent_task_id IS NULL")
        if status:
            where_parts.append("status = ?")
            params.append(status)
        where_sql = " AND ".join(where_parts)

        with self.task_db.get_cursor() as cursor:
            cursor.execute(
                f"""
                SELECT {BATCH_TASK_COLUMNS}
                FROM tasks
                WHERE {where_sql}
                ORDER BY created_at ASC, task_id ASC
                LIMIT ? OFFSET ?
                """,
                [*params, max(int(limit), 1), max(int(offset), 0)],
            )
            return [dict(row) for row in cursor.fetchall()]

    def retry_failed(self, batch_id: str) -> Dict[str, Any]:
        """批量重试批次内所有 failed / timeout 顶层任务（兼容拆分父任务）"""
        with self.task_db.get_cursor() as cursor:
            cursor.execute("SELECT batch_id FROM batches WHERE batch_id = ?", (batch_id,))
            if not cursor.fetchone():
                raise KeyError(f"Batch not found: {batch_id}")
            cursor.execute(
                """
                SELECT task_id
                FROM tasks
                WHERE batch_id = ?
                  AND parent_task_id IS NULL
                  AND status IN ('failed', 'timeout')
                ORDER BY created_at ASC, task_id ASC
                """,
                (batch_id,),
            )
            failed_task_ids = [row["task_id"] for row in cursor.fetchall()]

        retried_task_ids: List[str] = []
        enqueue_failed_task_ids: List[str] = []
        for task_id in failed_task_ids:
            info = self.task_db.retry_failed_logical_task(task_id)
            if info.get("enqueue_failed_task_ids"):
                enqueue_failed_task_ids.extend(info["enqueue_failed_task_ids"])
            elif info.get("requeued_task_ids") or info.get("mode") in {
                "split_ready_to_merge",
                "split_awaiting_children",
            }:
                retried_task_ids.append(task_id)

        if retried_task_ids:
            with self.task_db.get_cursor() as cursor:
                cursor.execute(
                    "UPDATE batches SET status = 'active', completed_at = NULL WHERE batch_id = ?",
                    (batch_id,),
                )

        return {
            "batch_id": batch_id,
            "retried_count": len(retried_task_ids),
            "retried_task_ids": retried_task_ids,
            "enqueue_failed_task_ids": enqueue_failed_task_ids,
        }

    def pause_batch(self, batch_id: str) -> Dict[str, Any]:
        """暂停批次：暂停所有 pending 顶层任务及拆分父任务的 pending 子任务"""
        with self.task_db.get_cursor() as cursor:
            cursor.execute("SELECT batch_id FROM batches WHERE batch_id = ?", (batch_id,))
            if not cursor.fetchone():
                raise KeyError(f"Batch not found: {batch_id}")
            cursor.execute(
                """
                SELECT DISTINCT t.task_id
                FROM tasks t
                WHERE t.batch_id = ?
                  AND t.parent_task_id IS NULL
                  AND (
                      t.status = 'pending'
                      OR (
                          t.is_parent = 1
                          AND EXISTS (
                              SELECT 1 FROM tasks c
                              WHERE c.parent_task_id = t.task_id AND c.status = 'pending'
                          )
                      )
                  )
                ORDER BY t.created_at ASC, t.task_id ASC
                """,
                (batch_id,),
            )
            candidate_ids = [row["task_id"] for row in cursor.fetchall()]

        paused_task_ids: List[str] = []
        for task_id in candidate_ids:
            if self.task_db.pause_task(task_id):
                paused_task_ids.append(task_id)

        with self.task_db.get_cursor() as cursor:
            cursor.execute("UPDATE batches SET status = 'paused' WHERE batch_id = ?", (batch_id,))

        return {
            "batch_id": batch_id,
            "status": "paused",
            "paused_count": len(paused_task_ids),
            "paused_task_ids": paused_task_ids,
        }

    def resume_batch(self, batch_id: str) -> Dict[str, Any]:
        """恢复批次：将 paused 顶层任务及其 paused 子分片恢复为 pending 并重新入队"""
        with self.task_db.get_cursor() as cursor:
            cursor.execute("SELECT batch_id FROM batches WHERE batch_id = ?", (batch_id,))
            if not cursor.fetchone():
                raise KeyError(f"Batch not found: {batch_id}")
            cursor.execute(
                """
                SELECT DISTINCT t.task_id
                FROM tasks t
                WHERE t.batch_id = ?
                  AND t.parent_task_id IS NULL
                  AND (
                      t.status = 'paused'
                      OR (
                          t.is_parent = 1
                          AND EXISTS (
                              SELECT 1 FROM tasks c
                              WHERE c.parent_task_id = t.task_id AND c.status = 'paused'
                          )
                      )
                  )
                ORDER BY t.created_at ASC, t.task_id ASC
                """,
                (batch_id,),
            )
            candidate_ids = [row["task_id"] for row in cursor.fetchall()]

        resumed_task_ids: List[str] = []
        for task_id in candidate_ids:
            if self.task_db.resume_task(task_id):
                resumed_task_ids.append(task_id)

        with self.task_db.get_cursor() as cursor:
            cursor.execute(
                "UPDATE batches SET status = 'active', completed_at = NULL WHERE batch_id = ?",
                (batch_id,),
            )

        return {
            "batch_id": batch_id,
            "status": "active",
            "resumed_count": len(resumed_task_ids),
            "resumed_task_ids": resumed_task_ids,
        }

    def cancel_batch(self, batch_id: str) -> Dict[str, Any]:
        """取消批次：取消所有非终态顶层任务及关联子分片，并同步清理 Redis / 发出运行中取消信号"""
        pending_or_paused_ids: List[str] = []
        running_ids: List[str] = []
        cancelled_top_level_ids: List[str] = []

        with self.task_db.get_cursor() as cursor:
            cursor.execute("SELECT batch_id FROM batches WHERE batch_id = ?", (batch_id,))
            if not cursor.fetchone():
                raise KeyError(f"Batch not found: {batch_id}")

            cursor.execute(
                """
                SELECT task_id, status, is_parent
                FROM tasks
                WHERE batch_id = ?
                  AND parent_task_id IS NULL
                  AND status IN ('pending', 'paused', 'processing', 'merging')
                ORDER BY created_at ASC, task_id ASC
                """,
                (batch_id,),
            )
            top_rows = [dict(row) for row in cursor.fetchall()]
            cancelled_top_level_ids = [row["task_id"] for row in top_rows]

            all_target_ids: List[str] = []
            for row in top_rows:
                tid = row["task_id"]
                all_target_ids.append(tid)
                if row["status"] in ("pending", "paused"):
                    pending_or_paused_ids.append(tid)
                else:
                    running_ids.append(tid)

            parent_ids = [row["task_id"] for row in top_rows if row.get("is_parent")]
            if parent_ids:
                placeholders = ",".join("?" for _ in parent_ids)
                cursor.execute(
                    f"""
                    SELECT task_id, status
                    FROM tasks
                    WHERE parent_task_id IN ({placeholders})
                      AND status IN ('pending', 'paused', 'processing', 'merging')
                    """,
                    parent_ids,
                )
                for child in cursor.fetchall():
                    cid = child["task_id"]
                    all_target_ids.append(cid)
                    if child["status"] in ("pending", "paused"):
                        pending_or_paused_ids.append(cid)
                    else:
                        running_ids.append(cid)

            if all_target_ids:
                placeholders = ",".join("?" for _ in all_target_ids)
                cursor.execute(
                    f"""
                    UPDATE tasks
                    SET status = 'cancelled',
                        completed_at = CURRENT_TIMESTAMP,
                        error_message = COALESCE(error_message, 'Cancelled by batch cancel')
                    WHERE task_id IN ({placeholders})
                      AND status IN ('pending', 'paused', 'processing', 'merging')
                    """,
                    all_target_ids,
                )

            cursor.execute(
                "UPDATE batches SET status = 'cancelled', completed_at = CURRENT_TIMESTAMP WHERE batch_id = ?",
                (batch_id,),
            )

        for tid in pending_or_paused_ids:
            self.task_db._remove_from_redis_pending(tid)

        if running_ids and REDIS_QUEUE_AVAILABLE:
            redis_queue = get_redis_queue()
            if redis_queue is not None and hasattr(redis_queue, "request_cancel"):
                for tid in running_ids:
                    try:
                        redis_queue.request_cancel(tid)
                    except Exception as exc:
                        logger.warning(f"⚠️  Failed to signal cancel in Redis for task {tid}: {exc}")

        return {
            "batch_id": batch_id,
            "status": "cancelled",
            "cancelled_count": len(cancelled_top_level_ids),
            "cancelled_task_ids": cancelled_top_level_ids,
        }

    def export_summary_csv(self, batch_id: str) -> str:
        """导出批次任务汇总 CSV"""
        batch = self.get_batch(batch_id, include_progress=False)
        if not batch:
            raise KeyError(f"Batch not found: {batch_id}")

        with self.task_db.get_cursor() as cursor:
            cursor.execute(
                f"""
                SELECT {BATCH_TASK_COLUMNS}
                FROM tasks
                WHERE batch_id = ?
                  AND parent_task_id IS NULL
                ORDER BY created_at ASC, task_id ASC
                """,
                (batch_id,),
            )
            rows = [dict(row) for row in cursor.fetchall()]

        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=list(CSV_SUMMARY_FIELDS), extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({field: ("" if row.get(field) is None else row.get(field)) for field in CSV_SUMMARY_FIELDS})
        return buf.getvalue()
