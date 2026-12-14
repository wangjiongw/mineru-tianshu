"""SQLite repository adapter wrapping existing backend.task_db.TaskDB without modifying it."""

from __future__ import annotations

import inspect
from typing import Any, Dict, List, Optional

from task_db import TaskDB


class SQLiteTaskRepository:
    """Adapter presenting TaskDB through TaskRepositoryProtocol and MergeRepositoryProtocol."""

    def __init__(
        self,
        task_db: Optional[TaskDB] = None,
        *,
        db_path: Optional[str] = None,
        initialize: bool = True,
        read_only: bool = False,
    ):
        if task_db is not None:
            self._db = task_db
        else:
            self._db = TaskDB(db_path=db_path, initialize=initialize, read_only=read_only)
        self._create_task_accepts_batch_id = (
            "batch_id" in inspect.signature(self._db.create_task).parameters
        )

    @property
    def raw_db(self) -> TaskDB:
        """Access the underlying TaskDB instance for legacy call sites."""
        return self._db

    @property
    def db_path(self) -> str:
        return self._db.db_path

    # ---- TaskRepositoryProtocol ----

    def ping(self) -> bool:
        return bool(self._db.ping())

    def storage_health(self) -> Dict[str, Any]:
        return self._db.storage_health()

    def create_task(
        self,
        file_name: str,
        file_path: str,
        backend: str = "pipeline",
        options: Optional[Dict[str, Any]] = None,
        priority: int = 0,
        user_id: Optional[str] = None,
        file_hash: Optional[str] = None,
        lang: Optional[str] = None,
        method: Optional[str] = None,
        batch_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        kwargs: Dict[str, Any] = {
            "file_name": file_name,
            "file_path": file_path,
            "backend": backend,
            "options": options,
            "priority": priority,
            "user_id": user_id,
            "file_hash": file_hash,
            "lang": lang,
            "method": method,
        }
        if self._create_task_accepts_batch_id and batch_id is not None:
            kwargs["batch_id"] = batch_id
        return self._db.create_task(**kwargs)

    def get_task(self, task_id: str) -> Optional[Dict[str, Any]]:
        return self._db.get_task(task_id)

    def get_task_by_dedup(
        self,
        file_hash: str,
        backend: str,
        lang: str,
        method: str,
        preserve_all_artifacts: bool = False,
    ) -> Optional[Dict[str, Any]]:
        return self._db.get_task_by_dedup(
            file_hash=file_hash,
            backend=backend,
            lang=lang,
            method=method,
            preserve_all_artifacts=preserve_all_artifacts,
        )

    def update_task_status(
        self,
        task_id: str,
        status: str,
        result_path: Optional[str] = None,
        error_message: Optional[str] = None,
        worker_id: Optional[str] = None,
        data: Optional[str] = None,
        page_count: Optional[int] = None,
        processing_seconds: Optional[float] = None,
        worker_group_index: Optional[int] = None,
        worker_child_index: Optional[int] = None,
    ) -> Any:
        return self._db.update_task_status(
            task_id=task_id,
            status=status,
            result_path=result_path,
            error_message=error_message,
            worker_id=worker_id,
            data=data,
            page_count=page_count,
            processing_seconds=processing_seconds,
            worker_group_index=worker_group_index,
            worker_child_index=worker_child_index,
        )

    def get_queue_stats(self) -> Dict[str, Any]:
        return self._db.get_queue_stats()

    def get_tasks_by_status(self, status: str, limit: int = 100) -> List[Dict[str, Any]]:
        return self._db.get_tasks_by_status(status=status, limit=limit)

    def heartbeat(self, task_id: str, worker_id: str) -> Any:
        return self._db.heartbeat(task_id=task_id, worker_id=worker_id)

    def recover_orphans(self, stale_minutes: int = 10, max_retries: int = 3) -> Any:
        return self._db.recover_orphans(stale_minutes=stale_minutes, max_retries=max_retries)

    def pause_task(self, task_id: str) -> bool:
        return bool(self._db.pause_task(task_id))

    def resume_task(self, task_id: str) -> bool:
        return bool(self._db.resume_task(task_id))

    def retry_task(self, task_id: str) -> Any:
        return self._db.retry_task(task_id)

    def get_child_tasks(self, parent_task_id: str) -> List[Dict[str, Any]]:
        return self._db.get_child_tasks(parent_task_id)

    def get_task_with_children(self, task_id: str) -> Optional[Dict[str, Any]]:
        return self._db.get_task_with_children(task_id)

    # ---- MergeRepositoryProtocol ----

    def create_parent_task(
        self,
        file_name: str,
        file_path: str,
        backend: str = "pipeline",
        options: Optional[Dict[str, Any]] = None,
        priority: int = 0,
        user_id: Optional[str] = None,
    ) -> Any:
        return self._db.create_parent_task(
            file_name=file_name,
            file_path=file_path,
            backend=backend,
            options=options,
            priority=priority,
            user_id=user_id,
        )

    def convert_to_parent_task(self, task_id: str, child_count: int) -> Any:
        return self._db.convert_to_parent_task(task_id=task_id, child_count=child_count)

    def create_split_children_atomic(
        self, parent_task_id: str, chunks: List[Dict[str, Any]]
    ) -> Any:
        return self._db.create_split_children_atomic(parent_task_id=parent_task_id, chunks=chunks)

    def claim_parent_merge(
        self,
        parent_task_id: str,
        merge_owner: str,
        stale_seconds: int = 600,
        max_attempts: int = 3,
        force: bool = False,
    ) -> Any:
        return self._db.claim_parent_merge(
            parent_task_id=parent_task_id,
            merge_owner=merge_owner,
            stale_seconds=stale_seconds,
            max_attempts=max_attempts,
            force=force,
        )

    def refresh_parent_merge_lease(self, parent_task_id: str, merge_owner: str) -> Any:
        return self._db.refresh_parent_merge_lease(
            parent_task_id=parent_task_id, merge_owner=merge_owner
        )

    def complete_parent_merge(
        self,
        parent_task_id: str,
        result_path: str,
        merge_owner: str,
        data: Optional[str] = None,
    ) -> Any:
        return self._db.complete_parent_merge(
            parent_task_id=parent_task_id,
            result_path=result_path,
            merge_owner=merge_owner,
            data=data,
        )

    def release_parent_merge(
        self,
        parent_task_id: str,
        merge_owner: str,
        error_message: Optional[str] = None,
    ) -> Any:
        return self._db.release_parent_merge(
            parent_task_id=parent_task_id,
            merge_owner=merge_owner,
            error_message=error_message,
        )

    def block_parent_merge(
        self,
        parent_task_id: str,
        merge_owner: str,
        error_message: str,
        max_attempts: int = 3,
    ) -> Any:
        return self._db.block_parent_merge(
            parent_task_id=parent_task_id,
            merge_owner=merge_owner,
            error_message=error_message,
            max_attempts=max_attempts,
        )

    def list_parent_merge_candidates(
        self,
        stale_seconds: int = 600,
        max_attempts: int = 3,
        limit: int = 50,
        task_id: Optional[str] = None,
        force: bool = False,
    ) -> List[Dict[str, Any]]:
        return self._db.list_parent_merge_candidates(
            stale_seconds=stale_seconds,
            max_attempts=max_attempts,
            limit=limit,
            task_id=task_id,
            force=force,
        )

    def list_completed_parent_tasks(
        self, limit: int = 100, task_id: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        return self._db.list_completed_parent_tasks(limit=limit, task_id=task_id)

    def publish_completed_parent_result_path(self, task_id: str, result_path: str) -> Any:
        return self._db.publish_completed_parent_result_path(
            task_id=task_id, result_path=result_path
        )

    def on_child_task_completed(self, child_task_id: str, merge_owner: Optional[str] = None) -> Any:
        return self._db.on_child_task_completed(
            child_task_id=child_task_id, merge_owner=merge_owner
        )

    def on_child_task_failed(self, child_task_id: str, error_message: str) -> Any:
        return self._db.on_child_task_failed(
            child_task_id=child_task_id, error_message=error_message
        )

    def list_expired_completed_children(
        self, retention_hours: int = 24, limit: int = 500
    ) -> List[Dict[str, Any]]:
        return self._db.list_expired_completed_children(
            retention_hours=retention_hours, limit=limit
        )

    def mark_child_artifacts_cleared(self, task_id: str) -> Any:
        return self._db.mark_child_artifacts_cleared(task_id)
