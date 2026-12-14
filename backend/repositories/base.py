"""Storage and queue repository protocols for MinerU Tianshu.

Defines backend-agnostic contracts separating SQLite/PostgreSQL persistence,
Redis queue coordination, and parent-child merge persistence.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Protocol, runtime_checkable


@runtime_checkable
class TaskRepositoryProtocol(Protocol):
    """Persistence contract for task metadata, status transitions, and queries."""

    def ping(self) -> bool: ...

    def storage_health(self) -> Dict[str, Any]: ...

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
    ) -> Dict[str, Any]: ...

    def get_task(self, task_id: str) -> Optional[Dict[str, Any]]: ...

    def get_task_by_dedup(
        self,
        file_hash: str,
        backend: str,
        lang: str,
        method: str,
        preserve_all_artifacts: bool = False,
    ) -> Optional[Dict[str, Any]]: ...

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
    ) -> Any: ...

    def get_queue_stats(self) -> Dict[str, Any]: ...

    def get_tasks_by_status(self, status: str, limit: int = 100) -> List[Dict[str, Any]]: ...

    def heartbeat(self, task_id: str, worker_id: str) -> Any: ...

    def recover_orphans(self, stale_minutes: int = 10, max_retries: int = 3) -> Any: ...

    def pause_task(self, task_id: str) -> bool: ...

    def resume_task(self, task_id: str) -> bool: ...

    def retry_task(self, task_id: str) -> Any: ...

    def get_child_tasks(self, parent_task_id: str) -> List[Dict[str, Any]]: ...

    def get_task_with_children(self, task_id: str) -> Optional[Dict[str, Any]]: ...


@runtime_checkable
class QueueCoordinatorProtocol(Protocol):
    """Queue coordination contract matching RedisTaskQueue."""

    def is_available(self) -> bool: ...

    def enqueue(
        self,
        task_id: str,
        priority: int = 0,
        task_data: Optional[Dict[str, Any]] = None,
    ) -> bool: ...

    def claim(self, worker_id: str, timeout: float = 1.0) -> Any: ...

    def dequeue(self, worker_id: str, timeout: float = 1.0) -> Optional[str]: ...

    def remove_pending(self, task_id: str) -> bool: ...

    def complete(self, task_id: str, worker_id: str) -> bool: ...

    def fail(self, task_id: str, worker_id: str, requeue: bool = False) -> bool: ...

    def heartbeat(self, task_id: str, worker_id: str) -> bool: ...

    def get_stats(self) -> Dict[str, Any]: ...

    def set_claim_maintenance(self, reason: str = "maintenance") -> bool: ...

    def clear_claim_maintenance(self) -> bool: ...

    def is_claim_maintenance(self) -> bool: ...


@runtime_checkable
class MergeRepositoryProtocol(Protocol):
    """Persistence contract for split-PDF parent/child lifecycle and merge leasing."""

    def create_parent_task(
        self,
        file_name: str,
        file_path: str,
        backend: str = "pipeline",
        options: Optional[Dict[str, Any]] = None,
        priority: int = 0,
        user_id: Optional[str] = None,
    ) -> Any: ...

    def convert_to_parent_task(self, task_id: str, child_count: int) -> Any: ...

    def create_split_children_atomic(
        self, parent_task_id: str, chunks: List[Dict[str, Any]]
    ) -> Any: ...

    def claim_parent_merge(
        self,
        parent_task_id: str,
        merge_owner: str,
        stale_seconds: int = 600,
        max_attempts: int = 3,
        force: bool = False,
    ) -> Any: ...

    def refresh_parent_merge_lease(self, parent_task_id: str, merge_owner: str) -> Any: ...

    def complete_parent_merge(
        self,
        parent_task_id: str,
        result_path: str,
        merge_owner: str,
        data: Optional[str] = None,
    ) -> Any: ...

    def release_parent_merge(
        self,
        parent_task_id: str,
        merge_owner: str,
        error_message: Optional[str] = None,
    ) -> Any: ...

    def block_parent_merge(
        self,
        parent_task_id: str,
        merge_owner: str,
        error_message: str,
        max_attempts: int = 3,
    ) -> Any: ...

    def list_parent_merge_candidates(
        self,
        stale_seconds: int = 600,
        max_attempts: int = 3,
        limit: int = 50,
        task_id: Optional[str] = None,
        force: bool = False,
    ) -> List[Dict[str, Any]]: ...

    def list_completed_parent_tasks(
        self, limit: int = 100, task_id: Optional[str] = None
    ) -> List[Dict[str, Any]]: ...

    def publish_completed_parent_result_path(self, task_id: str, result_path: str) -> Any: ...

    def on_child_task_completed(self, child_task_id: str, merge_owner: Optional[str] = None) -> Any: ...

    def on_child_task_failed(self, child_task_id: str, error_message: str) -> Any: ...

    def list_expired_completed_children(
        self, retention_hours: int = 24, limit: int = 500
    ) -> List[Dict[str, Any]]: ...

    def mark_child_artifacts_cleared(self, task_id: str) -> Any: ...
