"""
MinerU Tianshu - Batch Management API Router
平台原生批次管理路由

导出:
    - router: APIRouter(tags=["批次管理"])，由 api_server 挂载到 /api/v1
    - bind_dependencies(task_db, invalidate_cache_fn)
"""

from typing import Any, Callable, Dict, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from pydantic import BaseModel, Field

from auth import Permission, User, get_current_active_user, require_permission
from repositories.batch_repo import BatchRepository

router = APIRouter(tags=["批次管理"])

_task_db: Any = None
_batch_repo: Optional[BatchRepository] = None
_invalidate_cache_fn: Optional[Callable[[], None]] = None


def bind_dependencies(task_db: Any, invalidate_cache_fn: Optional[Callable[[], None]] = None) -> None:
    """绑定 TaskDB 实例与队列统计缓存失效函数"""
    global _task_db, _batch_repo, _invalidate_cache_fn
    _task_db = task_db
    _batch_repo = BatchRepository(task_db) if task_db is not None else None
    _invalidate_cache_fn = invalidate_cache_fn


def _get_repo() -> BatchRepository:
    if _batch_repo is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Batch repository is not initialized",
        )
    return _batch_repo


def _invalidate_cache() -> None:
    if callable(_invalidate_cache_fn):
        _invalidate_cache_fn()


def _assert_can_read_batches(current_user: User) -> bool:
    """校验列表读取权限，返回是否允许查看全部用户的批次"""
    can_view_all = current_user.has_permission(Permission.TASK_VIEW_ALL)
    can_view_own = current_user.has_permission(Permission.TASK_VIEW_OWN)
    if not (can_view_all or can_view_own):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Insufficient permissions or API key scope to view batches",
        )
    return can_view_all


def _get_accessible_batch(
    repo: BatchRepository,
    batch_id: str,
    current_user: User,
    *,
    action: str = "read",
) -> Dict[str, Any]:
    """加载批次并校验访问/操作权限"""
    batch = repo.get_batch(batch_id)
    if not batch:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Batch not found: {batch_id}")

    is_owner = batch.get("user_id") == current_user.user_id

    if action == "read":
        can_view_all = _assert_can_read_batches(current_user)
        if not can_view_all and not is_owner:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Access denied: you can only view your own batches",
            )
        return batch

    if action == "retry":
        if current_user.has_permission(Permission.QUEUE_MANAGE):
            return batch
        if is_owner and current_user.has_permission(Permission.TASK_SUBMIT):
            return batch
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Insufficient permissions or API key scope to retry batch tasks",
        )

    # pause / resume / cancel
    if current_user.has_permission(Permission.QUEUE_MANAGE):
        return batch
    if is_owner and current_user.has_permission(Permission.TASK_DELETE_OWN):
        return batch
    raise HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail=f"Insufficient permissions or API key scope to {action} batch",
    )


class BatchCreateRequest(BaseModel):
    """创建批次请求体"""

    name: str = Field(..., min_length=1, max_length=200)
    source_root: Optional[str] = Field(default=None, max_length=1000)
    output_root: Optional[str] = Field(default=None, max_length=1000)
    default_options: Optional[Dict[str, Any]] = Field(default=None)


@router.post("/batches")
async def create_batch(
    payload: BatchCreateRequest,
    current_user: User = Depends(require_permission(Permission.TASK_SUBMIT)),
):
    """创建平台原生批次"""
    repo = _get_repo()
    try:
        batch = repo.create_batch(
            name=payload.name,
            user_id=current_user.user_id,
            source_root=payload.source_root,
            output_root=payload.output_root,
            default_options=payload.default_options,
        )
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))
    return {"success": True, "batch": batch}


@router.get("/batches")
async def list_batches(
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=200),
    batch_status: Optional[str] = Query(None, alias="status"),
    current_user: User = Depends(get_current_active_user),
):
    """分页列出批次（遵守 TASK_VIEW_ALL 与个人隔离）"""
    repo = _get_repo()
    can_view_all = _assert_can_read_batches(current_user)
    filter_user_id = None if can_view_all else current_user.user_id
    result = repo.list_batches(
        user_id=filter_user_id,
        status=batch_status,
        page=page,
        page_size=page_size,
    )
    return {
        "success": True,
        "total": result["total"],
        "page": result["page"],
        "page_size": result["page_size"],
        "batches": result["batches"],
    }


@router.get("/batches/{batch_id}")
async def get_batch_detail(
    batch_id: str,
    task_status: Optional[str] = Query(None, alias="status"),
    top_level_only: bool = Query(True),
    limit: int = Query(200, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    current_user: User = Depends(get_current_active_user),
):
    """获取批次详情与任务列表"""
    repo = _get_repo()
    batch = _get_accessible_batch(repo, batch_id, current_user, action="read")
    tasks = repo.list_batch_tasks(
        batch_id,
        status=task_status,
        top_level_only=top_level_only,
        limit=limit,
        offset=offset,
    )
    return {
        "success": True,
        "batch": batch,
        "tasks": tasks,
    }


@router.post("/batches/{batch_id}/retry-failed")
async def retry_batch_failed(
    batch_id: str,
    current_user: User = Depends(get_current_active_user),
):
    """重试批次中所有失败/超时任务"""
    repo = _get_repo()
    _get_accessible_batch(repo, batch_id, current_user, action="retry")
    result = repo.retry_failed(batch_id)
    _invalidate_cache()
    return {"success": True, **result}


@router.post("/batches/{batch_id}/pause")
async def pause_batch(
    batch_id: str,
    current_user: User = Depends(get_current_active_user),
):
    """暂停批次中的待处理任务"""
    repo = _get_repo()
    _get_accessible_batch(repo, batch_id, current_user, action="pause")
    result = repo.pause_batch(batch_id)
    _invalidate_cache()
    return {"success": True, **result}


@router.post("/batches/{batch_id}/resume")
async def resume_batch(
    batch_id: str,
    current_user: User = Depends(get_current_active_user),
):
    """恢复批次中已暂停的任务"""
    repo = _get_repo()
    _get_accessible_batch(repo, batch_id, current_user, action="resume")
    result = repo.resume_batch(batch_id)
    _invalidate_cache()
    return {"success": True, **result}


@router.post("/batches/{batch_id}/cancel")
async def cancel_batch(
    batch_id: str,
    current_user: User = Depends(get_current_active_user),
):
    """取消批次中所有未完成任务"""
    repo = _get_repo()
    _get_accessible_batch(repo, batch_id, current_user, action="cancel")
    result = repo.cancel_batch(batch_id)
    _invalidate_cache()
    return {"success": True, **result}


@router.get("/batches/{batch_id}/summary.csv")
async def export_batch_summary_csv(
    batch_id: str,
    current_user: User = Depends(get_current_active_user),
):
    """导出批次汇总 CSV"""
    repo = _get_repo()
    _get_accessible_batch(repo, batch_id, current_user, action="read")
    csv_content = repo.export_summary_csv(batch_id)
    return Response(
        content=csv_content,
        media_type="text/csv; charset=utf-8",
        headers={
            "Content-Disposition": f'attachment; filename="batch-{batch_id}-summary.csv"',
        },
    )
