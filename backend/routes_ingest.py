"""
MinerU Tianshu - Local Zero-Copy Ingest API Router
本地路径零拷贝任务提交路由
"""

from __future__ import annotations

import inspect
import os
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, Literal, Optional, Union

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import JSONResponse
from loguru import logger
from pydantic import BaseModel, Field

try:
    from auth import Permission, User, require_permission
    from document_router import resolve_document_route
    from local_ingest import (
        LocalIngestDisabledError,
        LocalPathForbiddenError,
        LocalPathInvalidError,
        LocalPathNotFoundError,
        parse_allowed_local_roots,
        stage_local_file,
        validate_local_input_path,
    )
    from task_db import is_retryable_sqlite_busy
except ImportError:
    from backend.auth import Permission, User, require_permission
    from backend.document_router import resolve_document_route
    from backend.local_ingest import (
        LocalIngestDisabledError,
        LocalPathForbiddenError,
        LocalPathInvalidError,
        LocalPathNotFoundError,
        parse_allowed_local_roots,
        stage_local_file,
        validate_local_input_path,
    )
    from backend.task_db import is_retryable_sqlite_busy


router = APIRouter(tags=["本地零拷贝提交"])

_task_db: Any = None
_upload_dir: Optional[Path] = None
_invalidate_cache_fn: Optional[Callable[[], None]] = None


def bind_dependencies(
    task_db: Any,
    upload_dir: Union[Path, str],
    invalidate_cache_fn: Optional[Callable[[], None]] = None,
) -> None:
    """Bind TaskDB, upload directory, and queue stats cache invalidator."""
    global _task_db, _upload_dir, _invalidate_cache_fn
    _task_db = task_db
    _upload_dir = Path(upload_dir) if upload_dir is not None else None
    _invalidate_cache_fn = invalidate_cache_fn


class LocalSubmitRequest(BaseModel):
    """Request payload for zero-copy local-path task submission."""

    local_path: str = Field(..., min_length=1, description="服务器本地文件绝对路径")
    backend: str = Field("hybrid-auto-engine", description="处理后端")
    lang: str = Field("auto", description="语言")
    method: str = Field("auto", description="解析方法")
    priority: int = Field(0, description="优先级，数字越大越优先")
    batch_id: Optional[str] = Field(None, description="所属批次 ID")
    link_mode: Literal["hardlink", "reference"] = Field(
        "hardlink", description="零拷贝暂存模式: hardlink / reference"
    )
    convert_office_to_pdf: Optional[bool] = Field(
        None, description="是否将 Office/Excel 文件转换为 PDF 后再处理（默认按文件类型智能路由）"
    )
    preserve_all_artifacts: bool = Field(
        False, description="是否保留全部 MinerU 原始与诊断产物"
    )
    options: Dict[str, Any] = Field(default_factory=dict, description="附加解析选项")


def _supports_kwarg(func: Any, param_name: str) -> bool:
    try:
        sig = inspect.signature(func)
    except (TypeError, ValueError):
        return False
    if param_name in sig.parameters:
        return True
    return any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())


@router.post("/tasks/submit-local")
def submit_local_task(
    payload: LocalSubmitRequest,
    current_user: User = Depends(require_permission(Permission.TASK_SUBMIT)),
):
    """Submit a local file inside ALLOWED_LOCAL_INPUT_ROOTS with zero-copy staging."""
    if _task_db is None or _upload_dir is None:
        raise HTTPException(
            status_code=500,
            detail="Local ingest dependencies are not bound",
        )

    allowed_roots = parse_allowed_local_roots()
    try:
        source_path = validate_local_input_path(payload.local_path, allowed_roots)
    except (LocalIngestDisabledError, LocalPathForbiddenError) as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except LocalPathNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except LocalPathInvalidError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    staged_path: Optional[Path] = None
    actual_mode: str = payload.link_mode

    try:
        staged_path, file_hash, actual_mode = stage_local_file(
            source_path, _upload_dir, mode=payload.link_mode
        )

        source_format = source_path.suffix.lstrip(".").lower() or "unknown"
        options: Dict[str, Any] = dict(payload.options or {})
        if payload.convert_office_to_pdf is not None:
            options["convert_office_to_pdf"] = payload.convert_office_to_pdf
        route = resolve_document_route(source_path, payload.backend, options)
        effective_convert_office = (
            payload.convert_office_to_pdf
            if payload.convert_office_to_pdf is not None
            else route.convert_to_pdf
        )
        options.update(
            {
                "lang": payload.lang,
                "method": payload.method,
                "convert_office_to_pdf": effective_convert_office,
                "preserve_all_artifacts": payload.preserve_all_artifacts,
                "source_format": source_format,
                "ingest_mode": actual_mode,
                "source_local_path": str(source_path),
            }
        )
        options.setdefault(
            "upload_images", os.getenv("RUSTFS_ENABLED", "true").lower() == "true"
        )

        create_kwargs: Dict[str, Any] = {
            "file_name": source_path.name,
            "file_path": str(staged_path),
            "backend": payload.backend,
            "options": options,
            "priority": payload.priority,
            "user_id": current_user.user_id,
            "file_hash": file_hash,
            "lang": payload.lang,
            "method": payload.method,
        }
        if _supports_kwarg(_task_db.create_task, "batch_id"):
            create_kwargs["batch_id"] = payload.batch_id

        task_result = _task_db.create_task(**create_kwargs)

        enqueue_failed_task_ids = (
            task_result.get("enqueue_failed_task_ids")
            or task_result.get("retry_info", {}).get("enqueue_failed_task_ids")
            or []
        )
        if enqueue_failed_task_ids:
            raise HTTPException(
                status_code=503,
                detail={
                    "message": "Task submit state was recorded but Redis enqueue failed",
                    "task_id": task_result.get("task_id"),
                    "status": task_result.get("status"),
                    "deduped": task_result.get("deduped", False),
                    "enqueue_failed_task_ids": enqueue_failed_task_ids,
                    "retry_info": task_result.get("retry_info"),
                },
            )

        logger.info(
            f"✅ Local task submitted ({actual_mode}): {task_result['task_id']} - {source_path.name}"
        )
        if _invalidate_cache_fn is not None:
            _invalidate_cache_fn()

        message = "Task submitted successfully"
        if task_result.get("deduped"):
            message = "Task already exists"
            if task_result.get("requeued"):
                message = "Existing task requeued"

        return {
            "success": True,
            "task_id": task_result["task_id"],
            "status": task_result["status"],
            "deduped": task_result.get("deduped", False),
            "message": message,
            "file_name": source_path.name,
            "user_id": current_user.user_id,
            "ingest_mode": actual_mode,
            "created_at": datetime.now().isoformat(),
        }

    except HTTPException:
        raise
    except Exception as exc:
        if not is_retryable_sqlite_busy(exc):
            logger.error(f"❌ Failed to submit local task {source_path}: {exc}")
            raise HTTPException(status_code=500, detail=str(exc)) from exc
        logger.warning(
            f"Local task submission temporarily blocked by SQLite: file={source_path.name} error={exc}"
        )
        if actual_mode == "hardlink" and staged_path is not None and staged_path != source_path:
            try:
                if staged_path.exists():
                    staged_path.unlink()
            except OSError as cleanup_error:
                logger.warning(
                    f"Failed to clean rejected hardlink {staged_path}: {cleanup_error}"
                )
        return JSONResponse(
            status_code=503,
            headers={"Retry-After": "2"},
            content={
                "detail": {
                    "code": "SQLITE_WRITE_BUSY",
                    "message": "Task store is temporarily busy",
                    "retryable": True,
                    "retry_after_seconds": 2,
                }
            },
        )
