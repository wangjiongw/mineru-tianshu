"""
MinerU Tianshu - API Server
天枢 API 服务器

企业级 AI 数据预处理平台
支持文档、图片、音频、视频等多模态数据处理
提供 RESTful API 接口用于任务提交、查询和管理
企业级认证授权: JWT Token + API Key + SSO
"""

import json
import os
import re
import threading
import time
import uuid
import hashlib
import shutil  # ✅ 用于删除非空目录
import mimetypes  # ✅ 用于自动识别文件类型
from datetime import datetime
from pathlib import Path
from typing import Optional
from urllib.parse import quote, unquote

import uvicorn
from fastapi import FastAPI, Request, Response, UploadFile, File, Form, HTTPException, Query, Depends, APIRouter
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, FileResponse
from loguru import logger
from starlette.background import BackgroundTask
from starlette.types import ASGIApp, Receive, Scope, Send  # ✅ 用于底层中间件

# 导入认证模块
from auth import (
    User,
    Permission,
    get_current_active_user,
    require_permission,
)
from auth.auth_db import AuthDB
from auth.routes import router as auth_router
import routes_batches
import routes_ingest
import routes_workers
from artifact_archive import create_task_artifact_archive
from task_db import TaskDB, is_retryable_sqlite_busy, REDIS_QUEUE_AVAILABLE, get_redis_queue
from version_info import API_VERSION, RELEASE_VERSION, get_version_info
from pdf_lifecycle import leased_file_response, revoke, runtime_status
from result_lifecycle import request as request_result, read_lease as result_read_lease, revoke as revoke_result, output_response, runtime_status as result_runtime_status

# ✅ [优化] 预注册 MIME 类型，防止精简环境识别失败导致浏览器强制下载
mimetypes.add_type("application/pdf", ".pdf")
mimetypes.add_type("image/png", ".png")
mimetypes.add_type("image/jpeg", ".jpg")
mimetypes.add_type("image/jpeg", ".jpeg")
mimetypes.add_type("text/markdown", ".md")
mimetypes.add_type("application/json", ".json")

# 初始化 FastAPI 应用
app = FastAPI(
    title="MinerU Tianshu API",
    description="天枢 - 企业级 AI 数据预处理平台 | 支持文档、图片、音频、视频等多模态数据处理 | 企业级认证授权",
    version=RELEASE_VERSION,
    # 不设置 servers，让 FastAPI 自动根据请求的 Host 生成
)


# ============================================================================
# ✅ 终极修复：ASGI 路径重写中间件
# 彻底解决 Nginx proxy_pass 剥离 /api/ 导致所有后端接口(特别是 auth)报 404 的问题
# ============================================================================
class NginxPathRewriteMiddleware:
    """拦截底层 ASGI 请求，给被 Nginx 剥离的路径补全前缀"""

    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] in ("http", "websocket"):
            path = scope.get("path", "")
            # 如果收到 Nginx 发来的 /v1/...，自动补全为 /api/v1/...
            if path.startswith("/v1/"):
                scope["path"] = f"/api{path}"
                # 某些底层组件匹配强依赖 raw_path，也一并修改
                if "raw_path" in scope:
                    scope["raw_path"] = b"/api" + scope["raw_path"]
        await self.app(scope, receive, send)


# 必须最先添加此中间件！
app.add_middleware(NginxPathRewriteMiddleware)

# 添加 CORS 中间件
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# 获取项目根目录（backend 的父目录）
PROJECT_ROOT = Path(__file__).parent.parent

# 初始化数据库
# 确保使用环境变量中的数据库路径（与 Worker 保持一致）
db_path_env = os.getenv("DATABASE_PATH")
if db_path_env:
    db_path = str(Path(db_path_env).resolve())
    logger.info(f"📊 API Server using DATABASE_PATH: {db_path_env} -> {db_path}")
    db = TaskDB(db_path)
else:
    logger.warning("⚠️  DATABASE_PATH not set in API Server, using default")
    # Docker 环境: /app/data/db/mineru_tianshu.db
    # 本地环境: ./data/db/mineru_tianshu.db
    default_db_path = PROJECT_ROOT / "data" / "db" / "mineru_tianshu.db"
    default_db_path.parent.mkdir(parents=True, exist_ok=True)
    db_path = str(default_db_path.resolve())
    logger.info(f"📊 Using default database path: {db_path}")
    db = TaskDB(db_path)
auth_db = AuthDB()

# ==============================================================================
# 轻量内存缓存（队列统计 & 用户默认优先级）与静态前端配置
# ==============================================================================
_queue_stats_cache_lock = threading.Lock()
_queue_stats_cache: dict = {"db_id": None, "expires_at": 0.0, "stats": None}

_user_priority_cache_lock = threading.Lock()
_user_priority_cache: dict = {}

TASK_LIST_COLUMNS = (
    "task_id, file_name, file_path, status, priority, backend, options, result_path, "
    "error_message, created_at, started_at, completed_at, worker_id, shared_read, "
    "file_hash, lang, method, preserve_all_artifacts, retry_count, parent_task_id, "
    "is_parent, child_count, child_completed, user_id, merge_owner, merge_claimed_at, "
    "merge_attempts, merge_error, page_count, processing_seconds, "
    "worker_group_index, worker_child_index, batch_id"
)


def _queue_stats_cache_ttl() -> float:
    try:
        return max(float(os.getenv("QUEUE_STATS_CACHE_TTL_SECONDS", "3.0")), 0.0)
    except (TypeError, ValueError):
        return 3.0


def _invalidate_queue_stats_cache() -> None:
    with _queue_stats_cache_lock:
        _queue_stats_cache["expires_at"] = 0.0
        _queue_stats_cache["stats"] = None


def _get_cached_queue_stats(use_cache: bool = True) -> dict:
    ttl = _queue_stats_cache_ttl() if use_cache else 0.0
    now = time.monotonic()
    current_db_id = id(db)
    if ttl > 0:
        with _queue_stats_cache_lock:
            if (
                _queue_stats_cache["db_id"] == current_db_id
                and _queue_stats_cache["stats"] is not None
                and now < _queue_stats_cache["expires_at"]
            ):
                return dict(_queue_stats_cache["stats"])

    fresh = db.get_queue_stats()
    if ttl > 0:
        with _queue_stats_cache_lock:
            _queue_stats_cache["db_id"] = current_db_id
            _queue_stats_cache["stats"] = dict(fresh)
            _queue_stats_cache["expires_at"] = time.monotonic() + ttl
    return fresh


def _split_queue_stats(raw_stats: dict) -> tuple[dict[str, int], dict]:
    """将业务任务状态计数与 Redis 内部诊断字段拆分，避免 total 误算或类型异常。"""
    status_counts: dict[str, int] = {}
    redis_meta: dict = {}
    for key, value in raw_stats.items():
        if key.startswith("_redis_"):
            redis_meta[key[len("_redis_") :]] = value
        elif key.startswith("_"):
            continue
        elif isinstance(value, int) and not isinstance(value, bool):
            status_counts[key] = value
    return status_counts, redis_meta


def _get_user_default_priority(user_id: str) -> int:
    ttl = 60.0
    now = time.monotonic()
    key = (id(auth_db), user_id)
    with _user_priority_cache_lock:
        cached = _user_priority_cache.get(key)
        if cached and now < cached[1]:
            return cached[0]
    priority = auth_db.get_user_default_priority(user_id)
    with _user_priority_cache_lock:
        _user_priority_cache[key] = (priority, now + ttl)
    return priority


def _frontend_dist_dir() -> Path:
    custom = os.getenv("FRONTEND_DIST_DIR")
    return Path(custom).resolve() if custom else (PROJECT_ROOT / "frontend" / "dist").resolve()


def _static_frontend_enabled() -> bool:
    setting = os.getenv("SERVE_STATIC_FRONTEND", "false").strip().lower()
    if setting in ("", "0", "false", "no", "off"):
        return False
    return (_frontend_dist_dir() / "index.html").is_file()

# 注册认证路由
app.include_router(auth_router)

# ==============================================================================
# 目录配置 (Output & Upload)
# ==============================================================================

# 1. 配置输出目录（使用共享目录，Docker 环境可访问）
output_path_env = os.getenv("OUTPUT_PATH")
if output_path_env:
    OUTPUT_DIR = Path(output_path_env).resolve()
else:
    # Docker 环境: /app/output
    # 本地环境: ./data/output
    OUTPUT_DIR = (PROJECT_ROOT / "data" / "output").resolve()
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
logger.info(f"📁 Output directory: {OUTPUT_DIR}")

# 2. 配置上传目录 (修改默认为 input)
upload_path_env = os.getenv("UPLOAD_PATH")
if upload_path_env:
    UPLOAD_DIR = Path(upload_path_env).resolve()
else:
    # Docker 环境: /app/input (如果不设置环境变量)
    # 本地环境: ./input (项目根目录下的 input 目录)
    UPLOAD_DIR = (PROJECT_ROOT / "input").resolve()
UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
logger.info(f"📁 Upload directory: {UPLOAD_DIR}")


# 注意：此函数已废弃，Worker 已自动上传图片到 RustFS 并替换 URL
def process_markdown_images_legacy(md_content: str, image_dir: Path, result_path: str):
    """
    【向后兼容】处理 Markdown 中的图片引用
    """
    if "http://" in md_content or "https://" in md_content:
        return md_content

    if not image_dir.exists():
        return md_content

    def replace_image_path(match):
        full_match = match.group(0)
        if "![" in full_match:
            image_path = match.group(2)
            alt_text = match.group(1)
        else:
            image_path = match.group(2)
            alt_text = "Image"

        if image_path.startswith("http"):
            return full_match

        try:
            image_filename = Path(image_path).name
            output_dir_str = str(OUTPUT_DIR).replace("\\", "/")
            result_path_str = result_path.replace("\\", "/")

            if result_path_str.startswith(output_dir_str):
                relative_path = result_path_str[len(output_dir_str) :].lstrip("/")
                encoded_relative_path = quote(relative_path, safe="/")
                encoded_filename = quote(image_filename, safe="/")

                static_url = f"/api/v1/files/output/{encoded_relative_path}/images/{encoded_filename}"

                if "![" in full_match:
                    return f"![{alt_text}]({static_url})"
                else:
                    return full_match.replace(image_path, static_url)
        except Exception as e:
            logger.error(f"❌ Failed to generate local URL: {e}")

        return full_match

    try:
        md_pattern = r"!\[([^\]]*)\]\(([^)]+)\)"
        html_pattern = r'<img\s+([^>]*\s+)?src="([^"]+)"([^>]*)>'

        new_content = re.sub(md_pattern, replace_image_path, md_content)
        new_content = re.sub(html_pattern, replace_image_path, new_content)
        return new_content
    except Exception:
        return md_content


@app.api_route("/", methods=["GET", "HEAD"], tags=["系统信息"])
async def root(request: Request = None):
    """API根路径；支持 GET/HEAD，当启用静态前端且浏览器请求 HTML 时直接返回前端入口。"""
    if request is not None and _static_frontend_enabled():
        accept = request.headers.get("accept", "")
        if "text/html" in accept and "application/json" not in accept:
            index_html = _frontend_dist_dir() / "index.html"
            if request.method == "HEAD":
                stat = index_html.stat()
                return Response(
                    status_code=200,
                    headers={"content-length": str(stat.st_size), "content-type": "text/html"},
                )
            return FileResponse(str(index_html), media_type="text/html")
    if request is not None and request.method == "HEAD":
        return Response(status_code=200, headers={"content-type": "application/json"})
    return {
        "service": "MinerU Tianshu",
        "version": RELEASE_VERSION,
        "api_version": API_VERSION,
        "build": get_version_info(),
        "description": "天枢 - 企业级 AI 数据预处理平台",
        "features": "文档、图片、音频、视频等多模态数据处理",
        "docs": "/docs",
    }


# ============================================================================
# 创建 API Router
# ============================================================================
router = APIRouter()


@router.post("/tasks/submit", tags=["任务管理"])
def submit_task(
    file: UploadFile = File(..., description="文件: PDF/图片/Office/HTML/音频/视频等多种格式"),
    backend: str = Form(
        "hybrid-auto-engine",
        description="处理后端: hybrid-auto-engine(默认,需vLLM), pipeline(纯CPU), vlm-auto-engine, paddleocr-vl, etc.",
    ),
    lang: str = Form("auto", description="语言: ch/en/auto..."),
    method: str = Form("auto", description="解析方法: auto/txt/ocr"),
    formula_enable: bool = Form(True, description="是否启用公式识别"),
    table_enable: bool = Form(True, description="是否启用表格识别"),
    priority: int = Form(0, description="优先级，数字越大越优先"),
    start_page: Optional[int] = Form(None, description="起始页码（从0开始）"),
    end_page: Optional[int] = Form(None, description="结束页码"),
    force_ocr: bool = Form(False, description="[兼容旧版] 是否强制使用OCR"),
    server_url: Optional[str] = Form(None, description="远程服务器地址 (仅 Client 模式需要)"),
    draw_layout_bbox: bool = Form(True, description="绘制布局边框 (_layout.pdf)"),
    draw_span_bbox: bool = Form(True, description="绘制文本边框 (_span.pdf)"),
    dump_markdown: bool = Form(True, description="输出 Markdown"),
    dump_middle_json: bool = Form(True, description="输出中间 JSON"),
    dump_model_output: bool = Form(True, description="输出模型原始数据"),
    dump_content_list: bool = Form(True, description="输出内容列表"),
    dump_orig_pdf: bool = Form(True, description="保存原始/截取 PDF"),
    preserve_all_artifacts: bool = Form(
        False,
        description="保留全部 MinerU 原始/诊断产物；默认仅保留必要结果",
    ),
    draw_layout: bool = Form(True, description="[兼容旧版] 是否绘制布局边框"),
    draw_span: bool = Form(True, description="[兼容旧版] 是否绘制文本Span边框"),
    keep_audio: bool = Form(False, description="视频处理时是否保留提取的音频文件"),
    enable_keyframe_ocr: bool = Form(False, description="是否启用视频关键帧OCR识别（实验性功能）"),
    ocr_backend: str = Form("paddleocr-vl", description="关键帧OCR引擎: paddleocr-vl"),
    keep_keyframes: bool = Form(False, description="是否保留提取的关键帧图像"),
    enable_speaker_diarization: bool = Form(False, description="是否启用说话人分离"),
    remove_watermark: bool = Form(False, description="是否启用水印去除"),
    watermark_conf_threshold: float = Form(0.35, description="水印检测置信度阈值"),
    watermark_dilation: int = Form(10, description="水印掩码膨胀大小"),
    convert_office_to_pdf: Optional[bool] = Form(
        None, description="是否将 Office/Excel 文件转换为 PDF 后再处理（默认按文件类型智能路由）"
    ),
    effort: str = Form("high", description="Hybrid解析强度: medium/high"),
    useDocOrientationClassify: bool = Form(False, description="文档方向分类"),
    useDocUnwarping: bool = Form(False, description="文档去弯曲"),
    useLayoutDetection: bool = Form(True, description="是否启用版面分析"),
    useChartRecognition: bool = Form(False, description="是否启用图表识别"),
    useSealRecognition: bool = Form(True, description="是否启用印章识别"),
    useOcrForImageBlock: bool = Form(False, description="是否对图像块进行OCR"),
    mergeTables: bool = Form(True, description="是否合并表格"),
    relevelTitles: bool = Form(True, description="是否重构标题层级"),
    layoutShapeMode: str = Form("auto", description="版面形状模式"),
    promptLabel: str = Form("ocr", description="提示词标签"),
    repetitionPenalty: float = Form(1.0, description="重复惩罚"),
    temperature: float = Form(0.0, description="温度"),
    topP: float = Form(1.0, description="Top P"),
    minPixels: int = Form(147384, description="最小像素"),
    maxPixels: int = Form(2822400, description="最大像素"),
    layoutNms: bool = Form(True, description="是否启用版面 NMS"),
    restructurePages: bool = Form(True, description="是否重构页面"),
    markdownIgnoreLabels: str = Form(
        "header,header_image,footer,footer_image,number,footnote,aside_text", description="忽略的标签 (逗号分隔)"
    ),
    batch_id: Optional[str] = Form(None, description="所属批次 ID"),
    current_user: User = Depends(require_permission(Permission.TASK_SUBMIT)),
):
    try:
        normalized_batch_id = batch_id.strip() if isinstance(batch_id, str) and batch_id.strip() else None
        if start_page is not None and start_page < 0:
            raise HTTPException(status_code=422, detail="start_page must be zero or greater")
        if end_page is not None and end_page < 0:
            raise HTTPException(status_code=422, detail="end_page must be zero or greater")
        if start_page is not None and end_page is not None and end_page < start_page:
            raise HTTPException(status_code=422, detail="end_page is inclusive and must be >= start_page")
        unique_filename = f"{uuid.uuid4().hex}_{file.filename}"
        temp_file_path = UPLOAD_DIR / unique_filename

        file_hash = hashlib.sha256()
        with open(temp_file_path, "wb") as temp_file:
            while True:
                chunk = file.file.read(1 << 23)
                if not chunk:
                    break
                temp_file.write(chunk)
                file_hash.update(chunk)

        file_hash = file_hash.hexdigest()

        try:
            from document_router import resolve_document_route
        except ImportError:
            from backend.document_router import resolve_document_route

        initial_route = resolve_document_route(
            file.filename or temp_file_path.name,
            backend,
            {"convert_office_to_pdf": convert_office_to_pdf} if convert_office_to_pdf is not None else None,
        )
        effective_convert_office = (
            convert_office_to_pdf if convert_office_to_pdf is not None else initial_route.convert_to_pdf
        )

        options = {
            "lang": lang,
            "method": method,
            "formula_enable": formula_enable,
            "table_enable": table_enable,
            "effort": effort,
            "start_page": start_page,
            "end_page": end_page,
            "force_ocr": force_ocr,
            "server_url": server_url,
            "draw_layout_bbox": draw_layout_bbox,
            "draw_span_bbox": draw_span_bbox,
            "dump_markdown": dump_markdown,
            "dump_middle_json": dump_middle_json,
            "dump_model_output": dump_model_output,
            "dump_content_list": dump_content_list,
            "dump_orig_pdf": dump_orig_pdf,
            "preserve_all_artifacts": preserve_all_artifacts,
            "draw_layout": draw_layout,
            "draw_span": draw_span,
            "keep_audio": keep_audio,
            "enable_keyframe_ocr": enable_keyframe_ocr,
            "ocr_backend": ocr_backend,
            "keep_keyframes": keep_keyframes,
            "enable_speaker_diarization": enable_speaker_diarization,
            "remove_watermark": remove_watermark,
            "watermark_conf_threshold": watermark_conf_threshold,
            "watermark_dilation": watermark_dilation,
            "convert_office_to_pdf": effective_convert_office,
            "source_format": (Path(file.filename or "").suffix.lstrip(".").lower() or "unknown"),
            "useDocOrientationClassify": useDocOrientationClassify,
            "useDocUnwarping": useDocUnwarping,
            "useLayoutDetection": useLayoutDetection,
            "useChartRecognition": useChartRecognition,
            "useSealRecognition": useSealRecognition,
            "useOcrForImageBlock": useOcrForImageBlock,
            "mergeTables": mergeTables,
            "relevelTitles": relevelTitles,
            "layoutShapeMode": layoutShapeMode,
            "promptLabel": promptLabel,
            "repetitionPenalty": repetitionPenalty,
            "temperature": temperature,
            "topP": topP,
            "minPixels": minPixels,
            "maxPixels": maxPixels,
            "layoutNms": layoutNms,
            "restructurePages": restructurePages,
            "markdownIgnoreLabels": [label.strip() for label in markdownIgnoreLabels.split(",") if label.strip()],
        }

        options["upload_images"] = os.getenv("RUSTFS_ENABLED", "true").lower() == "true"

        # 优先级：调用者未显式指定 (priority=0) 时，回退到用户默认优先级
        if priority == 0:
            try:
                user_priority = _get_user_default_priority(current_user.user_id)
                if user_priority > 0:
                    priority = user_priority
            except Exception as e:
                logger.warning(f"Failed to look up user default priority: {e}")

        task_result = db.create_task(
            file_name=file.filename,
            file_path=str(temp_file_path),
            backend=backend,
            options=options,
            priority=priority,
            user_id=current_user.user_id,
            file_hash=file_hash,
            lang=lang,
            method=method,
            batch_id=normalized_batch_id,
        )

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

        logger.info(f"✅ Task submitted: {task_result['task_id']} - {file.filename}")
        _invalidate_queue_stats_cache()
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
            "file_name": file.filename,
            "user_id": current_user.user_id,
            "batch_id": normalized_batch_id,
            "created_at": datetime.now().isoformat(),
        }

    except HTTPException:
        raise
    except Exception as e:
        if not is_retryable_sqlite_busy(e):
            logger.error(f"❌ Failed to submit task: {e}")
            raise HTTPException(status_code=500, detail=str(e))
        logger.warning(f"Task submission temporarily blocked by SQLite: file={file.filename} error={e}")
        try:
            if "temp_file_path" in locals() and temp_file_path.exists():
                temp_file_path.unlink()
        except OSError as cleanup_error:
            logger.warning(f"Failed to clean rejected upload {file.filename}: {cleanup_error}")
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


@router.get("/tasks/{task_id}", tags=["任务管理"])
def get_task_status(
    task_id: str,
    upload_images: bool = Query(False, description="【已废弃】图片已自动上传到 RustFS"),
    format: str = Query("markdown", description="返回格式: status/markdown(默认)/json/both"),
    current_user: User = Depends(get_current_active_user),
):
    task = db.get_task(task_id)

    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    can_view_all = current_user.has_permission(Permission.TASK_VIEW_ALL)
    if not can_view_all:
        if task.get("user_id") != current_user.user_id and not task.get("shared_read"):
            raise HTTPException(status_code=403, detail="Permission denied: You can only view your own tasks")

    storage_info = request_result(task, activate=format != "status")
    if storage_info and (format == "status" or storage_info['status'] not in ('archived', 'restored')):
        payload = {"success": True, "task_id": task_id, "status": task['status'],
                   "file_name": task.get('file_name'), "storage": storage_info, "data": None}
        if format == 'status':
            return payload
        code = 503 if storage_info['status'] == 'error' or storage_info.get('error') else 202
        return JSONResponse(status_code=code, content=payload, headers={'Retry-After': '3'})
    with result_read_lease(task):
        source_url = None
        if task.get("file_path"):
            try:
                source_filename = Path(task["file_path"]).name
                encoded_source_filename = quote(source_filename)
                source_url = f"/api/v1/files/upload/{encoded_source_filename}"
            except Exception as e:
                logger.warning(f"Failed to generate source_url: {e}")

        response = {
            "success": True,
            "storage": storage_info,
            "task_id": task_id,
            "status": task["status"],
            "file_name": task["file_name"],
            "source_url": source_url,
            "backend": task["backend"],
            "priority": task["priority"],
            "error_message": task["error_message"],
            "created_at": task["created_at"],
            "started_at": task["started_at"],
            "completed_at": task["completed_at"],
            "user_id": task.get("user_id"),
            "shared_read": task.get("shared_read"),
        }

        if not task.get("is_parent"):
            response["worker_id"] = task.get("worker_id")
            response["retry_count"] = task.get("retry_count")
            response["result_path"] = task.get("result_path")

        if task.get("is_parent"):
            child_count = task.get("child_count", 0)
            child_completed = task.get("child_completed", 0)
            response["is_parent"] = True
            response["subtask_progress"] = {
                "total": child_count,
                "completed": child_completed,
                "percentage": round(child_completed / child_count * 100, 1) if child_count > 0 else 0,
            }
            try:
                children = [] if format == "status" else db.get_child_tasks(task_id)
                if children:
                    response["subtasks"] = [
                        {
                            "task_id": child["task_id"],
                            "status": child["status"],
                            "chunk_info": json.loads(child.get("options", "{}")).get("chunk_info"),
                            "error_message": child.get("error_message"),
                        }
                        for child in children
                    ]
            except Exception:
                pass
            if task.get("status") == "completed" and task.get("result_path") not in (None, "", "CLEARED"):
                manifest_path = Path(task["result_path"]) / "merge_manifest.json"
                if manifest_path.is_file():
                    try:
                        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                        response["merge"] = {
                            "validation": manifest.get("validation"),
                            "totals": manifest.get("totals"),
                            "processed_start_page": manifest.get("source", {}).get("processed_start_page"),
                            "processed_end_page": manifest.get("source", {}).get("processed_end_page"),
                        }
                    except Exception as exc:
                        logger.warning(f"Failed to read merge manifest for {task_id}: {exc}")

        if format == "status":
            return response

        if task["status"] == "completed":
            if not task["result_path"] or task["result_path"] == "CLEARED":
                response["data"] = None
                response["message"] = "Task completed but result files have been cleaned up"
                return response

            result_dir = Path(task["result_path"])
            if result_dir.exists():
                md_files = sorted(
                    result_dir.rglob("*.md"),
                    key=lambda f: (f.parent != result_dir, f.name != "result.md", str(f)),
                )
                json_files = sorted(
                    (
                        f
                        for f in result_dir.rglob("*.json")
                        if not f.parent.name.startswith("page_")
                        and (
                            f.name in ["content.json", "content_list.json", "result.json", "mineru_model.json"]
                            or "_content_list.json" in f.name
                        )
                    ),
                    key=lambda f: (f.parent != result_dir, f.name != "result.json", str(f)),
                )
                root_model_file = result_dir / "mineru_model.json"
                mineru_model_file = (
                    root_model_file
                    if root_model_file.is_file()
                    else next((f for f in json_files if f.name == "mineru_model.json"), None)
                )

                if md_files or json_files:
                    try:
                        response["data"] = {}
                        response["data"]["json_available"] = len(json_files) > 0

                        pdf_files = list(result_dir.rglob("*.pdf"))
                        preview_pdf = next(
                            (pdf for pdf in sorted(result_dir.glob("*.pdf")) if not pdf.name.startswith("page_")),
                            None,
                        )
                        for pdf in pdf_files:
                            if preview_pdf:
                                break
                            if "_layout.pdf" in pdf.name:
                                preview_pdf = pdf
                                break
                        if not preview_pdf:
                            for pdf in pdf_files:
                                if "_span.pdf" in pdf.name:
                                    preview_pdf = pdf
                                    break
                        if not preview_pdf:
                            for pdf in pdf_files:
                                if not pdf.name.startswith("page_"):
                                    preview_pdf = pdf
                                    break

                        if preview_pdf:
                            try:
                                rel_path = preview_pdf.relative_to(OUTPUT_DIR)
                                encoded_path = quote(str(rel_path).replace("\\", "/"), safe="/")
                                response["data"]["pdf_path"] = encoded_path
                            except ValueError:
                                pass

                        if format in ["markdown", "both"] and md_files:
                            root_markdown = result_dir / "result.md"
                            md_file = (
                                root_markdown
                                if root_markdown.is_file()
                                else next(
                                    (f for f in md_files if f.name == "result.md"),
                                    max(md_files, key=lambda f: f.stat().st_size),
                                )
                            )
                            image_dir = md_file.parent / "images"
                            with open(md_file, "r", encoding="utf-8") as f:
                                md_content = f.read()

                            if image_dir.exists() and ("http://" not in md_content and "https://" not in md_content):
                                md_content = process_markdown_images_legacy(md_content, image_dir, task["result_path"])

                            response["data"]["markdown_file"] = md_file.name
                            response["data"]["content"] = md_content
                            response["data"]["has_images"] = image_dir.exists()

                        if format in ["json", "both"] and json_files:
                            import json as json_lib

                            root_result_json = result_dir / "result.json"
                            root_content_list = result_dir / "content_list.json"
                            json_file = (
                                root_result_json
                                if root_result_json.is_file()
                                else root_content_list
                                if root_content_list.is_file()
                                else json_files[0]
                            )
                            try:
                                with open(json_file, "r", encoding="utf-8") as f:
                                    json_content = json_lib.load(f)
                                response["data"]["json_file"] = json_file.name
                                response["data"]["json_content"] = json_content
                            except Exception:
                                pass

                            if mineru_model_file:
                                try:
                                    with open(mineru_model_file, "r", encoding="utf-8") as f:
                                        response["data"]["mineru_model_content"] = json_lib.load(f)
                                except Exception:
                                    pass
                        elif format == "json" and not json_files:
                            response["data"]["message"] = "JSON format not available for this backend"

                        if not response["data"]:
                            response["data"] = None

                    except Exception as e:
                        logger.error(f"❌ Failed to read content: {e}")
                        response["data"] = None
            else:
                logger.error(f"❌ Result directory does not exist: {result_dir}")

        return response


@router.get("/tasks/{task_id}/download", tags=["任务管理"])
def download_task_artifacts(
    task_id: str,
    profile: str = Query("canonical", description="Artifact profile: canonical (default) or all"),
    current_user: User = Depends(get_current_active_user),
):
    task = db.get_task(task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    if (
        not current_user.has_permission(Permission.TASK_VIEW_ALL)
        and task.get("user_id") != current_user.user_id
        and not task.get("shared_read")
    ):
        raise HTTPException(status_code=403, detail="Permission denied")
    if task.get("status") != "completed":
        raise HTTPException(status_code=409, detail="Task is not completed")
    result_path = task.get("result_path")
    if not result_path or result_path == "CLEARED":
        raise HTTPException(
            status_code=404,
            detail="Task result files have been cleaned up",
        )
    if profile not in {"all", "canonical"}:
        raise HTTPException(status_code=422, detail="profile must be all or canonical")
    storage_info = request_result(task)
    if storage_info and storage_info['status'] not in ('archived', 'restored'):
        raise HTTPException(503, detail={'storage': storage_info}, headers={'Retry-After': '3'})
    with result_read_lease(task):
        try:
            path, name = create_task_artifact_archive(
                Path(result_path),
                task_id,
                task.get("file_name"),
                profile=profile,
            )
        except (FileNotFoundError, ValueError) as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        return FileResponse(
            str(path),
            media_type="application/zip",
            filename=name,
            background=BackgroundTask(path.unlink, missing_ok=True),
        )


# ========================================================================
# 🚨 终极修复：物理清理任务接口（解决清理失败、任务依然存在问题）
# ========================================================================


@router.delete("/tasks/{task_id}", tags=["任务管理"])
def delete_task(task_id: str, current_user: User = Depends(get_current_active_user)):
    """
    【重构】彻底删除任务及其本地文件
    不仅取消 pending 的任务，还会物理抹除文件和数据库记录。
    """
    task = db.get_task(task_id)

    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    # 权限检查
    if not current_user.has_permission(Permission.TASK_DELETE_ALL):
        if task.get("shared_read"):
            raise HTTPException(status_code=403, detail="Permission denied: shared tasks can only be deleted by admin")
        if task.get("user_id") != current_user.user_id:
            raise HTTPException(status_code=403, detail="Permission denied: You can only delete your own tasks")

    revoke_result(task)

    # 1. 物理删除 Output 文件夹
    output_dir = OUTPUT_DIR / task_id
    if output_dir.exists():
        shutil.rmtree(output_dir, ignore_errors=True)

    # 2. 物理删除 Upload 的源文件
    if task.get("file_path"):
        file_path = Path(task["file_path"])
        revoke(file_path)
        if file_path.exists():
            try:
                file_path.unlink()
            except Exception as e:
                logger.warning(f"⚠️ Failed to delete source file: {e}")

    # 3. 从数据库彻底移除记录
    with db.get_cursor() as cursor:
        cursor.execute("DELETE FROM tasks WHERE task_id = ?", (task_id,))
    _invalidate_queue_stats_cache()

    logger.info(f"🗑️ Task completely deleted: {task_id} by user {current_user.username}")
    return {"success": True, "message": "Task and files completely deleted."}


@router.delete("/tasks/failed/clear", tags=["任务管理"])
def clear_failed_tasks_endpoint(current_user: User = Depends(require_permission(Permission.TASK_DELETE_ALL))):
    """
    【重构】一键清理所有失败的任务，包含物理清除文件
    """
    with db.get_cursor() as cursor:
        # 获取所有失败的任务信息
        cursor.execute("SELECT task_id, file_path, result_path FROM tasks WHERE status = 'failed'")
        failed_tasks = [dict(row) for row in cursor.fetchall()]

        deleted_count = 0
        for task in failed_tasks:
            t_id = task.get("task_id")
            f_path = task.get("file_path")

            revoke_result(task)

            # 删除 Output 文件夹
            output_dir = OUTPUT_DIR / t_id
            if output_dir.exists():
                shutil.rmtree(output_dir, ignore_errors=True)

            # 删除上传的源文件
            if f_path:
                revoke(f_path)
            if f_path and Path(f_path).exists():
                try:
                    Path(f_path).unlink()
                except Exception:
                    pass

            # 从数据库中彻底删除
            cursor.execute("DELETE FROM tasks WHERE task_id = ?", (t_id,))
            deleted_count += 1

    _invalidate_queue_stats_cache()
    logger.info(f"🧹 Cleared {deleted_count} failed tasks from DB and Disk.")
    return {
        "success": True,
        "deleted_count": deleted_count,
        "message": f"Successfully cleared {deleted_count} failed tasks.",
    }


# ========================================================================
# 修复：重试与暂停权限报错 (TASK_MANAGE_ALL -> TASK_DELETE_ALL)
# ========================================================================


@router.post("/tasks/{task_id}/retry", tags=["任务管理"])
def retry_task(task_id: str, current_user: User = Depends(get_current_active_user)):
    """
    重试失败的任务
    """
    task = db.get_task(task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    # 🚨 修复属性名称错误
    if not current_user.has_permission(Permission.TASK_DELETE_ALL):
        if task.get("user_id") != current_user.user_id:
            raise HTTPException(status_code=403, detail="Permission denied")

    retry_info = db.retry_failed_logical_task(task_id)
    if retry_info["mode"] == "missing":
        raise HTTPException(status_code=404, detail="Task not found")

    if retry_info.get("enqueue_failed_task_ids"):
        return JSONResponse(
            status_code=503,
            content={
                "success": False,
                "message": "Retry state restored but Redis enqueue failed",
                "retry_info": retry_info,
            },
        )

    retried = bool(retry_info.get("requeued_task_ids")) or retry_info.get("mode") in {
        "split_ready_to_merge",
        "split_awaiting_children",
    }
    if not retried:
        return JSONResponse(
            status_code=409,
            content={
                "success": False,
                "message": "Task is not retryable in its current state",
                "retry_info": retry_info,
            },
        )

    revoke_result(task)
    _invalidate_queue_stats_cache()
    output_dir = OUTPUT_DIR / task_id
    if retry_info.get("requeued_task_ids") and output_dir.exists():
        try:
            shutil.rmtree(output_dir)
        except Exception as e:
            logger.warning(f"Warning: Failed to clean up output directory for retried task {task_id}: {e}")

    return {"success": True, "message": "Task submitted for retry", "retry_info": retry_info}


@router.post("/tasks/{task_id}/pause", tags=["任务管理"])
def pause_task_endpoint(task_id: str, current_user: User = Depends(get_current_active_user)):
    """
    暂停任务
    """
    task = db.get_task(task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    # 🚨 修复属性名称错误
    if not current_user.has_permission(Permission.TASK_DELETE_ALL):
        if task.get("user_id") != current_user.user_id:
            raise HTTPException(status_code=403, detail="Permission denied")

    if db.pause_task(task_id):
        _invalidate_queue_stats_cache()
        return {"success": True, "message": "Task paused"}

    raise HTTPException(status_code=409, detail="Task cannot be paused (must be in pending status)")


@router.post("/tasks/{task_id}/resume", tags=["任务管理"])
def resume_task_endpoint(task_id: str, current_user: User = Depends(get_current_active_user)):
    """
    恢复任务
    """
    task = db.get_task(task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    # 🚨 修复属性名称错误
    if not current_user.has_permission(Permission.TASK_DELETE_ALL):
        if task.get("user_id") != current_user.user_id:
            raise HTTPException(status_code=403, detail="Permission denied")

    if db.resume_task(task_id):
        _invalidate_queue_stats_cache()
        return {"success": True, "message": "Task resumed"}

    raise HTTPException(status_code=409, detail="Task cannot be resumed (must be in paused status)")


@router.post("/tasks/{task_id}/clear-cache", tags=["任务管理"])
def clear_task_cache_endpoint(task_id: str, current_user: User = Depends(get_current_active_user)):
    """
    清理任务缓存：仅删除 output 文件夹
    """
    task = db.get_task(task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    if not current_user.has_permission(Permission.TASK_DELETE_ALL):
        if task.get("shared_read"):
            raise HTTPException(status_code=403, detail="Permission denied: shared tasks can only be cleared by admin")
        if task.get("user_id") != current_user.user_id:
            raise HTTPException(status_code=403, detail="Permission denied")

    revoke_result(task)
    _invalidate_queue_stats_cache()
    output_dir = OUTPUT_DIR / task_id
    if output_dir.exists():
        try:
            shutil.rmtree(output_dir)
        except Exception as e:
            raise HTTPException(status_code=500, detail=f"Failed to delete files: {str(e)}")

    if db.clear_task_cache(task_id):
        return {"success": True, "message": "Task cache cleared, space freed"}

    raise HTTPException(status_code=404, detail="Task not found")


@router.get("/queue/stats", tags=["队列管理"])
def get_queue_stats(current_user: User = Depends(require_permission(Permission.QUEUE_VIEW))):
    raw_stats = _get_cached_queue_stats()
    status_counts, redis_meta = _split_queue_stats(raw_stats)
    return {
        "success": True,
        "stats": status_counts,
        "redis": redis_meta,
        "total": sum(status_counts.values()),
        "timestamp": datetime.now().isoformat(),
        "user": current_user.username,
    }


@router.get("/queue/tasks", tags=["队列管理"])
def list_tasks(
    status: Optional[str] = Query(None, description="筛选状态"),
    limit: int = Query(100, description="返回数量限制", le=1000),
    page: int = Query(1, ge=1, description="页码"),
    page_size: int = Query(20, ge=1, le=100, description="每页数量"),
    backend: Optional[str] = Query(None, description="筛选后端引擎"),
    search: Optional[str] = Query(None, description="搜索文件名或任务ID"),
    top_level_only: bool = Query(True, description="仅返回顶层任务（隐藏拆页子分片）"),
    parent_task_id: Optional[str] = Query(None, description="按父任务ID筛选子分片"),
    batch_id: Optional[str] = Query(None, description="按批次ID筛选任务"),
    current_user: User = Depends(get_current_active_user),
):
    can_view_all = current_user.has_permission(Permission.TASK_VIEW_ALL)
    conditions = []
    params = []

    if not can_view_all:
        conditions.append("(user_id = ? OR shared_read = 1)")
        params.append(current_user.user_id)

    if parent_task_id:
        conditions.append("parent_task_id = ?")
        params.append(parent_task_id)
    elif top_level_only:
        conditions.append("parent_task_id IS NULL")

    if isinstance(batch_id, str) and batch_id.strip():
        conditions.append("batch_id = ?")
        params.append(batch_id.strip())

    if status:
        conditions.append("status = ?")
        params.append(status)
    if backend:
        conditions.append("backend = ?")
        params.append(backend)

    if search:
        search = search.strip()
        conditions.append("(file_name LIKE ? OR task_id = ?)")
        params.append(f"%{search}%")
        params.append(search)

    where_clause = " WHERE " + " AND ".join(conditions) if conditions else ""
    offset = (page - 1) * page_size

    with db.get_cursor() as cursor:
        count_sql = f"SELECT COUNT(*) FROM tasks{where_clause}"
        cursor.execute(count_sql, params)
        total = cursor.fetchone()[0]

        query_params = params + [page_size, offset]
        data_sql = f"""
            SELECT {TASK_LIST_COLUMNS} FROM tasks
            {where_clause}
            ORDER BY created_at DESC
            LIMIT ? OFFSET ?
        """
        cursor.execute(data_sql, query_params)
        tasks = [dict(row) for row in cursor.fetchall()]

    return {
        "success": True,
        "total": total,
        "page": page,
        "page_size": page_size,
        "count": len(tasks),
        "tasks": tasks,
        "can_view_all": can_view_all,
    }


@router.post("/admin/cleanup", tags=["系统管理"])
def cleanup_old_tasks(
    days: int = Query(7, description="清理N天前的任务"),
    current_user: User = Depends(require_permission(Permission.QUEUE_MANAGE)),
):
    deleted_count = db.cleanup_old_task_records(days)
    _invalidate_queue_stats_cache()
    logger.info(f"🧹 Cleaned up {deleted_count} old tasks by {current_user.username}")
    return {
        "success": True,
        "deleted_count": deleted_count,
        "message": f"Cleaned up {deleted_count} tasks older than {days} days",
    }


@router.post("/admin/reset-stale", tags=["系统管理"])
def reset_stale_tasks(
    timeout_minutes: int = Query(60, description="超时时间（分钟）"),
    current_user: User = Depends(require_permission(Permission.QUEUE_MANAGE)),
):
    reset_count = db.reset_stale_tasks(timeout_minutes)
    _invalidate_queue_stats_cache()
    logger.info(f"🔄 Reset {reset_count} stale tasks by {current_user.username}")
    return {
        "success": True,
        "reset_count": reset_count,
        "message": f"Reset tasks processing for more than {timeout_minutes} minutes",
    }


@router.get("/engines", tags=["系统信息"])
def list_engines():
    engines = {
        "document": [
            {
                "name": "hybrid-auto-engine",
                "display_name": "Hybrid High-Precision (高精度混合) — 推荐",
                "description": "结合 Pipeline 的稳定性与 VLM 的理解能力，提供最高精度的解析效果。需要 vLLM 服务。",
                "supported_formats": [".pdf", ".png", ".jpg", ".jpeg", ".webp", ".bmp", ".tiff", ".tif"],
                "recommended": True,
            },
            {
                "name": "pipeline",
                "display_name": "Standard Pipeline (通用管道)",
                "description": "基于 PDF-Extract-Kit 的传统多模型管道，纯 CPU 推理，无需 vLLM。",
                "supported_formats": [".pdf", ".png", ".jpg", ".jpeg", ".webp", ".bmp", ".tiff", ".tif"],
            },
            {
                "name": "vlm-auto-engine",
                "display_name": "MinerU 2.5 VLM (视觉大模型)",
                "description": "基于 MinerU 2.5 (1.2B) 视觉模型，擅长处理复杂排版、图表和非标准文档。",
                "supported_formats": [".pdf", ".png", ".jpg", ".jpeg", ".webp", ".bmp", ".tiff", ".tif"],
            },
        ],
        "ocr": [],
        "audio": [],
        "video": [],
        "format": [],
        "office": [
            {
                "name": "MarkItDown (结构化直出)",
                "value": "markitdown",
                "description": "Excel (.xlsx/.xls) / CSV / HTML / 纯文本默认结构化直出（无 OCR 损耗）；也可显式用于 Word/PPT 快速提取",
                "supported_formats": [
                    ".xlsx",
                    ".xls",
                    ".csv",
                    ".html",
                    ".htm",
                    ".txt",
                    ".md",
                    ".markdown",
                    ".json",
                    ".xml",
                    ".docx",
                    ".pptx",
                ],
            },
            {
                "name": "LibreOffice + MinerU (高精排版)",
                "value": "auto",
                "description": "Word / PPT / WPS / ODT / RTF 默认经隔离 LibreOffice 转 PDF 后使用 MinerU 高精解析（保留图文与公式）",
                "supported_formats": [".doc", ".docx", ".ppt", ".pptx", ".wps", ".odt", ".rtf", ".xlsx", ".xls"],
            },
        ],
    }

    import importlib.util

    try:
        from document_router import get_supported_formats_matrix
        from local_ingest import resolve_libreoffice_binary
    except ImportError:
        from backend.document_router import get_supported_formats_matrix
        from backend.local_ingest import resolve_libreoffice_binary

    markitdown_installed = importlib.util.find_spec("markitdown") is not None
    enabled_raw = os.getenv("TIANSHU_ENABLED_ENGINES", "mineru,markitdown").strip().lower()
    enabled_set = (
        {"mineru", "paddleocr", "audio", "video", "watermark", "format", "markitdown"}
        if enabled_raw in {"", "all", "*"}
        else {item.strip() for item in enabled_raw.split(",") if item.strip()}
    )
    markitdown_enabled = markitdown_installed and ("markitdown" in enabled_set)
    try:
        resolve_libreoffice_binary()
        libreoffice_available = True
    except Exception:
        libreoffice_available = False

    format_matrix = get_supported_formats_matrix(
        markitdown_enabled=markitdown_enabled,
        libreoffice_available=libreoffice_available,
    )

    if importlib.util.find_spec("paddleocr_vl") is not None:
        engines["ocr"].append(
            {
                "name": "paddleocr_vl",
                "display_name": "PaddleOCR-VL v1.5 (0.9B)",
                "supported_formats": [".pdf", ".png", ".jpg", ".jpeg"],
            }
        )

    if importlib.util.find_spec("paddleocr_vl_vllm") is not None:
        engines["ocr"].append(
            {
                "name": "paddleocr-vl-vllm",
                "display_name": "PaddleOCR-VL v1.5 (0.9B) (vLLM)",
                "supported_formats": [".pdf", ".png", ".jpg", ".jpeg"],
            }
        )

    if importlib.util.find_spec("audio_engines") is not None:
        engines["audio"].append(
            {
                "name": "sensevoice",
                "display_name": "SenseVoice",
                "supported_formats": [".wav", ".mp3", ".flac", ".m4a", ".ogg"],
            }
        )

    if importlib.util.find_spec("video_engines") is not None:
        engines["video"].append(
            {
                "name": "video",
                "display_name": "Video Processing",
                "supported_formats": [".mp4", ".avi", ".mkv", ".mov", ".flv", ".wmv"],
            }
        )

    try:
        from format_engines import FormatEngineRegistry

        for engine_info in FormatEngineRegistry.list_engines():
            engines["format"].append(
                {
                    "name": engine_info["name"],
                    "display_name": engine_info["name"].upper(),
                    "description": engine_info["description"],
                    "supported_formats": engine_info["extensions"],
                }
            )
    except ImportError:
        pass

    return {
        "success": True,
        "engines": engines,
        "format_matrix": format_matrix,
        "enabled_engines": sorted(enabled_set),
        "timestamp": datetime.now().isoformat(),
    }


@router.get("/version", tags=["系统信息"])
def version_info():
    """Public deployment fingerprint for client compatibility checks."""
    return {**get_version_info(), "pdf_storage": runtime_status(), "result_storage": result_runtime_status()}


@router.api_route("/healthz", methods=["GET", "HEAD"], tags=["系统信息"])
def healthz_check():
    """轻量存活与依赖探针：不扫描全表，适用于高频探活与 Watchdog。"""
    try:
        if hasattr(db, "ping"):
            db_ok = db.ping()
        else:
            with db.get_cursor() as cursor:
                cursor.execute("SELECT 1")
                db_ok = cursor.fetchone() is not None
        if not db_ok:
            raise RuntimeError("Database ping failed")
    except Exception as e:
        logger.error(f"Healthz DB check failed: {e}")
        return JSONResponse(status_code=503, content={"status": "unhealthy", "database": "error", "error": str(e)})

    redis_status = "disabled"
    redis_enabled = os.getenv("REDIS_QUEUE_ENABLED", "false").lower() == "true"
    if redis_enabled and REDIS_QUEUE_AVAILABLE:
        try:
            rq = get_redis_queue()
            if rq and rq.is_available():
                redis_status = "connected"
            else:
                redis_status = "unavailable"
                if os.getenv("SQLITE_QUEUE_FALLBACK", "false").lower() != "true":
                    return JSONResponse(
                        status_code=503,
                        content={"status": "unhealthy", "database": "connected", "redis": redis_status},
                    )
        except Exception as e:
            logger.error(f"Healthz Redis check failed: {e}")
            return JSONResponse(
                status_code=503,
                content={"status": "unhealthy", "database": "connected", "redis": "error", "error": str(e)},
            )

    return {
        "status": "ok",
        "timestamp": datetime.now().isoformat(),
        "database": "connected",
        "redis": redis_status,
    }


@router.get("/health", tags=["系统信息"])
def health_check():
    try:
        stats = _get_cached_queue_stats()
        return {
            "status": "healthy",
            "timestamp": datetime.now().isoformat(),
            "database": "connected",
            "storage": db.storage_health(),
            "version": get_version_info(),
            "queue_stats": stats,
        }
    except Exception as e:
        logger.error(f"Health check failed: {e}")
        return JSONResponse(status_code=503, content={"status": "unhealthy", "error": str(e)})


@router.get("/files/output/{file_path:path}", tags=["文件服务"])
def serve_output_file(file_path: str):
    """提供输出文件的访问服务"""
    try:
        decoded_path = unquote(file_path).lstrip("/")
        full_path = (OUTPUT_DIR / decoded_path).resolve()

        logger.debug(f"📥 Serving output file: {full_path}")

        if not full_path.is_relative_to(OUTPUT_DIR.resolve()):
            logger.warning(f"❌ Access denied or file not found: {full_path}")
            raise HTTPException(status_code=404, detail="File not found or access denied")

        media_type, _ = mimetypes.guess_type(full_path)
        media_type = media_type or "application/octet-stream"

        headers = {"Content-Disposition": f"inline; filename*=utf-8''{quote(full_path.name)}"}

        return output_response(full_path, media_type=media_type, headers=headers)

    except FileNotFoundError:
        raise HTTPException(status_code=404, detail="File not found")
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"❌ Error serving output file: {e}")
        raise HTTPException(status_code=500, detail="Internal server error")


@router.get("/files/upload/{file_path:path}", tags=["文件服务"])
def serve_upload_file(file_path: str):
    """提供上传源文件的访问服务"""
    try:
        decoded_path = unquote(file_path).lstrip("/")
        full_path = (UPLOAD_DIR / decoded_path).resolve()

        logger.debug(f"📥 Serving upload file: {full_path}")

        if not full_path.is_relative_to(UPLOAD_DIR.resolve()):
            logger.warning(f"❌ Access denied or file not found: {full_path}")
            raise HTTPException(status_code=404, detail="File not found or access denied")

        media_type, _ = mimetypes.guess_type(full_path)
        media_type = media_type or "application/octet-stream"

        headers = {"Content-Disposition": f"inline; filename*=utf-8''{quote(full_path.name)}"}

        return leased_file_response(full_path, media_type=media_type, headers=headers)

    except FileNotFoundError:
        raise HTTPException(status_code=404, detail="File not found")
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"❌ Error serving upload file: {e}")
        raise HTTPException(status_code=500, detail="Internal server error")


class _DynamicTaskDBProxy:
    """将子路由对 task_db 的访问动态转发至当前 api_server.db，兼容测试 monkeypatch。"""

    def __getattr__(self, name: str):
        return getattr(db, name)


def _bind_p1_subrouters() -> None:
    db_proxy = _DynamicTaskDBProxy()
    routes_batches.bind_dependencies(db_proxy, _invalidate_queue_stats_cache)
    routes_workers.bind_dependencies(db_proxy, _invalidate_queue_stats_cache)
    routes_ingest.bind_dependencies(db_proxy, UPLOAD_DIR, _invalidate_queue_stats_cache)


_bind_p1_subrouters()

app.include_router(router, prefix="/api/v1")
app.include_router(routes_batches.router, prefix="/api/v1")
app.include_router(routes_workers.router, prefix="/api/v1")
app.include_router(routes_ingest.router, prefix="/api/v1")


@app.get("/metrics", tags=["Worker监控与控制"])
def root_prometheus_metrics(request: Request):
    """根路径 Prometheus 指标暴露（与 /api/v1/metrics 保持一致）。"""
    return routes_workers.prometheus_metrics(request)


@app.api_route("/{full_path:path}", methods=["GET", "HEAD"], include_in_schema=False)
def serve_static_frontend(full_path: str, request: Request):
    """生产模式静态前端托管（SPA history fallback），支持 GET/HEAD 且不影响 /api 与文档路由。"""
    if not _static_frontend_enabled():
        raise HTTPException(status_code=404, detail="Not Found")

    normalized = full_path.lstrip("/")
    if normalized in ("api", "docs", "redoc", "openapi.json", "metrics") or normalized.startswith(
        ("api/", "docs/", "redoc/")
    ):
        raise HTTPException(status_code=404, detail="Not Found")

    dist_dir = _frontend_dist_dir()
    candidate = (dist_dir / normalized).resolve()
    target = candidate if (normalized and candidate.is_relative_to(dist_dir) and candidate.is_file()) else (dist_dir / "index.html")
    media_type, _ = mimetypes.guess_type(target)
    if target.name == "index.html":
        media_type = media_type or "text/html"
    if request.method == "HEAD":
        stat = target.stat()
        headers = {"content-length": str(stat.st_size)}
        if media_type:
            headers["content-type"] = media_type
        return Response(status_code=200, headers=headers)
    return FileResponse(str(target), media_type=media_type)


logger.info(f"📁 File service mounted: /api/v1/files/output -> {OUTPUT_DIR}")
logger.info(f"📁 File service mounted: /api/v1/files/upload -> {UPLOAD_DIR}")
if _static_frontend_enabled():
    logger.info(f"🌐 Static frontend mounted from: {_frontend_dist_dir()}")

if __name__ == "__main__":
    api_port = int(os.getenv("API_PORT", "8000"))

    logger.info("🚀 Starting MinerU Tianshu API Server...")
    logger.info(f"📖 API Documentation: http://localhost:{api_port}/docs")

    uvicorn.run(
        app,
        host="0.0.0.0",
        port=api_port,
        log_level="info",
        timeout_keep_alive=30,
        limit_concurrency=50,
        timeout_graceful_shutdown=10,
    )
