"""
MinerU Tianshu - Unified Multi-Format Document Router
统一本地多格式文档分类与智能分流模块（供 API / Worker / Local Ingest / CLI 共享）
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Optional

# 1. 原生视觉文档：直接走 MinerU (Hybrid / VLM / Pipeline)
VISUAL_DOCUMENT_EXTENSIONS = frozenset(
    {".pdf", ".png", ".jpg", ".jpeg", ".webp", ".bmp", ".tiff", ".tif"}
)

# 2. 富排版办公文档：默认走隔离 LibreOffice -> PDF -> MinerU；支持显式 backend=markitdown 覆盖
OFFICE_TO_PDF_EXTENSIONS = frozenset(
    {".doc", ".docx", ".ppt", ".pptx", ".wps", ".odt", ".rtf"}
)

# 3. 结构化表格与网页：默认走 MarkItDown 结构化直出；.xlsx/.xls 支持 convert_office_to_pdf=true 走视觉解析
SPREADSHEET_WEB_EXTENSIONS = frozenset(
    {".xlsx", ".xls", ".csv", ".html", ".htm"}
)

# 4. 纯文本与结构化标记：Web/API 直接上传或 CLI 显式 --include-text 时走 MarkItDown 直出
PLAIN_TEXT_EXTENSIONS = frozenset(
    {".txt", ".md", ".markdown", ".json", ".xml"}
)

STRUCTURED_TEXT_EXTENSIONS = SPREADSHEET_WEB_EXTENSIONS | PLAIN_TEXT_EXTENSIONS

# 批处理 submit.sh / --include-all-docs 默认扫描集合（排除零散纯文本 .txt/.md/.json/.xml）
BATCH_DEFAULT_DOC_EXTENSIONS = (
    VISUAL_DOCUMENT_EXTENSIONS | OFFICE_TO_PDF_EXTENSIONS | SPREADSHEET_WEB_EXTENSIONS
)

# 平台支持的全量文档扩展名集合（含纯文本）
ALL_DOCUMENT_EXTENSIONS = (
    VISUAL_DOCUMENT_EXTENSIONS | OFFICE_TO_PDF_EXTENSIONS | STRUCTURED_TEXT_EXTENSIONS
)

# 支持通过 LibreOffice 转为 PDF 的办公/表格扩展名集合
CONVERTIBLE_TO_PDF_EXTENSIONS = OFFICE_TO_PDF_EXTENSIONS | frozenset({".xlsx", ".xls"})

AUDIO_EXTENSIONS = frozenset({".wav", ".mp3", ".flac", ".m4a", ".ogg"})
VIDEO_EXTENSIONS = frozenset({".mp4", ".avi", ".mkv", ".mov"})

MINERU_BACKENDS = frozenset(
    {
        "pipeline",
        "vlm-auto-engine",
        "hybrid-auto-engine",
        "vlm-http-client",
        "hybrid-http-client",
    }
)

SPECIALIZED_BACKENDS = frozenset(
    {"sensevoice", "video", "paddleocr-vl", "paddleocr-vl-vllm"}
)

DEFAULT_ENABLED_ENGINES_STR = "mineru,markitdown"


@dataclass(frozen=True)
class DocumentRoute:
    """Resolved processing route for a submitted document."""

    engine: str  # "mineru" | "markitdown" | "sensevoice" | "video" | "paddleocr-vl" | "paddleocr-vl-vllm" | "format" | "unknown"
    mineru_backend: Optional[str]
    convert_to_pdf: bool
    source_format: str
    category: str
    reason: str


def classify_extension(file_path: str | Path) -> str:
    """Return high-level document category for a filename or path."""
    ext = Path(file_path).suffix.lower()
    if ext in VISUAL_DOCUMENT_EXTENSIONS:
        return "visual"
    if ext in OFFICE_TO_PDF_EXTENSIONS:
        return "office"
    if ext in SPREADSHEET_WEB_EXTENSIONS:
        return "spreadsheet_web"
    if ext in PLAIN_TEXT_EXTENSIONS:
        return "plain_text"
    if ext in AUDIO_EXTENSIONS:
        return "audio"
    if ext in VIDEO_EXTENSIONS:
        return "video"
    return "other"


def is_mineru_backend(backend: Optional[str]) -> bool:
    name = (backend or "").strip().lower()
    return (
        name in MINERU_BACKENDS
        or "pipeline" in name
        or "vlm-" in name
        or "hybrid-" in name
    )


def _default_mineru_backend(requested_backend: str, vllm_available: bool) -> str:
    if is_mineru_backend(requested_backend):
        return requested_backend
    return "hybrid-auto-engine" if vllm_available else "pipeline"


def resolve_document_route(
    file_path: str | Path,
    requested_backend: Optional[str] = "auto",
    options: Optional[Mapping[str, Any]] = None,
    *,
    vllm_available: bool = True,
) -> DocumentRoute:
    """
    Resolve the optimal engine and preprocessing route for a document.

    Rules (unified smart routing):
    - Explicit specialized backends (`sensevoice`, `video`, `paddleocr-vl`, `paddleocr-vl-vllm`)
      pass through directly.
    - Explicit `backend="markitdown"` always routes to MarkItDown direct extraction
      (useful for fast text extraction of `.docx`/`.pptx`/`.wps` without LibreOffice/OCR).
    - For `backend="auto"` OR any MinerU backend (`hybrid-auto-engine`, `vlm-auto-engine`,
      `pipeline`, `*-http-client`):
      * Visual docs (`.pdf` and images) -> MinerU directly (`convert_to_pdf=False`).
      * Rich Office docs (`.doc/.docx/.ppt/.pptx/.wps/.odt/.rtf`) -> isolated LibreOffice
        to PDF -> MinerU (`convert_to_pdf=True`).
      * Spreadsheets & web/text (`.xlsx/.xls/.csv/.html/.htm/.txt/.md/.markdown/.json/.xml`)
        -> MarkItDown direct extraction (`convert_to_pdf=False`), unless
        `options["convert_office_to_pdf"] is True` and the file is convertible to PDF
        (`.xlsx`/`.xls`), in which case it converts to PDF and routes to MinerU.
    """
    ext = Path(file_path).suffix.lower()
    category = classify_extension(file_path)
    backend = (requested_backend or "auto").strip()
    opts = options or {}
    force_office_pdf = opts.get("convert_office_to_pdf") is True

    if backend in SPECIALIZED_BACKENDS:
        return DocumentRoute(
            engine=backend,
            mineru_backend=None,
            convert_to_pdf=False,
            source_format=ext,
            category=category,
            reason=f"Explicit specialized backend '{backend}'",
        )

    if backend == "markitdown":
        return DocumentRoute(
            engine="markitdown",
            mineru_backend=None,
            convert_to_pdf=False,
            source_format=ext,
            category=category,
            reason="Explicit MarkItDown fast structured extraction",
        )

    if backend == "auto" or is_mineru_backend(backend):
        target_mineru = _default_mineru_backend(backend, vllm_available)

        if ext in VISUAL_DOCUMENT_EXTENSIONS:
            return DocumentRoute(
                engine="mineru",
                mineru_backend=target_mineru,
                convert_to_pdf=False,
                source_format=ext,
                category=category,
                reason=f"Visual document routed to MinerU ({target_mineru})",
            )

        if ext in OFFICE_TO_PDF_EXTENSIONS:
            return DocumentRoute(
                engine="mineru",
                mineru_backend=target_mineru,
                convert_to_pdf=True,
                source_format=ext,
                category=category,
                reason=f"Office document routed to isolated LibreOffice -> PDF -> MinerU ({target_mineru})",
            )

        if ext in STRUCTURED_TEXT_EXTENSIONS:
            if force_office_pdf and ext in CONVERTIBLE_TO_PDF_EXTENSIONS:
                return DocumentRoute(
                    engine="mineru",
                    mineru_backend=target_mineru,
                    convert_to_pdf=True,
                    source_format=ext,
                    category=category,
                    reason=f"Explicit convert_office_to_pdf=true -> LibreOffice -> PDF -> MinerU ({target_mineru})",
                )
            return DocumentRoute(
                engine="markitdown",
                mineru_backend=None,
                convert_to_pdf=False,
                source_format=ext,
                category=category,
                reason=f"Structured table/text ({ext}) routed to MarkItDown direct extraction",
            )

        if backend == "auto":
            if ext in AUDIO_EXTENSIONS:
                return DocumentRoute(
                    engine="sensevoice",
                    mineru_backend=None,
                    convert_to_pdf=False,
                    source_format=ext,
                    category=category,
                    reason="Audio file routed to SenseVoice",
                )
            if ext in VIDEO_EXTENSIONS:
                return DocumentRoute(
                    engine="video",
                    mineru_backend=None,
                    convert_to_pdf=False,
                    source_format=ext,
                    category=category,
                    reason="Video file routed to Video engine",
                )
            return DocumentRoute(
                engine="markitdown",
                mineru_backend=None,
                convert_to_pdf=False,
                source_format=ext,
                category=category,
                reason=f"Fallback generic document ({ext or 'no-ext'}) routed to MarkItDown",
            )

        # Explicit MinerU backend for an unrecognized extension: pass through to MinerU.
        return DocumentRoute(
            engine="mineru",
            mineru_backend=target_mineru,
            convert_to_pdf=False,
            source_format=ext,
            category=category,
            reason=f"Explicit MinerU backend ({target_mineru}) passthrough",
        )

    return DocumentRoute(
        engine="unknown",
        mineru_backend=None,
        convert_to_pdf=False,
        source_format=ext,
        category=category,
        reason=f"Custom or unknown backend '{backend}'",
    )


def get_supported_formats_matrix(
    *,
    markitdown_enabled: bool = True,
    libreoffice_available: bool = True,
) -> dict[str, Any]:
    """Return structured format-support matrix for /api/v1/engines and UI hints."""
    return {
        "visual": {
            "extensions": sorted(VISUAL_DOCUMENT_EXTENSIONS),
            "default_route": "mineru",
            "description": "PDF 与图像直通 MinerU（Hybrid / VLM / Pipeline）高精视觉解析",
        },
        "office": {
            "extensions": sorted(OFFICE_TO_PDF_EXTENSIONS),
            "default_route": "libreoffice_to_mineru",
            "available": libreoffice_available,
            "override_backends": ["markitdown"],
            "description": "Word / PPT / WPS / ODT / RTF 默认经隔离 LibreOffice 转 PDF 后走 MinerU；可显式指定 backend=markitdown 快速提取",
        },
        "spreadsheet_web": {
            "extensions": sorted(SPREADSHEET_WEB_EXTENSIONS),
            "default_route": "markitdown",
            "available": markitdown_enabled,
            "override_options": ["convert_office_to_pdf=true (.xlsx/.xls)"],
            "description": "Excel (.xlsx/.xls) / CSV / HTML 默认走 MarkItDown 结构化直出（无 OCR 损耗）；Excel 支持显式 convert_office_to_pdf=true 转 PDF 视觉解析",
        },
        "plain_text": {
            "extensions": sorted(PLAIN_TEXT_EXTENSIONS),
            "default_route": "markitdown",
            "available": markitdown_enabled,
            "batch_default_included": False,
            "description": "纯文本/Markdown/JSON/XML 支持 Web/API 上传与 CLI --include-text；submit.sh 默认批量扫描不主动吞入零散文本",
        },
        "batch_default_extensions": sorted(BATCH_DEFAULT_DOC_EXTENSIONS),
        "all_document_extensions": sorted(ALL_DOCUMENT_EXTENSIONS),
    }
