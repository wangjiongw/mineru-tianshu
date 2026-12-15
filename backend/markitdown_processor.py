"""
MinerU Tianshu - Structured MarkItDown & Spreadsheet/Text Processor
统一非视觉文档解析（Excel .xlsx/.xls、CSV、HTML、纯文本/Markdown/JSON/XML 及显式 MarkItDown 办公文档），
输出符合平台规范的 full.md / result.md / result.json / images/ 产物。
"""

from __future__ import annotations

import csv
import io
import json
import re
from pathlib import Path
from typing import Any, List, Optional

from loguru import logger

_TEXT_ENCODINGS = ("utf-8-sig", "utf-8", "gb18030", "latin-1")
_MAX_EXCEL_ROWS_PER_SHEET = 50000
_MAX_EXCEL_COLS = 200


def _read_text_with_fallback(path: Path) -> str:
    raw = path.read_bytes()
    for enc in _TEXT_ENCODINGS:
        try:
            return raw.decode(enc)
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="replace")


def _escape_md_cell(value: Any) -> str:
    if value is None:
        return ""
    text = str(value).replace("\r\n", "\n").replace("\r", "\n").strip()
    text = text.replace("|", "\\|").replace("\n", "<br>")
    return text


def _rows_to_markdown_table(rows: List[List[str]]) -> str:
    # Strip completely empty trailing rows
    cleaned = [row for row in rows if any(cell != "" for cell in row)]
    if not cleaned:
        return ""

    # Determine rightmost non-empty column
    max_cols = 0
    for row in cleaned:
        last_non_empty = 0
        for idx, cell in enumerate(row):
            if cell != "":
                last_non_empty = idx + 1
        if last_non_empty > max_cols:
            max_cols = last_non_empty

    if max_cols == 0:
        return ""
    max_cols = min(max_cols, _MAX_EXCEL_COLS)

    normalized = [
        (row[:max_cols] + [""] * max(0, max_cols - len(row)))
        for row in cleaned
    ]
    header = normalized[0]
    body = normalized[1:]
    lines = [
        "| " + " | ".join(header) + " |",
        "| " + " | ".join("---" for _ in range(max_cols)) + " |",
    ]
    for row in body:
        lines.append("| " + " | ".join(row) + " |")
    return "\n".join(lines)


def _convert_xlsx_to_markdown(path: Path) -> str:
    import openpyxl

    wb = openpyxl.load_workbook(str(path), read_only=True, data_only=True)
    sections: List[str] = []
    try:
        for sheet_name in wb.sheetnames:
            ws = wb[sheet_name]
            rows: List[List[str]] = []
            for row_idx, row in enumerate(ws.iter_rows(values_only=True)):
                if row_idx >= _MAX_EXCEL_ROWS_PER_SHEET:
                    break
                rows.append([_escape_md_cell(cell) for cell in row[:_MAX_EXCEL_COLS]])
            table_md = _rows_to_markdown_table(rows)
            if table_md:
                sections.append(f"## {sheet_name}\n\n{table_md}")
            else:
                sections.append(f"## {sheet_name}\n\n_(空工作表)_")
    finally:
        wb.close()

    if not sections:
        return f"# {path.stem}\n\n_(空工作簿)_"
    return f"# {path.stem}\n\n" + "\n\n".join(sections)


def _convert_xls_to_markdown(path: Path) -> str:
    import xlrd

    wb = xlrd.open_workbook(str(path))
    sections: List[str] = []
    for sheet in wb.sheets():
        rows: List[List[str]] = []
        row_limit = min(sheet.nrows, _MAX_EXCEL_ROWS_PER_SHEET)
        col_limit = min(sheet.ncols, _MAX_EXCEL_COLS)
        for r in range(row_limit):
            row_vals: List[str] = []
            for c in range(col_limit):
                val = sheet.cell_value(r, c)
                # Normalize integer floats like 2025.0 -> 2025 when from xlrd
                if isinstance(val, float) and val.is_integer():
                    val = int(val)
                row_vals.append(_escape_md_cell(val))
            rows.append(row_vals)
        table_md = _rows_to_markdown_table(rows)
        if table_md:
            sections.append(f"## {sheet.name}\n\n{table_md}")
        else:
            sections.append(f"## {sheet.name}\n\n_(空工作表)_")

    if not sections:
        return f"# {path.stem}\n\n_(空工作簿)_"
    return f"# {path.stem}\n\n" + "\n\n".join(sections)


def _convert_csv_to_markdown(path: Path) -> str:
    text = _read_text_with_fallback(path)
    sample = text[:4096]
    try:
        dialect = csv.Sniffer().sniff(sample, delimiters=",\t;|")
        reader = csv.reader(io.StringIO(text), dialect)
    except csv.Error:
        reader = csv.reader(io.StringIO(text))
    rows: List[List[str]] = []
    for idx, row in enumerate(reader):
        if idx >= _MAX_EXCEL_ROWS_PER_SHEET:
            break
        rows.append([_escape_md_cell(cell) for cell in row[:_MAX_EXCEL_COLS]])
    table_md = _rows_to_markdown_table(rows)
    if not table_md:
        return f"# {path.stem}\n\n{text.strip()}"
    return f"# {path.stem}\n\n{table_md}"


def _convert_plain_text_to_markdown(path: Path, ext: str) -> str:
    text = _read_text_with_fallback(path)
    if ext in {".md", ".markdown"}:
        return text
    if ext == ".json":
        try:
            parsed = json.loads(text)
            pretty = json.dumps(parsed, ensure_ascii=False, indent=2)
            return f"# {path.stem}\n\n```json\n{pretty}\n```"
        except json.JSONDecodeError:
            return f"# {path.stem}\n\n```json\n{text}\n```"
    if ext == ".xml":
        return f"# {path.stem}\n\n```xml\n{text}\n```"
    return text


def markdown_to_content_blocks(
    markdown_text: str,
    *,
    source_format: str,
    converter: str = "markitdown",
) -> List[dict[str, Any]]:
    """
    Convert Markdown into MinerU-compatible structured block list for result.json
    and content_list.json.
    """
    blocks: List[dict[str, Any]] = []
    lines = markdown_text.splitlines()
    idx = 0
    total = len(lines)

    def _push(block_type: str, text: str, extra: Optional[dict[str, Any]] = None) -> None:
        cleaned = text.strip()
        if not cleaned:
            return
        entry: dict[str, Any] = {
            "type": block_type,
            "text": cleaned,
            "page_idx": 0,
            "order": len(blocks),
            "source_format": source_format,
            "converter": converter,
        }
        if extra:
            entry.update(extra)
        blocks.append(entry)

    while idx < total:
        line = lines[idx]
        stripped = line.strip()
        if not stripped:
            idx += 1
            continue

        # Fenced code block
        if stripped.startswith("```"):
            fence = stripped[:3]
            buf = [line]
            idx += 1
            while idx < total:
                buf.append(lines[idx])
                if lines[idx].strip().startswith(fence):
                    idx += 1
                    break
                idx += 1
            _push("code", "\n".join(buf))
            continue

        # Heading
        heading_match = re.match(r"^(#{1,6})\s+(.*)$", stripped)
        if heading_match:
            level = len(heading_match.group(1))
            _push("title", heading_match.group(2), {"text_level": level})
            idx += 1
            continue

        # Markdown table block
        if stripped.startswith("|") and idx + 1 < total and re.match(r"^\s*\|[\s:\-|]+\|\s*$", lines[idx + 1]):
            buf = [line]
            idx += 1
            while idx < total and lines[idx].strip().startswith("|"):
                buf.append(lines[idx])
                idx += 1
            _push("table", "\n".join(buf))
            continue

        # Paragraph / list block
        buf = [line]
        idx += 1
        while idx < total:
            nxt = lines[idx].strip()
            if not nxt or nxt.startswith("#") or nxt.startswith("```"):
                break
            if nxt.startswith("|") and idx + 1 < total and re.match(r"^\s*\|[\s:\-|]+\|\s*$", lines[idx + 1]):
                break
            buf.append(lines[idx])
            idx += 1
        _push("text", "\n".join(buf))

    if not blocks:
        blocks.append(
            {
                "type": "text",
                "text": markdown_text.strip(),
                "page_idx": 0,
                "order": 0,
                "source_format": source_format,
                "converter": converter,
            }
        )
    return blocks


def convert_document_to_markdown(
    file_path: str | Path,
    *,
    output_dir: Optional[Path] = None,
    markitdown_client: Any = None,
) -> tuple[str, List[dict[str, Any]]]:
    """
    Convert a non-visual document to clean Markdown + structured content blocks.
    """
    path = Path(file_path)
    ext = path.suffix.lower()
    markdown_content: Optional[str] = None
    converter_name = "markitdown"

    if ext == ".xlsx":
        try:
            markdown_content = _convert_xlsx_to_markdown(path)
            converter_name = "openpyxl"
        except Exception as exc:
            logger.warning(f"openpyxl conversion failed for {path.name}, falling back to MarkItDown: {exc}")
    elif ext == ".xls":
        try:
            markdown_content = _convert_xls_to_markdown(path)
            converter_name = "xlrd"
        except Exception as exc:
            logger.warning(f"xlrd conversion failed for {path.name}, falling back to MarkItDown: {exc}")
    elif ext == ".csv":
        try:
            markdown_content = _convert_csv_to_markdown(path)
            converter_name = "csv"
        except Exception as exc:
            logger.warning(f"CSV conversion failed for {path.name}, falling back to MarkItDown: {exc}")
    elif ext in {".txt", ".md", ".markdown", ".json", ".xml"}:
        markdown_content = _convert_plain_text_to_markdown(path, ext)
        converter_name = "plaintext"

    if markdown_content is None:
        client = markitdown_client
        if client is None:
            from markitdown import MarkItDown

            client = MarkItDown()
        result = client.convert(str(path))
        markdown_content = getattr(result, "text_content", "") or ""
        converter_name = "markitdown"

    if ext == ".docx" and output_dir is not None:
        try:
            from utils.docx_image_extractor import (
                append_images_to_markdown,
                extract_images_from_docx,
            )

            images_dir = Path(output_dir) / "images"
            images = extract_images_from_docx(str(path), str(images_dir))
            if images:
                markdown_content = append_images_to_markdown(markdown_content, images)
        except Exception as exc:
            logger.warning(f"DOCX image extraction failed: {exc}")

    blocks = markdown_to_content_blocks(
        markdown_content,
        source_format=ext.lstrip(".") or "unknown",
        converter=converter_name,
    )
    return markdown_content, blocks
