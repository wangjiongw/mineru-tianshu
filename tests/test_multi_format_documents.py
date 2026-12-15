"""
Tests for unified multi-format document routing, MarkItDown canonical outputs,
isolated Office-to-PDF conversion, API engine matrix, and CLI batch scanning.
"""

from __future__ import annotations

import json
import sys
import zipfile
from pathlib import Path
from types import SimpleNamespace

import openpyxl

REPO_ROOT = Path(__file__).resolve().parents[1]
BACKEND_DIR = REPO_ROOT / "backend"
SCRIPTS_DIR = REPO_ROOT / "scripts"
for p in (str(BACKEND_DIR), str(SCRIPTS_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

import artifact_archive  # noqa: E402
import batch_parse_pdfs as bp  # noqa: E402
import document_router as dr  # noqa: E402
import litserve_worker  # noqa: E402
import local_ingest  # noqa: E402
import markitdown_processor as mp  # noqa: E402


# ---------------------------------------------------------------------------
# 1. Unified Document Router Matrix Tests
# ---------------------------------------------------------------------------
def test_document_router_visual_office_spreadsheet_and_text_defaults():
    # Visual docs -> MinerU directly
    for name in ("paper.pdf", "scan.PNG", "photo.jpg", "page.tiff"):
        r = dr.resolve_document_route(name, "auto", vllm_available=True)
        assert r.engine == "mineru"
        assert r.mineru_backend == "hybrid-auto-engine"
        assert r.convert_to_pdf is False

    # Visual docs with vLLM unavailable -> pipeline fallback
    r_pipe = dr.resolve_document_route("paper.pdf", "auto", vllm_available=False)
    assert r_pipe.engine == "mineru"
    assert r_pipe.mineru_backend == "pipeline"
    assert r_pipe.convert_to_pdf is False

    # Rich Office/WPS docs -> LibreOffice -> PDF -> MinerU (both auto and explicit MinerU backend)
    for name in ("a.doc", "b.docx", "c.ppt", "d.pptx", "e.wps", "f.odt", "g.rtf"):
        r_auto = dr.resolve_document_route(name, "auto", vllm_available=True)
        assert r_auto.engine == "mineru"
        assert r_auto.mineru_backend == "hybrid-auto-engine"
        assert r_auto.convert_to_pdf is True

        r_hyb = dr.resolve_document_route(name, "hybrid-auto-engine", {"convert_office_to_pdf": False})
        assert r_hyb.engine == "mineru"
        assert r_hyb.mineru_backend == "hybrid-auto-engine"
        assert r_hyb.convert_to_pdf is True

    # Explicit markitdown override on Office/WPS
    r_fast = dr.resolve_document_route("report.docx", "markitdown")
    assert r_fast.engine == "markitdown"
    assert r_fast.convert_to_pdf is False

    # Spreadsheets & web/text -> MarkItDown by default (even if requested backend is hybrid-auto-engine)
    for name in ("t.xlsx", "old.xls", "data.csv", "page.html", "note.txt", "readme.md", "cfg.json", "meta.xml"):
        r = dr.resolve_document_route(name, "hybrid-auto-engine")
        assert r.engine == "markitdown"
        assert r.convert_to_pdf is False

    # Explicit convert_office_to_pdf=True overrides Excel to LibreOffice -> MinerU
    r_xls_pdf = dr.resolve_document_route("t.xlsx", "hybrid-auto-engine", {"convert_office_to_pdf": True})
    assert r_xls_pdf.engine == "mineru"
    assert r_xls_pdf.mineru_backend == "hybrid-auto-engine"
    assert r_xls_pdf.convert_to_pdf is True


def test_default_enabled_engines_includes_mineru_and_markitdown(monkeypatch):
    monkeypatch.delenv("TIANSHU_ENABLED_ENGINES", raising=False)
    assert litserve_worker.parse_enabled_engines() == {"mineru", "markitdown"}


# ---------------------------------------------------------------------------
# 2. MarkItDown Structured Output & Canonical Artifact Contract Tests
# ---------------------------------------------------------------------------
def test_markitdown_xlsx_canonical_artifacts_and_zip(tmp_path):
    xlsx_path = tmp_path / "weather_report.xlsx"
    wb = openpyxl.Workbook()
    ws1 = wb.active
    ws1.title = "降雨统计"
    ws1.append(["站点", "降水量(mm)", "等级"])
    ws1.append(["北京", 52.3, "暴雨"])
    ws1.append(["上海", 18.0, "中雨"])
    ws2 = wb.create_sheet("备注")
    ws2.append(["说明", "来源"])
    ws2.append(["2026年实测", "气象站"])
    wb.save(xlsx_path)

    worker = litserve_worker.MinerUWorkerAPI.__new__(litserve_worker.MinerUWorkerAPI)
    worker.output_dir = str(tmp_path / "outputs")
    worker.markitdown = None

    result = worker._process_with_markitdown(str(xlsx_path))
    out_dir = Path(result["result_path"])

    assert result["pdf_path"] is None
    assert (out_dir / "full.md").is_file()
    assert (out_dir / "result.md").is_file()
    assert (out_dir / "result.json").is_file()
    assert (out_dir / "content_list.json").is_file()

    md_text = (out_dir / "full.md").read_text(encoding="utf-8")
    assert "## 降雨统计" in md_text
    assert "## 备注" in md_text
    assert "| 站点 | 降水量(mm) | 等级 |" in md_text
    assert "| 北京 | 52.3 | 暴雨 |" in md_text

    blocks = json.loads((out_dir / "result.json").read_text(encoding="utf-8"))
    assert isinstance(blocks, list) and len(blocks) >= 3
    assert any(b["type"] == "title" and "降雨统计" in b["text"] for b in blocks)
    assert any(b["type"] == "table" and "北京" in b["text"] for b in blocks)
    assert all(b["source_format"] == "xlsx" for b in blocks)

    # Canonical ZIP archive contract must succeed cleanly
    zip_path, zip_name = artifact_archive.create_task_artifact_archive(
        out_dir, "task-xlsx-1", xlsx_path.name, profile="canonical"
    )
    try:
        assert zip_name.endswith(".zip")
        with zipfile.ZipFile(zip_path) as zf:
            names = {Path(n).name for n in zf.namelist()}
            assert {"full.md", "result.md", "result.json", "content_list.json"}.issubset(names)
    finally:
        zip_path.unlink(missing_ok=True)


def test_markitdown_csv_json_and_text_conversion(tmp_path):
    csv_file = tmp_path / "metrics.csv"
    csv_file.write_text("city,temp\n北京,26\n广州,31\n", encoding="utf-8")
    md_csv, blocks_csv = mp.convert_document_to_markdown(csv_file)
    assert "| city | temp |" in md_csv
    assert "| 北京 | 26 |" in md_csv
    assert any(b["type"] == "table" for b in blocks_csv)

    json_file = tmp_path / "meta.json"
    json_file.write_text('{"region":"华南","level":3}', encoding="utf-8")
    md_json, blocks_json = mp.convert_document_to_markdown(json_file)
    assert "```json" in md_json
    assert '"region": "华南"' in md_json
    assert any(b["type"] == "code" for b in blocks_json)

    txt_file = tmp_path / "plain.txt"
    txt_file.write_text("第一段内容\n\n第二段内容\n", encoding="utf-8")
    md_txt, blocks_txt = mp.convert_document_to_markdown(txt_file)
    assert "第一段内容" in md_txt
    assert len(blocks_txt) == 2


# ---------------------------------------------------------------------------
# 3. Worker Isolated Office-to-PDF Conversion Tests
# ---------------------------------------------------------------------------
def test_worker_convert_office_to_pdf_uses_isolated_profile_and_safe_output_dir(tmp_path, monkeypatch):
    source_dir = tmp_path / "readonly_input"
    source_dir.mkdir()
    wps = source_dir / "快报.wps"
    wps.write_bytes(b"fake wps bytes")

    fake_lo = tmp_path / "libreoffice"
    fake_lo.write_text("#!/bin/sh\nexit 0\n")
    fake_lo.chmod(0o755)
    monkeypatch.setattr(local_ingest, "resolve_libreoffice_binary", lambda *_a, **_k: fake_lo)

    captured_cmds = []

    class FakeProc:
        def __init__(self, cmd, **_kwargs):
            captured_cmds.append(cmd)
            outdir = Path(cmd[cmd.index("--outdir") + 1])
            (outdir / "快报.pdf").write_bytes(b"%PDF-1.7 fake converted wps")
            self.returncode = 0

        def poll(self):
            return 0

        def communicate(self):
            return (b"", b"")

    monkeypatch.setattr(litserve_worker.subprocess, "Popen", FakeProc)

    worker = litserve_worker.MinerUWorkerAPI.__new__(litserve_worker.MinerUWorkerAPI)
    worker.output_dir = str(tmp_path / "outputs")
    worker._active_subprocess_lock = litserve_worker.threading.Lock()
    worker._active_subprocess = None
    worker._cancel_event = litserve_worker.threading.Event()
    worker._check_and_handle_cancel = lambda *_a, **_k: False

    converted_pdf = Path(worker._convert_office_to_pdf(str(wps)))
    assert converted_pdf.is_file()
    assert converted_pdf.read_bytes().startswith(b"%PDF-")
    # Must NOT pollute original source_dir
    assert not (source_dir / "快报.pdf").exists()
    assert converted_pdf.parent == Path(worker.output_dir) / "_converted_office"
    # Verify isolated UserInstallation profile flag was passed
    assert any(arg.startswith("-env:UserInstallation=file:") for arg in captured_cmds[0])


# ---------------------------------------------------------------------------
# 4. CLI Batch Scanning (--include-all-docs vs --include-text) & Output Paths
# ---------------------------------------------------------------------------
def test_batch_iter_pdfs_include_all_docs_excludes_plain_text_unless_opted_in(tmp_path):
    names = [
        "a.pdf",
        "b.png",
        "c.docx",
        "d.pptx",
        "e.wps",
        "f.xlsx",
        "g.xls",
        "h.csv",
        "i.html",
        "readme.md",
        "notes.txt",
        "config.json",
        "archive.zip",
    ]
    for name in names:
        (tmp_path / name).write_text("x", encoding="utf-8")

    # Default --include-all-docs: rich docs + spreadsheets/html, excludes .md/.txt/.json/.zip
    found_docs = {p.name for p in bp.iter_pdfs(tmp_path, True, include_all_docs=True)}
    assert found_docs == {"a.pdf", "b.png", "c.docx", "d.pptx", "e.wps", "f.xlsx", "g.xls", "h.csv", "i.html"}

    # With --include-text: also includes .md/.txt/.json (still excludes .zip)
    found_with_text = {
        p.name for p in bp.iter_pdfs(tmp_path, True, include_all_docs=True, include_text=True)
    }
    assert found_with_text == {
        "a.pdf",
        "b.png",
        "c.docx",
        "d.pptx",
        "e.wps",
        "f.xlsx",
        "g.xls",
        "h.csv",
        "i.html",
        "readme.md",
        "notes.txt",
        "config.json",
    }

    # Non-PDF files use full filename as output dir so same-stem files never collide
    same_stem = [tmp_path / "same.pdf", tmp_path / "same.docx", tmp_path / "same.xlsx", tmp_path / "same.wps"]
    out_dirs = {bp.build_output_path(tmp_path, tmp_path / "out", p) for p in same_stem}
    assert len(out_dirs) == 4
    assert (tmp_path / "out" / "same") in out_dirs
    assert (tmp_path / "out" / "same.xlsx") in out_dirs
    assert (tmp_path / "out" / "same.wps") in out_dirs


def test_batch_submit_task_uploads_xlsx_directly_with_mime_type(tmp_path, monkeypatch):
    xlsx = tmp_path / "table.xlsx"
    xlsx.write_bytes(b"PK\x03\x04fake")
    captured = {}

    def fake_post(url, **kwargs):
        captured["url"] = url
        captured["file_tuple"] = kwargs["files"]["file"]
        captured["data"] = kwargs["data"]
        return SimpleNamespace(ok=True, status_code=200, text="", json=lambda: {"task_id": "tid-xlsx"})

    monkeypatch.setattr(bp.requests, "post", fake_post)
    tid = bp.submit_task("http://test", "tok", xlsx, "hybrid-auto-engine", "auto", "auto")
    assert tid == "tid-xlsx"
    assert captured["file_tuple"][0] == "table.xlsx"
    assert captured["file_tuple"][2] != "application/pdf"
