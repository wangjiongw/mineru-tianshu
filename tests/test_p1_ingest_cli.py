import errno
import hashlib
import io
import json
import os
import sqlite3
import subprocess
import sys
import zipfile
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
BACKEND = ROOT / "backend"
SCRIPTS = ROOT / "scripts"
for _p in (str(BACKEND), str(SCRIPTS)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import batch_parse_pdfs as bp  # noqa: E402
import local_ingest as li  # noqa: E402
import routes_ingest  # noqa: E402
from auth.dependencies import get_current_active_user  # noqa: E402
from auth.models import User, UserRole  # noqa: E402


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_user(user_id: str = "u-1", role: UserRole = UserRole.USER) -> User:
    return User(
        user_id=user_id,
        username="tester",
        email="tester@example.com",
        role=role,
        is_active=True,
        created_at=datetime.now(),
    )


@pytest.fixture(autouse=True)
def _restore_routes_ingest_globals():
    orig_db = routes_ingest._task_db
    orig_upload_dir = routes_ingest._upload_dir
    orig_invalidate = routes_ingest._invalidate_cache_fn
    try:
        yield
    finally:
        routes_ingest.bind_dependencies(orig_db, orig_upload_dir, orig_invalidate)


def _archive_bytes(files: dict) -> bytes:
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w") as archive:
        for name, content in files.items():
            archive.writestr(name, content)
    return stream.getvalue()


class FakeHTTPResponse:
    def __init__(self, status_code: int = 200, payload=None, text: str = "", headers=None, content: bytes = b""):
        self.status_code = status_code
        self._payload = payload
        self.text = text
        self.headers = headers or {}
        self.content = content
        self.ok = 200 <= status_code < 300

    def json(self):
        return self._payload

    def raise_for_status(self):
        if not self.ok:
            import requests

            raise requests.HTTPError(f"HTTP {self.status_code}")

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        pass

    def iter_content(self, _size):
        yield self.content


# ---------------------------------------------------------------------------
# 1. backend/local_ingest.py tests
# ---------------------------------------------------------------------------


def test_parse_allowed_local_roots(tmp_path, monkeypatch):
    monkeypatch.delenv("ALLOWED_LOCAL_INPUT_ROOTS", raising=False)
    assert li.parse_allowed_local_roots() == []

    r1 = tmp_path / "root1"
    r2 = tmp_path / "root2"
    r1.mkdir()
    r2.mkdir()
    monkeypatch.setenv("ALLOWED_LOCAL_INPUT_ROOTS", f" {r1} , , {r2} , {r1} ")
    assert li.parse_allowed_local_roots() == [r1.resolve(), r2.resolve()]
    # Explicit empty string disables even when env is set.
    assert li.parse_allowed_local_roots("") == []


def test_validate_local_input_path_rules(tmp_path):
    allowed = tmp_path / "allowed"
    outside = tmp_path / "outside"
    allowed.mkdir()
    outside.mkdir()

    pdf = allowed / "doc.pdf"
    pdf.write_bytes(b"%PDF-1.7 hello")
    outside_pdf = outside / "secret.pdf"
    outside_pdf.write_bytes(b"%PDF-1.7 secret")

    # Disabled when roots empty
    with pytest.raises(li.LocalIngestDisabledError):
        li.validate_local_input_path(str(pdf), [])

    # Happy path
    assert li.validate_local_input_path(str(pdf), [allowed]) == pdf.resolve()

    # Relative path & traversal -> 422
    with pytest.raises(li.LocalPathInvalidError):
        li.validate_local_input_path("relative/doc.pdf", [allowed])
    with pytest.raises(li.LocalPathInvalidError):
        li.validate_local_input_path(f"{allowed}/../outside/secret.pdf", [allowed])

    # Outside allowed root (both existing and missing) -> 403
    with pytest.raises(li.LocalPathForbiddenError):
        li.validate_local_input_path(str(outside_pdf), [allowed])
    with pytest.raises(li.LocalPathForbiddenError):
        li.validate_local_input_path(str(outside / "missing.pdf"), [allowed])

    # Missing inside allowed root -> 404
    with pytest.raises(li.LocalPathNotFoundError):
        li.validate_local_input_path(str(allowed / "missing.pdf"), [allowed])

    # Directory inside allowed root -> 422
    sub = allowed / "subdir"
    sub.mkdir()
    with pytest.raises(li.LocalPathInvalidError):
        li.validate_local_input_path(str(sub), [allowed])

    # Direct symlink -> 422
    link = allowed / "link.pdf"
    link.symlink_to(pdf)
    with pytest.raises(li.LocalPathInvalidError):
        li.validate_local_input_path(str(link), [allowed])

    # Broken symlink -> 422 (not 404)
    broken = allowed / "broken.pdf"
    broken.symlink_to(allowed / "nonexistent.pdf")
    with pytest.raises(li.LocalPathInvalidError):
        li.validate_local_input_path(str(broken), [allowed])

    # Symlinked parent directory -> 422
    dir_link = allowed / "dir_link"
    dir_link.symlink_to(outside)
    with pytest.raises(li.LocalPathInvalidError):
        li.validate_local_input_path(str(dir_link / "secret.pdf"), [allowed])


def test_stage_local_file_hardlink_reference_and_exdev_fallback(tmp_path, monkeypatch):
    source = tmp_path / "source.pdf"
    content = b"%PDF-1.7 zero copy payload"
    source.write_bytes(content)
    expected_sha = hashlib.sha256(content).hexdigest()
    upload_dir = tmp_path / "uploads"

    # Hardlink mode: zero-copy same inode
    staged, digest, mode = li.stage_local_file(source, upload_dir, mode="hardlink")
    assert mode == "hardlink"
    assert digest == expected_sha
    assert staged.parent == upload_dir
    assert staged != source
    assert staged.stat().st_ino == source.stat().st_ino

    # Reference mode: returns source directly
    staged_ref, digest_ref, mode_ref = li.stage_local_file(source, upload_dir, mode="reference")
    assert mode_ref == "reference"
    assert staged_ref == source
    assert digest_ref == expected_sha

    # Cross-device EXDEV fallback -> reference
    def raise_exdev(_src, _dst):
        raise OSError(errno.EXDEV, "Invalid cross-device link")

    monkeypatch.setattr(li.os, "link", raise_exdev)
    staged_fb, digest_fb, mode_fb = li.stage_local_file(source, upload_dir, mode="hardlink")
    assert mode_fb == "reference"
    assert staged_fb == source
    assert digest_fb == expected_sha

    # Invalid mode
    with pytest.raises(li.LocalPathInvalidError):
        li.stage_local_file(source, upload_dir, mode="symlink")


def test_convert_word_to_pdf_isolated(tmp_path):
    word = tmp_path / "report.docx"
    word.write_bytes(b"fake docx bytes")
    fake_lo = tmp_path / "libreoffice"
    fake_lo.write_text("#!/bin/sh\n")

    captured = {}

    def ok_runner(cmd, **kwargs):
        captured["cmd"] = cmd
        captured["kwargs"] = kwargs
        outdir = Path(cmd[cmd.index("--outdir") + 1])
        (outdir / "report.pdf").write_bytes(b"%PDF-1.7 converted")
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    pdf = li.convert_word_to_pdf_isolated(word, tmp_path / "work1", timeout=300, libreoffice_bin=fake_lo, runner=ok_runner)
    assert pdf.is_file()
    assert pdf.read_bytes().startswith(b"%PDF-")
    assert captured["kwargs"]["timeout"] == 300
    assert captured["cmd"][1].startswith("-env:UserInstallation=file://")
    assert Path(captured["cmd"][-1]) != word

    # Invalid magic bytes rejected
    def bad_magic_runner(cmd, **_kwargs):
        outdir = Path(cmd[cmd.index("--outdir") + 1])
        (outdir / "report.pdf").write_bytes(b"NOT_A_PDF")
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    with pytest.raises(RuntimeError, match="invalid PDF"):
        li.convert_word_to_pdf_isolated(word, tmp_path / "work2", libreoffice_bin=fake_lo, runner=bad_magic_runner)


def test_local_watch_folder_dedup_and_resubmit_on_change(tmp_path):
    watch = tmp_path / "watch"
    sub = watch / "nested"
    sub.mkdir(parents=True)
    pdf = watch / "a.pdf"
    docx = sub / "b.docx"
    txt = watch / "ignore.txt"
    pdf.write_bytes(b"%PDF-1")
    docx.write_bytes(b"docx-1")
    txt.write_text("ignored")
    sym = watch / "sym.pdf"
    sym.symlink_to(pdf)

    seen = []
    watcher = li.LocalWatchFolder(watch, callback=lambda p: (seen.append(p.name), p.name)[1], poll_interval=0)

    first = watcher.scan_once()
    assert [p.name for p, _ in first] == ["a.pdf", "b.docx"]
    assert watcher.seen_count == 2

    # Second scan deduplicates unchanged files
    assert watcher.scan_once() == []

    # Modifying file size/mtime triggers re-submission
    pdf.write_bytes(b"%PDF-1 updated content")
    os.utime(pdf, ns=(pdf.stat().st_atime_ns, pdf.stat().st_mtime_ns + 10_000))
    third = watcher.scan_once()
    assert [p.name for p, _ in third] == ["a.pdf"]
    assert seen == ["a.pdf", "b.docx", "a.pdf"]

    # run(max_cycles=2) completes cleanly
    assert watcher.run(max_cycles=2) == 0


# ---------------------------------------------------------------------------
# 2. backend/routes_ingest.py FastAPI tests
# ---------------------------------------------------------------------------


def _build_ingest_app(fake_db, upload_dir: Path, invalidate_fn, user: User):
    app = FastAPI()
    routes_ingest.bind_dependencies(fake_db, upload_dir, invalidate_fn)
    app.include_router(routes_ingest.router, prefix="/api/v1")
    app.dependency_overrides[get_current_active_user] = lambda: user
    return app


def test_routes_ingest_submit_local_lifecycle_and_errors(tmp_path, monkeypatch):
    allowed = tmp_path / "allowed"
    outside = tmp_path / "outside"
    uploads = tmp_path / "uploads"
    allowed.mkdir()
    outside.mkdir()

    pdf = allowed / "paper.pdf"
    pdf.write_bytes(b"%PDF-1.7 body")
    docx = allowed / "paper.docx"
    docx.write_bytes(b"word body")
    outside_pdf = outside / "other.pdf"
    outside_pdf.write_bytes(b"%PDF-1.7 other")
    link = allowed / "sym.pdf"
    link.symlink_to(pdf)

    created_calls = []
    cache_invalidations = []

    class FakeTaskDB:
        def create_task(
            self,
            file_name,
            file_path,
            backend="pipeline",
            options=None,
            priority=0,
            user_id=None,
            file_hash=None,
            lang=None,
            method=None,
            batch_id=None,
        ):
            created_calls.append(
                {
                    "file_name": file_name,
                    "file_path": file_path,
                    "backend": backend,
                    "options": options,
                    "priority": priority,
                    "user_id": user_id,
                    "file_hash": file_hash,
                    "lang": lang,
                    "method": method,
                    "batch_id": batch_id,
                }
            )
            return {"task_id": f"tid-{len(created_calls)}", "status": "pending", "deduped": False}

    app = _build_ingest_app(FakeTaskDB(), uploads, lambda: cache_invalidations.append(1), _make_user("u-42"))
    client = TestClient(app)

    # 403 when ALLOWED_LOCAL_INPUT_ROOTS unset
    monkeypatch.delenv("ALLOWED_LOCAL_INPUT_ROOTS", raising=False)
    resp = client.post("/api/v1/tasks/submit-local", json={"local_path": str(pdf)})
    assert resp.status_code == 403

    monkeypatch.setenv("ALLOWED_LOCAL_INPUT_ROOTS", str(allowed))

    # 403 outside allowed root
    assert client.post("/api/v1/tasks/submit-local", json={"local_path": str(outside_pdf)}).status_code == 403

    # 404 missing file inside allowed root
    assert client.post("/api/v1/tasks/submit-local", json={"local_path": str(allowed / "missing.pdf")}).status_code == 404

    # 422 symlink, relative path, invalid link_mode
    assert client.post("/api/v1/tasks/submit-local", json={"local_path": str(link)}).status_code == 422
    assert client.post("/api/v1/tasks/submit-local", json={"local_path": "paper.pdf"}).status_code == 422
    assert client.post("/api/v1/tasks/submit-local", json={"local_path": str(pdf), "link_mode": "copy"}).status_code == 422

    # 200 hardlink PDF with batch_id & custom options
    resp = client.post(
        "/api/v1/tasks/submit-local",
        json={
            "local_path": str(pdf),
            "backend": "hybrid-auto-engine",
            "lang": "ch",
            "method": "ocr",
            "priority": 5,
            "batch_id": "batch-99",
            "link_mode": "hardlink",
            "preserve_all_artifacts": True,
            "options": {"custom_flag": True},
        },
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["success"] is True
    assert body["task_id"] == "tid-1"
    assert body["status"] == "pending"
    assert body["deduped"] is False
    assert body["file_name"] == "paper.pdf"
    assert body["user_id"] == "u-42"
    assert body["ingest_mode"] == "hardlink"
    assert "created_at" in body
    assert len(cache_invalidations) == 1

    call = created_calls[0]
    assert call["batch_id"] == "batch-99"
    assert call["options"]["source_format"] == "pdf"
    assert call["options"]["ingest_mode"] == "hardlink"
    assert call["options"]["preserve_all_artifacts"] is True
    assert call["options"]["custom_flag"] is True
    assert Path(call["file_path"]).stat().st_ino == pdf.stat().st_ino

    # 200 reference DOCX
    resp_doc = client.post(
        "/api/v1/tasks/submit-local",
        json={"local_path": str(docx), "link_mode": "reference"},
    )
    assert resp_doc.status_code == 200
    assert resp_doc.json()["ingest_mode"] == "reference"
    assert created_calls[1]["file_path"] == str(docx)
    assert created_calls[1]["options"]["source_format"] == "docx"
    assert created_calls[1]["options"]["convert_office_to_pdf"] is True


def test_routes_ingest_legacy_task_db_and_sqlite_busy_cleanup(tmp_path, monkeypatch):
    allowed = tmp_path / "allowed"
    uploads = tmp_path / "uploads"
    allowed.mkdir()
    pdf = allowed / "busy.pdf"
    pdf.write_bytes(b"%PDF-1.7 busy")
    monkeypatch.setenv("ALLOWED_LOCAL_INPUT_ROOTS", str(allowed))

    # Legacy create_task without batch_id parameter
    legacy_calls = []

    class LegacyTaskDB:
        def create_task(self, file_name, file_path, backend="pipeline", options=None, priority=0, user_id=None, file_hash=None, lang=None, method=None):
            legacy_calls.append(file_name)
            return {"task_id": "legacy-1", "status": "pending", "deduped": True}

    app = _build_ingest_app(LegacyTaskDB(), uploads, None, _make_user())
    client = TestClient(app)
    resp = client.post("/api/v1/tasks/submit-local", json={"local_path": str(pdf), "batch_id": "ignored-on-legacy"})
    assert resp.status_code == 200
    assert resp.json()["deduped"] is True
    assert legacy_calls == ["busy.pdf"]

    # SQLite busy error cleans up hardlink but NEVER deletes source in reference mode
    class BusyTaskDB:
        def create_task(self, **_kwargs):
            raise sqlite3.OperationalError("database is locked")

    uploads_busy = tmp_path / "uploads_busy"
    app_busy = _build_ingest_app(BusyTaskDB(), uploads_busy, None, _make_user())
    client_busy = TestClient(app_busy)

    r_hl = client_busy.post("/api/v1/tasks/submit-local", json={"local_path": str(pdf), "link_mode": "hardlink"})
    assert r_hl.status_code == 503
    assert r_hl.headers.get("Retry-After") == "2"
    assert list(uploads_busy.glob("*")) == []  # hardlink cleaned up
    assert pdf.is_file()  # source intact

    r_ref = client_busy.post("/api/v1/tasks/submit-local", json={"local_path": str(pdf), "link_mode": "reference"})
    assert r_ref.status_code == 503
    assert pdf.is_file()  # source MUST remain untouched


# ---------------------------------------------------------------------------
# 3. scripts/batch_parse_pdfs.py & scripts/submit.sh CLI tests
# ---------------------------------------------------------------------------


def test_cli_api_key_batch_name_and_local_zero_copy_end_to_end(tmp_path, monkeypatch):
    inp = tmp_path / "input"
    out = tmp_path / "output"
    inp.mkdir()
    pdf = inp / "sample.pdf"
    pdf.write_bytes(b"%PDF-1.7 sample")

    calls = []
    archive = _archive_bytes({"root/full.md": "hello", "root/result.json": "[]"})

    def fake_get(url, **kwargs):
        calls.append(("GET", url, kwargs))
        if url.endswith("/api/v1/version"):
            return FakeHTTPResponse(200, {"service": "mineru-tianshu"})
        if url.endswith("/api/v1/tasks/local-1/download"):
            return FakeHTTPResponse(200, content=archive)
        if url.endswith("/api/v1/tasks/local-1"):
            return FakeHTTPResponse(200, {"task_id": "local-1", "status": "completed"})
        raise AssertionError(f"Unexpected GET {url}")

    def fake_post(url, **kwargs):
        calls.append(("POST", url, kwargs))
        if url.endswith("/api/v1/auth/login"):
            pytest.fail("login must NOT be called when --api-key is provided")
        if url.endswith("/api/v1/batches"):
            return FakeHTTPResponse(200, {"success": True, "batch": {"batch_id": "batch-xyz"}})
        if url.endswith("/api/v1/tasks/submit-local"):
            return FakeHTTPResponse(200, {"success": True, "task_id": "local-1", "status": "pending"})
        raise AssertionError(f"Unexpected POST {url}")

    monkeypatch.setattr(bp.requests, "get", fake_get)
    monkeypatch.setattr(bp.requests, "post", fake_post)
    monkeypatch.delenv("TIANSHU_TOKEN", raising=False)
    monkeypatch.setenv("TIANSHU_API_KEY", "ts_env_key_123")

    rc = bp.main(
        [
            "--base-url",
            "http://test-api",
            "--input-root",
            str(inp),
            "--output-root",
            str(out),
            "--batch-name",
            "nightly-run",
            "--local-zero-copy",
            "--link-mode",
            "reference",
        ]
    )
    assert rc == 0

    # Verify batch creation used X-API-Key
    batch_call = next(c for c in calls if c[0] == "POST" and c[1].endswith("/api/v1/batches"))
    assert batch_call[2]["headers"] == {"X-API-Key": "ts_env_key_123"}
    assert batch_call[2]["json"]["name"] == "nightly-run"

    # Verify submit-local used X-API-Key, local_path, batch_id, link_mode
    submit_call = next(c for c in calls if c[0] == "POST" and c[1].endswith("/api/v1/tasks/submit-local"))
    assert submit_call[2]["headers"] == {"X-API-Key": "ts_env_key_123"}
    assert submit_call[2]["json"]["local_path"] == str(pdf.resolve())
    assert submit_call[2]["json"]["batch_id"] == "batch-xyz"
    assert submit_call[2]["json"]["link_mode"] == "reference"

    # Verify poll & download also used X-API-Key (not Authorization)
    poll_call = next(c for c in calls if c[0] == "GET" and c[1].endswith("/api/v1/tasks/local-1"))
    assert poll_call[2]["headers"] == {"X-API-Key": "ts_env_key_123"}
    dl_call = next(c for c in calls if c[0] == "GET" and c[1].endswith("/api/v1/tasks/local-1/download"))
    assert dl_call[2]["headers"] == {"X-API-Key": "ts_env_key_123"}


def test_cli_batch_name_falls_back_gracefully_on_404(tmp_path, monkeypatch):
    inp = tmp_path / "input"
    out = tmp_path / "output"
    inp.mkdir()
    (inp / "doc.pdf").write_bytes(b"%PDF-1.7 doc")

    seen_submit_data = []
    archive = _archive_bytes({"root/full.md": "ok", "root/result.json": "[]"})

    def fake_get(url, **_kwargs):
        if url.endswith("/api/v1/version"):
            return FakeHTTPResponse(200, {"service": "mineru-tianshu"})
        if url.endswith("/download"):
            return FakeHTTPResponse(200, content=archive)
        return FakeHTTPResponse(200, {"task_id": "t-1", "status": "completed"})

    def fake_post(url, **kwargs):
        if url.endswith("/api/v1/batches"):
            return FakeHTTPResponse(404, text="Not Found")
        if url.endswith("/api/v1/tasks/submit"):
            seen_submit_data.append((kwargs["headers"], kwargs["data"]))
            return FakeHTTPResponse(200, {"task_id": "t-1"})
        raise AssertionError(f"Unexpected POST {url}")

    monkeypatch.setattr(bp.requests, "get", fake_get)
    monkeypatch.setattr(bp.requests, "post", fake_post)
    monkeypatch.delenv("TIANSHU_API_KEY", raising=False)

    rc = bp.main(
        [
            "--base-url",
            "http://test-api",
            "--input-root",
            str(inp),
            "--output-root",
            str(out),
            "--api-key",
            "ts_cli_key",
            "--batch-name",
            "unsupported-server-batch",
        ]
    )
    assert rc == 0
    assert len(seen_submit_data) == 1
    headers, data = seen_submit_data[0]
    assert headers == {"X-API-Key": "ts_cli_key"}
    assert "batch_id" not in data


def test_submit_local_task_retries_transient_503(tmp_path, monkeypatch):
    pdf = tmp_path / "retry.pdf"
    pdf.write_bytes(b"%PDF-1.7")
    responses = [
        FakeHTTPResponse(503, text="busy", headers={"Retry-After": "0"}),
        FakeHTTPResponse(200, {"task_id": "ok-local"}),
    ]
    calls = []

    def fake_post(url, **kwargs):
        calls.append((url, kwargs))
        return responses.pop(0)

    monkeypatch.setattr(bp.requests, "post", fake_post)
    monkeypatch.setattr(bp.time, "sleep", lambda _s: None)
    tid = bp.submit_local_task(
        "http://test", None, pdf, "hybrid-auto-engine", "auto", "auto", api_key="ts_k", batch_id="b-1"
    )
    assert tid == "ok-local"
    assert len(calls) == 2
    assert calls[0][1]["headers"] == {"X-API-Key": "ts_k"}
    assert calls[0][1]["json"]["batch_id"] == "b-1"


def test_submit_sh_accepts_api_key_env_and_cli_flags(tmp_path):
    script = ROOT / "scripts" / "submit.sh"
    probe = tmp_path / "python-probe"
    probe.write_text(
        f"#!{sys.executable}\n"
        'import json, os, sys\n'
        'print(json.dumps({"args": sys.argv[1:], "api_key": os.getenv("TIANSHU_API_KEY")}))\n'
    )
    probe.chmod(0o755)

    base_env = {
        k: v
        for k, v in os.environ.items()
        if k not in ("TIANSHU_USER", "TIANSHU_PASS", "TIANSHU_TOKEN", "TIANSHU_API_KEY")
    }
    base_env["PYTHON_BIN"] = str(probe)

    # 1. TIANSHU_API_KEY env var in non-interactive mode
    env1 = dict(base_env, TIANSHU_API_KEY="ts_env_abc")
    res1 = subprocess.run(
        ["bash", str(script), "http://127.0.0.1:8001"],
        env=env1,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        check=True,
    )
    data1 = json.loads(res1.stdout)
    assert data1["api_key"] == "ts_env_abc"

    # 2. --api-key CLI flag in non-interactive mode
    res2 = subprocess.run(
        ["bash", str(script), "http://127.0.0.1:8001", "--api-key", "ts_flag_1", "--local-zero-copy"],
        env=base_env,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        check=True,
    )
    data2 = json.loads(res2.stdout)
    assert "--api-key" in data2["args"]
    assert "ts_flag_1" in data2["args"]
    assert "--local-zero-copy" in data2["args"]

    # 3. --api-key=... CLI flag in non-interactive mode
    res3 = subprocess.run(
        ["bash", str(script), "http://127.0.0.1:8001", "--api-key=ts_flag_2"],
        env=base_env,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        check=True,
    )
    data3 = json.loads(res3.stdout)
    assert "--api-key=ts_flag_2" in data3["args"]
