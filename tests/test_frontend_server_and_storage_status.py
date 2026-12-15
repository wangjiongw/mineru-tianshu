"""Tests for lightweight static frontend server on port 3000 and status_storage health checks."""

import datetime
import json
import os
from pathlib import Path
import subprocess
import sys

import httpx
from fastapi import FastAPI
from fastapi.testclient import TestClient

REPO = Path(__file__).resolve().parents[1]
BACKEND = REPO / "backend"
SCRIPT = REPO / "scripts" / "tianshu.sh"
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))


def test_frontend_server_serves_dist_head_spa_and_proxies_api(tmp_path):
    from frontend_server import create_frontend_app

    dist = tmp_path / "dist"
    (dist / "assets").mkdir(parents=True)
    (dist / "index.html").write_text("<!doctype html><html><body>Tianshu 3000 UI</body></html>", encoding="utf-8")
    (dist / "assets" / "main.js").write_text("export const ok = true;", encoding="utf-8")

    # Upstream mock FastAPI backend (simulating API on port 8001)
    upstream = FastAPI()

    @upstream.get("/api/v1/healthz")
    def upstream_healthz():
        return {"status": "ok", "upstream": "api-8001"}

    @upstream.post("/api/v1/echo")
    def upstream_echo(payload: dict):
        return {"echoed": payload}

    transport = httpx.ASGITransport(app=upstream)
    proxy_client = httpx.AsyncClient(transport=transport, base_url="http://upstream.test")
    app = create_frontend_app(dist_dir=dist, api_target="http://upstream.test", http_client=proxy_client)

    with TestClient(app) as client:
        # Root GET & HEAD
        r_get = client.get("/")
        assert r_get.status_code == 200
        assert "Tianshu 3000 UI" in r_get.text

        r_head = client.head("/")
        assert r_head.status_code == 200
        assert int(r_head.headers["content-length"]) > 0

        # Static asset with JS MIME type & HEAD
        r_js = client.get("/assets/main.js")
        assert r_js.status_code == 200
        assert "javascript" in r_js.headers["content-type"]
        assert client.head("/assets/main.js").status_code == 200

        # SPA history fallback route
        r_spa = client.get("/batches/batch-123")
        assert r_spa.status_code == 200
        assert "Tianshu 3000 UI" in r_spa.text

        # Proxied GET & POST to /api/*
        r_api_get = client.get("/api/v1/healthz")
        assert r_api_get.status_code == 200
        assert r_api_get.json() == {"status": "ok", "upstream": "api-8001"}

        r_api_post = client.post("/api/v1/echo", json={"hello": "world"})
        assert r_api_post.status_code == 200
        assert r_api_post.json() == {"echoed": {"hello": "world"}}

        # Unknown upstream /api route returns upstream 404 (never falls back to index.html)
        r_api_404 = client.get("/api/v1/not-found")
        assert r_api_404.status_code == 404


def test_api_server_defaults_to_pure_api_without_static_frontend(monkeypatch):
    import api_server

    monkeypatch.delenv("SERVE_STATIC_FRONTEND", raising=False)
    assert api_server._static_frontend_enabled() is False


def test_status_storage_treats_historical_task_errors_as_warning_not_failure(tmp_path):
    storage_dir = tmp_path / "storage"
    storage_dir.mkdir()
    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()

    for name, payload in (
        ("service", {"phase": "running", "updated_at": now_iso, "tasks": {"error": 6119, "verified": 21000}}),
        ("archive", {"phase": "archiving", "updated_at": now_iso}),
        ("restore", {"phase": "idle", "updated_at": now_iso}),
        ("cleanup", {"phase": "idle", "updated_at": now_iso}),
    ):
        (storage_dir / f"{name}.json").write_text(json.dumps(payload), encoding="utf-8")

    env = dict(
        os.environ,
        TIANSHU_SH_SOURCE_ONLY="1",
        TIANSHU_INSTANCE_ID="storage-status-test",
        RUNTIME_CONFIG_DIR=str(tmp_path / "runtime"),
        MINERU_PDF_LEDGER=str(tmp_path / "ledger.sqlite3"),
        MINERU_STORAGE_DIR=str(storage_dir),
        MINERU_STORAGE_PYTHON=sys.executable,
    )
    (tmp_path / "runtime").mkdir()

    # Healthy process with historical tasks.error=6119 -> exits 0 with warning message
    ok_cmd = 'source "$1"; storage_running() { return 0; }; status_storage'
    r_ok = subprocess.run(["bash", "-c", ok_cmd, "test", str(SCRIPT)], env=env, capture_output=True, text=True)
    assert r_ok.returncode == 0, r_ok.stdout + r_ok.stderr
    assert "6119" in r_ok.stdout

    # Actual phase == error -> must still fail (exit 1)
    (storage_dir / "service.json").write_text(
        json.dumps({"phase": "error", "updated_at": now_iso, "tasks": {"error": 0}}),
        encoding="utf-8",
    )
    r_err = subprocess.run(["bash", "-c", ok_cmd, "test", str(SCRIPT)], env=env, capture_output=True, text=True)
    assert r_err.returncode == 1


def test_api_server_supports_head_on_root_healthz_and_static_assets(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    dist = tmp_path / "dist"
    (dist / "assets").mkdir(parents=True)
    (dist / "index.html").write_text("<html><body>ok</body></html>", encoding="utf-8")
    (dist / "assets" / "app.js").write_text("console.log(1);", encoding="utf-8")

    monkeypatch.setenv("DATABASE_PATH", str(tmp_path / "tasks.db"))
    monkeypatch.setenv("AUTH_DATABASE_PATH", str(tmp_path / "auth.db"))
    monkeypatch.setenv("SERVE_STATIC_FRONTEND", "true")
    monkeypatch.setenv("FRONTEND_DIST_DIR", str(dist))
    import api_server

    with TestClient(api_server.app) as client:
        r_root = client.head("/")
        assert r_root.status_code == 200
        r_html = client.head("/", headers={"Accept": "text/html"})
        assert r_html.status_code == 200
        assert "text/html" in r_html.headers.get("content-type", "")
        r_asset = client.head("/assets/app.js")
        assert r_asset.status_code == 200
        r_healthz = client.head("/api/v1/healthz")
        assert r_healthz.status_code == 200
