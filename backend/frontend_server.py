"""Lightweight production static frontend server with /api reverse proxy.

Serves compiled Vue SPA assets from `frontend/dist` on FRONTEND_PORT (default 3000)
and transparently streams `/api/*` requests to the backend API server (e.g. port 8001),
keeping frontend and API ports cleanly separated without running a Vite dev server.
"""

from contextlib import asynccontextmanager
import mimetypes
import os
from pathlib import Path
from typing import Optional

import httpx
import uvicorn
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse, StreamingResponse
from loguru import logger
from starlette.background import BackgroundTask

mimetypes.add_type("text/javascript", ".js")
mimetypes.add_type("text/javascript", ".mjs")
mimetypes.add_type("text/css", ".css")
mimetypes.add_type("image/svg+xml", ".svg")
mimetypes.add_type("application/wasm", ".wasm")
mimetypes.add_type("application/json", ".json")

PROJECT_ROOT = Path(__file__).resolve().parent.parent

_HOP_BY_HOP_HEADERS = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailers",
        "transfer-encoding",
        "upgrade",
        "host",
        "content-length",
    }
)


def create_frontend_app(
    dist_dir: Optional[Path] = None,
    api_target: Optional[str] = None,
    http_client: Optional[httpx.AsyncClient] = None,
) -> FastAPI:
    """Create the static frontend + /api reverse-proxy ASGI application."""
    resolved_dist = (
        Path(dist_dir).resolve()
        if dist_dir is not None
        else Path(os.getenv("FRONTEND_DIST_DIR", str(PROJECT_ROOT / "frontend" / "dist"))).resolve()
    )
    resolved_target = (
        api_target
        if api_target is not None
        else os.getenv("API_PROXY_TARGET") or f"http://127.0.0.1:{os.getenv('API_PORT', '8000')}"
    ).rstrip("/")

    owns_client = http_client is None
    client_holder: dict[str, Optional[httpx.AsyncClient]] = {"client": http_client}

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        if client_holder["client"] is None:
            client_holder["client"] = httpx.AsyncClient(
                base_url=resolved_target,
                trust_env=False,
                timeout=None,
                follow_redirects=False,
            )
        try:
            yield
        finally:
            if owns_client and client_holder["client"] is not None:
                await client_holder["client"].aclose()
                client_holder["client"] = None

    app = FastAPI(title="MinerU Tianshu Frontend", docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)

    @app.api_route("/api/{path:path}", methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"])
    async def proxy_api(path: str, request: Request):
        client = client_holder["client"]
        if client is None:
            raise HTTPException(status_code=503, detail="Proxy client not initialized")

        target_path = f"/api/{path}"
        if request.url.query:
            target_path = f"{target_path}?{request.url.query}"

        forward_headers = [
            (k, v)
            for k, v in request.headers.items()
            if k.lower() not in _HOP_BY_HOP_HEADERS
        ]
        if request.client and request.client.host:
            forward_headers.append(("x-forwarded-for", request.client.host))
        forward_headers.append(("x-forwarded-proto", request.url.scheme))

        try:
            body_stream = request.stream() if request.method not in ("GET", "HEAD") else None
            upstream_req = client.build_request(
                method=request.method,
                url=target_path,
                headers=forward_headers,
                content=body_stream,
            )
            upstream_resp = await client.send(upstream_req, stream=True)
        except httpx.RequestError as exc:
            logger.error(f"Frontend proxy error -> {resolved_target}{target_path}: {exc}")
            raise HTTPException(status_code=502, detail=f"API upstream unavailable: {exc}") from exc

        response_headers = [
            (k, v)
            for k, v in upstream_resp.headers.raw
            if k.decode("latin-1").lower() not in _HOP_BY_HOP_HEADERS
        ]
        response = StreamingResponse(
            upstream_resp.aiter_raw(),
            status_code=upstream_resp.status_code,
            background=BackgroundTask(upstream_resp.aclose),
        )
        for key, value in response_headers:
            response.raw_headers.append((key, value))
        return response

    def _serve_file(path: Path, head_only: bool) -> Response:
        media_type, _ = mimetypes.guess_type(path)
        if head_only:
            stat = path.stat()
            headers = {"content-length": str(stat.st_size)}
            if media_type:
                headers["content-type"] = media_type
            return Response(status_code=200, headers=headers)
        return FileResponse(str(path), media_type=media_type)

    @app.api_route("/", methods=["GET", "HEAD"])
    def serve_index(request: Request):
        index_html = resolved_dist / "index.html"
        if not index_html.is_file():
            raise HTTPException(status_code=503, detail=f"Frontend build missing: {index_html}")
        return _serve_file(index_html, head_only=request.method == "HEAD")

    @app.api_route("/{full_path:path}", methods=["GET", "HEAD"])
    def serve_spa_or_asset(full_path: str, request: Request):
        normalized = full_path.lstrip("/")
        if normalized == "api" or normalized.startswith("api/"):
            raise HTTPException(status_code=404, detail="Not Found")

        candidate = (resolved_dist / normalized).resolve()
        if normalized and candidate.is_relative_to(resolved_dist) and candidate.is_file():
            return _serve_file(candidate, head_only=request.method == "HEAD")

        index_html = resolved_dist / "index.html"
        if not index_html.is_file():
            raise HTTPException(status_code=503, detail=f"Frontend build missing: {index_html}")
        return _serve_file(index_html, head_only=request.method == "HEAD")

    return app


app = create_frontend_app()


if __name__ == "__main__":
    frontend_port = int(os.getenv("FRONTEND_PORT", "3000"))
    api_target = os.getenv("API_PROXY_TARGET") or f"http://127.0.0.1:{os.getenv('API_PORT', '8000')}"
    dist_dir = Path(os.getenv("FRONTEND_DIST_DIR", str(PROJECT_ROOT / "frontend" / "dist"))).resolve()
    logger.info(f"🌐 Starting MinerU Tianshu Static Frontend on http://0.0.0.0:{frontend_port}")
    logger.info(f"📁 Serving dist: {dist_dir} | Proxying /api/* -> {api_target}")
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=frontend_port,
        log_level="info",
        timeout_keep_alive=30,
    )
