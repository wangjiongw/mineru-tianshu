#!/usr/bin/env python3
import argparse
import csv
import hashlib
import mimetypes
import os
import shutil
import stat
import subprocess
import tempfile
import json
import math
import re
import zipfile
import sys
import time
from datetime import datetime
from pathlib import Path, PurePosixPath
from typing import Dict, Iterator, Optional
from urllib.parse import unquote, urlsplit

import requests

_BACKEND_DIR = Path(__file__).resolve().parents[1] / "backend"
if str(_BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(_BACKEND_DIR))
try:
    from document_router import (
        BATCH_DEFAULT_DOC_EXTENSIONS,
        PLAIN_TEXT_EXTENSIONS,
    )
    from local_ingest import convert_word_to_pdf_isolated
except ImportError:
    BATCH_DEFAULT_DOC_EXTENSIONS = frozenset(
        {
            ".pdf",
            ".png",
            ".jpg",
            ".jpeg",
            ".webp",
            ".bmp",
            ".tiff",
            ".tif",
            ".doc",
            ".docx",
            ".ppt",
            ".pptx",
            ".wps",
            ".odt",
            ".rtf",
            ".xlsx",
            ".xls",
            ".csv",
            ".html",
            ".htm",
        }
    )
    PLAIN_TEXT_EXTENSIONS = frozenset({".txt", ".md", ".markdown", ".json", ".xml"})
    convert_word_to_pdf_isolated = None


def log(msg: str) -> None:
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{ts}] {msg}")
    sys.stdout.flush()


def iter_pdfs(
    root: Path,
    recursive: bool,
    include_word: bool = False,
    *,
    include_all_docs: bool = False,
    include_text: bool = False,
) -> Iterator[Path]:
    """Yield supported documents according to selected format flags."""
    if include_all_docs:
        extensions = set(BATCH_DEFAULT_DOC_EXTENSIONS)
    elif include_word:
        extensions = {".pdf", ".doc", ".docx"}
    else:
        extensions = {".pdf"}
    if include_text:
        extensions |= set(PLAIN_TEXT_EXTENSIONS)
    paths = root.rglob("*") if recursive else root.glob("*")
    yield from sorted(p for p in paths if p.is_file() and p.suffix.lower() in extensions)


def convert_word_to_pdf(source: Path, temporary: Path) -> Path:
    """Convert a temporary copy with an isolated LibreOffice profile."""
    executable = Path(sys.executable).parent / "libreoffice"
    if convert_word_to_pdf_isolated is not None:
        return convert_word_to_pdf_isolated(
            source,
            temporary,
            timeout=300,
            libreoffice_bin=executable if executable.is_file() else None,
            runner=subprocess.run,
        )
    if not executable.is_file():
        raise RuntimeError(f"LibreOffice missing from Python environment: {executable}")
    copied = temporary / source.name
    shutil.copyfile(source, copied)
    target = temporary / "pdf"
    target.mkdir()
    result = subprocess.run(
        [str(executable), f"-env:UserInstallation={(temporary / 'profile').as_uri()}",
         "--headless", "--convert-to", "pdf", "--outdir", str(target), str(copied)],
        capture_output=True, text=True, timeout=300,
    )
    pdf = target / (source.stem + ".pdf")
    if result.returncode or not pdf.is_file():
        raise RuntimeError(f"Word conversion failed: {source.name}: {result.stdout} {result.stderr}")
    with pdf.open("rb") as stream:
        if stream.read(5) != b"%PDF-":
            raise RuntimeError(f"Word conversion produced an invalid PDF: {source.name}")
    return pdf


def build_auth_headers(token: Optional[str] = None, api_key: Optional[str] = None) -> Dict[str, str]:
    """Build authentication headers preferring X-API-Key over Bearer token."""
    if api_key:
        return {"X-API-Key": api_key}
    if token:
        return {"Authorization": f"Bearer {token}"}
    return {}


def login(base_url: str, username: str, password: str) -> str:
    """Login and return access token."""
    url = f"{base_url}/api/v1/auth/login"
    resp = requests.post(url, json={"username": username, "password": password}, timeout=30)
    resp.raise_for_status()
    data = resp.json()
    return data["access_token"]


def create_batch(
    base_url: str,
    token: Optional[str],
    name: str,
    source_root: Optional[str] = None,
    output_root: Optional[str] = None,
    default_options: Optional[dict] = None,
    *,
    api_key: Optional[str] = None,
) -> Optional[str]:
    """Create a server-side batch via POST /api/v1/batches; return None on HTTP 404."""
    url = f"{base_url}/api/v1/batches"
    headers = build_auth_headers(token, api_key)
    payload: dict = {"name": name}
    if source_root is not None:
        payload["source_root"] = str(source_root)
    if output_root is not None:
        payload["output_root"] = str(output_root)
    if default_options is not None:
        payload["default_options"] = default_options
    resp = requests.post(url, headers=headers, json=payload, timeout=30)
    if resp.status_code == 404:
        log(f"Server does not support /api/v1/batches (HTTP 404); continuing without batch_id for '{name}'")
        return None
    resp.raise_for_status()
    body = resp.json()
    if isinstance(body, dict):
        batch = body.get("batch")
        if isinstance(batch, dict) and batch.get("batch_id"):
            return str(batch["batch_id"])
        if body.get("batch_id"):
            return str(body["batch_id"])
    raise ValueError(f"Unexpected /api/v1/batches response: {body}")


def _retry_delay_seconds(resp, attempt: int, retry_base_seconds: float) -> float:
    retry_after = resp.headers.get("Retry-After")
    try:
        delay = float(retry_after) if retry_after is not None else retry_base_seconds * (2**attempt)
    except ValueError:
        delay = retry_base_seconds * (2**attempt)
    return min(max(delay, 0.0), 30.0)


def _is_retryable_submit_response(resp) -> bool:
    body = resp.text.lower()
    return resp.status_code in {429, 503} or (
        resp.status_code == 500 and ("database is locked" in body or "sqlite_write_busy" in body)
    )


def submit_local_task(
    base_url: str,
    token: Optional[str],
    local_path: Path,
    backend: str,
    lang: str,
    method: str,
    preserve_all_artifacts: bool = False,
    max_retries: int = 4,
    retry_base_seconds: float = 2.0,
    *,
    api_key: Optional[str] = None,
    batch_id: Optional[str] = None,
    link_mode: str = "hardlink",
    convert_office_to_pdf: bool = True,
) -> str:
    """Submit a local path via zero-copy POST /api/v1/tasks/submit-local."""
    url = f"{base_url}/api/v1/tasks/submit-local"
    headers = build_auth_headers(token, api_key)
    path_obj = Path(local_path)
    abs_path = path_obj if path_obj.is_absolute() else path_obj.resolve()
    payload = {
        "local_path": str(abs_path),
        "backend": backend,
        "lang": lang,
        "method": method,
        "priority": 0,
        "batch_id": batch_id,
        "link_mode": link_mode,
        "convert_office_to_pdf": convert_office_to_pdf,
        "preserve_all_artifacts": preserve_all_artifacts,
        "options": {},
    }
    for attempt in range(max_retries + 1):
        resp = requests.post(url, headers=headers, json=payload, timeout=120)
        if resp.ok:
            return resp.json()["task_id"]
        if not _is_retryable_submit_response(resp) or attempt >= max_retries:
            resp.raise_for_status()
        delay = _retry_delay_seconds(resp, attempt, retry_base_seconds)
        log(f"Transient local submit failure HTTP {resp.status_code}; retry {attempt + 1}/{max_retries} in {delay:.1f}s")
        time.sleep(delay)
    raise RuntimeError("unreachable submit retry state")


def submit_task(
    base_url: str,
    token: Optional[str],
    pdf_path: Path,
    backend: str,
    lang: str,
    method: str,
    preserve_all_artifacts: bool = False,
    max_retries: int = 4,
    retry_base_seconds: float = 2.0,
    *,
    api_key: Optional[str] = None,
    batch_id: Optional[str] = None,
) -> str:
    """Convert Word locally, then submit PDF with transient-response retries."""
    if pdf_path.suffix.lower() in {".doc", ".docx"}:
        log(f"Word → PDF: {pdf_path.name}")
        with tempfile.TemporaryDirectory(prefix="mineru-word-") as temporary:
            converted = convert_word_to_pdf(pdf_path, Path(temporary))
            return submit_task(
                base_url,
                token,
                converted,
                backend,
                lang,
                method,
                preserve_all_artifacts,
                max_retries,
                retry_base_seconds,
                api_key=api_key,
                batch_id=batch_id,
            )
    url = f"{base_url}/api/v1/tasks/submit"
    headers = build_auth_headers(token, api_key)
    data = {
        "backend": backend,
        "lang": lang,
        "method": method,
        "preserve_all_artifacts": str(preserve_all_artifacts).lower(),
    }
    if batch_id is not None:
        data["batch_id"] = batch_id
    mime_type = "application/pdf" if pdf_path.suffix.lower() == ".pdf" else (
        mimetypes.guess_type(str(pdf_path))[0] or "application/octet-stream"
    )
    for attempt in range(max_retries + 1):
        with pdf_path.open("rb") as f:
            files = {"file": (pdf_path.name, f, mime_type)}
            resp = requests.post(url, headers=headers, files=files, data=data, timeout=600)
        if resp.ok:
            return resp.json()["task_id"]
        if not _is_retryable_submit_response(resp) or attempt >= max_retries:
            resp.raise_for_status()
        delay = _retry_delay_seconds(resp, attempt, retry_base_seconds)
        log(f"Transient submit failure HTTP {resp.status_code}; retry {attempt + 1}/{max_retries} in {delay:.1f}s")
        time.sleep(delay)
    raise RuntimeError("unreachable submit retry state")


def retry_task(base_url: str, token: Optional[str], task_id: str, *, api_key: Optional[str] = None) -> None:
    """Retry a failed task via API."""
    url = f"{base_url}/api/v1/tasks/{task_id}/retry"
    headers = build_auth_headers(token, api_key)
    resp = requests.post(url, headers=headers, timeout=30)
    resp.raise_for_status()


def poll_task(
    base_url: str,
    token: Optional[str],
    task_id: str,
    poll_interval: int,
    timeout_sec: int,
    *,
    api_key: Optional[str] = None,
) -> dict:
    """Poll task until completed/failed or timeout."""
    url = f"{base_url}/api/v1/tasks/{task_id}"
    headers = build_auth_headers(token, api_key)
    start = time.time()
    last_status = None
    while True:
        resp = requests.get(url, headers=headers, params={"format": "status"}, timeout=30)
        resp.raise_for_status()
        data = resp.json()
        status = data.get("status")
        if status != last_status:
            log(f"Task {task_id} status: {status}")
            last_status = status
        if status in ("completed", "failed"):
            return data
        if time.time() - start > timeout_sec:
            raise TimeoutError(f"Task {task_id} timed out after {timeout_sec} seconds")
        time.sleep(poll_interval)


def safe_mkdir(path: Path) -> None:
    """Create directory if not exists."""
    path.mkdir(parents=True, exist_ok=True)


def extract_image_urls(md_content: str) -> set[str]:
    """Extract image URLs from markdown and HTML tags."""
    urls = set()
    md_pattern = r"!\[[^\]]*\]\(([^)]+)\)"
    html_pattern = r"<img[^>]*src=[\"']([^\"']+)[\"'][^>]*>"
    for pattern in (md_pattern, html_pattern):
        for match in re.findall(pattern, md_content):
            urls.add(match)
    return urls


def normalize_url(base_url: str, url: str) -> Optional[str]:
    """Convert relative API URLs to absolute URLs if possible."""
    if url.startswith("http://") or url.startswith("https://"):
        return url
    if url.startswith("/api/") or url.startswith("/v1/"):
        return f"{base_url}{url}"
    return None


def download_images(
    base_url: str,
    token: Optional[str],
    md_content: str,
    image_dir: Path,
    *,
    api_key: Optional[str] = None,
) -> None:
    """Download images referenced in markdown content."""
    urls = extract_image_urls(md_content)
    if not urls:
        return

    headers = build_auth_headers(token, api_key)
    safe_mkdir(image_dir)

    for url in urls:
        full_url = normalize_url(base_url, url)
        if not full_url:
            continue
        try:
            resp = requests.get(full_url, headers=headers, timeout=60)
            resp.raise_for_status()
            filename = Path(url).name
            if not filename:
                continue
            (image_dir / filename).write_bytes(resp.content)
        except Exception:
            continue


def download_task_results(
    base_url: str, token: Optional[str], task_id: str, out_dir: Path,
    profile: str = "canonical", task_result: Optional[dict] = None,
    *, api_key: Optional[str] = None,
) -> None:
    """Validate a staged archive before replacing any existing result directory."""
    safe_mkdir(out_dir.parent)
    backup = out_dir.with_name(out_dir.name + ".previous")
    if backup.exists():
        if out_dir.exists():
            raise ValueError(f"Previous result backup needs review: {backup}")
        backup.rename(out_dir)
    with tempfile.TemporaryDirectory(prefix=".mineru-", dir=out_dir.parent) as temporary:
        staging = Path(temporary) / "result"
        staging.mkdir()
        archive_path = Path(temporary) / "download.zip"
        with requests.get(
            f"{base_url}/api/v1/tasks/{task_id}/download",
            headers=build_auth_headers(token, api_key),
            params={"profile": profile}, timeout=3600, stream=True,
        ) as response:
            response.raise_for_status()
            with archive_path.open("wb") as target:
                for chunk in response.iter_content(1024 * 1024):
                    target.write(chunk)
        with zipfile.ZipFile(archive_path) as archive:
            files = [info for info in archive.infolist() if not info.is_dir()]
            paths = [PurePosixPath(info.filename) for info in files]
            strip_root = bool(paths) and all(len(path.parts) > 1 for path in paths) and len({path.parts[0] for path in paths}) == 1
            for info, path in zip(files, paths):
                if path.is_absolute() or ".." in path.parts or "\\" in info.filename or stat.S_ISLNK(info.external_attr >> 16):
                    raise ValueError(f"Unsafe archive member: {info.filename}")
                relative = Path(*path.parts[1:]) if strip_root else Path(*path.parts)
                destination = staging / relative
                if not destination.resolve().is_relative_to(staging.resolve()):
                    raise ValueError(f"Unsafe archive member: {info.filename}")
                safe_mkdir(destination.parent)
                with archive.open(info) as source, destination.open("wb") as target:
                    shutil.copyfileobj(source, target)
        if not (staging / "full.md").is_file() or not (staging / "result.json").is_file():
            raise ValueError("Incomplete artifact archive: full.md and result.json are required")
        json.loads((staging / "result.json").read_text(encoding="utf-8"))
        for image_url in extract_image_urls((staging / "full.md").read_text(encoding="utf-8")):
            parsed = urlsplit(image_url.strip("<>"))
            if parsed.scheme == "data":
                continue
            image = (staging / unquote(parsed.path)).resolve()
            if parsed.scheme or parsed.netloc or not image.is_relative_to(staging.resolve()) or not image.is_file():
                raise ValueError(f"Missing or non-local Markdown image: {image_url}")
        if task_result is not None:
            (staging / "task_meta.json").write_text(json.dumps(task_result, ensure_ascii=False, indent=2), encoding="utf-8")
        (staging / ".mineru_artifacts_complete").write_text(task_id, encoding="utf-8")
        if out_dir.exists():
            out_dir.rename(backup)
        try:
            staging.rename(out_dir)
        except BaseException:
            if backup.exists():
                backup.rename(out_dir)
            raise
        if backup.exists():
            shutil.rmtree(backup)


def save_result(
    out_dir: Path,
    task_result: dict,
    base_url: str,
    token: Optional[str],
    download_results: bool,
    preserve_all_artifacts: bool = False,
    *,
    api_key: Optional[str] = None,
) -> None:
    """Save task result files into output directory."""
    if download_results:
        dl_kwargs = {"api_key": api_key} if api_key else {}
        download_task_results(base_url, token, task_result["task_id"], out_dir,
                              "all" if preserve_all_artifacts else "canonical", task_result,
                              **dl_kwargs)
        return
    safe_mkdir(out_dir)

    (out_dir / "task_meta.json").write_text(json.dumps(task_result, ensure_ascii=False, indent=2), encoding="utf-8")

    data = task_result.get("data") or {}
    md_content = data.get("content")
    if md_content:
        (out_dir / "result.md").write_text(md_content, encoding="utf-8")

    json_content = data.get("json_content")
    if json_content is not None:
        (out_dir / "result.json").write_text(json.dumps(json_content, ensure_ascii=False, indent=2), encoding="utf-8")

    mineru_model_content = data.get("mineru_model_content")
    if mineru_model_content is not None:
        (out_dir / "mineru_model.json").write_text(
            json.dumps(mineru_model_content, ensure_ascii=False, indent=2), encoding="utf-8"
        )


def build_output_path(input_root: Path, output_root: Path, pdf_path: Path) -> Path:
    """Mirror input directory structure under output root."""
    rel = pdf_path.relative_to(input_root)
    return output_root / rel.parent / (rel.stem if rel.suffix.lower() == ".pdf" else rel.name)


def is_output_complete(output_dir: Path, require_artifacts: bool, task_id: Optional[str] = None) -> bool:
    if not output_dir.exists():
        return False
    if not (output_dir / "full.md").is_file():
        return False
    if not (output_dir / "result.json").is_file():
        return False
    marker = output_dir / ".mineru_artifacts_complete"
    if require_artifacts and (not marker.is_file() or (task_id and marker.read_text(encoding="utf-8") != task_id)):
        return False
    return True


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def archive_source_pdf(item: dict, before_remove=None) -> None:
    """Remove input only after a durable, verified copy exists beside its results."""
    source, output = Path(item["pdf_path"]), Path(item["output_dir"])
    if not is_output_complete(output, True, item["task_id"]):
        raise ValueError("Cannot archive source before result download completes")
    destination = output / source.name
    if source.is_symlink() or destination.is_symlink():
        raise ValueError("Source archival does not accept symbolic links")
    if not source.exists():
        if item.get("source_sha256") and destination.is_file() and file_sha256(destination) == item["source_sha256"]:
            item.update(archived_pdf=str(destination), source_removed=True)
            return
        raise ValueError(f"Source is missing without a verified archive: {source}")
    before = source.stat()
    if item["source"] != {"size": before.st_size, "mtime_ns": before.st_mtime_ns}:
        raise ValueError(f"Source changed since submission: {source}")
    original_hash = file_sha256(source)
    if destination.exists():
        if not destination.is_file() or file_sha256(destination) != original_hash:
            raise ValueError(f"Existing archived PDF differs; input retained: {destination}")
    else:
        fd, temporary = tempfile.mkstemp(prefix=".source-", suffix=".pdf", dir=output)
        temporary = Path(temporary)
        try:
            with os.fdopen(fd, "wb") as target, source.open("rb") as origin:
                shutil.copyfileobj(origin, target)
                target.flush()
                os.fsync(target.fileno())
            if file_sha256(temporary) != original_hash:
                raise ValueError("Copied PDF checksum mismatch; input retained")
            # Publish without replacing a concurrently created archive.
            os.link(temporary, destination)
        finally:
            temporary.unlink(missing_ok=True)
    with destination.open("rb") as archived:
        os.fsync(archived.fileno())
    directory_fd = os.open(output, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory_fd)
    finally:
        os.close(directory_fd)
    after = source.stat()
    if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (
        after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns
    ) or file_sha256(source) != original_hash:
        raise ValueError("Source changed during archival; input retained")
    item.update(archived_pdf=str(destination), source_sha256=original_hash)
    if before_remove is not None:
        before_remove()
    source.unlink()
    item["source_removed"] = True


def load_tasks(tasks_file: Path) -> Dict[str, dict]:
    if not tasks_file.exists():
        return {}
    try:
        data = json.loads(tasks_file.read_text(encoding="utf-8"))
        tasks = data["tasks"]
        if not isinstance(tasks, dict) or not all(isinstance(item, dict) for item in tasks.values()):
            raise ValueError("tasks must be an object of task records")
        return tasks
    except (ValueError, KeyError, TypeError) as exc:
        raise ValueError(f"Invalid batch state {tasks_file}: {exc}; use a separate output directory or --no-resume") from exc


def save_tasks(tasks_file: Path, tasks: Dict[str, dict]) -> None:
    safe_mkdir(tasks_file.parent)
    payload = {
        "updated_at": datetime.now().isoformat(),
        "tasks": tasks,
    }
    tmp = tasks_file.with_suffix(tasks_file.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(tasks_file)


def format_seconds(seconds: Optional[float]) -> str:
    if seconds is None:
        return "N/A"
    seconds = int(seconds)
    h = seconds // 3600
    m = (seconds % 3600) // 60
    s = seconds % 60
    return f"{h:02d}:{m:02d}:{s:02d}"


def update_summary(summary_json: Path, summary_csv: Path, tasks: Dict[str, dict]) -> None:
    entries = list(tasks.values())
    summary = {
        "updated_at": datetime.now().isoformat(),
        "total": len(entries),
        "completed": sum(1 for e in entries if e.get("status") == "completed"),
        "failed": sum(1 for e in entries if e.get("status") in ("failed", "timeout", "submit_failed", "download_failed", "query_failed", "source_move_failed")),
        "pending": sum(1 for e in entries if e.get("status") in ("pending", "processing")),
        "entries": entries,
    }
    safe_mkdir(summary_json.parent)
    summary_json.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")

    safe_mkdir(summary_csv.parent)
    with summary_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=[
                "pdf_path",
                "relative_path",
                "task_id",
                "status",
                "submitted_at",
                "completed_at",
                "duration_sec",
                "retry_count",
                "output_dir",
                "archived_pdf",
                "source_removed",
                "error",
            ],
        )
        writer.writeheader()
        for e in entries:
            writer.writerow({k: e.get(k) for k in writer.fieldnames})


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Batch parse PDFs via MinerU Tianshu API")
    parser.add_argument("--base-url", help="API URL; default: TIANSHU_URL or saved local API port")
    parser.add_argument("--input-root", default=str(Path(__file__).resolve().parents[1] / "input"), help="PDF root (default: repository input/)")
    parser.add_argument("--output-root", default=str(Path(__file__).resolve().parents[1] / "output"), help="Result root (default: repository output/)")
    parser.add_argument("--recursive", action=argparse.BooleanOptionalAction, default=True, help="Recursively scan PDFs (default: enabled)")
    parser.add_argument("--username", default=os.environ.get("TIANSHU_USER"), help="Login username")
    parser.add_argument("--password", default=os.environ.get("TIANSHU_PASS"), help="Login password")
    parser.add_argument("--token", default=os.environ.get("TIANSHU_TOKEN"), help="Bearer token (skip login if provided)")
    parser.add_argument("--api-key", default=os.environ.get("TIANSHU_API_KEY"), help="API Key sent via X-API-Key header (skip login if provided)")
    parser.add_argument("--batch-name", default=None, help="Create a server-side batch via POST /api/v1/batches and attach batch_id")
    parser.add_argument("--local-zero-copy", action="store_true", help="Submit local paths via POST /api/v1/tasks/submit-local instead of HTTP upload")
    parser.add_argument("--link-mode", choices=("hardlink", "reference"), default="hardlink", help="Staging mode for --local-zero-copy (default: hardlink)")
    parser.add_argument("--backend", default="hybrid-auto-engine", help="Backend name")
    parser.add_argument("--lang", default="auto", help="Language")
    parser.add_argument("--method", default="auto", help="Method: auto/txt/ocr")
    parser.add_argument("--poll-interval", type=int, default=5, help="Polling interval (sec)")
    parser.add_argument("--timeout", type=int, default=3600, help="Task timeout (sec)")
    parser.add_argument(
        "--download-images",
        action="store_true",
        help="Deprecated compatibility flag; images are downloaded by default",
    )
    parser.add_argument(
        "--download-all-artifacts",
        action="store_true",
        help="Submit in full artifact mode and download every retained result file",
    )
    parser.add_argument("--include-word", action="store_true", help="Convert DOC/DOCX locally with LibreOffice before PDF submission")
    parser.add_argument(
        "--include-all-docs",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Scan all rich document formats (PDF/images/Word/PPT/WPS/ODT/RTF/Excel/CSV/HTML; excludes loose plain text)",
    )
    parser.add_argument(
        "--include-text",
        action="store_true",
        help="Also include plain-text files (.txt/.md/.markdown/.json/.xml) in batch scanning",
    )
    parser.add_argument("--batch-size", type=int, default=100, help="Max PDFs per submit batch")
    parser.add_argument("--max-retries", type=int, default=0, help="Retries only for server-confirmed failed tasks")
    parser.add_argument("--submit-max-retries", type=int, default=4, help="Retries for transient submit HTTP failures")
    parser.add_argument("--submit-retry-base-seconds", type=float, default=2.0, help="Initial submit retry delay")
    parser.add_argument("--tasks-file", help="Tasks state JSON file")
    parser.add_argument("--summary-json", help="Summary JSON output path")
    parser.add_argument("--summary-csv", help="Summary CSV output path")
    parser.add_argument("--move-source", action=argparse.BooleanOptionalAction, default=False,
                        help="Copy successful originals beside results, verify SHA-256, then remove input originals")
    parser.add_argument("--no-resume", action="store_true", help="Disable resume (ignore tasks file)")
    return parser


def resolve_base_url(explicit: Optional[str]) -> str:
    url = explicit or os.environ.get("TIANSHU_URL")
    if not url:
        instance = os.environ.get("TIANSHU_INSTANCE_ID", "mineru-runner-worker-0")
        runtime = Path(os.environ.get("RUNTIME_CONFIG_DIR", f"/share/wangjiong/databases/mineru_database/{instance}/runtime_config"))
        record = runtime / "api-port"
        port = os.environ.get("API_PORT", "8000")
        if record.exists():
            values = record.read_text().split()
            if len(values) != 2 or not all(v.isascii() and v.isdecimal() and 1 <= int(v) <= 65535 for v in values):
                raise ValueError(f"Invalid API port record: {record}")
            port = values[1]
        if not port.isascii() or not port.isdecimal() or not 1 <= int(port) <= 65535:
            raise ValueError(f"Invalid API_PORT: {port}")
        url = f"http://127.0.0.1:{port}"
    parsed = urlsplit(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise ValueError("API URL must be an HTTP(S) base URL without credentials, query or fragment")
    return url.rstrip("/")


def prepare_tasks(args, input_root: Path, output_root: Path, tasks_file: Path) -> Dict[str, dict]:
    pdfs = list(
        iter_pdfs(
            input_root,
            args.recursive,
            args.include_word,
            include_all_docs=getattr(args, "include_all_docs", False),
            include_text=getattr(args, "include_text", False),
        )
    )
    if not pdfs and not args.move_source:
        raise ValueError(f"No supported documents found under {input_root}")
    options = {key: getattr(args, key) for key in ("backend", "lang", "method", "download_all_artifacts")}
    old = {} if args.no_resume else load_tasks(tasks_file)
    for rel, item in old.items():
        expected = input_root / rel
        if (not expected.resolve().is_relative_to(input_root) or item.get("pdf_path") != str(expected)
                or item.get("options") != options
                or item.get("output_dir") != str(build_output_path(input_root, output_root, expected))):
            raise ValueError("Batch state has incompatible input/options; use a separate output directory or --no-resume")
    tasks = {}
    destinations = set()
    for pdf in pdfs:
        rel = pdf.relative_to(input_root).as_posix()
        out_dir = build_output_path(input_root, output_root, pdf)
        if not out_dir.resolve().is_relative_to(output_root) or out_dir in destinations or (out_dir.exists() and not out_dir.is_dir()):
            raise ValueError(f"Output path collision or escape: {out_dir}")
        destinations.add(out_dir)
        source_stat = pdf.stat()
        fingerprint = {"size": source_stat.st_size, "mtime_ns": source_stat.st_mtime_ns}
        item = old.get(rel)
        if item is not None and (item.get("source") != fingerprint or item.get("output_dir") != str(out_dir)):
            raise ValueError(f"Source or output changed for {rel}; use a separate output directory or --no-resume")
        if item is None:
            item = dict(pdf_path=str(pdf), relative_path=rel, output_dir=str(out_dir),
                        task_id=None, status="pending", submitted_at=None, completed_at=None,
                        duration_sec=None, retry_count=0, error=None, source=fingerprint,
                        options=options, preserve_all_artifacts=args.download_all_artifacts)
        if item.get("task_id") and is_output_complete(out_dir, True, item["task_id"]):
            item["status"] = "completed"
        elif item.get("status") == "completed":
            item["status"] = "download_failed"
        if args.move_source:
            item["source_removed"] = False
        tasks[rel] = item
    if args.move_source:
        for rel, item in old.items():
            if rel not in tasks and item.get("archived_pdf") and not Path(item["pdf_path"]).exists():
                archived_dir = Path(item["output_dir"])
                if archived_dir in destinations:
                    raise ValueError(f"Output conflicts with previously archived PDF: {archived_dir}")
                destinations.add(archived_dir)
                if not is_output_complete(Path(item["output_dir"]), True, item["task_id"]) or not Path(item["archived_pdf"]).is_file():
                    raise ValueError(f"Previously archived result is missing: {rel}")
                if not item.get("source_removed"):
                    archive_source_pdf(item)
                    item.update(status="completed", error=None)
                tasks[rel] = item
    for destination in destinations:
        if destination.with_name(destination.name + ".previous") in destinations:
            raise ValueError(f"Output conflicts with result backup: {destination}")
    return tasks


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    for name in ("batch_size", "poll_interval", "timeout"):
        if getattr(args, name) <= 0:
            raise ValueError(f"--{name.replace('_', '-')} must be positive")
    for name in ("max_retries", "submit_max_retries", "submit_retry_base_seconds"):
        if not math.isfinite(getattr(args, name)) or getattr(args, name) < 0:
            raise ValueError(f"--{name.replace('_', '-')} must be nonnegative")
    input_root, output_root = Path(args.input_root).resolve(), Path(args.output_root).resolve()
    if not input_root.is_dir():
        raise ValueError(f"Input root is not a directory: {input_root}")
    if input_root.is_relative_to(output_root) or output_root.is_relative_to(input_root):
        raise ValueError("Input and output directories must not overlap")
    tasks_file = Path(args.tasks_file).resolve() if args.tasks_file else output_root / "batch_tasks.json"
    summary_json = Path(args.summary_json).resolve() if args.summary_json else output_root / "summary.json"
    summary_csv = Path(args.summary_csv).resolve() if args.summary_csv else output_root / "summary.csv"
    tasks = prepare_tasks(args, input_root, output_root, tasks_file)
    if not tasks:
        log("No supported documents remain in input; nothing to submit")
        return 0
    reports = (tasks_file, summary_json, summary_csv)
    if len(set(reports)) != 3:
        raise ValueError("State and summary files must use distinct paths")
    for report in reports:
        if report.is_relative_to(input_root) or (report.exists() and not report.is_file()):
            raise ValueError(f"Invalid report path: {report}")
        for item in tasks.values():
            destination = Path(item["output_dir"])
            if report.is_relative_to(destination) or destination.is_relative_to(report):
                raise ValueError(f"Report conflicts with PDF output: {report}")
    base_url = resolve_base_url(args.base_url)
    log(f"Input: {input_root}; output: {output_root}; documents: {len(tasks)}; API: {base_url}")
    # Probe identity before sending credentials or PDFs to a possibly unrelated listener.
    version = requests.get(f"{base_url}/api/v1/version", timeout=30)
    version.raise_for_status()
    identity = version.json()
    if not isinstance(identity, dict) or identity.get("service") != "mineru-tianshu":
        raise ValueError("The API endpoint is not MinerU Tianshu")
    api_key = args.api_key
    token = args.token
    if not api_key and not token:
        if not args.username or not args.password:
            raise ValueError(
                "Provide --api-key, --token, or --username/--password "
                "(TIANSHU_API_KEY, TIANSHU_TOKEN, or TIANSHU_USER/TIANSHU_PASS)"
            )
        token = login(base_url, args.username, args.password)

    batch_id: Optional[str] = None
    if args.batch_name:
        batch_id = create_batch(
            base_url,
            token,
            args.batch_name,
            source_root=str(input_root),
            output_root=str(output_root),
            default_options={
                "backend": args.backend,
                "lang": args.lang,
                "method": args.method,
                "preserve_all_artifacts": args.download_all_artifacts,
            },
            api_key=api_key,
        )
        if batch_id:
            log(f"Created server batch '{args.batch_name}' -> {batch_id}")

    auth_kwargs = {"api_key": api_key} if api_key else {}
    submit_kwargs = {}
    if api_key:
        submit_kwargs["api_key"] = api_key
    if batch_id is not None:
        submit_kwargs["batch_id"] = batch_id

    def checkpoint():
        save_tasks(tasks_file, tasks)
        update_summary(summary_json, summary_csv, tasks)

    def move_completed_source(item):
        try:
            archive_source_pdf(item, checkpoint)
            item.update(status="completed", error=None)
        except Exception as exc:
            item.update(status="source_move_failed", error=str(exc))
            log(f"Source retained: {item['relative_path']}: {exc}")
        finally:
            item["last_update"] = datetime.now().isoformat()
            checkpoint()

    checkpoint()
    if args.move_source:
        for item in tasks.values():
            if item["status"] == "completed" and not item.get("source_removed"):
                move_completed_source(item)
    pending = [item for item in tasks.values() if item["status"] not in ("completed", "source_move_failed")]
    for offset in range(0, len(pending), args.batch_size):
        batch = pending[offset:offset + args.batch_size]
        log(f"Submit batch {offset // args.batch_size + 1}: {len(batch)} documents")
        for item in batch:
            if item.get("task_id"):
                continue
            try:
                if args.local_zero_copy:
                    item["task_id"] = submit_local_task(
                        base_url, token, Path(item["pdf_path"]), args.backend,
                        args.lang, args.method, args.download_all_artifacts,
                        args.submit_max_retries, args.submit_retry_base_seconds,
                        link_mode=args.link_mode,
                        **submit_kwargs,
                    )
                else:
                    item["task_id"] = submit_task(
                        base_url, token, Path(item["pdf_path"]), args.backend,
                        args.lang, args.method, args.download_all_artifacts,
                        args.submit_max_retries, args.submit_retry_base_seconds,
                        **submit_kwargs,
                    )
                if batch_id is not None:
                    item["batch_id"] = batch_id
                item.update(status="pending", submitted_at=datetime.now().isoformat(), error=None)
                log(f"Submitted: {item['relative_path']} -> {item['task_id']}")
            except Exception as exc:
                item.update(status="submit_failed", error=str(exc))
                log(f"Submit failed: {item['relative_path']}: {exc}")
            finally:
                checkpoint()
        for item in batch:
            if not item.get("task_id"):
                continue
            start = time.monotonic()
            attempts = 0
            phase = "query_failed"
            try:
                while True:
                    result = poll_task(base_url, token, item["task_id"], args.poll_interval, args.timeout, **auth_kwargs)
                    if result["status"] == "completed":
                        phase = "download_failed"
                        save_result(Path(item["output_dir"]), result, base_url, token, True, args.download_all_artifacts, **auth_kwargs)
                        item.update(status="completed", completed_at=datetime.now().isoformat(),
                                    duration_sec=round(time.monotonic() - start, 2), error=None)
                        checkpoint()
                        if args.move_source:
                            move_completed_source(item)
                        break
                    item.update(status="failed", error=result.get("error_message"))
                    checkpoint()
                    if attempts >= args.max_retries:
                        break
                    retry_task(base_url, token, item["task_id"], **auth_kwargs)
                    attempts += 1
                    item["retry_count"] += 1
                    item["status"] = "pending"
                    checkpoint()
            except TimeoutError as exc:
                item.update(status="timeout", error=str(exc))
            except Exception as exc:
                item.update(status=phase, error=str(exc))
            finally:
                item["last_update"] = datetime.now().isoformat()
                checkpoint()
            log(f"{item['relative_path']}: {item['status']}" + (f" ({item['error']})" if item.get("error") else ""))
    incomplete = sum(item["status"] != "completed" for item in tasks.values())
    log(f"Completed: {len(tasks) - incomplete}/{len(tasks)}; summaries: {summary_json}, {summary_csv}")
    return 1 if incomplete else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, OSError, requests.RequestException) as exc:
        log(f"ERROR: {exc}")
        sys.exit(1)
