"""
MinerU Tianshu - Local Zero-Copy Ingestion & Unified Word-to-PDF Conversion
本地路径零拷贝提交、统一 LibreOffice 隔离转码与轻量目录监听模块
"""

from __future__ import annotations

import errno
import hashlib
import logging
import os
import shutil
import stat
import subprocess
import sys
import threading
import uuid
from pathlib import Path
from typing import Any, Callable, Iterable, List, Optional, Sequence, Tuple, Union

try:
    from document_router import BATCH_DEFAULT_DOC_EXTENSIONS
except ImportError:
    from backend.document_router import BATCH_DEFAULT_DOC_EXTENSIONS

logger = logging.getLogger(__name__)

DEFAULT_WATCH_EXTENSIONS = BATCH_DEFAULT_DOC_EXTENSIONS
_HASH_CHUNK_SIZE = 1024 * 1024  # 1 MiB
_VALID_LINK_MODES = frozenset({"hardlink", "reference"})
_HARDLINK_FALLBACK_ERRNOS = frozenset(
    err
    for err in (
        errno.EXDEV,
        getattr(errno, "EMLINK", None),
        getattr(errno, "EOPNOTSUPP", None),
    )
    if err is not None
)


class LocalIngestError(ValueError):
    """Base error for local-path ingestion validation/staging failures."""


class LocalIngestDisabledError(LocalIngestError):
    """Raised when ALLOWED_LOCAL_INPUT_ROOTS is unset/empty (HTTP 403)."""


class LocalPathForbiddenError(LocalIngestError):
    """Raised when a local path is outside all allowed roots (HTTP 403)."""


class LocalPathNotFoundError(LocalIngestError, FileNotFoundError):
    """Raised when a validated local path does not exist (HTTP 404)."""


class LocalPathInvalidError(LocalIngestError):
    """Raised when a local path is invalid, relative, a symlink, or not a regular file (HTTP 422)."""


def parse_allowed_local_roots(raw: Optional[str] = None) -> List[Path]:
    """
    Parse ALLOWED_LOCAL_INPUT_ROOTS into a deduplicated list of resolved root Paths.

    Empty / unset value returns an empty list (feature disabled by default).
    """
    value = os.getenv("ALLOWED_LOCAL_INPUT_ROOTS", "") if raw is None else raw
    roots: List[Path] = []
    seen: set[Path] = set()
    for part in value.split(","):
        cleaned = part.strip()
        if not cleaned:
            continue
        resolved = Path(cleaned).expanduser().resolve()
        if resolved not in seen:
            seen.add(resolved)
            roots.append(resolved)
    return roots


def validate_local_input_path(
    local_path: Union[str, os.PathLike[str]],
    allowed_roots: Sequence[Union[str, os.PathLike[str]]],
) -> Path:
    """
    Validate a local input file path against security invariants:
      - allowed_roots must be non-empty (else LocalIngestDisabledError -> 403)
      - absolute path with no '..' traversal (else LocalPathInvalidError -> 422)
      - strictly inside one of allowed_roots (else LocalPathForbiddenError -> 403)
      - no symlinks anywhere along the path (resolve() == path) (else LocalPathInvalidError -> 422)
      - exists (else LocalPathNotFoundError -> 404)
      - regular file (else LocalPathInvalidError -> 422)
    """
    roots = [Path(r).expanduser().resolve() for r in allowed_roots if str(r).strip()]
    if not roots:
        raise LocalIngestDisabledError(
            "Local zero-copy ingestion is disabled: ALLOWED_LOCAL_INPUT_ROOTS is not configured"
        )

    raw_str = os.fspath(local_path)
    if not isinstance(raw_str, str) or not raw_str.strip() or "\x00" in raw_str:
        raise LocalPathInvalidError("local_path must be a non-empty valid path string")

    path = Path(raw_str)
    if not path.is_absolute():
        raise LocalPathInvalidError(f"local_path must be an absolute path: {raw_str}")
    if ".." in path.parts:
        raise LocalPathInvalidError(f"local_path must not contain parent traversal ('..'): {raw_str}")

    if not any(path.is_relative_to(root) for root in roots):
        raise LocalPathForbiddenError(f"local_path is outside ALLOWED_LOCAL_INPUT_ROOTS: {raw_str}")

    # Check symlink before existence so broken symlinks are rejected as 422 instead of 404.
    resolved = path.resolve(strict=False)
    if path.is_symlink() or resolved != path:
        raise LocalPathInvalidError(f"Symbolic links are not allowed in local_path: {raw_str}")

    try:
        st = path.lstat()
    except FileNotFoundError as exc:
        raise LocalPathNotFoundError(f"Local input file not found: {raw_str}") from exc
    except OSError as exc:
        raise LocalPathInvalidError(f"Cannot access local_path: {raw_str}: {exc}") from exc

    if stat.S_ISLNK(st.st_mode):
        raise LocalPathInvalidError(f"Symbolic links are not allowed in local_path: {raw_str}")
    if not stat.S_ISREG(st.st_mode):
        raise LocalPathInvalidError(f"local_path must be a regular file: {raw_str}")

    if not any(resolved != root and resolved.is_relative_to(root) for root in roots):
        raise LocalPathForbiddenError(f"local_path must be strictly inside ALLOWED_LOCAL_INPUT_ROOTS: {raw_str}")

    return resolved


def compute_file_sha256(path: Path) -> str:
    """Stream SHA-256 hex digest of a file."""
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while True:
            chunk = stream.read(_HASH_CHUNK_SIZE)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def stage_local_file(
    source: Path,
    upload_dir: Path,
    mode: str = "hardlink",
) -> Tuple[Path, str, str]:
    """
    Stage a validated local file with zero-copy semantics.

    - Computes SHA-256 of `source`.
    - In `hardlink` mode, creates a hardlink inside `upload_dir`. If cross-device
      (`EXDEV`, or hardlink unsupported), gracefully falls back to `reference` mode
      returning `source`.
    - In `reference` mode, returns `source` directly without creating any link or copy.

    Returns:
        (staged_path, sha256_hex, actual_mode)
    """
    if mode not in _VALID_LINK_MODES:
        raise LocalPathInvalidError(f"Invalid link mode '{mode}'; expected one of {sorted(_VALID_LINK_MODES)}")

    source_path = Path(source)
    sha256_hex = compute_file_sha256(source_path)

    if mode == "reference":
        return source_path, sha256_hex, "reference"

    target_dir = Path(upload_dir)
    target_dir.mkdir(parents=True, exist_ok=True)
    staged_path = target_dir / f"{uuid.uuid4().hex}_{source_path.name}"
    try:
        os.link(source_path, staged_path)
        return staged_path, sha256_hex, "hardlink"
    except OSError as exc:
        if exc.errno in _HARDLINK_FALLBACK_ERRNOS:
            logger.warning(
                "Hardlink fallback to reference mode for %s -> %s (errno=%s)",
                source_path,
                staged_path,
                exc.errno,
            )
            return source_path, sha256_hex, "reference"
        raise


def resolve_libreoffice_binary(explicit: Optional[Path] = None) -> Path:
    """Locate the LibreOffice binary, preferring the current Python environment."""
    if explicit is not None:
        candidate = Path(explicit)
        if candidate.is_file():
            return candidate
        raise RuntimeError(f"LibreOffice binary not found: {candidate}")

    env_candidate = Path(sys.executable).parent / "libreoffice"
    if env_candidate.is_file():
        return env_candidate

    for name in ("libreoffice", "soffice"):
        found = shutil.which(name)
        if found:
            return Path(found)

    raise RuntimeError(f"LibreOffice missing from Python environment ({env_candidate}) and PATH")


def convert_office_to_pdf_isolated(
    source: Path,
    temp_dir: Path,
    timeout: int = 300,
    *,
    libreoffice_bin: Optional[Path] = None,
    runner: Optional[Callable[..., subprocess.CompletedProcess]] = None,
) -> Path:
    """
    Convert an Office/WPS/ODT/RTF/Excel document to PDF using an isolated LibreOffice
    UserInstallation profile, enforcing a timeout and verifying the `%PDF-` magic header.
    """
    source_path = Path(source)
    if not source_path.is_file():
        raise FileNotFoundError(f"Source document not found: {source_path}")

    executable = resolve_libreoffice_binary(libreoffice_bin)
    work_dir = Path(temp_dir)
    work_dir.mkdir(parents=True, exist_ok=True)

    copied = work_dir / source_path.name
    shutil.copyfile(source_path, copied)

    target_dir = work_dir / "pdf"
    target_dir.mkdir(parents=True, exist_ok=True)

    profile_dir = work_dir / "profile"
    profile_dir.mkdir(parents=True, exist_ok=True)

    run_fn = runner or subprocess.run
    result = run_fn(
        [
            str(executable),
            f"-env:UserInstallation={profile_dir.as_uri()}",
            "--headless",
            "--convert-to",
            "pdf",
            "--outdir",
            str(target_dir),
            str(copied),
        ],
        capture_output=True,
        text=True,
        timeout=timeout,
    )

    pdf_path = target_dir / f"{source_path.stem}.pdf"
    if not pdf_path.is_file():
        pdf_candidates = sorted(target_dir.glob("*.pdf"))
        if len(pdf_candidates) == 1:
            pdf_path = pdf_candidates[0]
    if result.returncode or not pdf_path.is_file():
        raise RuntimeError(
            f"Office conversion failed: {source_path.name}: {result.stdout} {result.stderr}"
        )

    with pdf_path.open("rb") as stream:
        if stream.read(5) != b"%PDF-":
            raise RuntimeError(f"Office conversion produced an invalid PDF: {source_path.name}")

    return pdf_path


# Backward-compatible alias for Word-only callers
convert_word_to_pdf_isolated = convert_office_to_pdf_isolated


class LocalWatchFolder:
    """
    Lightweight directory watcher scanning for new PDF/Word files.

    Files are deduplicated by `(resolved_path, size, mtime_ns)` so modified files
    are re-submitted while unchanged files are never submitted twice.
    """

    def __init__(
        self,
        watch_dir: Union[str, Path],
        callback: Callable[[Path], Any],
        *,
        recursive: bool = True,
        extensions: Optional[Iterable[str]] = None,
        poll_interval: float = 5.0,
        on_error: Optional[Callable[[Path, Exception], None]] = None,
    ) -> None:
        self.watch_dir = Path(watch_dir)
        self.callback = callback
        self.recursive = recursive
        if extensions is None:
            self.extensions = set(DEFAULT_WATCH_EXTENSIONS)
        else:
            self.extensions = {
                ext.lower() if ext.startswith(".") else f".{ext.lower()}"
                for ext in extensions
            }
        self.poll_interval = max(float(poll_interval), 0.0)
        self.on_error = on_error
        self._seen: set[Tuple[str, int, int]] = set()
        self._stop_event = threading.Event()

    @property
    def seen_count(self) -> int:
        return len(self._seen)

    def reset(self) -> None:
        self._seen.clear()

    def stop(self) -> None:
        self._stop_event.set()

    def _iter_candidates(self) -> List[Path]:
        if not self.watch_dir.is_dir():
            return []
        iterator = self.watch_dir.rglob("*") if self.recursive else self.watch_dir.glob("*")
        candidates: List[Path] = []
        for path in iterator:
            if path.is_symlink():
                continue
            try:
                st = path.lstat()
            except OSError:
                continue
            if not stat.S_ISREG(st.st_mode):
                continue
            if path.suffix.lower() in self.extensions:
                candidates.append(path)
        return sorted(candidates)

    def scan_once(self) -> List[Tuple[Path, Any]]:
        """Scan once and invoke callback for every unseen `(path, size, mtime_ns)` file."""
        submitted: List[Tuple[Path, Any]] = []
        for path in self._iter_candidates():
            try:
                st = path.lstat()
            except OSError:
                continue
            fingerprint = (str(path.resolve()), st.st_size, st.st_mtime_ns)
            if fingerprint in self._seen:
                continue
            try:
                outcome = self.callback(path)
            except Exception as exc:
                if self.on_error is not None:
                    self.on_error(path, exc)
                    continue
                raise
            self._seen.add(fingerprint)
            submitted.append((path, outcome))
        return submitted

    def run(self, *, max_cycles: Optional[int] = None) -> int:
        """Continuously scan until `stop()` is called or `max_cycles` completes."""
        self._stop_event.clear()
        total = 0
        cycles = 0
        while not self._stop_event.is_set():
            results = self.scan_once()
            total += len(results)
            cycles += 1
            if max_cycles is not None and cycles >= max_cycles:
                break
            self._stop_event.wait(self.poll_interval)
        return total
