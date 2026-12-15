# Changelog

All notable changes to MinerU Tianshu will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [2.2.0] - 2026-12-15

### Added
- **Unified Multi-Format Document Routing & MarkItDown Engine**:
  - Added `backend/document_router.py` and `backend/markitdown_processor.py` with structured Markdown/JSON output for spreadsheets (`.xlsx`, `.xls` via `xlrd`, `.csv`), HTML, and text formats, plus isolated LibreOffice PDF conversion for Office/WPS files.
  - Upgraded `scripts/batch_parse_pdfs.py` and `scripts/submit.sh` with `--include-all-docs` / `--include-text` multi-format batch scanning.
  - Added smart routing preview and single-pane Markdown view for non-PDF outputs in the Vue frontend.
- **Enterprise Control Plane & Ops Tooling**:
  - Added scoped API keys, platform-native batch management (`routes_batches.py`), 4-card worker telemetry & control (`routes_workers.py`), zero-copy local ingest (`routes_ingest.py`, `local_ingest.py`), and modular Python ops CLI (`backend/ops/`).
  - Added PDF/result archival lifecycle with on-demand restore (`pdf_lifecycle.py`, `result_lifecycle.py`).
  - Extended `scripts/maintain_sqlite.py` with index-safe `inspect`, gated offline `compact` (converting legacy schema v1 inline payloads to v2 pointers only when on-disk output is verified), and `prune-result-locks` for cleaning 0-byte legacy lock files during stopped windows.
  - Added `--reset-blocked` recovery mode to `scripts/reconcile_parent_merges.py` to safely re-validate and merge blocked split parents whose children have all completed.
  - Added `MIN_FREE_DISK_GB` disk headroom preflight/guard in `scripts/tianshu.sh`, `backend/litserve_worker.py`, and `backend/ops/config.py`.

### Fixed
- **Ultra-Long PDF Split & Parent Merge Reliability**:
  - Ignored bare directory image placeholders (`images/`) during local image reference validation in `backend/parent_merge.py` and truncated oversized error snippets so large HTML tables cannot bloat DB/log entries.
  - Fixed `TaskDB.on_child_task_failed()` to propagate failures to split parents in `pending` and `merging` states (not only `processing`) and automatically cancel remaining `pending` sibling subtasks to prevent `parent_waiting` traps and wasted NPU compute.
  - Fixed `scripts/reconcile_task_queue.py` so already-split parent tasks (`is_parent = 1 AND child_count > 0`) are never reset to `pending` or re-enqueued into Redis, and stale split-parent entries in Redis are cleanly removed.
  - Added watch-mode log deduplication in `scripts/reconcile_parent_merges.py` and best-effort NPU/GPU cache cleanup after OOM exceptions in `backend/litserve_worker.py`.
- **Online Service Alerts & Runtime Hygiene**:
  - Fixed MCP server health probe in `scripts/tianshu.sh` (`/mcp` 404 → `/health` 200) and wired `backend/mcp_server.py` to `version_info` (`RELEASE_VERSION` + `get_version_info()`) with `GET`/`HEAD` support.
  - Fixed `HEAD /`, `HEAD /assets/*`, and `HEAD /api/v1/healthz` returning `405 Method Not Allowed` in `backend/api_server.py`.
  - Silenced repetitive `[INFO] Storage 已运行` log spam in `watchdog.log` during `TIANSHU_STORAGE_AUTORESTART=1` health loops.
  - Aligned `SCHEDULER_STALE_TIMEOUT` defaults across `scripts/tianshu.sh`, `backend/ops/config.py`, and `config/tianshu.env.example` to `60` minutes (matching `TaskScheduler.MIN_STALE_TASK_TIMEOUT_MINUTES`).
  - Reordered `stop_worker_process_tree()` in `scripts/tianshu.sh` to signal the LitServe parent before descendants, eliminating `BrokenPipeError` tracebacks in `litserve-monitoring` on clean stops.

### Changed
- Aligned release version to `2.2.0` across `VERSION`, `pyproject.toml`, `frontend/package.json`, `frontend/package-lock.json`, and `backend/mcp_server.py` while keeping `API_VERSION` at `2.0.0` for wire-contract compatibility.
- Bound project Python tooling (`Makefile`, `pyproject.toml`, `scripts/tianshu.sh`, `backend/ops/config.py`) to Conda `mineru` (`/data/miniconda3/envs/mineru/bin/python`).

## [1.0.3] - 2026-03-24
- Prior tagged baseline release.
