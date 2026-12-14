"""PostgreSQL DDL schema, catalog_tools compatibility contract, and repository factory."""

from __future__ import annotations

import re
from typing import Optional
from urllib.parse import urlparse

from repositories.sqlite_adapter import SQLiteTaskRepository

# External read-only catalog_tools contract: these four columns on `tasks` MUST remain stable.
CATALOG_TOOLS_REQUIRED_COLUMNS: tuple[str, ...] = (
    "task_id",
    "file_path",
    "status",
    "result_path",
)

POSTGRES_BATCHES_DDL = """
CREATE TABLE IF NOT EXISTS batches (
    batch_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    user_id TEXT,
    source_root TEXT,
    output_root TEXT,
    default_options JSONB,
    status TEXT NOT NULL DEFAULT 'active',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ
);
""".strip()

POSTGRES_TASKS_DDL = """
CREATE TABLE IF NOT EXISTS tasks (
    task_id TEXT PRIMARY KEY,
    file_name TEXT NOT NULL,
    file_path TEXT,
    status TEXT NOT NULL DEFAULT 'pending',
    priority INTEGER NOT NULL DEFAULT 0,
    backend TEXT NOT NULL DEFAULT 'pipeline',
    options JSONB,
    result_path TEXT,
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    worker_id TEXT,
    shared_read BOOLEAN NOT NULL DEFAULT FALSE,
    file_hash TEXT,
    lang TEXT,
    method TEXT,
    preserve_all_artifacts BOOLEAN NOT NULL DEFAULT FALSE,
    retry_count INTEGER NOT NULL DEFAULT 0,
    parent_task_id TEXT REFERENCES tasks(task_id),
    is_parent BOOLEAN NOT NULL DEFAULT FALSE,
    child_count INTEGER NOT NULL DEFAULT 0,
    child_completed INTEGER NOT NULL DEFAULT 0,
    user_id TEXT,
    data JSONB,
    merge_owner TEXT,
    merge_claimed_at TIMESTAMPTZ,
    merge_attempts INTEGER NOT NULL DEFAULT 0,
    merge_error TEXT,
    page_count INTEGER,
    processing_seconds DOUBLE PRECISION,
    worker_group_index INTEGER,
    worker_child_index INTEGER,
    batch_id TEXT REFERENCES batches(batch_id)
);
""".strip()

POSTGRES_CATALOG_TOOLS_VIEW_DDL = """
CREATE OR REPLACE VIEW catalog_tools_tasks_v AS
SELECT
    task_id,
    file_path,
    status,
    result_path,
    file_name,
    backend,
    created_at,
    completed_at
FROM tasks;
""".strip()

POSTGRES_INDEX_STATEMENTS: tuple[str, ...] = (
    "CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status);",
    "CREATE INDEX IF NOT EXISTS idx_tasks_priority ON tasks(priority DESC);",
    "CREATE INDEX IF NOT EXISTS idx_tasks_created_at ON tasks(created_at);",
    "CREATE INDEX IF NOT EXISTS idx_tasks_worker_id ON tasks(worker_id);",
    "CREATE INDEX IF NOT EXISTS idx_tasks_parent_task ON tasks(parent_task_id);",
    "CREATE INDEX IF NOT EXISTS idx_tasks_is_parent ON tasks(is_parent);",
    "CREATE INDEX IF NOT EXISTS idx_tasks_batch_status ON tasks(batch_id, status);",
    (
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_task_dedup "
        "ON tasks(file_hash, backend, lang, method, preserve_all_artifacts) "
        "WHERE file_hash IS NOT NULL;"
    ),
    (
        "CREATE INDEX IF NOT EXISTS idx_tasks_pending_claim "
        "ON tasks(priority DESC, created_at ASC, task_id) "
        "WHERE status = 'pending';"
    ),
    (
        "CREATE INDEX IF NOT EXISTS idx_tasks_active_started "
        "ON tasks(started_at, task_id) "
        "WHERE status IN ('processing', 'merging');"
    ),
    (
        "CREATE INDEX IF NOT EXISTS idx_tasks_parent_status_nonnull "
        "ON tasks(parent_task_id, status) "
        "WHERE parent_task_id IS NOT NULL;"
    ),
    (
        "CREATE INDEX IF NOT EXISTS idx_tasks_terminal_completed_at "
        "ON tasks(completed_at, status) "
        "WHERE completed_at IS NOT NULL;"
    ),
    (
        "CREATE INDEX IF NOT EXISTS idx_tasks_parent_merge_recovery "
        "ON tasks(merge_claimed_at, merge_attempts, task_id) "
        "WHERE is_parent = TRUE AND child_count > 0 AND status = 'merging';"
    ),
)

POSTGRES_SCHEMA_STATEMENTS: tuple[str, ...] = (
    POSTGRES_BATCHES_DDL,
    POSTGRES_TASKS_DDL,
    POSTGRES_CATALOG_TOOLS_VIEW_DDL,
    *POSTGRES_INDEX_STATEMENTS,
)


def render_postgres_ddl() -> str:
    """Render the complete PostgreSQL schema DDL as a single SQL script."""
    return "\n\n".join(POSTGRES_SCHEMA_STATEMENTS) + "\n"


def verify_catalog_tools_contract(ddl_sql: Optional[str] = None) -> bool:
    """Verify that the `tasks` DDL preserves every read-only column required by catalog_tools."""
    sql = ddl_sql if ddl_sql is not None else POSTGRES_TASKS_DDL
    for column in CATALOG_TOOLS_REQUIRED_COLUMNS:
        if not re.search(rf"\b{re.escape(column)}\b", sql):
            return False
    return True


def _extract_sqlite_path(backend_url: str) -> str:
    if backend_url == "sqlite:///:memory:":
        return ":memory:"
    if backend_url.startswith("sqlite:///"):
        # sqlite:////abs/path -> /abs/path, sqlite:///abs/path -> /abs/path
        remainder = backend_url[len("sqlite://") :]
        if remainder.startswith("//"):
            return remainder[1:]
        return remainder
    if backend_url.startswith("sqlite://"):
        return backend_url[len("sqlite://") :]
    return backend_url


def create_repository(
    backend_url: Optional[str] = None,
    *,
    initialize: bool = True,
    read_only: bool = False,
) -> SQLiteTaskRepository:
    """Instantiate a task repository for `backend_url`, defaulting to SQLite.

    Supported URLs:
    - None / empty string: SQLiteTaskRepository using DATABASE_PATH or default project DB.
    - `sqlite:///path/to/db.sqlite` or plain filesystem path: SQLiteTaskRepository.
    - `postgresql://...` / `postgres://...`: raises NotImplementedError with schema guidance
      until an async/sync PostgreSQL driver adapter is wired in.
    """
    if not backend_url or not backend_url.strip():
        return SQLiteTaskRepository(db_path=None, initialize=initialize, read_only=read_only)

    url = backend_url.strip()
    if "://" not in url:
        return SQLiteTaskRepository(db_path=url, initialize=initialize, read_only=read_only)

    parsed = urlparse(url)
    scheme = parsed.scheme.lower()
    if scheme == "sqlite":
        db_path = _extract_sqlite_path(url)
        return SQLiteTaskRepository(db_path=db_path, initialize=initialize, read_only=read_only)

    if scheme in {"postgresql", "postgres", "postgresql+psycopg", "postgresql+asyncpg"}:
        raise NotImplementedError(
            "PostgreSQL runtime repository adapter is not yet enabled; "
            "apply repositories.postgres_schema.render_postgres_ddl() to initialize schema "
            "or pass a sqlite:/// URL."
        )

    raise ValueError(f"Unsupported repository backend URL scheme: {scheme!r}")
