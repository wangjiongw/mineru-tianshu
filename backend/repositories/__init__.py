"""Repository abstraction package for MinerU Tianshu."""

from repositories.base import (
    MergeRepositoryProtocol,
    QueueCoordinatorProtocol,
    TaskRepositoryProtocol,
)
from repositories.batch_repo import BatchRepository
from repositories.postgres_schema import (
    CATALOG_TOOLS_REQUIRED_COLUMNS,
    POSTGRES_BATCHES_DDL,
    POSTGRES_CATALOG_TOOLS_VIEW_DDL,
    POSTGRES_INDEX_STATEMENTS,
    POSTGRES_SCHEMA_STATEMENTS,
    POSTGRES_TASKS_DDL,
    create_repository,
    render_postgres_ddl,
    verify_catalog_tools_contract,
)
from repositories.sqlite_adapter import SQLiteTaskRepository

__all__ = [
    "BatchRepository",
    "CATALOG_TOOLS_REQUIRED_COLUMNS",
    "MergeRepositoryProtocol",
    "POSTGRES_BATCHES_DDL",
    "POSTGRES_CATALOG_TOOLS_VIEW_DDL",
    "POSTGRES_INDEX_STATEMENTS",
    "POSTGRES_SCHEMA_STATEMENTS",
    "POSTGRES_TASKS_DDL",
    "QueueCoordinatorProtocol",
    "SQLiteTaskRepository",
    "TaskRepositoryProtocol",
    "create_repository",
    "render_postgres_ddl",
    "verify_catalog_tools_contract",
]
