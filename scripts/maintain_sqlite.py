#!/usr/bin/env python3
"""Inspect SQLite storage, run WAL checkpoints, compact legacy task payloads, or prune legacy result locks."""

import argparse
import json
import re
import shutil
import sqlite3
import sys
from pathlib import Path
from typing import Optional

ROOT = Path(__file__).resolve().parents[1]
BACKEND = ROOT / "backend"
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))

from task_db import TaskDB

_LEGACY_LOCK_RE = re.compile(r"^[0-9a-f]{64}$")


def _open_readonly(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=30.0)
    conn.row_factory = sqlite3.Row
    return conn


def _sample_data_payloads(conn: sqlite3.Connection, sample_size: int = 100) -> dict:
    """Inspect newest and oldest task payloads using idx_created_at without full-table scan."""
    result = {}
    for label, order in (("newest", "DESC"), ("oldest", "ASC")):
        rows = conn.execute(
            f"""
            SELECT task_id, status, length(data) AS data_len, substr(data, 1, 256) AS data_head, created_at
            FROM tasks
            ORDER BY created_at {order}
            LIMIT ?
            """,
            (sample_size,),
        ).fetchall()
        lengths = [int(r["data_len"] or 0) for r in rows]
        legacy_hits = sum(
            1
            for r in rows
            if r["data_head"]
            and ('"schema_version": 1' in r["data_head"] or '"json_content"' in r["data_head"] or int(r["data_len"] or 0) > 8192)
        )
        result[label] = {
            "count": len(rows),
            "avg_data_bytes": round(sum(lengths) / len(lengths), 1) if lengths else 0.0,
            "max_data_bytes": max(lengths) if lengths else 0,
            "legacy_inline_samples": legacy_hits,
            "first_created_at": rows[0]["created_at"] if rows else None,
            "last_created_at": rows[-1]["created_at"] if rows else None,
        }
    return result


def inspect_sqlite(db_path: str, sample_size: int = 100) -> dict:
    resolved = Path(db_path).resolve()
    db = TaskDB(str(resolved), initialize=False, read_only=True)
    storage = db.storage_health()
    conn = _open_readonly(resolved)
    try:
        status_counts = {
            row["status"]: int(row["cnt"])
            for row in conn.execute("SELECT status, COUNT(*) AS cnt FROM tasks GROUP BY status").fetchall()
        }
        parent_counts = {
            row["status"]: int(row["cnt"])
            for row in conn.execute("SELECT status, COUNT(*) AS cnt FROM tasks WHERE is_parent = 1 GROUP BY status").fetchall()
        }
        samples = _sample_data_payloads(conn, sample_size=sample_size)
    finally:
        conn.close()

    wal_path = Path(f"{resolved}-wal")
    shm_path = Path(f"{resolved}-shm")
    disk = shutil.disk_usage(resolved.parent)
    db_bytes = resolved.stat().st_size if resolved.exists() else 0
    return {
        "db_path": str(resolved),
        "db_bytes": db_bytes,
        "db_gib": round(db_bytes / (1024**3), 3),
        "wal_bytes": wal_path.stat().st_size if wal_path.exists() else 0,
        "shm_bytes": shm_path.stat().st_size if shm_path.exists() else 0,
        "partition_free_gib": round(disk.free / (1024**3), 2),
        "storage": storage,
        "status_counts": status_counts,
        "parent_status_counts": parent_counts,
        "payload_samples": samples,
    }


def _compact_payload(raw_data: Optional[str], result_path: Optional[str]) -> Optional[str]:
    """Convert legacy inline schema v1 task data into compact v2 pointer when on-disk output exists."""
    if not raw_data:
        return None
    try:
        payload = json.loads(raw_data)
    except Exception:
        return None
    if not isinstance(payload, dict):
        return None
    if payload.get("schema_version") == 2 and "markdown" not in payload and "json_content" not in payload:
        return None
    if not result_path or result_path == "CLEARED":
        return None
    out_dir = Path(result_path)
    if not out_dir.is_dir():
        return None
    has_markdown = any((out_dir / name).is_file() for name in ("full.md", "result.md"))
    if not has_markdown:
        return None
    compact = {
        "schema_version": 2,
        "storage": "filesystem",
        "pdf_path": payload.get("pdf_path"),
        "markdown_file": payload.get("markdown_file"),
        "metrics": payload.get("metrics") or {},
    }
    return json.dumps(compact, ensure_ascii=False)


def compact_legacy_data(
    db_path: str,
    *,
    apply: bool = False,
    expect_services_stopped: bool = False,
    batch_size: int = 500,
    max_rows: int = 10000,
    min_bytes: int = 4096,
    vacuum: bool = False,
) -> dict:
    resolved = Path(db_path).resolve()
    if apply and not expect_services_stopped:
        raise ValueError("compact --apply requires --expect-services-stopped")
    if vacuum and not apply:
        raise ValueError("--vacuum requires --apply")

    db_bytes = resolved.stat().st_size if resolved.exists() else 0
    free_bytes = shutil.disk_usage(resolved.parent).free
    if vacuum and free_bytes < int(db_bytes * 1.1):
        raise RuntimeError(
            f"Insufficient free space for VACUUM: free={free_bytes} bytes < required={int(db_bytes * 1.1)} bytes"
        )

    conn = (
        sqlite3.connect(str(resolved), timeout=60.0)
        if apply
        else _open_readonly(resolved)
    )
    conn.row_factory = sqlite3.Row
    scanned = 0
    eligible = 0
    compacted = 0
    skipped_missing_output = 0
    estimated_bytes_saved = 0
    last_rowid = 0

    try:
        while scanned < max_rows:
            step = min(batch_size, max_rows - scanned)
            rows = conn.execute(
                """
                SELECT rowid, task_id, result_path, data, length(data) AS data_len
                FROM tasks
                WHERE rowid > ?
                  AND status = 'completed'
                  AND data IS NOT NULL
                  AND length(data) >= ?
                ORDER BY rowid ASC
                LIMIT ?
                """,
                (last_rowid, min_bytes, step),
            ).fetchall()
            if not rows:
                break
            updates = []
            for row in rows:
                scanned += 1
                last_rowid = int(row["rowid"])
                new_data = _compact_payload(row["data"], row["result_path"])
                if new_data is None:
                    skipped_missing_output += 1
                    continue
                saved = max(int(row["data_len"] or 0) - len(new_data.encode("utf-8")), 0)
                if saved <= 0:
                    continue
                eligible += 1
                estimated_bytes_saved += saved
                if apply:
                    updates.append((new_data, row["task_id"]))
            if apply and updates:
                conn.executemany("UPDATE tasks SET data = ? WHERE task_id = ?", updates)
                conn.commit()
                compacted += len(updates)

        vacuumed = False
        if apply and vacuum and compacted > 0:
            conn.execute("VACUUM")
            conn.commit()
            vacuumed = True
    finally:
        conn.close()

    after_bytes = resolved.stat().st_size if resolved.exists() else 0
    return {
        "db_path": str(resolved),
        "applied": apply,
        "scanned": scanned,
        "eligible": eligible,
        "compacted": compacted,
        "skipped_missing_or_already_compact": skipped_missing_output,
        "estimated_bytes_saved": estimated_bytes_saved,
        "db_bytes_before": db_bytes,
        "db_bytes_after": after_bytes,
        "vacuumed": vacuumed,
    }


def prune_result_locks(
    storage_dir: str,
    *,
    apply: bool = False,
    expect_services_stopped: bool = False,
) -> dict:
    """Safely prune 0-byte 64-hex legacy lock files in storage/result_locks while services are stopped."""
    if apply and not expect_services_stopped:
        raise ValueError("prune-result-locks --apply requires --expect-services-stopped")
    locks_dir = Path(storage_dir).resolve() / "result_locks"
    if not locks_dir.is_dir():
        return {
            "locks_dir": str(locks_dir),
            "exists": False,
            "applied": apply,
            "scanned": 0,
            "eligible_legacy_locks": 0,
            "removed": 0,
            "retained": 0,
        }

    scanned = 0
    eligible = 0
    removed = 0
    retained = 0
    for entry in locks_dir.iterdir():
        scanned += 1
        try:
            st = entry.lstat()
        except OSError:
            continue
        is_legacy = entry.is_file() and not entry.is_symlink() and st.st_size == 0 and bool(_LEGACY_LOCK_RE.match(entry.name))
        if not is_legacy:
            retained += 1
            continue
        eligible += 1
        if apply:
            try:
                entry.unlink()
                removed += 1
            except FileNotFoundError:
                pass
    return {
        "locks_dir": str(locks_dir),
        "exists": True,
        "applied": apply,
        "scanned": scanned,
        "eligible_legacy_locks": eligible,
        "removed": removed,
        "retained": retained,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db-path", help="Path to SQLite task database")
    parser.add_argument("--storage-dir", help="Path to instance storage directory (for prune-result-locks)")
    parser.add_argument(
        "action",
        nargs="?",
        choices=["inspect", "checkpoint", "compact", "prune-result-locks"],
        default="inspect",
    )
    parser.add_argument("--mode", choices=["PASSIVE", "FULL", "RESTART", "TRUNCATE"], default="PASSIVE")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--expect-services-stopped", action="store_true")
    parser.add_argument("--sample-size", type=int, default=100)
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--max-rows", type=int, default=10000)
    parser.add_argument("--min-bytes", type=int, default=4096)
    parser.add_argument("--vacuum", action="store_true")
    return parser


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.action == "prune-result-locks":
        if not args.storage_dir:
            parser.error("prune-result-locks requires --storage-dir")
        if args.apply and not args.expect_services_stopped:
            parser.error("prune-result-locks --apply requires --expect-services-stopped")
        report = prune_result_locks(
            args.storage_dir,
            apply=args.apply,
            expect_services_stopped=args.expect_services_stopped,
        )
        print(json.dumps(report, indent=2, ensure_ascii=False))
        return 0

    if not args.db_path:
        parser.error("--db-path is required for inspect, checkpoint, and compact")

    if args.action == "inspect":
        report = inspect_sqlite(args.db_path, sample_size=max(1, args.sample_size))
        print(json.dumps(report, indent=2, ensure_ascii=False))
        return 0

    if args.action == "compact":
        if args.apply and not args.expect_services_stopped:
            parser.error("compact --apply requires --expect-services-stopped")
        if args.vacuum and not args.apply:
            parser.error("--vacuum requires --apply")
        report = compact_legacy_data(
            args.db_path,
            apply=args.apply,
            expect_services_stopped=args.expect_services_stopped,
            batch_size=max(1, args.batch_size),
            max_rows=max(1, args.max_rows),
            min_bytes=max(0, args.min_bytes),
            vacuum=args.vacuum,
        )
        print(json.dumps(report, indent=2, ensure_ascii=False))
        return 0

    # checkpoint (legacy compatible path)
    db = TaskDB(args.db_path, initialize=False, read_only=not bool(args.apply))
    report = {"storage": db.storage_health(), "applied": False}
    if not args.apply:
        report["planned_checkpoint"] = args.mode
    else:
        if args.mode == "TRUNCATE" and not args.expect_services_stopped:
            parser.error("TRUNCATE requires --expect-services-stopped")
        report["checkpoint"] = db.checkpoint_wal(args.mode)
        report["applied"] = True
        report["storage_after"] = db.storage_health()
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
