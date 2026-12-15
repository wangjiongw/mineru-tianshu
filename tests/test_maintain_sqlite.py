import json
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
SCRIPTS = REPO / "scripts"
BACKEND = REPO / "backend"
for p in (SCRIPTS, BACKEND):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

import maintain_sqlite
from task_db import TaskDB


def _seed_db(tmp_path: Path):
    db_path = tmp_path / "tasks.db"
    db = TaskDB(str(db_path))

    out_ok = tmp_path / "out_ok"
    out_ok.mkdir()
    (out_ok / "full.md").write_text("# hello world", encoding="utf-8")

    t_legacy_ok = db.create_task("legacy_ok.pdf", str(tmp_path / "legacy_ok.pdf"))["task_id"]
    t_legacy_missing = db.create_task("legacy_missing.pdf", str(tmp_path / "legacy_missing.pdf"))["task_id"]
    t_compact = db.create_task("compact.pdf", str(tmp_path / "compact.pdf"))["task_id"]

    big_legacy = json.dumps(
        {
            "schema_version": 1,
            "pdf_path": str(out_ok / "legacy_ok.pdf"),
            "markdown_file": "full.md",
            "markdown": "x" * 12000,
            "json_content": [{"text": "y" * 6000}],
            "metrics": {"page_count": 10},
        }
    )
    compact_v2 = json.dumps(
        {
            "schema_version": 2,
            "storage": "filesystem",
            "pdf_path": str(out_ok / "compact.pdf"),
            "markdown_file": "full.md",
            "metrics": {"page_count": 2},
        }
    )

    with db.get_cursor() as cursor:
        cursor.execute(
            "UPDATE tasks SET status='completed', result_path=?, data=? WHERE task_id=?",
            (str(out_ok), big_legacy, t_legacy_ok),
        )
        cursor.execute(
            "UPDATE tasks SET status='completed', result_path=?, data=? WHERE task_id=?",
            (str(tmp_path / "nonexistent_dir"), big_legacy, t_legacy_missing),
        )
        cursor.execute(
            "UPDATE tasks SET status='completed', result_path=?, data=? WHERE task_id=?",
            (str(out_ok), compact_v2, t_compact),
        )

    return db_path, db, t_legacy_ok, t_legacy_missing, t_compact


def test_inspect_reports_storage_counts_and_payload_samples(tmp_path):
    db_path, _db, *_ = _seed_db(tmp_path)
    report = maintain_sqlite.inspect_sqlite(str(db_path), sample_size=10)
    assert report["status_counts"]["completed"] == 3
    assert report["payload_samples"]["newest"]["count"] == 3
    assert report["payload_samples"]["newest"]["legacy_inline_samples"] == 2
    assert report["db_bytes"] > 0


def test_compact_dry_run_and_apply_only_compacts_verified_outputs(tmp_path):
    db_path, db, t_legacy_ok, t_legacy_missing, _t_compact = _seed_db(tmp_path)

    with pytest.raises(ValueError, match="expect-services-stopped"):
        maintain_sqlite.compact_legacy_data(str(db_path), apply=True, expect_services_stopped=False)

    dry = maintain_sqlite.compact_legacy_data(str(db_path), apply=False, min_bytes=1024)
    assert dry["applied"] is False
    assert dry["eligible"] == 1
    assert dry["compacted"] == 0
    assert dry["skipped_missing_or_already_compact"] == 1
    assert dry["estimated_bytes_saved"] > 10000

    applied = maintain_sqlite.compact_legacy_data(
        str(db_path), apply=True, expect_services_stopped=True, min_bytes=1024, vacuum=True
    )
    assert applied["applied"] is True
    assert applied["compacted"] == 1
    assert applied["vacuumed"] is True

    ok_payload = json.loads(db.get_task(t_legacy_ok)["data"])
    assert ok_payload["schema_version"] == 2
    assert "markdown" not in ok_payload and "json_content" not in ok_payload
    assert ok_payload["metrics"] == {"page_count": 10}

    # Missing output directory MUST retain legacy payload so no data is lost
    missing_payload = json.loads(db.get_task(t_legacy_missing)["data"])
    assert missing_payload["schema_version"] == 1
    assert "markdown" in missing_payload


def test_prune_result_locks_only_removes_zero_byte_64hex_files(tmp_path):
    storage_dir = tmp_path / "storage"
    locks_dir = storage_dir / "result_locks"
    locks_dir.mkdir(parents=True)

    legacy_a = locks_dir / ("a" * 64)
    legacy_b = locks_dir / ("0123456789abcdef" * 4)
    non_empty = locks_dir / ("b" * 64)
    bucket_file = locks_dir / "bucket_00.lock"

    legacy_a.write_bytes(b"")
    legacy_b.write_bytes(b"")
    non_empty.write_bytes(b"keep")
    bucket_file.write_bytes(b"")

    with pytest.raises(ValueError, match="expect-services-stopped"):
        maintain_sqlite.prune_result_locks(str(storage_dir), apply=True, expect_services_stopped=False)

    dry = maintain_sqlite.prune_result_locks(str(storage_dir), apply=False)
    assert dry["eligible_legacy_locks"] == 2
    assert dry["removed"] == 0
    assert dry["retained"] == 2
    assert legacy_a.exists()

    applied = maintain_sqlite.prune_result_locks(str(storage_dir), apply=True, expect_services_stopped=True)
    assert applied["removed"] == 2
    assert applied["retained"] == 2
    assert not legacy_a.exists()
    assert not legacy_b.exists()
    assert non_empty.exists()
    assert bucket_file.exists()
