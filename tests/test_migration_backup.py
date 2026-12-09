"""Verified online backup before schema migrations (issue #30).

All tests run on temporary SQLite fixtures (v1, v2, v3); no real database is opened. Every fixture is
upgraded by the real code to the current schema (v4, issue #31). The v4 migration itself is validated
row by row in ``tests/test_review_migration.py``.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

import pytest

from db import migration_backup as mb
from db import store

PROJECT_ROOT = Path(__file__).resolve().parents[1]


# --------------------------------------------------------------------------------------- fixtures
def _make_v1(path: Path) -> None:
    """A genuine v1 database (rollback-journal mode, as written by early Quaero), with legacy rows."""
    c = sqlite3.connect(path)
    for stmt in store._DDL.split(";"):
        s = stmt.strip()
        if s and not s.upper().startswith("PRAGMA"):
            c.execute(s)
    c.execute("INSERT INTO schema_version VALUES (1, '2026-01-01T00:00:00')")
    c.execute("INSERT INTO projects VALUES ('p', '/x', '2026-01-01')")
    c.execute(
        "INSERT INTO runs(run_id, project_name, status, created_at) VALUES ('r1','p','COMPLETED','2026-01-01')"
    )
    c.execute(
        "INSERT INTO marts(project_name, mart_name, registered_at) VALUES ('p','m','2026-01-01')"
    )
    c.commit()
    c.close()


def _make_v2(path: Path) -> None:
    """v1 plus the v2 tables, stamped 2, with Human Review evidence rows (no snapshot column yet)."""
    _make_v1(path)
    c = sqlite3.connect(path)
    store._apply_migration_v2(c)
    c.execute("INSERT INTO schema_version VALUES (2, '2026-02-01T00:00:00')")
    _insert_review_evidence(c, with_snapshot=False)
    c.commit()
    c.close()


def _make_v3(path: Path) -> None:
    """A v3 database as v0.9.0 writes it (v1-v3 DDL only, WAL mode), with legacy and Human Review rows."""
    c = sqlite3.connect(path)
    for stmt in store._DDL.split(";"):
        s = stmt.strip()
        if s and not s.upper().startswith("PRAGMA"):
            c.execute(s)
    store._apply_migration_v2(c)
    store._apply_migration_v3(c)
    c.execute("INSERT INTO schema_version VALUES (3, '2026-03-01T00:00:00')")
    c.commit()
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("INSERT INTO projects VALUES ('p', '/x', '2026-01-01')")
    c.execute(
        "INSERT INTO runs(run_id, project_name, status, created_at) VALUES ('r1','p','COMPLETED','2026-01-01')"
    )
    _insert_review_evidence(c, with_snapshot=True)
    c.commit()
    c.close()


def _insert_review_evidence(c: sqlite3.Connection, *, with_snapshot: bool) -> None:
    c.execute(
        "INSERT INTO run_artifacts(project, run_id, writer, artifact, path, sha256, size, recorded_at) "
        "VALUES ('p','r1','api','anomaly_report','m/a.json','ab',10,'2026-02-01')"
    )
    cols = "project, run_id, kind, ref, rule_id, original_json, artifact_sha256, created_at, updated_at"
    vals = "'p','r1','anomaly','a1','R1','{\"v\":1}','ab','2026-02-01','2026-02-01'"
    if with_snapshot:
        cols += ", snapshot_sha256"
        vals += ", 'snap'"
    c.execute(f"INSERT INTO review_items({cols}) VALUES ({vals})")
    c.execute(
        "INSERT INTO review_events(item_id, from_status, to_status, reviewer, reason, client_request_id, at) "
        "VALUES (1,'REVIEW_REQUIRED','CORRECTED','matteo','fix','req-1','2026-02-02')"
    )
    c.execute(
        "INSERT INTO review_corrections(item_id, event_id, payload_json, created_at) "
        "VALUES (1, 1, '{\"v\":2}', '2026-02-02')"
    )
    c.execute("UPDATE review_items SET status='CORRECTED' WHERE id=1")


FIXTURES = {1: _make_v1, 2: _make_v2, 3: _make_v3}


def _source(tmp_path: Path, version: int, request) -> Path:
    """Build a fixture of ``version``; every one of them needs the upgrade to the current v4."""
    db = tmp_path / "data" / "quaero.db"
    db.parent.mkdir()
    FIXTURES[version](db)
    return db


# --------------------------------------------------------------------------------------- helpers
def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _version(path: Path) -> int:
    with closing(sqlite3.connect(path)) as c:
        return mb.schema_version_of(c)


def _all_rows(path: Path, tables: list[str] | None = None) -> dict[str, list[tuple]]:
    c = sqlite3.connect(path)
    try:
        names = tables or [
            r[0]
            for r in c.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
        ]
        return {t: c.execute(f'SELECT * FROM "{t}" ORDER BY rowid').fetchall() for t in names}
    finally:
        c.close()


def _columns(path: Path, table: str) -> list[str]:
    with closing(sqlite3.connect(path)) as c:
        return [r[1] for r in c.execute(f'PRAGMA table_info("{table}")')]


def _backup_files(db: Path) -> list[str]:
    d = db.parent / mb.BACKUP_DIR_NAME
    return sorted(p.name for p in d.iterdir()) if d.is_dir() else []


# --------------------------------------------------------------------------------------- no backup needed
def test_fresh_database_creates_no_backup(tmp_path):
    db = tmp_path / "quaero.db"
    assert store.init_db(db) is None
    assert _backup_files(db) == []
    assert _version(db) == store._SCHEMA_VERSION


def test_current_database_creates_no_backup(tmp_path):
    db = tmp_path / "quaero.db"
    assert store.init_db(db) is None  # fresh: created at the current version
    assert store.init_db(db) is None
    assert store.init_db(db) is None
    assert _backup_files(db) == []
    assert _version(db) == store._SCHEMA_VERSION == 4


# --------------------------------------------------------------------------------------- successful upgrade
@pytest.mark.parametrize("version", [1, 2, 3])
def test_upgrade_creates_exactly_one_verified_backup_then_migrates(tmp_path, request, version):
    db = _source(tmp_path, version, request)
    rows_before = _all_rows(db)

    record = store.init_db(db)

    assert record is not None
    assert record.from_version == version
    assert _backup_files(db) == sorted([record.path.name, record.manifest_path.name])
    assert record.path.name.startswith(f"quaero-v{version}-") and record.path.suffix == ".db"
    # manifest matches the published file
    manifest = json.loads(record.manifest_path.read_text(encoding="utf-8"))
    assert manifest["sha256"] == _sha(record.path) == record.sha256
    assert manifest["from_version"] == version
    assert manifest["to_version"] == store._SCHEMA_VERSION
    assert manifest["table_row_counts"] == {t: len(r) for t, r in rows_before.items()}
    assert "/" not in manifest["backup_file"] and "\\" not in manifest["backup_file"]
    # the backup is the pre-migration state, row for row
    assert _version(record.path) == version
    assert mb.list_verified_backups(record.path.parent) == [record.path]
    assert _all_rows(record.path) == rows_before
    # the database migrated, without touching existing rows or Human Review evidence
    assert _version(db) == store._SCHEMA_VERSION
    after = _all_rows(db, list(rows_before))
    for table, rows in rows_before.items():
        if table == "schema_version":
            assert after[table][: len(rows)] == rows
            continue
        # migrations only append nullable columns (v3: review_items.snapshot_sha256; v4: runs owner
        # columns and review_events.semantics_version): NULL for existing rows, never backfilled
        width = len(_columns(record.path, table))
        assert [r[:width] for r in after[table]] == rows, table
        assert all(v is None for r in after[table] for v in r[width:]), table
    # a second start is a no-op: still exactly one backup
    assert store.init_db(db) is None
    assert len(_backup_files(db)) == 2


# --------------------------------------------------------------------------------------- failures abort
def _make_backup_dir_a_file(db: Path, monkeypatch) -> None:
    (db.parent / mb.BACKUP_DIR_NAME).write_text("not a directory")


def _disk_full(db: Path, monkeypatch) -> None:
    def full(source, target):
        raise sqlite3.OperationalError("database or disk is full")

    monkeypatch.setattr(mb, "_copy_snapshot", full)


def _integrity_fails(db: Path, monkeypatch) -> None:
    monkeypatch.setattr(mb, "_integrity_check", lambda conn: ["*** in database main *** corrupt"])


def _fk_fails(db: Path, monkeypatch) -> None:
    monkeypatch.setattr(mb, "_foreign_key_check", lambda conn: [("runs", 1, "projects", 0)])


def _row_count_mismatch(db: Path, monkeypatch) -> None:
    def counts(conn):
        result = mb.table_row_counts(conn)
        result["projects"] += 1
        return result

    monkeypatch.setattr(mb, "_backup_row_counts", counts)


def _hash_fails(db: Path, monkeypatch) -> None:
    def broken(path):
        raise OSError(5, "Input/output error")

    monkeypatch.setattr(mb, "_sha256_file", broken)


def _manifest_write_fails(db: Path, monkeypatch) -> None:
    def broken(path, doc):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(mb, "_write_manifest", broken)


def _backup_publish_fails(db: Path, monkeypatch) -> None:
    def broken(src, dst):
        raise PermissionError(13, "Access is denied")

    monkeypatch.setattr(mb, "_publish", broken)


FAILURES = {
    "backup_dir_unwritable": _make_backup_dir_a_file,
    "backup_copy_failed": _disk_full,
    "integrity_check_failed": _integrity_fails,
    "foreign_key_check_failed": _fk_fails,
    "row_count_mismatch": _row_count_mismatch,
    "backup_hash_failed": _hash_fails,
    "manifest_write_failed": _manifest_write_fails,
    "backup_publish_failed": _backup_publish_fails,
}
# I/O failures: the original OSError must be chained as __cause__.
IO_FAILURES = {
    "backup_dir_unwritable",
    "backup_copy_failed",
    "backup_hash_failed",
    "manifest_write_failed",
    "backup_publish_failed",
}


@pytest.mark.parametrize("reason", list(FAILURES))
@pytest.mark.parametrize("version", [1, 2, 3])
def test_failed_backup_aborts_migration_and_leaves_database_byte_identical(
    tmp_path, request, monkeypatch, version, reason
):
    db = _source(tmp_path, version, request)
    FAILURES[reason](db, monkeypatch)
    sha_before = _sha(db)
    side_files_before = sorted(p.name for p in db.parent.iterdir())

    with pytest.raises(store.MigrationBackupError) as info:
        store.init_db(db)

    assert info.value.code == store.MIGRATION_BACKUP_FAILED == "MIGRATION_BACKUP_FAILED"
    assert info.value.reason == reason
    if reason in IO_FAILURES:
        assert isinstance(info.value.__cause__, (OSError, sqlite3.Error))
    # no paths in the message: it is meant for /health later (issue #36)
    assert str(db.parent) not in str(info.value)
    assert _sha(db) == sha_before
    # no -wal/-shm/-journal left next to the database (an empty backups/ directory may now exist)
    after = sorted(p.name for p in db.parent.iterdir() if p.name != mb.BACKUP_DIR_NAME)
    assert after == [n for n in side_files_before if n != mb.BACKUP_DIR_NAME]
    assert _version(db) == version
    # nothing published, no temporary files left
    assert _backup_files(db) == []


@pytest.mark.skipif(
    os.name == "nt", reason="POSIX directory permissions; Windows uses the file case"
)
def test_read_only_backup_directory_aborts_migration(tmp_path):
    if hasattr(os, "geteuid") and os.geteuid() == 0:
        pytest.skip("root ignores directory permissions")
    db = tmp_path / "data" / "quaero.db"
    db.parent.mkdir()
    _make_v2(db)
    backups = db.parent / mb.BACKUP_DIR_NAME
    backups.mkdir()
    backups.chmod(0o500)
    sha_before = _sha(db)
    try:
        with pytest.raises(store.MigrationBackupError) as info:
            store.init_db(db)
    finally:
        backups.chmod(0o700)
    assert info.value.reason == "backup_copy_failed"
    assert _sha(db) == sha_before and _version(db) == 2
    assert list(backups.iterdir()) == []


def test_published_backups_are_never_deleted(tmp_path, monkeypatch):
    """A later failure must not remove an earlier verified backup."""
    db = tmp_path / "data" / "quaero.db"
    db.parent.mkdir()
    _make_v2(db)
    first = store.init_db(db)
    assert first is not None
    # harness only: a fictitious v5 target with no v5 DDL, to force a second upgrade attempt
    monkeypatch.setattr(store, "_SCHEMA_VERSION", 5)
    _integrity_fails(db, monkeypatch)
    with pytest.raises(store.MigrationBackupError):
        store.init_db(db)
    assert _backup_files(db) == sorted([first.path.name, first.manifest_path.name])
    assert _sha(first.path) == first.sha256


@pytest.mark.parametrize("version", [1, 2, 3])
def test_manifest_publish_failure_keeps_the_published_backup_and_aborts(
    tmp_path, request, monkeypatch, version
):
    """The two renames are not atomic as a pair: a failure between them must not lose the backup."""
    db = _source(tmp_path, version, request)
    sha_before = _sha(db)
    calls: list[str] = []
    original = mb._publish

    def second_rename_fails(src, dst):
        calls.append(Path(dst).name)
        if len(calls) == 2:
            raise OSError(5, "Input/output error")
        original(src, dst)

    monkeypatch.setattr(mb, "_publish", second_rename_fails)
    with pytest.raises(store.MigrationBackupError) as info:
        store.init_db(db)

    assert info.value.code == store.MIGRATION_BACKUP_FAILED
    assert info.value.reason == "manifest_publish_failed"
    assert isinstance(info.value.__cause__, OSError)
    # migration not executed, database untouched
    assert _sha(db) == sha_before and _version(db) == version
    # the verified backup stays published; its manifest stays as .json.partial with the right hash
    backup_dir = db.parent / mb.BACKUP_DIR_NAME
    published = sorted(backup_dir.glob("quaero-v*.db"))
    assert [p.name for p in published] == [calls[0]]
    pending = published[0].with_suffix(".json.partial")
    assert _backup_files(db) == sorted([published[0].name, pending.name])
    assert json.loads(pending.read_text(encoding="utf-8"))["sha256"] == _sha(published[0])
    # without its published manifest it is not listed as a valid backup
    assert mb.list_verified_backups(backup_dir) == []

    # the next start (rename works again) publishes a new verified backup and keeps the earlier file
    monkeypatch.setattr(mb, "_publish", original)
    record = store.init_db(db)
    assert record is not None and record.path != published[0]
    assert mb.list_verified_backups(backup_dir) == [record.path]
    assert published[0].exists() and pending.exists()


def test_stale_partial_files_are_never_taken_for_valid_backups(tmp_path):
    """.partial files left by an interrupted process are ignored, never reused and never overwritten."""
    db = tmp_path / "data" / "quaero.db"
    db.parent.mkdir()
    _make_v2(db)
    backup_dir = db.parent / mb.BACKUP_DIR_NAME
    backup_dir.mkdir()
    stale_db = backup_dir / "quaero-v2-20200101T000000000000Z.db.partial"
    stale_db.write_bytes(b"interrupted copy, not a database")
    stale_manifest = backup_dir / "quaero-v2-20200101T000000000000Z.json.partial"
    stale_manifest.write_text(
        json.dumps(
            {
                "backup_file": "quaero-v2-20200101T000000000000Z.db",
                "sha256": _sha(stale_db),
                "size_bytes": stale_db.stat().st_size,
            }
        ),
        encoding="utf-8",
    )
    stale = {p: p.read_bytes() for p in (stale_db, stale_manifest)}
    assert mb.list_verified_backups(backup_dir) == []

    record = store.init_db(db)

    assert record is not None and record.path.suffix == ".db"
    assert mb.list_verified_backups(backup_dir) == [record.path]
    assert {p: p.read_bytes() for p in stale} == stale  # untouched
    assert _version(db) == 4


def test_partial_with_the_same_name_is_never_overwritten(tmp_path):
    """A leftover .partial with the exact name of the new backup aborts instead of being reused."""
    db = tmp_path / "data" / "quaero.db"
    db.parent.mkdir()
    _make_v2(db)
    now = datetime(2026, 12, 9, 3, 0, 0, tzinfo=timezone.utc)
    backup_dir = db.parent / mb.BACKUP_DIR_NAME
    backup_dir.mkdir()
    leftover = backup_dir / f"quaero-v2-{now.strftime('%Y%m%dT%H%M%S%fZ')}.db.partial"
    leftover.write_bytes(b"leftover")
    sha_before = _sha(db)

    with pytest.raises(mb.MigrationBackupError) as info:
        mb.create_verified_backup(db, from_version=2, to_version=3, now=now)

    assert info.value.reason == "backup_name_collision"
    assert leftover.read_bytes() == b"leftover"
    assert _sha(db) == sha_before
    assert mb.list_verified_backups(backup_dir) == []


# --------------------------------------------------------------------------------------- concurrency
_WRITER_PROBE = """
import sqlite3, sys
c = sqlite3.connect(sys.argv[1], timeout=0)
try:
    c.execute("INSERT INTO projects VALUES ('intruder', '/y', '2026-03-01')")
    c.commit()
    print("written")
except sqlite3.OperationalError as exc:
    print("locked" if "locked" in str(exc) or "busy" in str(exc) else f"error: {exc}")
"""


@pytest.mark.parametrize("version", [2, 3])
def test_other_process_cannot_write_while_backup_runs(tmp_path, request, monkeypatch, version):
    """The write lock is taken before the snapshot: another process cannot commit in between."""
    db = _source(tmp_path, version, request)
    rows_before = _all_rows(db)
    probe: list[str] = []
    original = mb._copy_snapshot

    def copy_with_probe(source, target):
        out = subprocess.run(
            [sys.executable, "-c", _WRITER_PROBE, str(db)],
            capture_output=True,
            text=True,
            timeout=60,
            check=True,
        )
        probe.append(out.stdout.strip())
        original(source, target)

    monkeypatch.setattr(mb, "_copy_snapshot", copy_with_probe)
    record = store.init_db(db)

    assert probe == ["locked"]
    assert record is not None and _all_rows(record.path) == rows_before
    assert ("intruder",) not in {r[:1] for r in _all_rows(db, ["projects"])["projects"]}


def test_parallel_init_db_in_threads_migrates_and_backs_up_once(tmp_path, monkeypatch):
    db = tmp_path / "data" / "quaero.db"
    db.parent.mkdir()
    _make_v2(db)
    original = mb._copy_snapshot

    def slow_copy(source, target):
        time.sleep(0.5)  # widen the window in which the second caller arrives
        original(source, target)

    monkeypatch.setattr(mb, "_copy_snapshot", slow_copy)
    barrier = threading.Barrier(2)
    results: list[object] = []

    def worker():
        barrier.wait()
        try:
            results.append(store.init_db(db))
        except Exception as exc:  # pragma: no cover - reported by the assertion below
            results.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(30)

    assert not any(isinstance(r, Exception) for r in results), results
    assert sum(r is not None for r in results) == 1
    assert len(_backup_files(db)) == 2
    with closing(sqlite3.connect(db)) as c:
        assert c.execute("SELECT COUNT(*) FROM schema_version WHERE version = 4").fetchone()[0] == 1


_INIT_IN_PROCESS = """
import sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from db import store
record = store.init_db(Path(sys.argv[2]))
print("backup" if record else "none")
"""


def test_parallel_init_db_in_processes_migrates_and_backs_up_once(tmp_path):
    db = tmp_path / "data" / "quaero.db"
    db.parent.mkdir()
    _make_v2(db)
    env = {k: v for k, v in os.environ.items() if k != "QUAERO_DB_PATH"}
    procs = [
        subprocess.Popen(
            [sys.executable, "-c", _INIT_IN_PROCESS, str(PROJECT_ROOT), str(db)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        for _ in range(3)
    ]
    outputs = [p.communicate(timeout=120) for p in procs]
    assert all(p.returncode == 0 for p in procs), outputs
    assert sorted(o[0].strip() for o in outputs) == ["backup", "none", "none"]
    assert len(_backup_files(db)) == 2
    assert _version(db) == 4


def test_snapshot_guard_detects_a_commit_when_the_lock_contract_is_broken(tmp_path, monkeypatch):
    """Without the caller's write lock a concurrent commit is detected and nothing is published."""
    db = tmp_path / "data" / "quaero.db"
    db.parent.mkdir()
    _make_v2(db)
    original = mb._copy_snapshot

    def copy_then_commit(source, target):
        original(source, target)
        with closing(sqlite3.connect(db)) as other:
            other.execute("INSERT INTO projects VALUES ('late', '/z', '2026-03-01')")
            other.commit()

    monkeypatch.setattr(mb, "_copy_snapshot", copy_then_commit)
    with pytest.raises(mb.MigrationBackupError) as info:
        # deliberately called without holding BEGIN IMMEDIATE
        mb.create_verified_backup(db, from_version=2, to_version=3)
    assert info.value.reason == "source_changed_during_backup"
    assert _backup_files(db) == []


# --------------------------------------------------------------------------------------- restore
@pytest.mark.parametrize("version", [2, 3])
def test_backup_restores_with_identical_rows_following_the_manual_procedure(
    tmp_path, request, version
):
    db = _source(tmp_path, version, request)
    rows_before = _all_rows(db)
    record = store.init_db(db)
    assert record is not None

    # Leave the migrated database with live WAL/SHM files, as a crashed or running app could.
    keep_open = sqlite3.connect(db)
    keep_open.execute("PRAGMA journal_mode=WAL")
    keep_open.execute("INSERT INTO projects VALUES ('after', '/w', '2026-04-01')")
    keep_open.commit()
    wal_files = [db.with_name(db.name + s) for s in ("-wal", "-shm")]
    assert all(p.exists() for p in wal_files)
    # Procedure step 2 needs every process stopped: close the last connection without checkpointing.
    keep_open.close()

    # Step 2: preserve the current state (database + any WAL/SHM) before touching it.
    preserved = db.parent / "pre-restore"
    preserved.mkdir()
    for p in (db, *wal_files):
        if p.exists():
            shutil.copy2(p, preserved / p.name)
    # Step 3: verify the backup against its manifest.
    manifest = json.loads(record.manifest_path.read_text(encoding="utf-8"))
    assert _sha(record.path) == manifest["sha256"]
    # Steps 4-5: remove WAL/SHM, then put the backup in place.
    for p in wal_files:
        p.unlink(missing_ok=True)
    shutil.copy2(record.path, db)

    # Step 6: verify.
    with closing(sqlite3.connect(db)) as c:
        assert c.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        mode = c.execute("PRAGMA journal_mode").fetchone()[0]
    assert _version(db) == version
    assert _all_rows(db) == rows_before
    if version == 3:
        assert mode == "wal"  # a WAL-mode source restores as a WAL-mode database
    # the preserved copy still holds the post-migration state
    assert (preserved / db.name).exists()
