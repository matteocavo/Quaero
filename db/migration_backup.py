"""Verified online backup taken before a schema migration (issue #30).

The backup is made with the SQLite online backup API (``sqlite3.Connection.backup``), never a file copy, so
it is safe while the database is in WAL mode. It is published only after every check below has passed:

* ``PRAGMA integrity_check`` returns ``ok`` and ``PRAGMA foreign_key_check`` returns nothing;
* every table has the same row count as the source snapshot, and the same schema version;
* the source did not change while the snapshot and the counts were read (``PRAGMA data_version``).

Concurrency contract: the caller (``db.store.init_db``) already holds the database write lock through
``BEGIN IMMEDIATE`` on its own connection and has not written anything yet. This module reads the source
through a separate read-only connection, so the snapshot it copies is exactly the last committed state, the
state that is about to be migrated, and no other connection or process can commit until the caller releases
the lock. ``PRAGMA data_version`` is checked before and after as a guard against a caller that breaks that
contract.

Any failure raises :class:`MigrationBackupError` with the stable code ``MIGRATION_BACKUP_FAILED``. Temporary
``.partial`` files are removed; the source database is never written; a backup that was already verified and
published is never deleted.
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

MIGRATION_BACKUP_FAILED = "MIGRATION_BACKUP_FAILED"
BACKUP_DIR_NAME = "backups"
MANIFEST_FORMAT = 1

_PARTIAL_SUFFIX = ".partial"
_SIDE_FILES = ("-wal", "-shm", "-journal")


class MigrationBackupError(RuntimeError):
    """The pre-migration backup could not be created or verified; the migration was not executed.

    ``code`` is stable (``MIGRATION_BACKUP_FAILED``) and ``reason`` names the failed step. The message holds
    neither filesystem paths nor SQL, so it can later be shown by ``/health`` (issue #36); the underlying
    exception, if any, is chained as ``__cause__`` for the logs.
    """

    code = MIGRATION_BACKUP_FAILED

    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(f"{MIGRATION_BACKUP_FAILED}: {reason}")


@dataclass(frozen=True)
class BackupRecord:
    """A published, verified backup and its manifest."""

    path: Path
    manifest_path: Path
    sha256: str
    size_bytes: int
    from_version: int
    to_version: int
    table_row_counts: dict[str, int] = field(default_factory=dict)


# --------------------------------------------------------------------------------------- read helpers
def table_row_counts(conn: sqlite3.Connection) -> dict[str, int]:
    """Row count of every table (internal ``sqlite_*`` tables included), keyed by table name."""
    names = [
        r[0]
        for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
    ]
    return {
        name: conn.execute(
            f'SELECT COUNT(*) FROM "{name.replace(chr(34), chr(34) * 2)}"'
        ).fetchone()[0]
        for name in names
    }


def schema_version_of(conn: sqlite3.Connection) -> int:
    """Highest stamped schema version, 0 when the database has never been stamped."""
    has_table = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_version'"
    ).fetchone()
    if not has_table:
        return 0
    return conn.execute("SELECT MAX(version) FROM schema_version").fetchone()[0] or 0


def _data_version(conn: sqlite3.Connection) -> int:
    return conn.execute("PRAGMA data_version").fetchone()[0]


def _integrity_check(conn: sqlite3.Connection) -> list[str]:
    return [r[0] for r in conn.execute("PRAGMA integrity_check")]


def _foreign_key_check(conn: sqlite3.Connection) -> list[tuple]:
    return [tuple(r) for r in conn.execute("PRAGMA foreign_key_check")]


def _copy_snapshot(source: sqlite3.Connection, target: sqlite3.Connection) -> None:
    """Copy the whole database in one step (pages=-1), so the copy is a single consistent snapshot."""
    source.backup(target, pages=-1)


# Separate seam for the backup side of the row-count comparison (used to inject a mismatch in tests).
_backup_row_counts: Callable[[sqlite3.Connection], dict[str, int]] = table_row_counts


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _remove_partial(path: Path) -> None:
    """Remove a temporary ``.partial`` file and its SQLite side files. Never touches anything else."""
    if not path.name.endswith(_PARTIAL_SUFFIX):  # defensive: only temporary files are ever deleted
        return
    for candidate in (path, *(path.with_name(path.name + s) for s in _SIDE_FILES)):
        try:
            candidate.unlink(missing_ok=True)
        except OSError:
            pass


# --------------------------------------------------------------------------------------- main entry
def create_verified_backup(
    db_path: Path, *, from_version: int, to_version: int, now: datetime | None = None
) -> BackupRecord:
    """Back up ``db_path`` to ``backups/quaero-v<from>-<UTC timestamp>.db`` and verify it.

    Precondition: the caller holds the write lock on ``db_path`` (``BEGIN IMMEDIATE``) and has not written.
    Returns the published backup; raises :class:`MigrationBackupError` on any failure.
    """
    db_path = Path(db_path)
    stamp = (now or datetime.now(timezone.utc)).strftime("%Y%m%dT%H%M%S%fZ")
    backup_dir = db_path.parent / BACKUP_DIR_NAME
    final = backup_dir / f"quaero-v{from_version}-{stamp}.db"
    manifest = final.with_suffix(".json")
    partial = final.with_name(final.name + _PARTIAL_SUFFIX)
    manifest_partial = manifest.with_name(manifest.name + _PARTIAL_SUFFIX)

    try:
        backup_dir.mkdir(exist_ok=True)
        if not backup_dir.is_dir():
            raise NotADirectoryError(backup_dir.name)
    except OSError as exc:
        raise MigrationBackupError("backup_dir_unwritable") from exc
    if any(p.exists() for p in (final, manifest, partial, manifest_partial)):
        raise MigrationBackupError("backup_name_collision")

    try:
        # 1. Snapshot + source counts through a read-only connection, guarded by data_version.
        try:
            source = sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=ro", uri=True)
        except sqlite3.Error as exc:
            raise MigrationBackupError("source_unreadable") from exc
        try:
            before = _data_version(source)
            source_version = schema_version_of(source)
            target = sqlite3.connect(str(partial))
            try:
                _copy_snapshot(source, target)
            finally:
                target.close()
            source_counts = table_row_counts(source)
            after = _data_version(source)
        except sqlite3.Error as exc:
            raise MigrationBackupError("backup_copy_failed") from exc
        finally:
            source.close()
        if before != after:
            raise MigrationBackupError("source_changed_during_backup")
        if source_version != from_version:
            raise MigrationBackupError("source_version_mismatch")

        # 2. Verify the copy on its own connection.
        try:
            check = sqlite3.connect(str(partial))
        except sqlite3.Error as exc:
            raise MigrationBackupError("backup_unreadable") from exc
        try:
            if _integrity_check(check) != ["ok"]:
                raise MigrationBackupError("integrity_check_failed")
            if _foreign_key_check(check):
                raise MigrationBackupError("foreign_key_check_failed")
            backup_counts = _backup_row_counts(check)
            backup_version = schema_version_of(check)
        except sqlite3.Error as exc:
            raise MigrationBackupError("backup_verification_error") from exc
        finally:
            check.close()
        if backup_counts != source_counts:
            raise MigrationBackupError("row_count_mismatch")
        if backup_version != from_version:
            raise MigrationBackupError("backup_version_mismatch")
        if any(partial.with_name(partial.name + s).exists() for s in ("-wal", "-journal")):
            raise MigrationBackupError("backup_not_self_contained")

        # 3. Fingerprint, write the manifest, then publish both (rename is atomic on one filesystem).
        sha256 = _sha256_file(partial)
        size = partial.stat().st_size
        manifest_doc = {
            "manifest_format": MANIFEST_FORMAT,
            "purpose": "pre_migration_backup",
            "database_file": db_path.name,
            "backup_file": final.name,
            "from_version": from_version,
            "to_version": to_version,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "sha256": sha256,
            "size_bytes": size,
            "sqlite_version": sqlite3.sqlite_version,
            "table_row_counts": source_counts,
            "checks": {
                "integrity_check": "ok",
                "foreign_key_check": "ok",
                "row_counts": "match",
                "schema_version": "match",
                "source_unchanged": "ok",
            },
        }
        try:
            manifest_partial.write_text(
                json.dumps(manifest_doc, indent=2, sort_keys=True), encoding="utf-8"
            )
            os.replace(partial, final)
        except OSError as exc:
            raise MigrationBackupError("backup_publish_failed") from exc
        try:
            os.replace(manifest_partial, manifest)
        except OSError as exc:
            # The backup itself is verified and published: keep it (never delete a verified backup).
            raise MigrationBackupError("manifest_publish_failed") from exc
    except BaseException:
        _remove_partial(partial)
        _remove_partial(manifest_partial)
        raise

    return BackupRecord(
        path=final,
        manifest_path=manifest,
        sha256=sha256,
        size_bytes=size,
        from_version=from_version,
        to_version=to_version,
        table_row_counts=source_counts,
    )
