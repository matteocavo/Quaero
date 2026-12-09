# Database backup before schema migrations and manual restore

Quaero keeps its operational state (runs, artifact fingerprints, Human Review items and their append-only
history) in a SQLite database, `quaero.db` by default (`QUAERO_DB_PATH` overrides it). Schema migrations are
one-way. Since v0.9.1 every migration is preceded by a verified online backup (issue #30).

## When a backup is taken

`db.store.init_db()` runs at API startup and before artifact provenance is recorded. A backup is taken only
when an existing database has a schema version lower than the one the code expects. No backup is taken for a
new or empty database, or for a database that is already current.

## How it works

1. `init_db()` opens the database and takes the write lock with `BEGIN IMMEDIATE` **before** reading the
   schema version. From then on no other connection or process can commit or migrate. A second `init_db()`
   waits for the lock (SQLite busy timeout) and then finds the schema already current, so it takes no backup.
2. Nothing is written yet. The backup is made through a **separate read-only connection** with the SQLite
   online backup API (`sqlite3.Connection.backup`, all pages in one step), never with a file copy. Because
   the write lock is held and nothing has been written, the copy is exactly the committed state that is
   about to be migrated, including any committed data still in the WAL file.
3. `PRAGMA data_version` is read before and after the copy and the row counts: a change means another
   connection committed meanwhile, and the backup is refused.
4. The copy, still named `*.db.partial`, is verified on its own connection: `PRAGMA integrity_check` must be
   `ok`, `PRAGMA foreign_key_check` must be empty, every table must have the same row count as the source,
   and the schema version must match.
5. Only then are the backup and its JSON manifest published under `backups/`, next to the database:
   - `backups/quaero-v<from>-<UTC timestamp>.db`
   - `backups/quaero-v<from>-<UTC timestamp>.json`, with the SHA-256, size, versions, SQLite version and
     per-table row counts.
6. Only then does the migration run, in the same transaction, and commit.

Any failure (backup directory not writable, disk full, failed integrity or foreign-key check, row-count
mismatch, source changed, and any I/O error while hashing, writing the manifest or publishing) raises
`MigrationBackupError` with the stable code `MIGRATION_BACKUP_FAILED` and a `reason`; the original
exception is chained as `__cause__` for the logs.

### Publication is two atomic renames, not one

Backup and manifest are published with two separate `os.replace()` calls, backup first. Each rename is atomic
on its own (on the same filesystem a reader sees either no file or the complete file); the pair is not. If
the manifest rename fails after the backup rename succeeded (`reason = manifest_publish_failed`), the
migration is aborted, the verified backup is kept, and its manifest stays beside it as `*.json.partial`, so
its SHA-256 can still be checked by hand.

A backup counts as valid only if `quaero-v*.db` has its `quaero-v*.json` manifest and the manifest's
`backup_file`, `size_bytes` and `sha256` match (`db.migration_backup.list_verified_backups()`). `*.partial`
files, for example left by an interrupted process, are never listed, reused or overwritten: a new backup
whose name collides with any existing file aborts with `backup_name_collision`. The transaction is rolled back before anything is written, so the database stays at its version
and its file is unchanged. Temporary `.partial` files are removed. Backups that were already verified are
never deleted; there is no automatic retention in v0.9.1 (see issue #50).

`backups/` and temporary files are excluded from Git: backups can contain personal data.

### Known limitation until issue #36

The API startup (`api/main.py`) still logs an initialisation failure as a warning and starts anyway. After a
`MIGRATION_BACKUP_FAILED` error the API can therefore run on the old schema. Reporting the code through
`/health` and answering protected endpoints with 503 is the scope of issue #36. Until then, check the API log
for `MIGRATION_BACKUP_FAILED` after an upgrade.

## Manual restore

Restoring returns the database to the state it had before the migration. Anything written after the
migration is lost, which is why step 2 preserves the current state first.

1. **Stop every Quaero process**: the API (close the `Start-Quaero.bat` window), the frontend, the legacy
   console and any pipeline or CLI run. No process may have the database open.
2. **Preserve the current state.** Copy `quaero.db` and, if present, `quaero.db-wal` and `quaero.db-shm` to a
   new folder, for example `backups\pre-restore-<date>\`. The WAL file can hold committed data that is not
   yet in `quaero.db`, so it must be kept together with it.
3. **Verify the backup** against its manifest:

   ```powershell
   (Get-FileHash .\backups\quaero-v3-<timestamp>.db -Algorithm SHA256).Hash.ToLower()
   (Get-Content .\backups\quaero-v3-<timestamp>.json | ConvertFrom-Json).sha256
   ```

   The two values must be identical. Do not open the backup with SQLite before this step: opening a
   WAL-mode database can create `-wal`/`-shm` files next to it.
4. **Remove `quaero.db-wal` and `quaero.db-shm`** (already preserved in step 2). A leftover WAL file would be
   replayed onto the restored database.
5. **Copy the backup over `quaero.db`**: `Copy-Item .\backups\quaero-v3-<timestamp>.db .\quaero.db`.
6. **Check the restored database**:

   ```powershell
   python -c "import sqlite3; c = sqlite3.connect('quaero.db'); print(c.execute('PRAGMA integrity_check').fetchone()[0], c.execute('SELECT MAX(version) FROM schema_version').fetchone()[0]); c.close()"
   ```

   It must print `ok` and the backup's `from_version`.
7. Start Quaero again. If the code still expects a newer schema, it will take a new verified backup and
   migrate again; to stay on the old schema, run the matching older Quaero release.

The restore procedure is exercised on fixtures by
`tests/test_migration_backup.py::test_backup_restores_with_identical_rows_following_the_manual_procedure`.
