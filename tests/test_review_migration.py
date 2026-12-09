from __future__ import annotations

import json
import sqlite3
from contextlib import closing

import pytest

from db import migration_backup, store

V2_TABLES = {"review_items", "review_events", "review_corrections", "run_artifacts"}


def _tables(path):
    with sqlite3.connect(path) as c:
        return {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}


def _version(path):
    with sqlite3.connect(path) as c:
        return c.execute("SELECT MAX(version) FROM schema_version").fetchone()[0]


def _make_v1(path):
    """A genuine v1 database: base DDL, version 1, with rows in every legacy table."""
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


V1_RUN_COLUMNS = (
    "run_id, project_name, status, question, source_url, created_at, started_at, completed_at,"
    " error, artifact_path"
)


def _legacy_rows(path):
    """v1 rows, projected on the v1 columns (v4 appends nullable owner columns to runs)."""
    with sqlite3.connect(path) as c:
        return [
            c.execute("SELECT * FROM projects ORDER BY 1").fetchall(),
            c.execute(f"SELECT {V1_RUN_COLUMNS} FROM runs ORDER BY 1").fetchall(),
            c.execute("SELECT * FROM marts ORDER BY 1").fetchall(),
        ]


def test_fresh_db_reaches_current(tmp_path):
    db = tmp_path / "a.db"
    store.init_db(db)
    assert V2_TABLES <= _tables(db)
    assert _version(db) == store._SCHEMA_VERSION == 4


def test_v1_fixture_upgrades_without_touching_legacy_rows(tmp_path):
    db = tmp_path / "v1.db"
    _make_v1(db)
    before = _legacy_rows(db)
    store.init_db(db)
    assert _version(db) == store._SCHEMA_VERSION == 4
    assert V2_TABLES <= _tables(db)
    assert _legacy_rows(db) == before


def test_rerun_is_noop(tmp_path):
    db = tmp_path / "v1.db"
    _make_v1(db)
    store.init_db(db)
    store.init_db(db)
    with sqlite3.connect(db) as c:
        assert c.execute("SELECT COUNT(*) FROM schema_version WHERE version=4").fetchone()[0] == 1


def test_mid_migration_failure_rolls_back_to_valid_v1(tmp_path, monkeypatch):
    db = tmp_path / "v1.db"
    _make_v1(db)
    before = _legacy_rows(db)

    def boom(conn):
        conn.execute("CREATE TABLE review_items(id INTEGER)")
        raise RuntimeError("boom")

    monkeypatch.setattr(store, "_apply_migration_v2", boom)
    with pytest.raises(RuntimeError):
        store.init_db(db)
    assert _version(db) == 1
    assert not (V2_TABLES & _tables(db))
    assert _legacy_rows(db) == before
    monkeypatch.undo()
    store.init_db(db)  # retry succeeds
    assert _version(db) == store._SCHEMA_VERSION == 4


def _make_v2_with_item(path):
    """A genuine v2 database: v1 + v2 migration only, holding one legacy review item."""
    _make_v1(path)
    c = sqlite3.connect(path)
    store._apply_migration_v2(c)
    c.execute("INSERT INTO schema_version VALUES (2, '2026-02-01T00:00:00')")
    c.execute(
        "INSERT INTO review_items(project, run_id, kind, ref, original_json, artifact_sha256,"
        " created_at, updated_at) VALUES ('p','r1','dq','c','{\"column\": \"c\"}','h','t','t')"
    )
    c.commit()
    c.close()


def _item_rows(path):
    with sqlite3.connect(path) as c:
        return c.execute(
            "SELECT id, project, run_id, kind, ref, original_json, artifact_sha256, status"
            " FROM review_items"
        ).fetchall()


def test_v2_upgrade_keeps_legacy_items_unhashed(tmp_path):
    db = tmp_path / "v2.db"
    _make_v2_with_item(db)
    before = _item_rows(db)
    assert "snapshot_sha256" not in {
        r[1] for r in sqlite3.connect(db).execute("PRAGMA table_info(review_items)")
    }
    store.init_db(db)
    assert _version(db) == 4
    assert _item_rows(db) == before  # untouched
    with sqlite3.connect(db) as c:
        # no retroactive hash: origin of a pre-v3 snapshot cannot be guaranteed
        assert c.execute("SELECT snapshot_sha256 FROM review_items").fetchone()[0] is None
    store.init_db(db)  # idempotent
    with sqlite3.connect(db) as c:
        assert c.execute("SELECT COUNT(*) FROM schema_version WHERE version=4").fetchone()[0] == 1
    assert _item_rows(db) == before


def test_v3_migration_is_safe_when_column_already_exists(tmp_path):
    db = tmp_path / "v2.db"
    _make_v2_with_item(db)
    with sqlite3.connect(db) as c:
        store._apply_migration_v3(c)
        store._apply_migration_v3(c)  # re-applied: no duplicate-column error


def test_snapshot_hash_is_immutable_after_v3(tmp_path):
    db = tmp_path / "v2.db"
    _make_v2_with_item(db)
    store.init_db(db)
    with sqlite3.connect(db) as c, pytest.raises(sqlite3.IntegrityError):
        c.execute("UPDATE review_items SET snapshot_sha256 = 'x'")
    with sqlite3.connect(db) as c:  # status is still mutable
        c.execute("UPDATE review_items SET status='ACCEPTED'")


def test_newer_db_is_refused(tmp_path):
    db = tmp_path / "new.db"
    store.init_db(db)
    with sqlite3.connect(db) as c:
        c.execute("INSERT INTO schema_version VALUES (99, 'x')")
    with pytest.raises(store.SchemaTooNewError):
        store.init_db(db)
    assert _version(db) == 99


# ------------------------------------------------------------------ integrity / append-only
@pytest.fixture
def db(tmp_path):
    path = tmp_path / "r.db"
    store.init_db(path)
    c = sqlite3.connect(path)
    c.execute("PRAGMA foreign_keys=ON")
    c.execute(
        "INSERT INTO review_items(project, run_id, kind, ref, original_json, artifact_sha256, created_at, updated_at)"
        " VALUES ('p','r1','anomaly','a1','{}','h','t','t')"
    )
    c.execute(
        "INSERT INTO review_events(item_id, from_status, to_status, reviewer, client_request_id, at)"
        " VALUES (1,'REVIEW_REQUIRED','ACCEPTED','me','req1','t')"
    )
    c.execute(
        "INSERT INTO review_corrections(item_id, event_id, payload_json, created_at) VALUES (1,1,'{}','t')"
    )
    c.commit()
    yield c
    c.close()


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE review_events SET reason='x'",
        "DELETE FROM review_events",
        "UPDATE review_corrections SET payload_json='y'",
        "DELETE FROM review_corrections",
        "UPDATE review_items SET original_json='z'",
        "UPDATE review_items SET artifact_sha256='z'",
        "UPDATE review_items SET run_id='r2'",
    ],
)
def test_append_only_and_immutable(db, sql):
    with pytest.raises(sqlite3.IntegrityError):
        db.execute(sql)


def test_item_status_still_updatable(db):
    db.execute("UPDATE review_items SET status='ACCEPTED', updated_at='t2' WHERE id=1")


@pytest.mark.parametrize(
    "sql",
    [
        (
            "INSERT INTO review_items(project,run_id,kind,ref,original_json,artifact_sha256,created_at,updated_at)"
            " VALUES ('p','r1','anomaly','a1','{}','h','t','t')"
        ),  # duplicate unique
        (
            "INSERT INTO review_items(project,run_id,kind,ref,original_json,artifact_sha256,created_at,updated_at)"
            " VALUES ('p','r1','bogus','a2','{}','h','t','t')"
        ),  # bad kind
        (
            "INSERT INTO review_events(item_id,from_status,to_status,reviewer,client_request_id,at)"
            " VALUES (1,'a','b','me','req1','t')"
        ),  # duplicate request id
        (
            "INSERT INTO review_events(item_id,from_status,to_status,reviewer,reviewer_source,client_request_id,at)"
            " VALUES (1,'a','b','me','verified','req9','t')"
        ),  # only 'declared'
        (
            "INSERT INTO review_events(item_id,from_status,to_status,reviewer,client_request_id,at)"
            " VALUES (999,'a','b','me','req8','t')"
        ),  # FK
        (
            "INSERT INTO run_artifacts(project,writer,artifact,path,sha256,size,recorded_at)"
            " VALUES ('p','bogus','a','p','h',1,'t')"
        ),
    ],
)
def test_constraints(db, sql):
    with pytest.raises(sqlite3.IntegrityError):
        db.execute(sql)


# ------------------------------------------------------------------ schema v4 (issue #31)
# Fixtures are built with the exact v1/v2/v3 DDL and hold legacy rows plus Human Review evidence.
# Nothing here opens a real database.
V4_NEW = {
    "runs": ("owner_instance_id", "owner_pid", "owner_started_at"),
    "review_events": ("semantics_version",),
}
TRIGGERS = {
    "review_events_no_update",
    "review_events_no_delete",
    "review_corrections_no_update",
    "review_corrections_no_delete",
    "review_items_immutable_identity",
}


def _columns(path, table):
    with closing(sqlite3.connect(path)) as c:
        return [r[1] for r in c.execute(f"PRAGMA table_info({table})")]


def _snapshot(path):
    """Every row of every table, plus the column list and trigger SQL, keyed by name."""
    with closing(sqlite3.connect(path)) as c:
        tables = [
            r[0]
            for r in c.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            )
        ]
        cols = {t: [r[1] for r in c.execute(f"PRAGMA table_info({t})")] for t in tables}
        rows = {t: c.execute(f"SELECT * FROM {t} ORDER BY rowid").fetchall() for t in tables}
        triggers = dict(c.execute("SELECT name, sql FROM sqlite_master WHERE type='trigger'"))
    return cols, rows, triggers


def _review_evidence(c, *, with_snapshot):
    """Runs, artifacts, items and an append-only history: direct ACCEPTED, CORRECTED,
    CORRECTED then ACCEPTED, REJECTED."""
    c.execute(
        "INSERT INTO runs(run_id, project_name, status, question, created_at, started_at, completed_at)"
        " VALUES ('r2','p','COMPLETED','q','2026-02-01','2026-02-01','2026-02-01')"
    )
    c.execute(
        "INSERT INTO runs(run_id, project_name, status, created_at, error)"
        " VALUES ('r3','p','FAILED','2026-02-02','boom')"
    )
    c.execute(
        "INSERT INTO run_artifacts(project, run_id, writer, artifact, path, sha256, size, recorded_at)"
        " VALUES ('p','r2','api','anomaly_report','marts/a.json','art',10,'2026-02-01')"
    )
    final = {"a1": "ACCEPTED", "a2": "CORRECTED", "a3": "ACCEPTED", "a4": "REJECTED"}
    for ref in final:
        original = json.dumps({"ref": ref, "v": 1})
        cols = "project, run_id, kind, ref, rule_id, original_json, artifact_sha256, created_at, updated_at"
        vals = ["p", "r2", "anomaly", ref, "R1", original, "art", "2026-02-01", "2026-02-01"]
        if with_snapshot:
            cols += ", snapshot_sha256"
            vals.append(
                store.compute_snapshot_sha256("p", "r2", "anomaly", ref, "R1", "art", original)
            )
        c.execute(f"INSERT INTO review_items({cols}) VALUES ({','.join('?' * len(vals))})", vals)
    history = [
        (1, "REVIEW_REQUIRED", "ACCEPTED", "req-1"),
        (2, "REVIEW_REQUIRED", "CORRECTED", "req-2"),
        (3, "REVIEW_REQUIRED", "CORRECTED", "req-3"),
        (3, "CORRECTED", "ACCEPTED", "req-4"),
        (4, "REVIEW_REQUIRED", "REJECTED", "req-5"),
    ]
    for item, frm, to, req in history:
        c.execute(
            "INSERT INTO review_events(item_id, from_status, to_status, reviewer, reason, client_request_id, at)"
            " VALUES (?,?,?,'matteo','why',?,'2026-02-02')",
            (item, frm, to, req),
        )
    c.execute(
        "INSERT INTO review_corrections(item_id, event_id, payload_json, created_at)"
        " VALUES (2, 2, '{\"v\":2}', '2026-02-02'), (3, 3, '{\"v\":3}', '2026-02-02')"
    )
    for i, ref in enumerate(final, start=1):
        c.execute("UPDATE review_items SET status=? WHERE id=?", (final[ref], i))


def _make_full(path, version):
    """A genuine v1, v2 or v3 database built with that version's DDL only (no v4 code)."""
    _make_v1(path)
    c = sqlite3.connect(path)
    if version >= 2:
        store._apply_migration_v2(c)
        c.execute("INSERT INTO schema_version VALUES (2, '2026-02-01T00:00:00')")
    if version >= 3:
        store._apply_migration_v3(c)
        c.execute("INSERT INTO schema_version VALUES (3, '2026-03-01T00:00:00')")
    if version >= 2:
        _review_evidence(c, with_snapshot=version >= 3)
    c.commit()
    if version == 3:
        c.execute("PRAGMA journal_mode=WAL")  # v0.9.0 leaves its database in WAL mode
    c.close()


@pytest.mark.parametrize("version", [1, 2, 3])
def test_upgrade_to_v4_preserves_every_existing_row(tmp_path, version):
    db = tmp_path / "data" / "quaero.db"
    db.parent.mkdir()
    _make_full(db, version)
    cols_before, rows_before, _ = _snapshot(db)
    assert not set(V4_NEW["runs"]) & set(cols_before["runs"])
    assert _version(db) == version

    record = store.init_db(db)

    assert _version(db) == 4
    assert record is not None and record.from_version == version and record.to_version == 4
    cols_after, _, _ = _snapshot(db)
    with closing(sqlite3.connect(db)) as c:
        for table, rows in rows_before.items():
            old_cols = cols_before[table]
            # the new columns are appended: the old ones keep their order
            assert cols_after[table][: len(old_cols)] == old_cols
            projection = ", ".join(old_cols)
            after = c.execute(f"SELECT {projection} FROM {table} ORDER BY rowid").fetchall()
            if table == "schema_version":
                assert after[: len(rows)] == rows
                assert after[len(rows) :] == [(4, after[-1][1])]
            elif table == "review_items" and version == 2:
                assert after == rows  # snapshot_sha256 added by v3 sits outside the projection
            else:
                assert after == rows, table
        for table, new in V4_NEW.items():
            assert cols_after[table][-len(new) :] == list(new)
            for column in new:
                values = [r[0] for r in c.execute(f"SELECT {column} FROM {table}")]
                assert all(v is None for v in values), (table, column)


def test_v4_column_types_are_declared(tmp_path):
    db = tmp_path / "a.db"
    store.init_db(db)
    with closing(sqlite3.connect(db)) as c:
        runs = {r[1]: (r[2], r[3], r[4]) for r in c.execute("PRAGMA table_info(runs)")}
        events = {r[1]: (r[2], r[3], r[4]) for r in c.execute("PRAGMA table_info(review_events)")}
    # (declared type, NOT NULL flag, default): nullable, no default
    assert runs["owner_instance_id"] == ("TEXT", 0, None)
    assert runs["owner_pid"] == ("INTEGER", 0, None)
    assert runs["owner_started_at"] == ("TEXT", 0, None)
    assert events["semantics_version"] == ("INTEGER", 0, None)


@pytest.mark.parametrize("version", [2, 3])
def test_v4_keeps_review_history_triggers_and_snapshots(tmp_path, version):
    db = tmp_path / "data" / "quaero.db"
    db.parent.mkdir()
    _make_full(db, version)
    _, rows_before, triggers_before = _snapshot(db)
    verified_before = {i: store.get_review_item(i, db) for i in range(1, 5)}

    store.init_db(db)

    _, _, triggers_after = _snapshot(db)
    assert set(triggers_after) == TRIGGERS
    if version == 3:
        assert triggers_after == triggers_before  # trigger SQL byte-identical
    with closing(sqlite3.connect(db)) as c:
        events = c.execute(
            "SELECT id, item_id, from_status, to_status, reviewer, reviewer_source, reason,"
            " client_request_id, at FROM review_events ORDER BY id"
        ).fetchall()
        corrections = c.execute("SELECT * FROM review_corrections ORDER BY id").fetchall()
    assert events == rows_before["review_events"]
    assert corrections == rows_before["review_corrections"]
    for i in range(1, 5):
        after = store.get_review_item(i, db)
        assert after["snapshot_sha256"] == verified_before[i].get("snapshot_sha256")
        assert after["snapshot_verified"] is (version == 3)  # pre-v3 items are never backfilled
        assert after["artifact_provenance_verified"] is True
        assert after["status"] == verified_before[i]["status"]


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE review_events SET semantics_version = 2",
        "UPDATE review_events SET reason = 'x'",
        "DELETE FROM review_events",
        "UPDATE review_corrections SET payload_json = 'y'",
        "DELETE FROM review_corrections",
        "UPDATE review_items SET snapshot_sha256 = 'z'",
    ],
)
def test_append_only_triggers_still_reject_after_v3_to_v4(tmp_path, sql):
    db = tmp_path / "data" / "quaero.db"
    db.parent.mkdir()
    _make_full(db, 3)
    store.init_db(db)
    with closing(sqlite3.connect(db)) as c:
        with pytest.raises(sqlite3.IntegrityError):
            c.execute(sql)
        assert c.execute("SELECT COUNT(*) FROM review_events").fetchone()[0] == 5
        assert (
            c.execute(
                "SELECT COUNT(*) FROM review_events WHERE semantics_version IS NULL"
            ).fetchone()[0]
            == 5
        )


def test_new_rows_can_use_the_v4_columns(tmp_path):
    db = tmp_path / "data" / "quaero.db"
    db.parent.mkdir()
    _make_full(db, 3)
    store.init_db(db)
    with closing(sqlite3.connect(db)) as c:
        c.execute(
            "INSERT INTO runs(run_id, project_name, status, created_at, owner_instance_id, owner_pid,"
            " owner_started_at) VALUES ('r9','p','QUEUED','t','uuid',4242,'2026-12-09T00:00:00+00:00')"
        )
        c.execute(
            "INSERT INTO review_events(item_id, from_status, to_status, reviewer, client_request_id, at,"
            " semantics_version) VALUES (2,'CORRECTED','ACCEPTED','me','req-9','t',2)"
        )
        assert c.execute("SELECT owner_pid FROM runs WHERE run_id='r9'").fetchone() == (4242,)
        assert c.execute(
            "SELECT semantics_version FROM review_events WHERE client_request_id='req-9'"
        ).fetchone() == (2,)


def test_backup_is_verified_before_any_v4_ddl(tmp_path, monkeypatch):
    db = tmp_path / "data" / "quaero.db"
    db.parent.mkdir()
    _make_full(db, 3)
    rows_before = _snapshot(db)[1]
    order = []
    real_backup, real_v4 = store.create_verified_backup, store._apply_migration_v4

    def backup(*args, **kwargs):
        record = real_backup(*args, **kwargs)
        order.append("backup")
        # the published backup is the untouched v3 state
        assert _columns(record.path, "runs") == _columns(db, "runs")
        assert "owner_pid" not in _columns(record.path, "runs")
        return record

    def v4(conn):
        order.append("v4")
        real_v4(conn)

    monkeypatch.setattr(store, "create_verified_backup", backup)
    monkeypatch.setattr(store, "_apply_migration_v4", v4)
    record = store.init_db(db)
    assert order == ["backup", "v4"]
    assert _snapshot(record.path)[1] == rows_before


@pytest.mark.parametrize("version", [1, 2, 3])
def test_failed_backup_runs_no_v4_ddl(tmp_path, monkeypatch, version):
    db = tmp_path / "data" / "quaero.db"
    db.parent.mkdir()
    _make_full(db, version)
    raw_before = db.read_bytes()
    called = []
    monkeypatch.setattr(store, "_apply_migration_v4", lambda conn: called.append(conn))
    monkeypatch.setattr(
        migration_backup, "_integrity_check", lambda conn: ["*** in database main *** corrupt"]
    )
    with pytest.raises(store.MigrationBackupError) as info:
        store.init_db(db)
    assert info.value.code == "MIGRATION_BACKUP_FAILED"
    assert called == []
    assert db.read_bytes() == raw_before
    assert _version(db) == version
    assert "owner_instance_id" not in _columns(db, "runs")


def test_rerun_after_v4_takes_no_backup_and_no_migration(tmp_path, monkeypatch):
    db = tmp_path / "data" / "quaero.db"
    db.parent.mkdir()
    _make_full(db, 3)
    assert store.init_db(db) is not None
    before = _snapshot(db)
    called = []
    monkeypatch.setattr(store, "_apply_migration_v4", lambda conn: called.append(conn))
    assert store.init_db(db) is None
    assert store.init_db(db) is None
    assert called == []
    assert _snapshot(db) == before
    backups = list((db.parent / migration_backup.BACKUP_DIR_NAME).iterdir())
    assert len(backups) == 2  # one .db and its manifest
    with closing(sqlite3.connect(db)) as c:
        assert c.execute("SELECT COUNT(*) FROM schema_version WHERE version=4").fetchone()[0] == 1


def test_v4_migration_is_safe_when_columns_already_exist(tmp_path):
    db = tmp_path / "a.db"
    store.init_db(db)
    with closing(sqlite3.connect(db)) as c:
        store._apply_migration_v4(c)  # re-applied: no duplicate-column error
        store._apply_migration_v4(c)
    assert _columns(db, "runs").count("owner_pid") == 1


def test_v4_database_is_refused_by_v3_code(tmp_path, monkeypatch):
    """v0.9.0 ships the same SchemaTooNewError check with _SCHEMA_VERSION = 3."""
    db = tmp_path / "data" / "quaero.db"
    db.parent.mkdir()
    _make_full(db, 3)
    store.init_db(db)
    raw_before = db.read_bytes()
    monkeypatch.setattr(store, "_SCHEMA_VERSION", 3)
    with pytest.raises(store.SchemaTooNewError, match="v4 is newer"):
        store.init_db(db)
    assert db.read_bytes() == raw_before
    assert _version(db) == 4
