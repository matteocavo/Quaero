"""#34: corrected value after acceptance, with v0.9.0 historical compatibility.

A database written by v0.9.0 (schema v3, no semantics_version) is upgraded with the verified
backup of #30. Decisions recorded before the upgrade keep their v0.9.0 result; decisions recorded
after it use semantics v2. No pre-existing review row is modified.
"""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing

import pytest

from api.services import review as svc
from db import store

PROJECT = "p"
ORIGINAL = {"column": "streams", "method": "iqr", "impact": "high"}
CORRECTION = {"field": "impact", "from_value": "high", "to_value": "low", "justification": "benign"}

# ref -> (run, snapshot?, history of (from, to) pairs); every CORRECTED step carries CORRECTION
PATHS: dict[str, tuple[str, bool, list[tuple[str, str]]]] = {
    "accepted": ("r2", True, [("REVIEW_REQUIRED", "ACCEPTED")]),
    "corrected": ("r2", True, [("REVIEW_REQUIRED", "CORRECTED")]),
    "corrected_accepted": (
        "r2",
        True,
        [("REVIEW_REQUIRED", "CORRECTED"), ("CORRECTED", "ACCEPTED")],
    ),
    "corrected_rejected": (
        "r2",
        True,
        [("REVIEW_REQUIRED", "CORRECTED"), ("CORRECTED", "REJECTED")],
    ),
    "rejected": ("r2", True, [("REVIEW_REQUIRED", "REJECTED")]),
    "pending": ("r2", True, []),
    "superseded_corrected_accepted": (
        "r1",
        True,
        [("REVIEW_REQUIRED", "CORRECTED"), ("CORRECTED", "ACCEPTED")],
    ),
    "legacy_no_snapshot": (
        "r2",
        False,
        [("REVIEW_REQUIRED", "CORRECTED"), ("CORRECTED", "ACCEPTED")],
    ),
}
REVIEW_TABLES = ("review_items", "review_events", "review_corrections")


def _make_v090(path):
    """A genuine v0.9.0 database (schema v3) with every decision path, written without v4 code."""
    c = sqlite3.connect(path)
    for stmt in store._DDL.split(";"):
        s = stmt.strip()
        if s and not s.upper().startswith("PRAGMA"):
            c.execute(s)
    c.execute("INSERT INTO schema_version VALUES (1, '2026-01-01T00:00:00')")
    store._apply_migration_v2(c)
    c.execute("INSERT INTO schema_version VALUES (2, '2026-02-01T00:00:00')")
    store._apply_migration_v3(c)
    c.execute("INSERT INTO schema_version VALUES (3, '2026-03-01T00:00:00')")
    c.execute(f"INSERT INTO projects VALUES ('{PROJECT}', '/x', '2026-01-01')")
    for run_id, done in (("r1", "2026-02-01"), ("r2", "2026-03-01")):
        c.execute(
            "INSERT INTO runs(run_id, project_name, status, created_at, completed_at)"
            " VALUES (?, ?, 'COMPLETED', ?, ?)",
            (run_id, PROJECT, done, done),
        )
        c.execute(
            "INSERT INTO run_artifacts(project, run_id, writer, artifact, path, sha256, size,"
            " recorded_at) VALUES (?, ?, 'api', 'anomaly_report_v2_demo.json',"
            " 'metadata/a.json', 'art', 10, ?)",
            (PROJECT, run_id, done),
        )
    original = json.dumps(ORIGINAL, sort_keys=True)
    req = 0
    for ref, (run_id, with_snapshot, history) in PATHS.items():
        snap = (
            store.compute_snapshot_sha256(PROJECT, run_id, "anomaly", ref, "R1", "art", original)
            if with_snapshot
            else None
        )
        cur = c.execute(
            "INSERT INTO review_items(project, run_id, kind, ref, rule_id, original_json,"
            " artifact_sha256, snapshot_sha256, created_at, updated_at)"
            " VALUES (?, ?, 'anomaly', ?, 'R1', ?, 'art', ?, '2026-03-02', '2026-03-02')",
            (PROJECT, run_id, ref, original, snap),
        )
        item_id = cur.lastrowid
        for frm, to in history:
            req += 1
            ev = c.execute(
                "INSERT INTO review_events(item_id, from_status, to_status, reviewer, reason,"
                " client_request_id, at) VALUES (?, ?, ?, 'matteo', 'why', ?, '2026-03-03')",
                (item_id, frm, to, f"legacy-req-{req:03d}"),
            )
            if to == "CORRECTED":
                c.execute(
                    "INSERT INTO review_corrections(item_id, event_id, payload_json, created_at)"
                    " VALUES (?, ?, ?, '2026-03-03')",
                    (item_id, ev.lastrowid, json.dumps(CORRECTION)),
                )
            c.execute("UPDATE review_items SET status = ? WHERE id = ?", (to, item_id))
    c.commit()
    c.execute("PRAGMA journal_mode=WAL")  # v0.9.0 leaves its database in WAL mode
    c.close()


def _review_rows(path, columns=None):
    """Every row of the review tables, projected on `columns[table]` when given."""
    with closing(sqlite3.connect(path)) as c:
        out = {}
        for t in REVIEW_TABLES:
            cols = ", ".join(columns[t]) if columns else "*"
            out[t] = c.execute(f"SELECT {cols} FROM {t} ORDER BY id").fetchall()
        return out


def _cols(path):
    with closing(sqlite3.connect(path)) as c:
        return {t: [r[1] for r in c.execute(f"PRAGMA table_info({t})")] for t in REVIEW_TABLES}


@pytest.fixture
def upgraded(tmp_path, monkeypatch):
    db = tmp_path / "data" / "quaero.db"
    db.parent.mkdir()
    _make_v090(db)
    cols_before = _cols(db)
    rows_before = _review_rows(db)
    record = store.init_db(db)
    assert record is not None and record.from_version == 3 and record.to_version == 4
    assert record.path.is_file()  # #30: verified backup taken before the upgrade
    monkeypatch.setenv("QUAERO_DB_PATH", str(db))
    ids = {}
    with closing(sqlite3.connect(db)) as c:
        ids = dict(c.execute("SELECT ref, id FROM review_items"))
    return db, ids, cols_before, rows_before


def _view(item_id):
    return svc.item_view(store.get_review_item(item_id), detail=True)


def test_pre_existing_rows_unchanged_by_upgrade(upgraded):
    db, _, cols_before, rows_before = upgraded
    assert _review_rows(db, cols_before) == rows_before
    with closing(sqlite3.connect(db)) as c:
        assert c.execute(
            "SELECT COUNT(*) FROM review_events WHERE semantics_version IS NOT NULL"
        ).fetchone() == (0,)


def test_historical_items_keep_v090_presentation(upgraded):
    _, ids, _, _ = upgraded
    expect = {
        # ref: (status, effective impact, correction shown, applied, note)
        "accepted": ("ACCEPTED", "high", False, False, None),
        "corrected": ("CORRECTED", "low", True, True, None),
        "corrected_accepted": ("ACCEPTED", "high", True, False, svc.LEGACY_ACCEPT_NOTE),
        "corrected_rejected": ("REJECTED", "high", False, False, None),
        "rejected": ("REJECTED", "high", False, False, None),
        "pending": ("REVIEW_REQUIRED", "high", False, False, None),
        "superseded_corrected_accepted": ("ACCEPTED", "high", True, False, svc.LEGACY_ACCEPT_NOTE),
        "legacy_no_snapshot": ("ACCEPTED", "high", True, False, svc.LEGACY_ACCEPT_NOTE),
    }
    for ref, (status, impact, shown, applied, note) in expect.items():
        v = _view(ids[ref])
        assert v["status"] == status, ref
        assert v["original"]["impact"] == "high", ref
        assert v["effective"]["impact"] == impact, ref
        assert (v["correction"] is not None) is shown, ref
        assert v["correction_applied"] is applied, ref
        assert v["semantics_note"] == note, ref
    assert _view(ids["superseded_corrected_accepted"])["superseded"] is True
    assert _view(ids["legacy_no_snapshot"])["snapshot_verified"] is False
    assert _view(ids["corrected_accepted"])["snapshot_verified"] is True
    # the legacy correction stays visible: label + value it would have set
    legacy = _view(ids["corrected_accepted"])
    assert legacy["correction"]["to_value"] == "low"
    assert legacy["semantics_note"] == (
        "Decided under v0.9.0 rules: correction not applied to the effective value"
    )


def _decide(item_id, to, expected, req, correction=None):
    return store.apply_review_decision(
        item_id,
        to,
        expected,
        "matteo",
        "after upgrade",
        req,
        json.dumps(correction) if correction else None,
    )


def test_new_decisions_use_v2_and_leave_history_intact(upgraded):
    db, ids, cols_before, rows_before = upgraded
    # pre-upgrade CORRECTED, accepted after the upgrade -> corrected value
    ev, replayed = _decide(ids["corrected"], "ACCEPTED", "CORRECTED", "post-req-001")
    assert not replayed and ev["semantics_version"] == 2
    v = _view(ids["corrected"])
    assert v["effective"]["impact"] == "low" and v["correction_applied"] is True
    assert v["semantics_note"] is None
    # pending item: CORRECTED then ACCEPTED, both after the upgrade
    _decide(ids["pending"], "CORRECTED", "REVIEW_REQUIRED", "post-req-002", CORRECTION)
    _decide(ids["pending"], "ACCEPTED", "CORRECTED", "post-req-003")
    v = _view(ids["pending"])
    assert v["effective"]["impact"] == "low" and v["correction_applied"] is True
    # historical acceptance is not reinterpreted by later activity
    assert _view(ids["corrected_accepted"])["effective"]["impact"] == "high"
    # every pre-existing event and correction row is byte-identical; the new ones are appended
    after = _review_rows(db, cols_before)
    for t in ("review_events", "review_corrections"):
        assert after[t][: len(rows_before[t])] == rows_before[t], t
    with closing(sqlite3.connect(db)) as c:
        versions = c.execute("SELECT client_request_id, semantics_version FROM review_events")
        for req, version in versions:
            assert version == (2 if req.startswith("post-") else None), req


def test_idempotent_replay_of_legacy_request_is_not_rewritten(upgraded):
    db, ids, _, _ = upgraded
    # legacy-req ids follow PATHS order: "corrected_accepted" acceptance is the 4th event
    with closing(sqlite3.connect(db)) as c:
        req = c.execute(
            "SELECT client_request_id FROM review_events WHERE item_id = ? AND to_status='ACCEPTED'",
            (ids["corrected_accepted"],),
        ).fetchone()[0]
    ev, replayed = store.apply_review_decision(
        ids["corrected_accepted"], "ACCEPTED", "CORRECTED", "matteo", "why", req
    )
    assert replayed is True and ev["semantics_version"] is None
    assert _view(ids["corrected_accepted"])["semantics_note"] == svc.LEGACY_ACCEPT_NOTE


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE review_events SET semantics_version = 2",
        "DELETE FROM review_events",
        "UPDATE review_corrections SET payload_json = '{}'",
        "DELETE FROM review_corrections",
        "UPDATE review_items SET original_json = '{}'",
    ],
)
def test_append_only_triggers_still_active(upgraded, sql):
    db, _, _, _ = upgraded
    with closing(sqlite3.connect(db)) as c, pytest.raises(sqlite3.DatabaseError):
        c.execute(sql)
