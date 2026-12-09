"""Startup reconciliation of runs left QUEUED/RUNNING by an API process that exited (issue #33).

Real processes throughout: an owner process that is killed (TerminateProcess on Windows, SIGKILL elsewhere), a
separate process holding the project write lease, a live process whose PID is reused with another start time.
"""

from __future__ import annotations

import hashlib
import json
import logging
import subprocess
import sys
import time
import uuid
from datetime import timedelta
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from api.services import reconcile, runner
from app import process_identity as pid_mod
from db import store

REPO = Path(__file__).resolve().parents[1]
PROJECT = "demo"
API_KEY = "test-key-reconcile"


@pytest.fixture
def root(tmp_path: Path) -> Path:
    store.init_db()
    (tmp_path / "projects" / PROJECT / "metadata").mkdir(parents=True)
    with reconcile._stale_lock:
        reconcile._stale_suspected.clear()
    return tmp_path


def _sleeper() -> subprocess.Popen:
    return subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])


def _owner_of_process(proc: subprocess.Popen, instance: str | None = None) -> dict:
    started = None
    for _ in range(50):  # the child may need a moment before its start time is readable
        started = pid_mod.process_started_at(proc.pid)
        if started is not None:
            break
        time.sleep(0.05)
    assert started is not None, "start time of a live child process must be readable on CI systems"
    return {
        "owner_instance_id": instance or str(uuid.uuid4()),
        "owner_pid": proc.pid,
        "owner_started_at": started.isoformat(),
    }


def _kill(proc: subprocess.Popen) -> None:
    proc.kill()  # TerminateProcess on Windows, SIGKILL on POSIX
    proc.wait(10)


@pytest.fixture
def dead_owner():
    proc = _sleeper()
    owner = _owner_of_process(proc)
    _kill(proc)
    return owner


@pytest.fixture
def live_process():
    proc = _sleeper()
    yield proc
    _kill(proc)


def _seed(root: Path, owner: dict | None, status: str = "RUNNING") -> str:
    run_id = str(uuid.uuid4())
    state = {
        "run_id": run_id,
        "project": PROJECT,
        "status": status,
        "error": None,
        "result_keys": [],
        **(owner or {}),
    }
    runner._save_run(root, state)
    store.register_project(PROJECT, str(root / "projects" / PROJECT))
    store.create_run(run_id, PROJECT, question="q", **(owner or {}))
    if status in ("RUNNING", "COMPLETED"):
        store.transition_run(run_id, "RUNNING")
    if status == "COMPLETED":
        store.transition_run(run_id, "COMPLETED")
    return run_id


def _json(root: Path, run_id: str) -> dict:
    return json.loads((root / "runs" / f"{run_id}.json").read_text(encoding="utf-8"))


def _run_file_bytes(root: Path, run_id: str) -> bytes:
    return (root / "runs" / f"{run_id}.json").read_bytes()


def _verdict(verdicts, run_id):
    (v,) = [v for v in verdicts if v.run_id == run_id]
    return v


@pytest.fixture
def lease_holder(root: Path, tmp_path: Path):
    """A separate process holding the project write lease (as a CLI run would)."""
    ready = tmp_path / "lease_ready"
    code = (
        "import sys,time,pathlib;sys.path.insert(0,sys.argv[1]);"
        "from app.provenance import project_write_lease;"
        "cm=project_write_lease(sys.argv[2]);cm.__enter__();"
        "pathlib.Path(sys.argv[3]).write_text('x');time.sleep(60)"
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", code, str(REPO), str(root / "projects" / PROJECT), str(ready)]
    )
    for _ in range(100):
        if ready.exists():
            break
        time.sleep(0.1)
    assert ready.exists()
    yield proc
    _kill(proc)


# ----------------------------------------------------------------------------------- run ownership
def test_new_run_records_owner_in_both_stores(root: Path) -> None:
    state = runner.create_run(root, PROJECT, question="q")
    owner = runner.current_owner()
    assert owner["owner_pid"] > 0 and owner["owner_started_at"]
    uuid.UUID(owner["owner_instance_id"])
    on_disk = _json(root, state["run_id"])
    row = store.get_run(state["run_id"])
    for field, value in owner.items():
        assert on_disk[field] == value
        assert row[field] == value
    assert pid_mod.owner_status(owner["owner_pid"], owner["owner_started_at"]) == "alive"


# ------------------------------------------------------------------------------- process identity
def test_killed_process_is_dead_even_before_it_is_reaped() -> None:
    proc = _sleeper()
    owner = _owner_of_process(proc)
    assert pid_mod.owner_status(owner["owner_pid"], owner["owner_started_at"]) == "alive"
    proc.kill()  # no wait(): a Windows handle stays open, a POSIX zombie stays in the table
    try:
        deadline = time.monotonic() + 10
        status = "alive"
        while time.monotonic() < deadline:
            status = pid_mod.owner_status(owner["owner_pid"], owner["owner_started_at"])
            if status == "dead":
                break
            time.sleep(0.05)
        assert status == "dead"
    finally:
        proc.wait(10)


@pytest.mark.parametrize("pid,started", [(None, "x"), (0, None), (True, None), (123, "not-a-date")])
def test_missing_or_malformed_owner_is_unknown(pid, started) -> None:
    assert pid_mod.owner_status(pid, started) == "unknown"


# ------------------------------------------------------------------------------- acceptance criteria
def test_dead_owner_and_free_lease_marks_failed_interrupted_in_both_stores(
    root: Path, dead_owner: dict, caplog
) -> None:
    run_id = _seed(root, dead_owner)
    with caplog.at_level(logging.WARNING, logger="api.services.reconcile"):
        verdicts = reconcile.reconcile_interrupted_runs(root)
    v = _verdict(verdicts, run_id)
    assert (v.action, v.reason) == ("interrupted", reconcile.REASON_DEAD_OWNER)
    on_disk = _json(root, run_id)
    assert on_disk["status"] == "FAILED"
    assert on_disk["error_code"] == "interrupted"
    assert on_disk["reconciliation"]["reason"] == reconcile.REASON_DEAD_OWNER
    row = store.get_run(run_id)
    assert row["status"] == "FAILED"
    assert row["error"].startswith("interrupted:")
    assert row["completed_at"]
    assert any(
        "run reconciliation" in r.getMessage() and run_id in r.getMessage() for r in caplog.records
    )
    # the project accepts a new run again
    assert runner.create_run(root, PROJECT, question="q")["status"] == "QUEUED"


def test_queued_run_with_dead_owner_is_interrupted(root: Path, dead_owner: dict) -> None:
    run_id = _seed(root, dead_owner, status="QUEUED")
    assert _verdict(reconcile.reconcile_interrupted_runs(root), run_id).action == "interrupted"
    assert store.get_run(run_id)["status"] == "FAILED"
    assert _json(root, run_id)["error_code"] == "interrupted"


def test_lease_held_by_another_process_leaves_run_unchanged(
    root: Path, dead_owner: dict, lease_holder
) -> None:
    run_id = _seed(root, dead_owner)
    before = _run_file_bytes(root, run_id)
    v = _verdict(reconcile.reconcile_interrupted_runs(root), run_id)
    assert (v.action, v.reason) == ("unchanged", reconcile.REASON_LEASE_HELD)
    assert _run_file_bytes(root, run_id) == before
    assert store.get_run(run_id)["status"] == "RUNNING"


def test_live_owner_leaves_run_unchanged(root: Path, live_process) -> None:
    run_id = _seed(root, _owner_of_process(live_process))
    before = _run_file_bytes(root, run_id)
    v = _verdict(reconcile.reconcile_interrupted_runs(root), run_id)
    assert (v.action, v.reason) == ("unchanged", reconcile.REASON_OWNER_ALIVE)
    assert _run_file_bytes(root, run_id) == before
    assert store.get_run(run_id)["status"] == "RUNNING"


def test_reused_pid_with_different_start_time_is_dead(root: Path, live_process) -> None:
    owner = _owner_of_process(live_process)
    real = pid_mod.parse_started_at(owner["owner_started_at"])
    owner["owner_started_at"] = (real - timedelta(hours=1)).isoformat()  # same PID, another process
    run_id = _seed(root, owner)
    v = _verdict(reconcile.reconcile_interrupted_runs(root), run_id)
    assert (v.action, v.reason) == ("interrupted", reconcile.REASON_DEAD_OWNER)
    assert live_process.poll() is None  # the process now using that PID is untouched
    assert store.get_run(run_id)["status"] == "FAILED"


def test_run_without_owner_metadata_is_only_stale_suspected(root: Path) -> None:
    run_id = _seed(root, None)  # a pre-v4 run
    before = _run_file_bytes(root, run_id)
    row_before = store.get_run(run_id)
    v = _verdict(reconcile.reconcile_interrupted_runs(root), run_id)
    assert (v.action, v.reason) == ("stale_suspected", reconcile.REASON_NO_OWNER)
    assert _run_file_bytes(root, run_id) == before
    assert store.get_run(run_id) == row_before
    assert reconcile.stale_suspected_reason(run_id) == reconcile.REASON_NO_OWNER


def test_run_of_another_live_api_instance_is_unchanged(root: Path) -> None:
    """Two API instances: this process plays the other, still running, instance."""
    other = dict(runner.current_owner(), owner_instance_id=str(uuid.uuid4()))
    run_id = _seed(root, other)
    v = _verdict(reconcile.reconcile_interrupted_runs(root), run_id)
    assert (v.action, v.reason) == ("unchanged", reconcile.REASON_OWNER_ALIVE)
    assert store.get_run(run_id)["status"] == "RUNNING"


def test_run_of_the_current_instance_is_unchanged(root: Path) -> None:
    run_id = _seed(root, runner.current_owner())
    v = _verdict(reconcile.reconcile_interrupted_runs(root), run_id)
    assert (v.action, v.reason) == ("unchanged", reconcile.REASON_CURRENT_INSTANCE)


def test_completed_runs_and_artifacts_are_byte_identical(root: Path, dead_owner: dict) -> None:
    done = _seed(root, dead_owner, status="COMPLETED")
    artifact = root / "projects" / PROJECT / "metadata" / "dq_score_demo.json"
    artifact.write_text('{"score": 97}', encoding="utf-8")
    stuck = _seed(root, dead_owner)

    def snapshot() -> tuple[str, str, dict]:
        digest = lambda p: hashlib.sha256(p.read_bytes()).hexdigest()
        return digest(root / "runs" / f"{done}.json"), digest(artifact), store.get_run(done)

    before = snapshot()
    verdicts = reconcile.reconcile_interrupted_runs(root)
    assert _verdict(verdicts, stuck).action == "interrupted"
    assert all(v.run_id != done for v in verdicts)
    assert snapshot() == before


# ------------------------------------------------------------------------- API: startup and confirm
@pytest.fixture
def client(root: Path, monkeypatch):
    from api.main import app

    monkeypatch.setenv("QUAERO_API_KEY", API_KEY)
    monkeypatch.setenv("QUAERO_PROJECT_ROOT", str(root))
    return lambda: TestClient(app, headers={"X-API-Key": API_KEY})


def test_api_startup_reconciles_before_serving(root: Path, client, dead_owner: dict) -> None:
    run_id = _seed(root, dead_owner)
    with client() as c:  # entering runs the lifespan
        body = c.get(f"/projects/{PROJECT}/runs/{run_id}").json()
    assert body["status"] == "FAILED"
    assert body["error_code"] == "interrupted"
    assert body["stale_suspected"] is False


def test_stale_suspected_run_needs_explicit_confirmation(root: Path, client) -> None:
    run_id = _seed(root, None)
    with client() as c:
        url = f"/projects/{PROJECT}/runs/{run_id}"
        body = c.get(url).json()
        assert (body["status"], body["stale_suspected"]) == ("RUNNING", True)
        assert c.post(f"{url}/confirm-interrupted", json={"confirm": False}).status_code == 422
        assert c.get(url).json()["status"] == "RUNNING"
        confirmed = c.post(f"{url}/confirm-interrupted", json={"confirm": True})
        assert confirmed.status_code == 200, confirmed.text
        assert confirmed.json()["status"] == "FAILED"
        assert confirmed.json()["error_code"] == "interrupted"
        assert confirmed.json()["stale_suspected"] is False
    assert store.get_run(run_id)["status"] == "FAILED"
    assert _json(root, run_id)["reconciliation"]["reason"] == reconcile.REASON_CONFIRMED


def test_confirmation_refused_while_owner_alive_or_lease_held(
    root: Path, client, live_process, dead_owner: dict, lease_holder
) -> None:
    alive = _seed(root, _owner_of_process(live_process))
    with client() as c:
        r = c.post(f"/projects/{PROJECT}/runs/{alive}/confirm-interrupted", json={"confirm": True})
        assert r.status_code == 409
        assert r.json()["detail"]["code"] == "owner_alive"
        busy = _seed(root, dead_owner)
        r = c.post(f"/projects/{PROJECT}/runs/{busy}/confirm-interrupted", json={"confirm": True})
        assert r.status_code == 409
        assert r.json()["detail"]["code"] == "run_active"
    assert store.get_run(alive)["status"] == "RUNNING"
    assert store.get_run(busy)["status"] == "RUNNING"
