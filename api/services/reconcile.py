"""Recover runs left QUEUED/RUNNING by an API process that exited (issue #33).

Runs execute in FastAPI ``BackgroundTasks``: if the API process exits (launcher window closed, crash) its runs stay
``QUEUED``/``RUNNING`` in ``runs/*.json`` and SQLite, and the project refuses new runs and review syncs.

At API startup only, before requests are served, :func:`reconcile_interrupted_runs` looks at every active run and
marks it ``FAILED`` with ``error_code = "interrupted"`` **only** when all of these are proven:

1. it does not belong to the current API instance;
2. no process with the recorded PID *and* start time is alive (a reused PID with another start time is dead);
3. the project write lease is free. It is taken, non-blocking, and held while both stores are written.

If any condition cannot be proven (a pre-v4 run without owner metadata, a start time this system cannot read,
an invalid project name), the run is left unchanged and only reported as *stale suspected*. Closing such a run
needs an explicit user confirmation (:func:`confirm_interrupted`), which still refuses when the owner is proven
alive or the lease is held.

Reconciliation never runs while requests are served: probing the lease could make a run that starts at that
instant fail fast with ``ProjectBusyError``.
"""

from __future__ import annotations

import logging
import os
import sqlite3
import threading
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

from api.schemas import RunStatus
from api.services import runner
from app import provenance as prov
from app.process_identity import owner_status
from pipelines.utils import normalize_name

LOGGER = logging.getLogger(__name__)

INTERRUPTED = "interrupted"
_ACTIVE = (RunStatus.QUEUED.value, RunStatus.RUNNING.value)
_OWNER_FIELDS = ("owner_instance_id", "owner_pid", "owner_started_at")

Action = Literal["interrupted", "unchanged", "stale_suspected"]

#: Reasons, one per outcome. Stable strings: tests and the API report them.
REASON_DEAD_OWNER = "owner_dead_lease_free"
REASON_CURRENT_INSTANCE = "current_instance"
REASON_OWNER_ALIVE = "owner_alive"
REASON_LEASE_HELD = "lease_held"
REASON_NO_OWNER = "owner_metadata_missing"
REASON_LIVENESS_UNKNOWN = "owner_liveness_unknown"
REASON_INVALID_PROJECT = "invalid_project"
REASON_CONFIRMED = "confirmed_by_user"


@dataclass(frozen=True)
class RunVerdict:
    run_id: str
    project: str
    action: Action
    reason: str


class ReconcileError(RuntimeError):
    """A confirmation that cannot be applied. ``status_code`` and ``code`` map to the HTTP answer."""

    def __init__(self, status_code: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message


# Runs reported as stale suspected by the last reconciliation of this process: run_id -> reason.
_stale_lock = threading.Lock()
_stale_suspected: dict[str, str] = {}


def stale_suspected_reason(run_id: str) -> str | None:
    """Why *run_id* is stale suspected, or None if the last reconciliation did not flag it."""
    with _stale_lock:
        return _stale_suspected.get(run_id)


def stale_suspected_runs() -> dict[str, str]:
    """Every run currently flagged stale suspected (run_id -> reason)."""
    with _stale_lock:
        return dict(_stale_suspected)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


# ------------------------------------------------------------------------------------------- candidates
def _json_active_runs(project_root: Path) -> dict[str, dict[str, Any]]:
    found: dict[str, dict[str, Any]] = {}
    for run_file in runner._runs_dir(project_root).glob("*.json"):
        try:
            state = runner._read_run_file(project_root, run_file)
        except Exception:
            LOGGER.warning(
                "reconcile: unreadable run file %s skipped", run_file.name, exc_info=True
            )
            continue
        if not isinstance(state, dict):
            continue
        run_id = state.get("run_id")
        if state.get("status") in _ACTIVE and run_id == run_file.stem:
            found[run_id] = state
    return found


def _db_active_runs() -> dict[str, dict[str, Any]]:
    try:
        from db import store

        return {row["run_id"]: row for row in store.list_active_runs()}
    except (sqlite3.Error, OSError):
        LOGGER.warning("reconcile: SQLite active runs unavailable", exc_info=True)
        return {}


def _owner_of(json_state: dict[str, Any] | None, db_row: dict[str, Any] | None) -> dict[str, Any]:
    """Owner metadata, from the run file first (primary store), else from SQLite."""
    for source in (json_state, db_row):
        if source and all(source.get(f) is not None for f in _OWNER_FIELDS):
            return {f: source[f] for f in _OWNER_FIELDS}
    return {}


def _lease_dirs(project_root: Path, project: str) -> list[Path]:
    """The project directories whose lease a run of *project* may hold (raw and normalised name)."""
    if not isinstance(project, str) or not project.strip():
        raise ValueError("missing project name")
    base = os.path.realpath(project_root / "projects")
    dirs: dict[
        str, Path
    ] = {}  # keyed case-insensitively where the filesystem is: one lease per directory
    for name in (project, normalize_name(project)):
        target = os.path.realpath(os.path.join(base, name))
        if not target.startswith(base + os.sep):
            raise ValueError(f"project name escapes projects/: {project!r}")
        dirs.setdefault(os.path.normcase(target), Path(target))
    return list(dirs.values())


@contextmanager
def _project_leases(project_root: Path, project: str) -> Iterator[None]:
    """Hold every lease of *project* (non-blocking). Raises ``ProjectBusyError`` if one is held.

    A project directory that does not exist has no lock file, so nobody can hold its lease: it is not created.
    """
    with ExitStack() as stack:
        for directory in _lease_dirs(project_root, project):
            if directory.is_dir():
                stack.enter_context(prov.project_write_lease(directory))
        yield


# ---------------------------------------------------------------------------------------------- marking
def _mark_interrupted(
    project_root: Path,
    run_id: str,
    project: str,
    owner: dict[str, Any],
    reason: str,
    by_instance: str,
) -> None:
    """Write FAILED/interrupted to both stores. Call while holding the project leases (lease -> SQLite)."""
    message = (
        "Interrupted: the API process that owned this run exited before it finished "
        f"(pid {owner.get('owner_pid', 'unknown')}). Start a new run."
    )
    event = {"at": _now(), "reason": reason, "by_instance": by_instance}

    state = runner._load_run(project_root, run_id)
    if state is not None and state.get("status") in _ACTIVE:
        state["status"] = RunStatus.FAILED.value
        state["error"] = message
        state["error_code"] = INTERRUPTED
        state["reconciliation"] = event
        runner._save_run(project_root, state)

    try:
        from db import store

        store.transition_run(run_id, RunStatus.FAILED.value, error=f"{INTERRUPTED}: {message}")
    except KeyError:
        pass  # a run known only to the run file (SQLite is best-effort)
    except (ValueError, sqlite3.Error, OSError) as exc:
        LOGGER.warning("reconcile: SQLite not updated for run %s: %s", run_id, exc)

    with _stale_lock:
        _stale_suspected.pop(run_id, None)
    LOGGER.warning(
        "run reconciliation: run %s of project %r marked FAILED/%s (%s; owner %s)",
        run_id,
        project,
        INTERRUPTED,
        reason,
        owner or "unknown",
    )


def _verdict_for(
    project_root: Path,
    run_id: str,
    json_state: dict[str, Any] | None,
    db_row: dict[str, Any] | None,
    current_instance: str,
) -> RunVerdict:
    project = (json_state or {}).get("project") or (db_row or {}).get("project_name") or ""
    owner = _owner_of(json_state, db_row)

    def verdict(action: Action, reason: str) -> RunVerdict:
        return RunVerdict(run_id=run_id, project=project, action=action, reason=reason)

    if not owner:
        return verdict("stale_suspected", REASON_NO_OWNER)
    if owner["owner_instance_id"] == current_instance:
        return verdict("unchanged", REASON_CURRENT_INSTANCE)
    liveness = owner_status(owner["owner_pid"], owner["owner_started_at"])
    if liveness == "alive":
        return verdict("unchanged", REASON_OWNER_ALIVE)
    if liveness != "dead":
        return verdict("stale_suspected", REASON_LIVENESS_UNKNOWN)
    try:
        with _project_leases(project_root, project):
            _mark_interrupted(
                project_root, run_id, project, owner, REASON_DEAD_OWNER, current_instance
            )
    except prov.ProjectBusyError:
        return verdict("unchanged", REASON_LEASE_HELD)
    except ValueError:
        return verdict("stale_suspected", REASON_INVALID_PROJECT)
    return verdict("interrupted", REASON_DEAD_OWNER)


# ----------------------------------------------------------------------------------------------- public
def reconcile_interrupted_runs(project_root: Path) -> list[RunVerdict]:
    """Startup reconciliation of every QUEUED/RUNNING run. Call once, before serving requests.

    Returns one verdict per active run. Never raises for a single run: a run that fails to reconcile is left
    unchanged and logged.
    """
    current_instance = runner.current_owner()["owner_instance_id"]
    json_runs = _json_active_runs(project_root)
    db_runs = _db_active_runs()
    verdicts: list[RunVerdict] = []
    stale: dict[str, str] = {}
    for run_id in dict.fromkeys([*json_runs, *db_runs]):
        try:
            v = _verdict_for(
                project_root, run_id, json_runs.get(run_id), db_runs.get(run_id), current_instance
            )
        except Exception:
            LOGGER.exception("reconcile: run %s left unchanged after an error", run_id)
            continue
        verdicts.append(v)
        if v.action == "stale_suspected":
            stale[run_id] = v.reason
    with _stale_lock:
        _stale_suspected.clear()
        _stale_suspected.update(stale)
    if verdicts:
        LOGGER.warning(
            "run reconciliation: %s",
            [asdict(v) for v in verdicts],
        )
    return verdicts


def confirm_interrupted(project_root: Path, project: str, run_id: str) -> dict[str, Any]:
    """Close an active run as FAILED/interrupted after the user confirmed it. Returns the new run state.

    Still refuses (``ReconcileError``) when the run belongs to this instance, its owner is proven alive, or the
    project lease is held: a confirmation never fails a run that is still alive.
    """
    state = runner.get_run(project_root, run_id)
    if state is None or state.get("project") != project:
        raise ReconcileError(
            404, "run_not_found", f"Run '{run_id}' not found for project '{project}'."
        )
    if state.get("status") not in _ACTIVE:
        raise ReconcileError(409, "run_not_active", "The run is not QUEUED or RUNNING.")
    current_instance = runner.current_owner()["owner_instance_id"]
    db_row = None
    try:
        from db import store

        db_row = store.get_run(run_id)
    except (sqlite3.Error, OSError):
        LOGGER.warning("reconcile: SQLite run %s unavailable", run_id, exc_info=True)
    owner = _owner_of(state, db_row)
    if owner.get("owner_instance_id") == current_instance:
        raise ReconcileError(
            409, "run_owned_by_this_instance", "This API instance is executing the run."
        )
    if owner and owner_status(owner["owner_pid"], owner["owner_started_at"]) == "alive":
        raise ReconcileError(409, "owner_alive", "The process that owns the run is still running.")
    try:
        with _project_leases(project_root, project):
            _mark_interrupted(
                project_root, run_id, project, owner, REASON_CONFIRMED, current_instance
            )
    except prov.ProjectBusyError as exc:
        raise ReconcileError(
            409, prov.RUN_ACTIVE, "A run or write is in progress for this project; retry later."
        ) from exc
    except ValueError as exc:
        raise ReconcileError(422, "invalid_project", "Invalid project name.") from exc
    return runner.get_run(project_root, run_id) or state
