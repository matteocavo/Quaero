"""Recover runs left QUEUED/RUNNING by an API process that exited (issue #33).

Runs execute in FastAPI ``BackgroundTasks``: if the API process exits (launcher window closed, crash) its runs stay
``QUEUED``/``RUNNING`` in ``runs/*.json`` and SQLite, and the project refuses new runs and review syncs.

At API startup only, before requests are served, :func:`reconcile_interrupted_runs` looks at every active run and
marks it ``FAILED`` with ``error_code = "interrupted"`` **only** when all of these are proven:

1. it does not belong to the current API instance, and it was created on this machine (``owner_host`` in the
   run file: a PID says nothing about a process on another PC sharing a synced project folder);
2. the owner process is proven gone (:func:`app.process_identity.owner_status`): no process has the PID, or
   the process with that PID has another identity (Windows kernel creation time; Linux boot ID + start ticks).
   A start time recomputed from the wall clock is never compared;
3. the project write lease is free. It is taken, non-blocking, and held while both stores are written.

If any condition cannot be proven (a pre-v4 run without owner metadata, a process identity this system cannot
read, run file and SQLite with different statuses, SQLite unreadable, an invalid project name), the run is left
unchanged and only reported as *stale suspected* (see :func:`_inconsistency` for the status rule). One
exception: a run file already marked FAILED/interrupted by an earlier reconciliation whose SQLite write did not
happen; the three conditions are proven again before SQLite is completed. Closing a stale suspected run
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
REASON_STORES_INCONSISTENT = "stores_inconsistent"
REASON_DB_UNAVAILABLE = "sqlite_unavailable"
REASON_PARTIAL_COMPLETED = "partial_reconciliation_completed"
REASON_OTHER_HOST = "owner_host_unverified"
REASON_CONFIRMED_REMOTE = "confirmed_by_user_remote_host"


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
def _json_runs(project_root: Path) -> dict[str, dict[str, Any]]:
    """Every readable run file (any status), by run id."""
    found: dict[str, dict[str, Any]] = {}
    for run_file in runner._runs_dir(project_root).glob("*.json"):
        try:
            state = runner._read_run_file(project_root, run_file)
        except Exception:
            LOGGER.warning(
                "reconcile: unreadable run file %s skipped", run_file.name, exc_info=True
            )
            continue
        if isinstance(state, dict) and state.get("run_id") == run_file.stem:
            found[run_file.stem] = state
    return found


class _DbUnavailable(Exception):
    pass


def _db_active_runs() -> dict[str, dict[str, Any]]:
    try:
        from db import store

        return {row["run_id"]: row for row in store.list_active_runs()}
    except (sqlite3.Error, OSError) as exc:
        LOGGER.warning("reconcile: SQLite active runs unavailable", exc_info=True)
        raise _DbUnavailable from exc


def _db_run(run_id: str) -> dict[str, Any] | None:
    try:
        from db import store

        return store.get_run(run_id)
    except (sqlite3.Error, OSError) as exc:
        raise _DbUnavailable from exc


def _owner_fields(source: dict[str, Any] | None) -> dict[str, Any]:
    if source and all(source.get(f) is not None for f in _OWNER_FIELDS):
        return {f: source[f] for f in _OWNER_FIELDS}
    return {}


def _owner_of(json_state: dict[str, Any] | None, db_row: dict[str, Any] | None) -> dict[str, Any]:
    """Owner metadata, from the run file first (primary store), else from SQLite."""
    return _owner_fields(json_state) or _owner_fields(db_row)


def _is_partial_reconciliation(json_state: dict[str, Any]) -> bool:
    """A run file already marked FAILED/interrupted by a reconciliation whose SQLite write did not happen."""
    return (
        json_state.get("status") == RunStatus.FAILED.value
        and json_state.get("error_code") == INTERRUPTED
        and isinstance(json_state.get("reconciliation"), dict)
    )


def _inconsistency(json_state: dict[str, Any] | None, db_row: dict[str, Any] | None) -> str | None:
    """Why the two stores disagree about an active run, or None when they agree.

    Conservative rule: the statuses must be **identical**. Run files are written first and SQLite is a secondary,
    best-effort store, so any difference (QUEUED vs RUNNING either way, active vs terminal either way) is a write
    that failed or was cut half-way, and the stores no longer tell one story: the run is only reported
    ``stale_suspected``. The single exception is a run file already marked FAILED/interrupted by an earlier
    reconciliation (``reconciliation`` record present) while SQLite is still QUEUED/RUNNING: that is this module's
    own half-written decision, completed only after the same proofs are made again. Runs that are terminal in both
    stores are never examined, even when their terminal statuses differ.
    """
    if json_state is None:
        return "run file missing"
    if db_row is None:
        return "SQLite row missing"
    if db_row.get("project_name") != json_state.get("project"):
        return "project differs"
    json_status, db_status = json_state.get("status"), db_row.get("status")
    partial = _is_partial_reconciliation(json_state) and db_status in _ACTIVE
    if json_status != db_status and not partial:
        return f"status differs (file {json_status}, SQLite {db_status})"
    json_owner, db_owner = _owner_fields(json_state), _owner_fields(db_row)
    if json_owner and db_owner and json_owner != db_owner:
        return "owner metadata differs"
    if bool(json_owner) != bool(db_owner):
        return "owner metadata in one store only"
    return None


def _liveness(owner: dict[str, Any], json_state: dict[str, Any] | None) -> str:
    """Owner liveness from the v4 metadata plus the Linux identity kept in the run file."""
    extra = json_state or {}
    return owner_status(
        owner["owner_pid"],
        owner["owner_started_at"],
        boot_id=extra.get("owner_boot_id"),
        start_ticks=extra.get("owner_start_ticks"),
    )


def _lease_dirs(project_root: Path, project: str) -> list[Path]:
    """The project directories whose lease a run of *project* may hold (raw and normalised name)."""
    if not isinstance(project, str) or not project.strip():
        raise ValueError("missing project name")
    base = os.path.realpath(project_root / "projects")
    # Keyed case-insensitively where the filesystem is: one lease per directory.
    dirs: dict[str, Path] = {}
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

    problem = _inconsistency(json_state, db_row)
    if problem is not None:
        return verdict("stale_suspected", f"{REASON_STORES_INCONSISTENT}: {problem}")
    partial = json_state is not None and _is_partial_reconciliation(json_state)
    if not owner:
        return verdict("stale_suspected", REASON_NO_OWNER)
    if owner["owner_instance_id"] == current_instance:
        return verdict("unchanged", REASON_CURRENT_INSTANCE)
    if (json_state or {}).get("owner_host") != runner.current_owner()["owner_host"]:
        # Missing, or another machine / container: this system's process table says nothing about it.
        return verdict("stale_suspected", REASON_OTHER_HOST)
    liveness = _liveness(owner, json_state)
    if liveness == "alive":
        return verdict("unchanged", REASON_OWNER_ALIVE)
    if liveness != "dead":
        return verdict("stale_suspected", REASON_LIVENESS_UNKNOWN)
    reason = REASON_PARTIAL_COMPLETED if partial else REASON_DEAD_OWNER
    try:
        with _project_leases(project_root, project):
            _mark_interrupted(project_root, run_id, project, owner, reason, current_instance)
    except prov.ProjectBusyError:
        return verdict("unchanged", REASON_LEASE_HELD)
    except ValueError:
        return verdict("stale_suspected", REASON_INVALID_PROJECT)
    return verdict("interrupted", reason)


# ----------------------------------------------------------------------------------------------- public
def reconcile_interrupted_runs(project_root: Path) -> list[RunVerdict]:
    """Startup reconciliation of every QUEUED/RUNNING run. Call once, before serving requests.

    Returns one verdict per active run. Never raises for a single run: a run that fails to reconcile is left
    unchanged and logged.
    """
    current_instance = runner.current_owner()["owner_instance_id"]
    json_runs = _json_runs(project_root)
    json_active = [r for r, s in json_runs.items() if s.get("status") in _ACTIVE]
    try:
        db_active = _db_active_runs()
    except _DbUnavailable:
        db_active = None  # SQLite cannot be read: nothing can be cross-checked, nothing is changed
    candidates = dict.fromkeys([*json_active, *(db_active or {})])

    verdicts: list[RunVerdict] = []
    stale: dict[str, str] = {}
    for run_id in candidates:
        json_state = json_runs.get(run_id)
        try:
            if db_active is None:
                project = (json_state or {}).get("project", "")
                v = RunVerdict(run_id, project, "stale_suspected", REASON_DB_UNAVAILABLE)
            else:
                db_row = db_active.get(run_id) or _db_run(run_id)
                v = _verdict_for(project_root, run_id, json_state, db_row, current_instance)
        except Exception:
            LOGGER.exception("reconcile: run %s left unchanged after an error", run_id)
            continue
        verdicts.append(v)
        if v.action == "stale_suspected":
            stale[run_id] = v.reason
        LOGGER.warning("run reconciliation event: %s", asdict(v))  # one diagnostic event per run
    with _stale_lock:
        _stale_suspected.clear()
        _stale_suspected.update(stale)
    return verdicts


def confirm_interrupted(
    project_root: Path,
    project: str,
    run_id: str,
    remote_host_acknowledged: str | None = None,
) -> dict[str, Any]:
    """Close an active run as FAILED/interrupted after the user confirmed it. Returns the new run state.

    Still refuses (``ReconcileError``) when the run belongs to this instance, its owner is proven alive, or the
    project lease is held: a confirmation never fails a run that is still alive.

    **Run of another host.** When the run file records an ``owner_host`` other than this machine (a project
    folder synced between PCs, e.g. OneDrive), nothing local proves the remote process stopped: this machine's
    process table and its file lock know nothing about the other PC. The plain confirmation is then refused
    (409 ``owner_on_other_host``, naming the host). The safe way is to start Quaero on that host, whose own
    startup reconciliation proves the facts locally. If that host is gone for good, the run can still be closed
    here by a distinct confirmation that repeats the owner's host name exactly (``remote_host_acknowledged``):
    the user states that the process on that PC is no longer running. Runs without a recorded host (legacy runs
    created before ownership existed) keep the plain confirmation.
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
    reason = REASON_CONFIRMED
    owner_host = state.get("owner_host")
    if isinstance(owner_host, str) and owner_host != runner.current_owner()["owner_host"]:
        if remote_host_acknowledged != owner_host:
            raise ReconcileError(
                409,
                "owner_on_other_host",
                f"The run was started on host '{owner_host}'. This machine cannot verify that it stopped: "
                f"start Quaero on '{owner_host}', or, if that process is certainly no longer running, confirm "
                f"again with remote_host_acknowledged='{owner_host}'.",
            )
        reason = REASON_CONFIRMED_REMOTE
    if owner and _liveness(owner, state) == "alive":
        raise ReconcileError(409, "owner_alive", "The process that owns the run is still running.")
    try:
        with _project_leases(project_root, project):
            _mark_interrupted(project_root, run_id, project, owner, reason, current_instance)
    except prov.ProjectBusyError as exc:
        raise ReconcileError(
            409, prov.RUN_ACTIVE, "A run or write is in progress for this project; retry later."
        ) from exc
    except ValueError as exc:
        raise ReconcileError(422, "invalid_project", "Invalid project name.") from exc
    return runner.get_run(project_root, run_id) or state
