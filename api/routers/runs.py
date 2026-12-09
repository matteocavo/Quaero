"""Endpoints for triggering, monitoring, and listing pipeline runs."""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, status

from api.dependencies import get_project_root, require_api_key
from api.schemas import (
    ConfirmInterruptedRequest,
    RunAcceptedResponse,
    RunHistoryResponse,
    RunRequest,
    RunStatus,
    RunStatusResponse,
)
from api.services.artifacts import _validate_identifier
from api.services.reconcile import ReconcileError, confirm_interrupted, stale_suspected_reason
from api.services.runner import create_run, execute_run, get_run

router = APIRouter(
    prefix="/projects",
    tags=["runs"],
    dependencies=[Depends(require_api_key)],
)


@router.post(
    "/{project}/run",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=RunAcceptedResponse,
)
async def trigger_run(
    project: str,
    payload: RunRequest,
    background_tasks: BackgroundTasks,
    project_root: Annotated[Path, Depends(get_project_root)],
) -> RunAcceptedResponse:
    """Trigger an async pipeline run for an existing project.

    Returns HTTP 202 immediately with a ``run_id`` for polling.

    Limitations
    -----------
    * Uses FastAPI BackgroundTasks: the run is tied to the API process.
      If that process exits, the next API start marks the run
      FAILED/interrupted once its owner is proven dead and the project
      lease is free; otherwise the run is reported ``stale_suspected``
      and can be closed with ``POST .../runs/{run_id}/confirm-interrupted``.
    * Only one active (QUEUED or RUNNING) run is allowed per project at a time.
    """
    try:
        _validate_identifier(project, "project name")
    except ValueError as exc:
        raise HTTPException(
            status_code=422,
            detail=str(exc),
        ) from exc

    source_url = str(payload.source_url) if payload.source_url else None

    try:
        run_state = create_run(
            project_root=project_root,
            project=project,
            question=payload.question,
            source_url=source_url,
        )
    except RuntimeError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc

    background_tasks.add_task(
        execute_run,
        project_root=project_root,
        run_id=run_state["run_id"],
        project=project,
        question=payload.question,
        source_url=source_url,
        metric_column=payload.metric_column,
        dimension_column=payload.dimension_column,
        aggregation=payload.aggregation,
    )

    return RunAcceptedResponse(
        run_id=run_state["run_id"],
        project=project,
        status=RunStatus.QUEUED,
    )


@router.get(
    "/{project}/runs/{run_id}",
    response_model=RunStatusResponse,
)
async def get_run_status(
    project: str,
    run_id: str,
    project_root: Annotated[Path, Depends(get_project_root)],
) -> RunStatusResponse:
    """Return the current status of a pipeline run."""
    run_state = get_run(project_root, run_id)
    if run_state is None or run_state.get("project") != project:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Run '{run_id}' not found for project '{project}'.",
        )
    return _status_response(run_state)


def _status_response(run_state: dict) -> RunStatusResponse:
    status_value = RunStatus(run_state["status"])
    return RunStatusResponse(
        run_id=run_state["run_id"],
        project=run_state["project"],
        status=status_value,
        error=run_state.get("error"),
        result_keys=run_state.get("result_keys", []),
        error_code=run_state.get("error_code"),
        stale_suspected=status_value in (RunStatus.QUEUED, RunStatus.RUNNING)
        and stale_suspected_reason(run_state["run_id"]) is not None,
    )


@router.post(
    "/{project}/runs/{run_id}/confirm-interrupted",
    response_model=RunStatusResponse,
)
async def confirm_run_interrupted(
    project: str,
    run_id: str,
    payload: ConfirmInterruptedRequest,
    project_root: Annotated[Path, Depends(get_project_root)],
) -> RunStatusResponse:
    """Close an active run as FAILED/interrupted after explicit user confirmation.

    For runs that startup reconciliation could not prove dead (``stale_suspected``). Refused with 409 when
    the run belongs to this API instance, its owning process is proven alive, or the project lease is held.
    A run started on another host is refused (409 ``owner_on_other_host``) unless ``remote_host_acknowledged``
    repeats that host's name exactly.
    """
    if not payload.confirm:
        raise HTTPException(status_code=422, detail="Set 'confirm' to true to close the run.")
    try:
        _validate_identifier(project, "project name")
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    try:
        state = confirm_interrupted(
            project_root,
            project,
            run_id,
            remote_host_acknowledged=payload.remote_host_acknowledged,
        )
    except ReconcileError as exc:
        raise HTTPException(
            status_code=exc.status_code, detail={"code": exc.code, "message": exc.message}
        ) from exc
    return _status_response(state)


@router.get(
    "/{project}/runs",
    response_model=RunHistoryResponse,
)
async def list_run_history(
    project: str,
    project_root: Annotated[Path, Depends(get_project_root)],
    limit: int = Query(default=50, ge=1, le=500, description="Max runs to return"),
) -> RunHistoryResponse:
    """Return the run history for a project from the SQLite store.

    Requires the persistence layer to be initialised (``QUAERO_DB_PATH``
    or the default ``quaero.db`` in the project root).  Returns HTTP 503 if
    the database cannot be read, so an outage is distinguishable from a
    project with no runs.  ``total`` is the full number of runs for the
    project; ``runs`` holds at most ``limit`` of them, newest first.
    """
    from db import store

    try:
        rows = store.list_runs(project_name=project, limit=limit)
        total = store.count_runs(project_name=project)
    except sqlite3.Error as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Run history is temporarily unavailable.",
        ) from exc

    from api.schemas import RunHistoryItem

    items = [
        RunHistoryItem(
            run_id=r["run_id"],
            project=r["project_name"],
            status=RunStatus(r["status"]),
            question=r.get("question"),
            source_url=r.get("source_url"),
            created_at=r["created_at"],
            started_at=r.get("started_at"),
            completed_at=r.get("completed_at"),
            error=r.get("error"),
            artifact_path=r.get("artifact_path"),
        )
        for r in rows
    ]

    return RunHistoryResponse(project=project, runs=items, total=total)
