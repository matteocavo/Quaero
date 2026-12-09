"""Health check endpoint — public, no authentication required."""

from __future__ import annotations

from fastapi import APIRouter

from api.schemas import HealthResponse

router = APIRouter(tags=["health"])


@router.get("/health", response_model=HealthResponse)
async def health() -> HealthResponse:
    """Return API health status.  No authentication required.

    ``stale_suspected_runs`` counts the active runs that startup reconciliation (#33) could not prove dead or
    alive. Only the count is public; run ids are in the authenticated run endpoints.
    """
    from api.services.reconcile import stale_suspected_runs

    return HealthResponse(stale_suspected_runs=len(stale_suspected_runs()))
