"""`/api/v2/dashboard/scheduler` — task contention, parks, overrides and pin queue.

One snapshot from ``dashboard.data.scheduler.get_scheduler_snapshot``, which
fans out over every configured project, shaped for the wire by
``redux_api.shape_scheduler``. The operator write routes that act on this
tab are proxied elsewhere.
"""

from __future__ import annotations

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from dashboard.config import DashboardConfig
from dashboard.data import redux_api
from dashboard.data.scheduler import get_scheduler_snapshot

router = APIRouter()


@router.get('/api/v2/dashboard/scheduler')
async def api_scheduler(request: Request) -> JSONResponse:
    """SCHEDULER — task contention, parks, overrides, and event sparklines."""
    config: DashboardConfig = request.app.state.config
    http_client: httpx.AsyncClient = request.app.state.http_client
    (
        rows,
        modules,
        pin_queue,
        events_by_task,
        offline_projects,
        paused_projects,
        recovery_events,
        degraded_projects,
    ), snapshot_at = await get_scheduler_snapshot(http_client, config)
    return JSONResponse(
        redux_api.shape_scheduler(
            rows=rows,
            modules=modules,
            pin_queue=pin_queue,
            events_by_task=events_by_task,
            offline_projects=offline_projects,
            degraded_projects=degraded_projects,
            paused_projects=paused_projects,
            recovery_events=recovery_events,
            snapshot_at=snapshot_at,
        )
    )
