"""`/api/v2/dashboard/recon` — reconciliation buffer, bursts, runs and verdict.

Five reads of the reconciliation DB plus the recon sparklines from the
metrics DB run concurrently; each leg degrades on its own through
``safe_gather_result``.
"""

from __future__ import annotations

import asyncio

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from dashboard.api.clock import app_clock
from dashboard.config import DashboardConfig
from dashboard.data import redux_api
from dashboard.data.db import DbPool
from dashboard.data.metrics import get_recon_sparks
from dashboard.data.reconciliation import (
    get_buffer_stats,
    get_burst_state,
    get_latest_verdict,
    get_recent_runs,
    get_watermarks,
    partition_burst_state,
)
from dashboard.data.utils import safe_gather_result

router = APIRouter()


@router.get('/api/v2/dashboard/recon')
async def api_recon(request: Request) -> JSONResponse:
    """RECON_STATE + AGENTS — latest reconciliation buffer/burst/runs/verdict."""
    now = app_clock(request.app)()
    config: DashboardConfig = request.app.state.config
    pool: DbPool = request.app.state.db
    db = await pool.get(config.reconciliation_db)

    metrics_db = await pool.get(config.metrics_db)
    bs_r, burst_r, wm_r, verdict_r, runs_r, sparks_r = await asyncio.gather(
        get_buffer_stats(db, now=now),
        get_burst_state(db, now=now),
        get_watermarks(db),
        get_latest_verdict(db),
        get_recent_runs(db),
        get_recon_sparks(metrics_db, days=1, now=now),
        return_exceptions=True,
    )
    buffer_stats = safe_gather_result(
        bs_r,
        {'buffered_count': 0, 'oldest_event_age_seconds': None},
        'recon/buffer',
    )
    burst_state_raw = safe_gather_result(burst_r, [], 'recon/burst')
    active_burst, _ = partition_burst_state(burst_state_raw, now=now)
    watermarks = safe_gather_result(wm_r, [], 'recon/watermarks')
    verdict = safe_gather_result(verdict_r, None, 'recon/verdict')
    runs = safe_gather_result(runs_r, [], 'recon/runs')
    sparks = safe_gather_result(
        sparks_r,
        {
            'buffered_count': {'labels': [], 'values': []},
            'active_agents': {'labels': [], 'values': []},
        },
        'recon/sparks',
    )
    return JSONResponse(
        redux_api.shape_recon(
            buffer_stats=buffer_stats,
            burst_state=active_burst,
            watermarks=watermarks,
            verdict=verdict,
            runs=runs,
            sparks=sparks,
        )
    )
