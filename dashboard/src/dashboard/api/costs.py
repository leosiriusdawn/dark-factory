"""`/api/v2/dashboard/costs` — the COSTS payload over every project's cost DB.

Eight aggregates read the per-project runs DBs that
``dashboard.project_dbs.cost_sources`` resolves, concurrently and against one
``now``; each leg degrades on its own through ``safe_gather_result``.  Seven
read the parsed window; the provider-health series always spans the last 24 h.
"""

from __future__ import annotations

import asyncio

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from dashboard.api.clock import app_clock
from dashboard.api.window import parse_window, with_window
from dashboard.config import DashboardConfig
from dashboard.data import redux_api
from dashboard.data.costs import (
    aggregate_account_events,
    aggregate_cost_by_account,
    aggregate_cost_by_project,
    aggregate_cost_by_role,
    aggregate_cost_summary,
    aggregate_cost_trend,
)
from dashboard.data.db import DbPool
from dashboard.data.model_role import aggregate_model_role_rollup
from dashboard.data.provider_health import read_api_error_series
from dashboard.data.utils import safe_gather_result
from dashboard.project_dbs import cost_sources

router = APIRouter()


@router.get('/api/v2/dashboard/costs')
async def api_costs(request: Request) -> JSONResponse:
    """COSTS — flat summary, per-project / per-account / per-role / trend / events."""
    config: DashboardConfig = request.app.state.config
    pool: DbPool = request.app.state.db
    window = parse_window(request.query_params)
    dbs = await cost_sources(config, pool)
    now = app_clock(request.app)()
    (
        summary, by_project, by_account, by_role, trend, events, by_model_role, provider_health,
    ) = await asyncio.gather(
        aggregate_cost_summary(dbs, days=window.days, now=now),
        aggregate_cost_by_project(dbs, days=window.days, now=now),
        aggregate_cost_by_account(dbs, days=window.days, now=now),
        aggregate_cost_by_role(dbs, days=window.days, now=now),
        aggregate_cost_trend(dbs, days=window.days, now=now),
        aggregate_account_events(dbs, days=window.days, now=now),
        aggregate_model_role_rollup(dbs, days=window.days, now=now),
        read_api_error_series(dbs, now=now),
        return_exceptions=True,
    )
    shaped = redux_api.shape_costs(
        summary=safe_gather_result(summary, {}, 'costs/summary'),
        by_project=safe_gather_result(by_project, {}, 'costs/by_project'),
        by_account=safe_gather_result(by_account, {}, 'costs/by_account'),
        by_role=safe_gather_result(by_role, {}, 'costs/by_role'),
        trend=safe_gather_result(trend, {}, 'costs/trend'),
        events=safe_gather_result(events, [], 'costs/events'),
        by_model_role=safe_gather_result(
            by_model_role, {'rows': [], 'turn_cap_saturation': {}}, 'costs/by_model_role',
        ),
        provider_health=safe_gather_result(provider_health, None, 'costs/provider_health'),
    )
    return JSONResponse(with_window(shaped, window))
