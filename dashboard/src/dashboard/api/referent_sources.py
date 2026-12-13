"""`/api/v2/dashboard/referent-sources` — per-project referent declarations over the last week.

One MCP leg, bounded twice: a per-request budget reaches every post, and
``asyncio.wait_for`` caps the whole failover so a hung leg degrades to an
unknown Datum rather than holding the request.
"""

from __future__ import annotations

import asyncio

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from dashboard.api.clock import app_clock
from dashboard.config import DashboardConfig
from dashboard.data import memory as memory_data
from dashboard.data import redux_api
from dashboard.data.datum import Datum, unknown_datum
from dashboard.data.mcp_fanout import describe_exc

router = APIRouter()

_REFERENT_SOURCES_TIMEOUT_SECONDS = 5.0
_WINDOW_HOURS = 168


@router.get('/api/v2/dashboard/referent-sources')
async def api_referent_sources(request: Request) -> JSONResponse:
    """REFERENT_SOURCE_COUNTS: the declared / metadata / derived / none window per project."""
    http_client = request.app.state.http_client
    config: DashboardConfig = request.app.state.config
    clock = app_clock(request.app)
    render_at = clock()
    datum: Datum
    try:
        raw = await asyncio.wait_for(
            memory_data.get_referent_source_counts(
                http_client, config, timeout=_REFERENT_SOURCES_TIMEOUT_SECONDS, hours=_WINDOW_HOURS,
            ),
            timeout=memory_data.enclosing_deadline(_REFERENT_SOURCES_TIMEOUT_SECONDS),
        )
        datum = memory_data.referent_source_datum(raw, measured_at=render_at)
    except Exception as exc:
        datum = unknown_datum(
            f'get_referent_source_counts failed: {describe_exc(exc)}',
            memory_data.REFERENT_SOURCES_FRESHNESS_BOUND_SECONDS,
        )
    return JSONResponse(
        redux_api.shape_referent_source_counts(datum, served_at=clock()),
    )
