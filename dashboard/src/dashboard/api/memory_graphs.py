"""`/api/v2/dashboard/memory-graphs` — MEMORY_OPS from the write journal.

One read of the write-journal DB. A failed read is served as an unknown
Datum carrying the failure, never a 500.
"""

from __future__ import annotations

import logging

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from dashboard.api.clock import app_clock
from dashboard.config import DashboardConfig
from dashboard.data import redux_api
from dashboard.data.datum import unknown_datum
from dashboard.data.db import DbPool
from dashboard.data.write_journal import MEMORY_OPS_FRESHNESS_BOUND_SECONDS, get_memory_ops

router = APIRouter()
logger = logging.getLogger(__name__)


@router.get('/api/v2/dashboard/memory-graphs')
async def api_memory_graphs(request: Request) -> JSONResponse:
    """MEMORY_OPS from the write journal; a failed read is an unknown reading, never a 500."""
    config: DashboardConfig = request.app.state.config
    pool: DbPool = request.app.state.db
    clock = app_clock(request.app)
    db = await pool.get(config.write_journal_db)
    render_at = clock()
    try:
        ops = await get_memory_ops(db, now=render_at)
    except Exception as exc:
        logger.warning('memory-graphs: memory ops read failed', exc_info=True)
        ops = unknown_datum(
            f'memory ops read failed: {type(exc).__name__}: {exc}',
            MEMORY_OPS_FRESHNESS_BOUND_SECONDS,
        )
    served_at = clock()
    return JSONResponse(redux_api.shape_memory_graphs(ops, served_at=served_at))
