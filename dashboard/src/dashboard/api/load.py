"""`/api/load` — host load metrics from the load-samples DB.

Serves the latest value and a 60-sample sparkline for each known metric,
read by ``dashboard.data.load.get_load_metrics``.
"""

from __future__ import annotations

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from dashboard.config import DashboardConfig
from dashboard.data.db import DbPool
from dashboard.data.load import get_load_metrics

router = APIRouter()


@router.get('/api/load')
async def api_load(request: Request) -> JSONResponse:
    """Host load metrics — latest value + 60-sample sparkline for each of the 9 known metrics."""
    config: DashboardConfig = request.app.state.config
    pool: DbPool = request.app.state.db
    db = await pool.get(config.load_samples_db)
    result = await get_load_metrics(db)
    return JSONResponse(result)
