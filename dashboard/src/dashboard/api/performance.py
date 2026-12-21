"""`/api/v2/dashboard/performance` — per-project performance cards and histories.

Reads every configured project's runs DB and escalation queue directory,
resolved by ``_performance_resources``, over one parsed window (default 7d).
An unreadable card listing is served as an unread listing Datum, never a 500.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import aiosqlite
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from shared.project_layout import escalation_queue_dir, runs_db

from dashboard.api.clock import app_clock
from dashboard.api.window import parse_window, with_window
from dashboard.config import DashboardConfig
from dashboard.data import redux_api
from dashboard.data.db import DbPool
from dashboard.data.mcp_fanout import describe_exc
from dashboard.data.performance import (
    aggregate_performance_cards,
    aggregate_performance_history,
    unread_listing,
)
from dashboard.data.utils import safe_gather_result

router = APIRouter()


async def _performance_resources(
    config: DashboardConfig,
    pool: DbPool,
) -> tuple[list[aiosqlite.Connection | None], list[Path]]:
    """Return ``(dbs, esc_dirs)`` for the performance API."""
    roots = config.all_project_roots
    dbs = [await pool.get(runs_db(root)) for root in roots]
    esc_dirs = [escalation_queue_dir(root) for root in roots]
    return dbs, esc_dirs


@router.get('/api/v2/dashboard/performance')
async def api_performance(request: Request) -> JSONResponse:
    """PERFORMANCE + PERFORMANCE_LISTING + served_at — per-project cards Datum, sparkline histories, and the listing's provenance."""
    config: DashboardConfig = request.app.state.config
    pool: DbPool = request.app.state.db
    dbs, esc_dirs = await _performance_resources(config, pool)
    window = parse_window(request.query_params, default='7d')
    now = app_clock(request.app)()
    cards_r, history_r = await asyncio.gather(
        aggregate_performance_cards(dbs, esc_dirs, days=window.days, now=now),
        aggregate_performance_history(dbs, days=window.days, now=now),
        return_exceptions=True,
    )
    if isinstance(cards_r, BaseException):
        listing = safe_gather_result(
            cards_r,
            unread_listing(
                f'the performance cards could not be read: {describe_exc(cards_r)}',
                days=window.days,
            ),
            'perf/cards',
        )
    else:
        listing = cards_r
    shaped = redux_api.shape_performance(
        listing=listing,
        history=safe_gather_result(history_r, {}, 'perf/history'),
        served_at=now,
    )
    return JSONResponse(with_window(shaped, window))
