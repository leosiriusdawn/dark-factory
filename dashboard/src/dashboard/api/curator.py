"""`/api/v2/dashboard/curator` — pending curator tickets, latency centiles, caps.

Fans out ``list_tickets`` over every fused-memory URL and reads the curator
gate state, concurrently with the latency sparklines from the metrics DB and
the cap intervals from the cost DBs. Every leg is bounded by this module's
per-request budget and degrades on its own; the capped-now and per-account
summaries are computed from the gathered intervals afterwards.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime
from typing import cast

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from dashboard.api.clock import app_clock
from dashboard.config import DashboardConfig
from dashboard.data import mcp_client, redux_api
from dashboard.data import memory as memory_data
from dashboard.data.cap_history import (
    AccountsSummary,
    CapInterval,
    bucketise_cap_sparkline,
    compute_capped_now_and_windows,
    read_cap_intervals,
    summarize_accounts,
)
from dashboard.data.chart_utils import ChartData
from dashboard.data.db import DbPool
from dashboard.data.metrics import fan_out_list_tickets, get_curator_sparks
from dashboard.data.utils import safe_gather_result
from dashboard.project_dbs import cost_dbs

router = APIRouter()
logger = logging.getLogger(__name__)


_CURATOR_ENDPOINT_TIMEOUT_SECONDS = 5.0


@router.get('/api/v2/dashboard/curator')
async def api_curator(request: Request) -> JSONResponse:
    """CURATOR_STATE — pending tickets, latency centiles, capped sparkline."""
    config: DashboardConfig = request.app.state.config
    pool: DbPool = request.app.state.db
    http_client: httpx.AsyncClient = request.app.state.http_client
    now = app_clock(request.app)()

    # 1 + 2 + 3. Fan-out list_tickets, latency sparks, and cap intervals all
    #              run concurrently — the fan-out dominates latency under slow
    #              MCP, so overlapping it with DB queries cuts p95 materially.
    _empty_sparks: dict[str, dict[str, list]] = {
        'pending': {'labels': [], 'values': []},
        'p50': {'labels': [], 'values': []},
        'p90': {'labels': [], 'values': []},
        'p99': {'labels': [], 'values': []},
    }

    # Each leg resolves its own DB connection inside the gather so that a
    # transient pool.get failure (OSError, etc.) degrades only that leg —
    # safe_gather_result (applied below) absorbs the failure per-leg rather
    # than propagating out of api_curator and producing a 500.  The fan-out
    # leg uses mcp_tool_call (not pool.get) and is therefore unaffected.
    async def _sparks_leg() -> dict[str, dict[str, list]]:
        md = await pool.get(config.metrics_db)
        return await get_curator_sparks(md, days=1, now=now)

    async def _intervals_leg() -> list[CapInterval]:
        cd = await cost_dbs(config, pool)
        # days=7 matches _sample_curator look-back so caps older than 1 day are
        # not misreported as uncapped (consistent with metrics.py:323).
        return await read_cap_intervals(cd, days=7, now=now)

    fanout_r, sparks_r, intervals_r, state_r = await asyncio.gather(
        fan_out_list_tickets(
            http_client,
            config,
            timeout=_CURATOR_ENDPOINT_TIMEOUT_SECONDS,
        ),
        _sparks_leg(),
        _intervals_leg(),
        # Bounded on BOTH layers, like every other probe in task 3871: the
        # budget bounds each individual HTTP request (including pool
        # acquisition), wait_for bounds the whole operation because a cold
        # session is three posts across up to N urls. The outer bound is
        # derived via mcp_client.py::enclosing_deadline — see its docstring for
        # why it must exceed the per-request budget.
        asyncio.wait_for(
            memory_data.get_curator_state(
                http_client, config, timeout=_CURATOR_ENDPOINT_TIMEOUT_SECONDS,
            ),
            timeout=mcp_client.enclosing_deadline(_CURATOR_ENDPOINT_TIMEOUT_SECONDS),
        ),
        return_exceptions=True,
    )
    # fan_out_list_tickets never raises a normal Exception (per-root failures are
    # swallowed internally), but non-Exception BaseExceptions (CancelledError,
    # KeyboardInterrupt, SystemExit) intentionally propagate via safe_gather_result
    # so asyncio cancellation and process signals are not silenced during shutdown.
    raw_tickets, pending_total = safe_gather_result(fanout_r, ([], 0), 'curator/fan_out')
    curator_sparks = safe_gather_result(sparks_r, _empty_sparks, 'curator/sparks')
    intervals: list[CapInterval] = safe_gather_result(intervals_r, [], 'curator/intervals')
    curator_state: dict = safe_gather_result(state_r, {'offline': True}, 'curator/state')

    # Map raw MCP rows to the dashboard display shape (age_seconds, title, etc.).
    # Pure CPU — runs after the gather with no latency penalty.
    pending: list[dict] = []
    for r in raw_tickets:
        created_at_str = r.get('created_at', '')
        age_seconds: int | None = None
        if created_at_str:
            try:
                created_dt = datetime.fromisoformat(created_at_str)
                if created_dt.tzinfo is None:
                    created_dt = created_dt.replace(tzinfo=UTC)
                age_seconds = int((now - created_dt).total_seconds())
            except (ValueError, TypeError):
                age_seconds = None
        pending.append(
            {
                'ticket_id': r.get('ticket_id', ''),
                'project_id': r.get('project_id', ''),
                'title': r.get('candidate_title') or '',
                'files': r.get('files', []),
                'created_at': created_at_str,
                'age_seconds': age_seconds,
            }
        )

    # Extract account_count from the already-fetched gate dict so healthy accounts
    # with no recent cap events are counted as available (the denominator fix).
    account_count: int = (
        curator_state.get('account_count', 0) if isinstance(curator_state, dict) else 0
    )

    # capped_now (all-accounts-capped semantics via summarize_accounts) + capped_windows
    # (all-accounts simultaneously capped merge) come from one helper — single source
    # of truth shared with _sample_curator.  Pass account_count so healthy accounts
    # without recent cap events are NOT counted as capped (fixes the reported bug where
    # 1 wedged interval among N accounts showed "Capped").
    # See dashboard.data.cap_history for the semantics rationale.
    # The sparkline downstream (bucketise_cap_sparkline) renders the strict
    # all-accounts-capped window — a 1 in the sparkline means EVERY account was
    # blocked at that bucket.
    _empty_capped: ChartData = {'labels': [], 'values': []}
    try:
        capped_now, capped_windows = compute_capped_now_and_windows(intervals, account_count)
        capped_spark: ChartData = bucketise_cap_sparkline(capped_windows, now=now)
    except Exception:
        # Raise to WARNING so the silent capped_now=0 degrade is always visible in logs.
        # The prior code returned capped_now=1 when any interval was open-ended; that
        # conservative fallback would now give a false positive because the helper
        # no longer uses any-account semantics.  WARNING is the right visibility level.
        logger.warning('curator/capped_now_and_spark computation failed — degrading capped_now to 0', exc_info=True)
        capped_now = 0
        capped_spark = _empty_capped

    # Compute per-account availability summary in its own try/except so a failure
    # here does not affect capped_now / capped_spark (or vice versa).
    _empty_summary: AccountsSummary = {'total': 0, 'capped': 0, 'available': 0, 'capped_accounts': [], 'account_names': []}
    try:
        accounts_summary: AccountsSummary = summarize_accounts(intervals, total_accounts=account_count)
    except Exception:
        logger.warning('curator/accounts_summary computation failed', exc_info=True)
        accounts_summary = _empty_summary

    if 'paused' in curator_state:
        paused_reason: str | None = curator_state.get('paused_reason')
    else:
        if curator_state:
            logger.debug('curator/state: unexpected response shape %r', curator_state)
        paused_reason = None

    return JSONResponse(
        redux_api.shape_curator(
            pending=pending,
            curator_sparks=curator_sparks,
            capped_spark=cast(dict, capped_spark),
            capped_now=capped_now,
            paused_reason=paused_reason,
            pending_total=pending_total,
            accounts_summary=accounts_summary,
        )
    )
