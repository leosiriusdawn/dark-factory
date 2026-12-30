"""`/api/v2/dashboard/escalations`, `/escalation/{id}/{queue}` and `/escalation-analytics` — three surfaces over one corpus.

All three routes read the escalation corpus through
``dashboard.data.escalation_corpus.acquire_corpus`` and its one cache
(``plans/dashboard-one-datum-one-path-prd.md``, decision 13), so the
Escalations tab's live queue and the analytics tab's history are counted over
the same walk, at the same instant.

/escalations builds the live-queue table from that walk, attributes each
reconciliation row to the root its task is ACTIVE in (the snapshot units'
active rows), and reads each row's task card by id through
``dashboard.data.task_lookup.lookup_tasks`` — never a whole task tree
(decision 12).

/escalation/{escalation_id}/{queue_id} serves the full record the
/escalations rows omit, for the sidebar's on-demand read: one live-queue
record of the queue the ESCALATIONS subsection id names, from the same walk.

/escalation-analytics derives its aggregates from the same walk. The
derivation — the archive-wide aggregation and the pins_recovery fan-out — is
memoised per corpus GENERATION, its queues and its walk's instant, so it is
paid once per walk and cannot be served over a different walk than the one
/escalations reads. The memo is the app's ``analytics`` cache
(``dashboard.data.ttl_cache.caches``), and its policy,
``ttl_cache.py::ANALYTICS_POLICY``, is one corpus TTL long: it holds a
derivation of one cache entry, and is not a second freshness authority.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Sequence
from datetime import datetime
from typing import assert_never

import httpx
from escalation.models import Escalation
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from dashboard.api.clock import app_clock
from dashboard.config import DashboardConfig
from dashboard.data import redux_api
from dashboard.data.datum import Datum
from dashboard.data.escalation_analytics import build_escalation_analytics
from dashboard.data.escalation_corpus import (
    EscalationCorpus,
    MissKind,
    QueueKind,
    QueueRef,
    RecordMiss,
    acquire_corpus,
    corpus_queues,
    live_record,
)
from dashboard.data.escalations import (
    build_escalation_queues,
    card_datums,
    card_task_refs,
    fetch_pins_recovery,
)
from dashboard.data.escalations_wire import compact_escalations
from dashboard.data.task_lookup import lookup_tasks
from dashboard.data.task_snapshot import acquire_snapshot
from dashboard.data.ttl_cache import TTLCache, caches

logger = logging.getLogger(__name__)

router = APIRouter()


def _orchestrator_roots(queues: Sequence[QueueRef]) -> list[str]:
    return [queue.id for queue in queues if queue.kind is QueueKind.ORCHESTRATOR]


async def _active_rows(
    client: httpx.AsyncClient,
    config: DashboardConfig,
    queues: Sequence[QueueRef],
    *,
    now: datetime,
) -> dict[str, Sequence[dict]]:
    """Each orchestrator root's ACTIVE rows: the reconciliation owner probe's population."""
    roots = _orchestrator_roots(queues)
    snapshots = await asyncio.gather(
        *(acquire_snapshot(client, config, root, now=now) for root in roots),
    )
    return {
        root: snapshot.rows.value or ()
        for root, snapshot in zip(roots, snapshots, strict=True)
    }


@router.get('/api/v2/dashboard/escalations')
async def api_escalations(request: Request) -> JSONResponse:
    """ESCALATIONS — the live queues, their views over the corpus, and each row's task card.

    The block crosses compact (``dashboard.data.escalations_wire``);
    ``static/redux/escalations_wire.js::expandEscalations`` is its inverse.
    """
    config: DashboardConfig = request.app.state.config
    http_client: httpx.AsyncClient = request.app.state.http_client
    clock = app_clock(request.app)
    render_at = clock()

    queues = corpus_queues(config)
    corpus = await acquire_corpus(queues, now=render_at)
    active_rows = await _active_rows(http_client, config, queues, now=render_at)
    built = build_escalation_queues(corpus, active_rows=active_rows)
    lookup = await lookup_tasks(http_client, config, card_task_refs(built), now=render_at)

    # Resolved AFTER the fan-out, as api/merge_queue.py::api_merge_queue does:
    # every as_of above was stamped at or before this instant, never after it.
    served_at = clock()
    shaped = redux_api.shape_escalations(built, card_datums(built, lookup), served_at=served_at)
    return JSONResponse({**shaped, 'ESCALATIONS': compact_escalations(shaped['ESCALATIONS'])})


@router.get('/api/v2/dashboard/escalation/{escalation_id}/{queue_id:path}')
async def api_escalation_record(
    request: Request, escalation_id: str, queue_id: str,
) -> JSONResponse:
    """ESCALATION_RECORD — one live-queue escalation's full record, from the corpus walk /escalations reads."""
    config: DashboardConfig = request.app.state.config
    clock = app_clock(request.app)

    corpus = await acquire_corpus(corpus_queues(config), now=clock())
    if corpus.value is None:
        found: Escalation | RecordMiss = RecordMiss(
            MissKind.CORPUS_UNREAD, f'the escalation corpus was not read: {corpus.reason}',
        )
    else:
        found = live_record(corpus.value, queue_id, escalation_id)
    match found:
        case Escalation():
            return JSONResponse({'ESCALATION_RECORD': found.to_dict()})
        case RecordMiss(kind=kind, reason=reason):
            status_code, error = _miss_answer(kind)
            return JSONResponse(
                {'error': error, 'miss': kind, 'detail': reason}, status_code=status_code,
            )
        case _:
            assert_never(found)


def _miss_answer(kind: MissKind) -> tuple[int, str]:
    """The HTTP status and error code a record miss is answered with.

    Only a queue that was read and does not hold the record is a client-side
    absence; a queue the server could not read is the server's failure.
    """
    match kind:
        case MissKind.UNKNOWN_QUEUE | MissKind.ABSENT:
            return 404, 'escalation_not_found'
        case MissKind.AMBIGUOUS:
            return 409, 'escalation_ambiguous'
        case MissKind.UNREACHED | MissKind.CORPUS_UNREAD:
            return 503, 'escalation_queue_unread'
        case _:
            assert_never(kind)


# ---------------------------------------------------------------------------
# Escalation analytics, memoised per corpus generation
# ---------------------------------------------------------------------------

_AnalyticsKey = tuple[tuple[QueueRef, ...], datetime | None]

def _analytics_memo_clear() -> None:
    """Clear the analytics memo (test/admin hook)."""
    caches().analytics.clear()


async def _derive_analytics(
    client: httpx.AsyncClient,
    config: DashboardConfig,
    corpus: Datum[EscalationCorpus],
) -> dict:
    """The analytics payload over *corpus*, annotated with each project's pins.

    The pins fan-out is async and stays on this side of the ``to_thread``
    boundary: ``build_escalation_analytics`` is pure-sync, and an MCP round
    trip inside it would block a worker thread on the network.
    ``fetch_pins_recovery`` already isolates per-project failures (an
    unreachable orchestrator maps to ``None``, unknown); this guard covers
    only the unexpected, so the tab still renders one annotation short.
    """
    try:
        pins = await fetch_pins_recovery(client, config.escalation_urls)
    except Exception as exc:  # the tab must survive this
        logger.warning('pins_recovery fan-out failed (analytics served unannotated): %s', exc)
        pins = None
    return await asyncio.to_thread(build_escalation_analytics, corpus, pins_by_project=pins)


@router.get('/api/v2/dashboard/escalation-analytics')
async def api_escalation_analytics(request: Request) -> JSONResponse:
    """ESCALATION_ANALYTICS — origin/lifespan/workflow aggregates over the corpus' history."""
    config: DashboardConfig = request.app.state.config
    http_client: httpx.AsyncClient = request.app.state.http_client
    clock = app_clock(request.app)

    queues = corpus_queues(config)
    corpus = await acquire_corpus(queues, now=clock())

    async def _refresh() -> dict:
        return await _derive_analytics(http_client, config, corpus)

    memo: TTLCache[dict, _AnalyticsKey] = caches().analytics
    payload = await memo.get_or_refresh((queues, corpus.as_of), _refresh)
    return JSONResponse(
        redux_api.shape_escalation_analytics(payload, served_at=clock())
    )
