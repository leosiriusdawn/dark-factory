"""`/api/v2/dashboard/memory-evals` — memory-eval trends, verdicts and escalations.

The artifact scan runs in a worker thread behind this module's single-flight
TTL cache; ``api_memory_evals``'s docstring states what is and is not cached,
and why. ``_memory_evals_cache_clear`` is the tests' hook for emptying it.
"""

from __future__ import annotations

import asyncio
import logging

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from dashboard.api.clock import app_clock
from dashboard.config import DashboardConfig
from dashboard.data import redux_api
from dashboard.data.datum import unknown_datum
from dashboard.data.escalation_corpus import (
    CORPUS_FRESHNESS_BOUND_SECONDS,
    acquire_corpus,
    corpus_queues,
    reconciliation_queue,
)
from dashboard.data.memory_evals import build_memory_evals, root_scan_succeeded
from dashboard.data.ttl_cache import CachePolicy, TTLCache

router = APIRouter()
logger = logging.getLogger(__name__)

_MEMORY_EVALS_TTL_SECONDS = 60.0
_memory_evals_cache: TTLCache[dict] = TTLCache(
    CachePolicy(ttl_seconds=lambda: _MEMORY_EVALS_TTL_SECONDS)
)


def _memory_evals_cache_clear() -> None:
    """Clear the memory-evals TTL cache (test hook)."""
    _memory_evals_cache.clear()


@router.get('/api/v2/dashboard/memory-evals')
async def api_memory_evals(request: Request) -> JSONResponse:
    """MEMORY_EVALS — metric trends, verdicts, limits provenance and escalation parity.

    The artifact scan (every metrics-*.json across every eval dir, plus the
    limits/verdicts artifacts) runs in a worker thread via asyncio.to_thread
    behind a ~60s single-flight TTL cache, so a cold scan never blocks the
    event loop and repeated polls within the window are free. Each rebuild
    reads `now` once from the app's clock (dashboard.api.clock); it stamps
    the payload, and stamps the escalation corpus walk only if this rebuild
    triggers one.

    A scan that never REACHED the tree is served but NOT cached (cache_ok=
    root_scan_succeeded): an absent root and an unwalkable one are both O(1) to
    re-derive, so re-checking each poll costs nothing, while caching them
    would keep reporting "no evals have ever run" for a full TTL window after
    the tree lands. A build-ABORTING bug (a top-level internal_error, carrying
    no eval_id) is likewise not cached: how much of the tree is missing from
    that payload is unknown, and a bug is never a steady state. A degraded ROW
    (a corrupt metrics file, an unknown kind, or a per-eval internal_error that
    cost exactly one eval row) IS still cached — the walk happened, re-running
    it would not fix it, and that walk is the expensive thing this cache exists
    to prevent. The issue rides the payload either way, so which side of that
    line a degradation falls on costs the operator no visibility.

    Same idiom as the escalation corpus cache
    (dashboard/src/dashboard/data/escalation_corpus.py::acquire_corpus): both
    decline to cache only a scan that reached NOTHING. The asymmetry is that
    memory-evals has ONE root, so "reached nothing" and "reached not
    everything" coincide here; the corpus has N queues and must distinguish
    them.

    The escalation source is the reconciliation queue
    (escalation_corpus.py::reconciliation_queue): memory-eval regressions are
    filed onto the 8103 recon queue (memory-eval-program.md M3). It is read
    through the escalation corpus' one walk and cache, the same the Escalations
    tab reads, so a linked alarm and its escalation row cannot disagree. The
    queue joined and the queue id the payload names (MEMORY_EVALS.
    escalation_queue, the key the client's links resolve under) both come from
    that one QueueRef, so they cannot disagree either. A corpus walk that
    raises is joined as an unknown corpus, an unreadable_escalations issue on a
    payload cached like any degraded row, never a 500.
    """
    config: DashboardConfig = request.app.state.config
    memory_evals_dir = config.memory_evals_dir
    queue = reconciliation_queue(config)
    key = f'{memory_evals_dir}|{queue.directory}'
    clock = app_clock(request.app)

    async def _refresh() -> dict:
        now = clock()
        try:
            corpus = await acquire_corpus(corpus_queues(config), now=now)
        except Exception as exc:
            logger.exception('memory-evals: escalation corpus walk failed; joining no escalations')
            corpus = unknown_datum(
                f'the escalation corpus walk failed: {type(exc).__name__}: {exc}',
                CORPUS_FRESHNESS_BOUND_SECONDS,
            )
        return await asyncio.to_thread(
            build_memory_evals, memory_evals_dir, corpus, queue.id, now=now,
        )

    result = await _memory_evals_cache.get_or_refresh(key, _refresh, cache_ok=root_scan_succeeded)
    return JSONResponse(redux_api.shape_memory_evals(**result, escalation_queue=queue.id))
