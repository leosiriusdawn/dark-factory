"""Memory-endpoint shaping over ``dashboard.data.mcp_client``.

The fused-memory health readers (status, write queue, WAL, curator state,
referent-source counts) and the normalisers that turn their answers into
Datums. Every call goes out through ``mcp_client.mcp_tool_call``. Network
errors are caught at the get_* level and returned as offline dicts.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from datetime import datetime
from typing import Any

import httpx
from shared.write_queue_statuses import AWAITING_OPERATOR, CLAIMABLE, WriteQueueStatus

from dashboard.config import DashboardConfig
from dashboard.data.datum import Datum, DatumState, unknown_datum
from dashboard.data.mcp_client import invalidate_session, mcp_tool_call
from dashboard.data.mcp_fanout import (
    FANOUT_FAILURE_EXCEPTIONS,
    call_with_deadline,
    describe_exc,
    first_success,
    log_fanout_failure,
    note_fanout_success,
)

logger = logging.getLogger(__name__)


async def _first_success(
    client: httpx.AsyncClient,
    config: DashboardConfig,
    tool_name: str,
    args: dict,
    log_label: str,
    timeout: float = 10,
) -> dict:
    """Call an MCP tool on each configured URL; return the first success.

    On all-fail returns ``{'offline': True, 'error': '; '.join(errors)}``.
    This is correct for singleton-per-instance tools (e.g. ``get_status``,
    ``get_curator_state``); aggregating helpers (``get_queue_stats``,
    ``get_wal_status``) handle their own per-URL loops.

    *timeout* is the per-HTTP-request budget forwarded to each URL's
    ``mcp_tool_call``. ``first_success`` itself stays timeout-agnostic (it
    also serves tasks.py and metrics.py, which carry their own budgets) —
    the budget rides along on the ``call`` closure below.
    """
    return await first_success(
        config.fused_memory_urls,
        lambda url: mcp_tool_call(client, url, tool_name, args, timeout=timeout),
        log_label=log_label,
        offline_result=lambda errs: {'offline': True, 'error': '; '.join(errs)},
    )


async def get_memory_status(
    client: httpx.AsyncClient, config: DashboardConfig, timeout: float = 10,
) -> dict:
    """Fetch memory subsystem status, trying each configured URL.

    Returns the first successful status dict, or {offline: True, error: ...}.

    *timeout* is a per-HTTP-request budget (see :func:`mcp_tool_call`), NOT a
    bound on this call: the failover walks up to N URLs, each of which may
    perform a three-post cold-session handshake. Callers needing a hard bound
    must still wrap this in ``asyncio.wait_for`` at ``enclosing_deadline(timeout)``
    — ``metrics.py`` does.
    """
    return await _first_success(
        client, config, 'get_status', {}, 'get_status', timeout=timeout,
    )


# Intentionally NOT converted to first_success: sums/collects across ALL
# configured URLs rather than short-circuiting on the first success.
async def get_queue_stats(
    client: httpx.AsyncClient, config: DashboardConfig, timeout: float = 10,
) -> dict:
    """Fetch and aggregate write-queue stats from all configured servers.

    Counts are summed; oldest_pending_age_seconds is the max across servers.

    *timeout* is a per-HTTP-request budget (see :func:`mcp_tool_call`), NOT a
    bound on this call: unlike a first-success failover this visits ALL N
    configured URLs, so the aggregate cost scales with N. Callers needing a
    hard bound must still wrap this in ``asyncio.wait_for`` at
    ``enclosing_deadline(timeout)`` — ``metrics.py`` does.

    Each URL's attempt additionally carries ``mcp_fanout.call_with_deadline``'s
    default whole-operation deadline (resolved inside that helper at call time,
    so this loop shares one policy with ``first_success`` instead of
    re-implementing the fallback), so a server that accepts the request and
    then goes silent no longer parks this loop before it reaches the remaining
    URLs. The two bounds are complementary
    rather than redundant: the caller's outer ``wait_for`` bounds the N-URL
    aggregate, while this one stops any single URL from consuming all of it.
    An expiry is an ordinary per-URL failure here — logged, invalidated, and
    skipped, exactly like a ``ConnectError``.
    """
    merged_counts: dict[str, int] = {}
    oldest_age: float | None = None
    any_success = False
    errors: list[str] = []

    for url in config.fused_memory_urls:
        try:
            result = await call_with_deadline(
                url,
                lambda u: mcp_tool_call(client, u, 'get_queue_stats', {},
                                        timeout=timeout),
            )
        except FANOUT_FAILURE_EXCEPTIONS as e:
            # Same transition-only WARNING policy as first_success (task 3871):
            # this loop visits ALL N urls, so a partial outage used to
            # under-report queue counts at DEBUG with no journal trace at all.
            log_fanout_failure('get_queue_stats', url, e)
            invalidate_session(url)
            errors.append(f'{url}: {describe_exc(e)}')
            continue

        note_fanout_success('get_queue_stats', url)
        any_success = True
        for key, val in result.get('counts', {}).items():
            merged_counts[key] = merged_counts.get(key, 0) + (val or 0)

        age = result.get('oldest_pending_age_seconds')
        if age is not None and (oldest_age is None or age > oldest_age):
            oldest_age = age

    if not any_success:
        return {'offline': True, 'error': '; '.join(errors)}
    return {'counts': merged_counts, 'oldest_pending_age_seconds': oldest_age}


WRITE_QUEUE_FRESHNESS_BOUND_SECONDS = 30
"""How long a write-queue reading stays fresh.

It must outlast the /memory route's own fan-out (each leg is bounded at 5 s),
so the routine slow path does not serve its own probe stale — the same
reasoning as ``merge_queue.py::LIVE_QUEUE_FRESHNESS_BOUND_SECONDS``.
"""

#: The rows the queue still owes plus the ones it abandoned; in_flight and
#: completed are not shown.
_SHOWN_QUEUE_STATUSES = (*CLAIMABLE, WriteQueueStatus.DEAD)


def write_queue_datum(
    stats: Mapping[str, Any], *, measured_at: datetime,
) -> Datum[dict[str, Any]]:
    """The write queue as one Datum: the one normaliser of a get_queue_stats answer.

    A reachable answer is a fresh ``{pending, retry, parked, dead,
    awaiting_operator, oldest_pending_age_seconds}``, its counts following
    ``shared.write_queue_statuses`` and a missing count reading 0.
    ``awaiting_operator`` sums the ``AWAITING_OPERATOR`` rows, so the client
    never decides which rows wait on a human. An offline one is ``unknown``
    carrying the probe's own error verbatim: an unmeasured queue is a hole,
    never a row of zeros.
    """
    if stats.get('offline'):
        return unknown_datum(
            stats.get('error') or 'get_queue_stats reported offline without an error',
            WRITE_QUEUE_FRESHNESS_BOUND_SECONDS,
        )
    counts = stats.get('counts') or {}
    return Datum(
        {
            **{status.value: counts.get(status, 0) for status in _SHOWN_QUEUE_STATUSES},
            'awaiting_operator': sum(counts.get(status, 0) for status in AWAITING_OPERATOR),
            'oldest_pending_age_seconds': stats.get('oldest_pending_age_seconds'),
        },
        measured_at,
        DatumState.FRESH,
        None,
        WRITE_QUEUE_FRESHNESS_BOUND_SECONDS,
    )


PLAN_ROUTE_FRESHNESS_BOUND_SECONDS = WRITE_QUEUE_FRESHNESS_BOUND_SECONDS
"""How long a plan-route reading stays fresh: it rides the same /memory fan-out."""

_PLAN_ROUTE_FIELDS = (
    'state',
    'proxy_host',
    'capped_since',
    'resets_at',
    'next_probe_at',
    'parked_items',
    'judge_fail_opens_since_latch',
    'escalation_id',
)


def plan_route_datum(
    status: Mapping[str, Any], *, measured_at: datetime,
) -> Datum[dict[str, Any]]:
    """The plan route's cap latch as one Datum: the one normaliser of get_status's plan_route.

    A reachable answer is a fresh value of exactly the server's plan_route
    fields (``fused_memory.services.plan_route::PlanRouteSnapshot.to_status``).
    An offline status, an older server with no plan_route, the server's own
    ``{'error': ...}`` arm or anything but an object with a ``state`` is
    ``unknown``: an unread latch is a hole, never "ok".
    """
    if status.get('offline'):
        return unknown_datum(
            status.get('error') or 'get_status reported offline without an error',
            PLAN_ROUTE_FRESHNESS_BOUND_SECONDS,
        )
    if 'plan_route' not in status:
        return unknown_datum(
            'get_status reports no plan_route: fused-memory predates task 9944',
            PLAN_ROUTE_FRESHNESS_BOUND_SECONDS,
        )
    plan_route = status['plan_route']
    if not isinstance(plan_route, Mapping):
        return unknown_datum(
            f'get_status plan_route is not an object: {plan_route!r}',
            PLAN_ROUTE_FRESHNESS_BOUND_SECONDS,
        )
    if not isinstance(plan_route.get('state'), str):
        return unknown_datum(
            plan_route.get('error') or f'get_status plan_route carries no state: {plan_route!r}',
            PLAN_ROUTE_FRESHNESS_BOUND_SECONDS,
        )
    return Datum(
        {key: plan_route.get(key) for key in _PLAN_ROUTE_FIELDS},
        measured_at,
        DatumState.FRESH,
        None,
        PLAN_ROUTE_FRESHNESS_BOUND_SECONDS,
    )


# Intentionally NOT converted to first_success: collects a per-URL entry from
# ALL configured URLs rather than short-circuiting on the first success.
async def get_wal_status(
    client: httpx.AsyncClient, config: DashboardConfig, timeout: float = 10,
) -> dict:
    """Fetch per-store WAL checkpoint status from each fused-memory server.

    Returns ``{'stores': {server_url: {store_name: row, ...}}}`` — one
    column per server, one row per SQLite store. The frontend renders
    these as a small badge in the memory panel (red on ``busy>0`` or
    stale ``ts``, amber on missing rows, green otherwise).

    Returns ``{'offline': True, 'error': ...}`` if all configured servers
    are unreachable. Added 2026-05-14 in response to the 2026-05-13
    task-DB-loss incident — see ``docs/task-recovery-2026-05-13/``.

    *timeout* is a per-HTTP-request budget (see :func:`mcp_tool_call`), NOT a
    bound on this call: like ``get_queue_stats`` this visits ALL N configured
    URLs, so the aggregate cost scales with N. Callers needing a hard bound
    must still wrap this in ``asyncio.wait_for`` at ``enclosing_deadline(timeout)``.

    Each URL's attempt additionally carries ``mcp_fanout.call_with_deadline``'s
    default whole-operation deadline (resolved inside that helper at call time,
    the same policy ``first_success`` gets), so one silent server no longer
    costs every other server its WAL column. The
    two bounds are complementary: the caller's outer ``wait_for`` bounds the
    N-URL aggregate, this one stops any single URL from consuming all of it.
    An expiry is an ordinary per-URL failure — logged, invalidated, recorded in
    *errors*, and skipped.
    """
    per_server: dict[str, dict] = {}
    errors: list[str] = []
    for url in config.fused_memory_urls:
        try:
            result = await call_with_deadline(
                url,
                lambda u: mcp_tool_call(client, u, 'get_wal_status', {},
                                        timeout=timeout),
            )
        except FANOUT_FAILURE_EXCEPTIONS as e:
            # Transition-only WARNING, as above — a per-server WAL column can
            # vanish from the UI badge and, at DEBUG, leave nothing behind.
            log_fanout_failure('get_wal_status', url, e)
            invalidate_session(url)
            errors.append(f'{url}: {describe_exc(e)}')
            continue
        note_fanout_success('get_wal_status', url)
        per_server[url] = result.get('stores') or {}

    if not per_server:
        return {'offline': True, 'error': '; '.join(errors)}
    return {'stores': per_server}


async def get_curator_state(
    client: httpx.AsyncClient, config: DashboardConfig, timeout: float = 10,
) -> dict:
    """Fetch the curator UsageGate state from the fused-memory server.

    Returns the first successful result from any configured URL; on all-fail
    returns ``{'offline': True, 'error': ...}``. First-success semantics are
    correct because the curator UsageGate lives on a single fused-memory
    instance per the singleton-lock invariant.

    Result shape (on success):
      ``{'paused': bool, 'paused_reason': str | None,
         'soonest_open_at': str | None, 'account_count': int}``

    *timeout* is a per-HTTP-request budget (see :func:`mcp_tool_call`), NOT a
    bound on this call: the failover walks up to N URLs, each of which may
    perform a three-post cold-session handshake. ``api_curator`` wraps it in
    ``asyncio.wait_for`` at ``enclosing_deadline(timeout)``.
    """
    return await _first_success(
        client, config, 'get_curator_state', {}, 'get_curator_state',
        timeout=timeout,
    )


async def get_referent_source_counts(
    client: httpx.AsyncClient, config: DashboardConfig, timeout: float = 10, hours: int = 168,
) -> dict:
    """Fetch the per-project referent-source counts over the last *hours*.

    First-success semantics are correct: every URL reads the one write
    journal. On all-fail returns ``{'offline': True, 'error': ...}``.

    *timeout* is a per-HTTP-request budget (see :func:`mcp_tool_call`), NOT a
    bound on this call: the failover walks up to N URLs, each of which may
    perform a three-post cold-session handshake. ``api_referent_sources``
    wraps it in ``asyncio.wait_for`` at ``enclosing_deadline(timeout)``.
    """
    return await _first_success(
        client, config, 'get_referent_source_counts', {'hours': hours},
        'get_referent_source_counts', timeout=timeout,
    )


REFERENT_SOURCES_FRESHNESS_BOUND_SECONDS = 60
_NO_SHAPELESS_ENTRY = object()
_REFERENT_ENTRY_TOTALS = ('unrecorded', 'recorded')


def _is_whole_referent_entry(entry: Any, sources: list[str]) -> bool:
    """Whether *entry* carries an int per served source in ``writes``, and both totals."""
    if not (isinstance(entry, Mapping) and isinstance(entry.get('writes'), Mapping)):
        return False
    writes = entry['writes']
    return all(isinstance(writes.get(source), int) for source in sources) and all(
        isinstance(entry.get(total), int) for total in _REFERENT_ENTRY_TOTALS
    )


def referent_source_datum(
    raw: Mapping[str, Any], *, measured_at: datetime,
) -> Datum[dict[str, Any]]:
    """The referent-source window as one Datum: the one normaliser of that answer.

    An offline fan-out (an older server without the tool answers 'Unknown
    tool' as an ``isError`` reply, which arrives as one), a tool error, or any answer
    whose projects do not each carry an int ``writes`` count per served source
    plus ``unrecorded`` and ``recorded`` is ``unknown``: the client readers
    (``static/redux/memory_readings.js::referentSourceRows``) render every one
    of those counts, so a skewed deploy must not blank the tab.
    """
    if raw.get('offline') or 'error' in raw:
        return unknown_datum(
            raw.get('error') or 'get_referent_source_counts reported offline without an error',
            REFERENT_SOURCES_FRESHNESS_BOUND_SECONDS,
        )
    projects = raw.get('projects')
    if not isinstance(projects, list):
        return unknown_datum(
            'get_referent_source_counts returned no projects list: fused-memory predates task 3674',
            REFERENT_SOURCES_FRESHNESS_BOUND_SECONDS,
        )
    sources = raw.get('sources')
    if not (isinstance(sources, list) and all(isinstance(source, str) for source in sources)):
        return unknown_datum(
            f'get_referent_source_counts returned no sources list of names: {sources!r}',
            REFERENT_SOURCES_FRESHNESS_BOUND_SECONDS,
        )
    shapeless = next(
        (entry for entry in projects if not _is_whole_referent_entry(entry, sources)),
        _NO_SHAPELESS_ENTRY,
    )
    if shapeless is not _NO_SHAPELESS_ENTRY:
        return unknown_datum(
            'get_referent_source_counts project entry lacks an int writes count per source, '
            f'unrecorded or recorded: {shapeless!r}',
            REFERENT_SOURCES_FRESHNESS_BOUND_SECONDS,
        )
    return Datum(
        dict(raw), measured_at, DatumState.FRESH, None, REFERENT_SOURCES_FRESHNESS_BOUND_SECONDS,
    )
