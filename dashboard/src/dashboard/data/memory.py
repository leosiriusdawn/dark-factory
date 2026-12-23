"""Memory-endpoint shaping over ``dashboard.data.mcp_client``.

The fused-memory health readers (status, write queue, WAL, curator state,
referent-source counts) and the normalisers that turn their answers into
Datums. Every call goes out through ``mcp_client.mcp_tool_call``. Network
errors are caught at the get_* level and returned as offline dicts.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, TypeGuard

import httpx
from shared.write_queue_statuses import AWAITING_OPERATOR, CLAIMABLE, WriteQueueStatus

from dashboard.config import DashboardConfig
from dashboard.data.datum import Datum, DatumState, unknown_datum
from dashboard.data.mcp_client import mcp_tool_call
from dashboard.data.mcp_fanout import first_success

logger = logging.getLogger(__name__)


def _offline(errors: list[str]) -> dict[str, Any]:
    """This module's one offline answer: every path failed, each failure named."""
    return {'offline': True, 'error': '; '.join(errors)}


async def _first_success(
    client: httpx.AsyncClient,
    config: DashboardConfig,
    tool_name: str,
    args: dict,
    log_label: str,
    timeout: float = 10,
) -> dict:
    """Call an MCP tool on each configured URL; return the first success.

    On all-fail returns :func:`_offline`'s ``{'offline': True, 'error': ...}``.
    The queue and WAL reads, which also need the answering path, go through
    :func:`_read_via_first_path` instead.

    *timeout* is the per-HTTP-request budget forwarded to each URL's
    ``mcp_tool_call``. ``first_success`` itself stays timeout-agnostic (it
    also serves tasks.py and metrics.py, which carry their own budgets) —
    the budget rides along on the ``call`` closure below.
    """
    return await first_success(
        config.fused_memory_urls,
        lambda url: mcp_tool_call(client, url, tool_name, args, timeout=timeout),
        log_label=log_label,
        offline_result=_offline,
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


@dataclass(frozen=True)
class _PathReading:
    """One failover read: the path that answered, the paths that failed before it, its answer."""

    url: str
    failed_paths: tuple[str, ...]
    payload: dict[str, Any]


async def _read_via_first_path(
    client: httpx.AsyncClient, config: DashboardConfig, tool_name: str, *, timeout: float,
) -> _PathReading | dict[str, Any]:
    """Read *tool_name* through ``first_success``; a :class:`_PathReading` or :func:`_offline`'s dict.

    ``first_success`` tries the paths in order and returns the first answer,
    so every path before the answering one failed: ``failed_paths`` is read
    off that order. A reply that is not an object is a bad reply and fails
    over like any other.
    """
    urls = config.fused_memory_urls

    async def call(url: str) -> _PathReading:
        payload = await mcp_tool_call(client, url, tool_name, {}, timeout=timeout)
        if not isinstance(payload, dict):
            raise ValueError(f'{tool_name} answered {type(payload).__name__}, not an object')
        return _PathReading(url, tuple(urls[:urls.index(url)]), payload)

    return await first_success(
        urls,
        call,
        log_label=tool_name,
        offline_result=_offline,
    )


async def get_queue_stats(
    client: httpx.AsyncClient, config: DashboardConfig, timeout: float = 10,
) -> dict:
    """Fetch write-queue stats from the one store, failing over across its network paths.

    Returns ``{'counts', 'oldest_pending_age_seconds', 'failed_paths'}`` from
    the first path that answers, ``failed_paths`` naming the paths that failed
    before it, or ``{'offline': True, 'error': ...}`` when every path fails.
    ``DASHBOARD_FUSED_MEMORY_URLS`` is failover-only, not sharding, so one
    answer is the whole reading and nothing is summed.

    *timeout* is a per-HTTP-request budget (see :func:`mcp_tool_call`), NOT a
    bound on this call; each path's attempt also carries ``first_success``'s
    whole-operation deadline. Callers needing a hard bound must still wrap
    this in ``asyncio.wait_for`` at ``enclosing_deadline(timeout)`` —
    ``metrics.py`` does.
    """
    reading = await _read_via_first_path(client, config, 'get_queue_stats', timeout=timeout)
    if not isinstance(reading, _PathReading):
        return reading
    return {
        'counts': reading.payload.get('counts') or {},
        'oldest_pending_age_seconds': reading.payload.get('oldest_pending_age_seconds'),
        'failed_paths': list(reading.failed_paths),
    }


MEMORY_FANOUT_FRESHNESS_BOUND_SECONDS = 30
"""How long any reading taken by the /memory route's fan-out stays fresh.

It bounds the get_status and get_queue_stats readings alike. It must outlast
the route's own fan-out (each leg is bounded at 5 s), so the routine slow path
does not serve its own probe stale — the same reasoning as
``merge_queue.py::LIVE_QUEUE_FRESHNESS_BOUND_SECONDS``.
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

    ``failed_paths`` names the network paths that failed before the one that
    answered. The reading stays fresh: under failover any path's answer is a
    whole measurement of the one store.
    """
    if stats.get('offline'):
        return unknown_datum(
            stats.get('error') or 'get_queue_stats reported offline without an error',
            MEMORY_FANOUT_FRESHNESS_BOUND_SECONDS,
        )
    counts = stats.get('counts') or {}
    return Datum(
        {
            **{status.value: counts.get(status, 0) for status in _SHOWN_QUEUE_STATUSES},
            'awaiting_operator': sum(counts.get(status, 0) for status in AWAITING_OPERATOR),
            'oldest_pending_age_seconds': stats.get('oldest_pending_age_seconds'),
            'failed_paths': list(stats.get('failed_paths') or ()),
        },
        measured_at,
        DatumState.FRESH,
        None,
        MEMORY_FANOUT_FRESHNESS_BOUND_SECONDS,
    )


@dataclass(frozen=True, slots=True)
class StoreCount:
    """Where one backend's total lives in a get_status answer.

    ``store`` names the backend's connectivity block; ``project_field`` names
    that backend's count in each ``projects[pid]`` entry.
    """

    store: str
    project_field: str


GRAPHITI_NODES = StoreCount('graphiti', 'graphiti_nodes')
MEM0_MEMORIES = StoreCount('mem0', 'mem0_memories')
STORE_COUNTS: tuple[StoreCount, ...] = (GRAPHITI_NODES, MEM0_MEMORIES)
"""Every backend whose total /memory serves."""


def _is_measured_count(n: object) -> TypeGuard[int]:
    return type(n) is int and n >= 0


def store_total_datum(
    status: Mapping[str, Any], count: StoreCount, *, measured_at: datetime,
) -> Datum[int]:
    """One store's total as one Datum: the one normaliser of a get_status answer.

    Two producer facts (``fused-memory/src/fused_memory/services/memory_service.py::get_status``)
    decide the arms: a per-project count of -1 marks that project's count as
    failed, and a backend whose listing failed (``connected`` False) still has
    every project's count zero-filled. So a total is a hole unless its backend
    reports ``connected`` True; a failed project makes it a ``lower_bound`` over
    the measured ones, naming the failed; and with nothing measured it is a hole.
    """
    bound = MEMORY_FANOUT_FRESHNESS_BOUND_SECONDS
    if status.get('offline'):
        return unknown_datum(
            status.get('error') or 'get_status reported offline without an error', bound,
        )
    served_block = status.get(count.store)
    block: Mapping[str, Any] = served_block if isinstance(served_block, Mapping) else {}
    connected = block.get('connected')
    if connected is False:
        return unknown_datum(
            f'{count.store} not connected: {block.get("error") or "no error reported"}', bound,
        )
    if connected is not True:
        return unknown_datum(f'get_status did not report {count.store} connectivity', bound)
    projects = status.get('projects')
    if not isinstance(projects, Mapping):
        return unknown_datum('get_status served no per-project counts', bound)

    measured: list[int] = []
    failed: list[str] = []
    for pid, entry in projects.items():
        n = entry.get(count.project_field) if isinstance(entry, Mapping) else None
        if _is_measured_count(n):
            measured.append(n)
        else:
            failed.append(pid)
    failed.sort()

    if failed and not measured:
        return unknown_datum(
            f'{count.project_field} failed for every project: ' + ', '.join(failed), bound,
        )
    if failed:
        return Datum(
            sum(measured),
            measured_at,
            DatumState.LOWER_BOUND,
            f'the total excludes the projects whose {count.project_field} failed: '
            + ', '.join(failed),
            bound,
        )
    return Datum(sum(measured), measured_at, DatumState.FRESH, None, bound)


PLAN_ROUTE_FRESHNESS_BOUND_SECONDS = MEMORY_FANOUT_FRESHNESS_BOUND_SECONDS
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


async def get_wal_status(
    client: httpx.AsyncClient, config: DashboardConfig, timeout: float = 10,
) -> dict:
    """Fetch per-store WAL checkpoint status, failing over across the store's network paths.

    Returns ``{'stores': {answering_url: {store_name: row, ...}}}`` from the
    first path that answers, or ``{'offline': True, 'error': ...}`` when every
    path fails. The frontend renders it as a small badge in the memory panel
    (red on ``busy>0`` or stale ``ts``, amber on missing rows, green
    otherwise).

    *timeout* is a per-HTTP-request budget (see :func:`mcp_tool_call`), NOT a
    bound on this call; each path's attempt also carries ``first_success``'s
    whole-operation deadline. Callers needing a hard bound must still wrap
    this in ``asyncio.wait_for`` at ``enclosing_deadline(timeout)``.
    """
    reading = await _read_via_first_path(client, config, 'get_wal_status', timeout=timeout)
    if not isinstance(reading, _PathReading):
        return reading
    return {'stores': {reading.url: reading.payload.get('stores') or {}}}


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
