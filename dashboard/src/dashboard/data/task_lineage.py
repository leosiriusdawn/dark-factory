"""The task lineage index: every task's PRD provenance, lineage link and status, per root.

The status is the one each task had as of the read; the PRD population
(``prd_population.py``) starts from it and corrects what may have moved since.

ACCESS (PRD ``plans/dashboard-prd-lanes-prd.md`` §4.2, §5.3), and the one
caller of :func:`dashboard.data.tasks.fetch_metadata_projection`. Each root's
index is served by the app's ``lineage`` served read
(``dashboard.data.ttl_cache.caches``): a good read is cached for the TTL of
``ttl_cache.py::LINEAGE_POLICY`` and becomes the root's last good value, one
read runs at a time, and a request waits for it at most
:data:`LINEAGE_REQUEST_WAIT_SECONDS`, past which it is served the last good
value ``stale`` (unknown before any read succeeded). A failed read is held in
the app's ``lineage_failed_reads`` cache for the retry interval, the TTL of
``ttl_cache.py::LINEAGE_FAILED_READS_POLICY``, and served to every request in
that interval, as the last good value ``stale`` with the failure, or as the
failure's unknown. No request is held past that wait.

The module reads no clock itself. The caches time the TTL and the retry
interval on their own clock, from when a read lands. Every instant on a
served Datum is the caller's injected *now*, and a read's ``as_of`` is the
*now* of the request that started it, so the index never claims a
measurement newer than it is.
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType

import httpx

from dashboard.config import DashboardConfig
from dashboard.data.datum import Datum, DatumState, unknown_datum
from dashboard.data.prd_attribution import LINEAGE_METADATA_KEYS, LineageEntry, lineage_entry
from dashboard.data.served_read import ServedRead
from dashboard.data.tasks import TaskReadOffline, fetch_metadata_projection
from dashboard.data.ttl_cache import LINEAGE_POLICY, TTLCache, caches

logger = logging.getLogger(__name__)

# THE TTL. A root's good read is served from the cache without another read
# for the TTL of ``ttl_cache.py::LINEAGE_POLICY``, timed from when it
# landed.
#
# Lineage moves only when tasks are filed or relinked, so five minutes of lag
# costs a PRD view little, while one unpaged projected read puts ~4.9 MB on the
# wire (measured 2026-12-03 on dark-factory, ~12.5k tasks: the tools/call
# response carries the rows twice, as text and as structuredContent) — not a
# read to repeat on every 3 s poll. Carrying the status costs the read no
# measurable time (measured 2026-12-02). A status that moves inside the TTL is
# corrected by the PRD population's confirmation read, not by reading lineage
# sooner.
#
# THE JOIN. Both lineage caches' lock bounds are 2 x LINEAGE_READ_TIMEOUT
# (``test_prds_budget.py`` pins each above it), so a request queued behind a
# read still in flight waits for it, success or failure, rather than
# bypassing the lock and running a read of its own.

LINEAGE_FRESHNESS_BOUND_SECONDS = int(3 * LINEAGE_POLICY.resolve_ttl())
"""The lineage Datum's freshness bound, three TTLs.

It must exceed the TTL of ``ttl_cache.py::LINEAGE_POLICY``, because a cached
read is served without a refresh for that long and must still read fresh.
Nothing else waits for it: a failed read is served ``stale`` at once, whatever
the last good read's age, and is held for the retry interval; a refresh still
in flight past the request's wait serves the last good read ``stale`` too. So
this bound only ages a cached read served more than the bound after its
``as_of``.
"""

LINEAGE_PER_CALL_TIMEOUT = 15.0
"""Budget for each phase of one HTTP request of the projected read
(``mcp_client.py::mcp_tool_call``).

fused-memory answers with ``json_response`` (``fused-memory/config/config.yaml``),
so the read phase of the tools/call waits while the server builds the whole
response: the bounded quantity is the time to the response headers. Measured
2026-12-03 at 1-min load 116-206 on 32 cores, 30 reads per root: dark-factory
median 1.99 s, max 3.64 s; reify median 1.98 s, max 5.36 s. At load ~240 a
max of 8.43 s was seen.

Sized at 1.5x a 10.0 s ceiling on that time. The ceiling clears that 8.43 s
max; a longer wait is a server stall to investigate, not build cost to absorb.
Generosity costs no request latency: a request waits at most
:data:`LINEAGE_REQUEST_WAIT_SECONDS`, and :data:`LINEAGE_READ_TIMEOUT` ends a
hung read. A spurious timeout serves stale lineage and makes the server
rebuild the response on the retry.
"""

LINEAGE_READ_TIMEOUT = 50.0
"""Whole-read bound, applied with ``asyncio.wait_for`` around the projected read.

At least ``len(tasks.COLD_SESSION_POSTS)`` x :data:`LINEAGE_PER_CALL_TIMEOUT`
plus headroom, and far below the TTL of ``ttl_cache.py::LINEAGE_POLICY``, so a hung read frees
its slot before the next refresh is due. Only this enclosing bound ends an
httpcore connection-lock hang (the 19.8 h incident); the per-request timeout
does not.
"""

LINEAGE_REQUEST_WAIT_SECONDS = 5.0
"""Longest a request waits on an in-flight read before it is served its root's
last good read: it covers a cold first read on the common path."""

# THE RETRY INTERVAL. A failed read is held and served to every request for
# the TTL of ``ttl_cache.py::LINEAGE_FAILED_READS_POLICY`` before the
# next attempt, so a down substrate is not asked again by every poll.
#
# Timed from when the read ended, so a read that LINEAGE_READ_TIMEOUT ends is
# held as long as one that failed at once. A silent server trips
# LINEAGE_PER_CALL_TIMEOUT first; the whole-read bound ends only a hang or a
# run of slow posts.


@dataclass(frozen=True, slots=True)
class TaskLineage:
    """One read's index: each task's lineage entry, and its status as of the read.

    ``statuses`` holds only the tasks whose status the read carried as a
    string. Both mappings are read-only, and the cache hands out the same
    object for as long as it holds the read, so a consumer may memoise on
    ``entries``' identity.
    """

    entries: Mapping[int, LineageEntry]
    statuses: Mapping[int, str]


async def acquire_lineage(
    client: httpx.AsyncClient,
    config: DashboardConfig,
    project_root: str | os.PathLike[str],
    *,
    now: datetime,
) -> Datum[TaskLineage]:
    """*project_root*'s lineage index as it reads at *now*, refreshed when due."""
    root = str(project_root)
    registry = caches()
    lineage: ServedRead[str, TaskLineage] = registry.lineage
    # Each root's failed read, held for the retry interval. A success is never
    # held here, so a read is skipped only while a failure is.
    failed_reads: TTLCache[Datum[TaskLineage], str] = registry.lineage_failed_reads

    async def read_unless_failed() -> Datum[TaskLineage]:
        return await failed_reads.get_or_refresh(
            root, lambda: _read(client, config, root, started=now), cache_ok=_failed,
        )

    return await lineage.serve(
        root, read_unless_failed, now=now,
        freshness_bound_seconds=LINEAGE_FRESHNESS_BOUND_SECONDS,
        wait_seconds=LINEAGE_REQUEST_WAIT_SECONDS,
    )


def clear_lineage_state() -> None:
    """Forget every root's cached, last good and failed read; a read in flight lands nowhere.

    It is not cancelled: it ends within :data:`LINEAGE_READ_TIMEOUT`, into
    caches that no longer hold its root.
    """
    registry = caches()
    registry.lineage.clear()
    registry.lineage_failed_reads.clear()


def _failed(datum: Datum[TaskLineage]) -> bool:
    return datum.value is None


async def _read(
    client: httpx.AsyncClient, config: DashboardConfig, root: str, *, started: datetime,
) -> Datum[TaskLineage]:
    """One bounded projected read: the index measured at *started*, or unknown naming why.

    A timeout or an offline substrate is an outage and is answered quietly.
    Any other exception, from the read or from parsing its rows, is our own
    bug, and is logged with its traceback as well.
    """
    try:
        rows = await asyncio.wait_for(
            fetch_metadata_projection(
                client, config, root,
                metadata_keys=LINEAGE_METADATA_KEYS, timeout=LINEAGE_PER_CALL_TIMEOUT,
            ),
            LINEAGE_READ_TIMEOUT,
        )
        if isinstance(rows, TaskReadOffline):
            return unknown_datum(rows.detail, LINEAGE_FRESHNESS_BOUND_SECONDS)
        lineage = TaskLineage(
            entries=MappingProxyType({row.id: lineage_entry(row.metadata, root) for row in rows}),
            statuses=MappingProxyType(
                {row.id: row.status for row in rows if row.status is not None},
            ),
        )
    except TimeoutError:
        return unknown_datum(
            f'lineage read exceeded its {LINEAGE_READ_TIMEOUT}s budget',
            LINEAGE_FRESHNESS_BOUND_SECONDS,
        )
    except Exception as exc:
        logger.warning(
            'project %s: unexpected error while reading its lineage index, which keeps '
            'its last good read (or none); this is a BUG, not an outage',
            root, exc_info=True,
        )
        return unknown_datum(
            f'lineage read raised {type(exc).__name__}: {exc}', LINEAGE_FRESHNESS_BOUND_SECONDS,
        )
    return Datum(
        value=lineage,
        as_of=started,
        state=DatumState.FRESH,
        reason=None,
        freshness_bound_seconds=LINEAGE_FRESHNESS_BOUND_SECONDS,
    )

