"""The ``/healthz`` deep diagnostic: a bounded verdict over the dashboard's
databases and its MCP fan-out, deliberately wired to nothing that restarts
(``plans/dashboard-availability-prd.md`` task epsilon, Resolved-decision 1).
"""

from __future__ import annotations

import asyncio
import functools
import logging
import threading
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any, NamedTuple, Protocol

import httpx
from fastapi import APIRouter, FastAPI, Request
from fastapi.responses import JSONResponse
from shared.asyncio_tasks import abandon_task, cancel_all_within, track_task

from dashboard.config import DashboardConfig
from dashboard.data.db import DbPool
from dashboard.data.task_snapshot import ROW_READ_FIELDS, ROW_READ_STATUSES
from dashboard.data.tasks import fetch_task_page

logger = logging.getLogger(__name__)

THREAD_LIMIT = 50

# How long aclose() waits for the probe tasks it cancels to unwind.
_ACLOSE_TIMEOUT_SECONDS = 1.0


class ProbeVerdict(StrEnum):
    OK = 'ok'
    FAILED = 'failed'
    TIMEOUT = 'timeout'
    ERROR = 'error'
    UNAVAILABLE = 'unavailable'
    PROBING = 'probing'
    DEADLINE_EXCEEDED = 'deadline_exceeded'

    @property
    def is_healthy(self) -> bool:
        """An absent DB (UNAVAILABLE) and a fan-out that has shown nothing yet
        (PROBING) are not claims of ill-health."""
        return self in _HEALTHY

    @property
    def is_deadline(self) -> bool:
        """Budget expiry ONLY: a probe that failed fast by raising is ERROR,
        and must not claim the handler blew its budget."""
        return self in _DEADLINE


_HEALTHY = frozenset({ProbeVerdict.OK, ProbeVerdict.UNAVAILABLE, ProbeVerdict.PROBING})
_DEADLINE = frozenset({ProbeVerdict.TIMEOUT, ProbeVerdict.DEADLINE_EXCEEDED})


@dataclass(frozen=True, slots=True, kw_only=True)
class HealthBudget:
    """The whole-check deadline and the per-probe timeouts that must fit in it."""

    total_seconds: float
    db_probe_seconds: float
    db_probe_count: int
    mcp_probe_seconds: float
    mcp_ok_grace_seconds: float
    mcp_outstanding_limit_seconds: float

    def __post_init__(self) -> None:
        for name in ('total_seconds', 'db_probe_seconds', 'mcp_probe_seconds'):
            value = getattr(self, name)
            if not value > 0:
                raise ValueError(f'HealthBudget.{name} must be > 0, got {name}={value!r}')
        for name in ('db_probe_count', 'mcp_ok_grace_seconds', 'mcp_outstanding_limit_seconds'):
            value = getattr(self, name)
            if not value >= 0:
                raise ValueError(f'HealthBudget.{name} must be >= 0, got {name}={value!r}')
        self.require_fits(self.db_probe_count)

    def require_fits(self, db_probes: int) -> None:
        """Refuse probe timeouts whose sum overruns the total."""
        needed = self.db_probe_seconds * db_probes + self.mcp_probe_seconds
        if needed > self.total_seconds:
            raise ValueError(
                f'HealthBudget probes overrun the total: '
                f'db_probe_seconds={self.db_probe_seconds!r} * '
                f'db_probe_count={db_probes!r} + '
                f'mcp_probe_seconds={self.mcp_probe_seconds!r} = {needed!r} > '
                f'total_seconds={self.total_seconds!r}'
            )


# The shipped budget.
# - total 3.0: strictly below the tightest real caller (`curl -sf --max-time 5`
#   in dark-factory-dashboard-watchdog.service), leaving ~2 s for connect and
#   serialisation; before a total existed a 503 was measured arriving at 50.6 s.
# - 0.9 * 3 + 0.2 = 2.9 leaves 0.1 s of slack, so the total stays a real
#   backstop for non-probe overhead.
# - grace 30.0: one observed fan-out completion answers for this long, which
#   absorbs the journal's routine ~2.0 s ReadTimeout/recovered cycles.
# - outstanding limit 20.0: a live probe younger than this reports 'probing';
#   it outlives one healthy cold task read (tasks.DEFAULT_WHOLE_OPERATION_BUDGET)
#   nearly three times over before it is called a wedge.
DEFAULT_HEALTH_BUDGET = HealthBudget(
    total_seconds=3.0,
    db_probe_seconds=0.9,
    db_probe_count=3,
    mcp_probe_seconds=0.2,
    mcp_ok_grace_seconds=30.0,
    mcp_outstanding_limit_seconds=20.0,
)


def db_targets(config: DashboardConfig) -> tuple[tuple[str, Path], ...]:
    """The (name, path) pairs /healthz probes."""
    return (
        ('reconciliation', config.reconciliation_db),
        ('write_journal', config.write_journal_db),
        ('runs', config.runs_db),
    )


@dataclass(frozen=True, slots=True)
class HealthReport:
    healthy: bool
    checks: Mapping[str, object]

    @property
    def status_code(self) -> int:
        return 200 if self.healthy else 503

    @property
    def body(self) -> dict[str, Any]:
        return {'status': 'healthy' if self.healthy else 'degraded', 'checks': dict(self.checks)}


async def traverse_task_read(client: httpx.AsyncClient, config: DashboardConfig) -> None:
    """Run ONE raw, uncached fan-out read of the task store.

    It reads ONE row of the snapshot unit's row query, because the verdict
    needs a completed traversal and not its rows; the reasoning is recorded in
    ``plans/dashboard-one-datum-one-path-prd.md`` ("The ``/healthz`` probe
    reads one row of the unit's row query").
    """
    await fetch_task_page(
        client, config, config.project_root,
        statuses=sorted(ROW_READ_STATUSES), page_size=1, offset=0,
        fields=ROW_READ_FIELDS,
    )


class _LiveProbe(NamedTuple):
    """The in-flight fan-out probe task, paired with WHEN it was started.

    One value rather than two fields because the two must move together: a
    start instant is only meaningful for the task it belongs to, so a clear
    that forgot the timestamp would date the NEXT probe from the previous
    one's launch and report a brand-new probe as a wedge.
    """

    task: asyncio.Task
    started_at: float


class ProbeCursor(Protocol):
    """The two cursor calls a DB probe makes."""

    async def fetchone(self) -> object: ...

    async def close(self) -> None: ...


class ProbeConnection(Protocol):
    """The one connection call a DB probe makes: ``await conn.execute(sql)``."""

    def execute(self, sql: str, /) -> Awaitable[ProbeCursor]: ...


class ProbePool(Protocol):
    """What HealthProbe reads from its pool. DbPool satisfies it structurally."""

    async def get(self, db_path: Path, /) -> ProbeConnection | None: ...

    @property
    def open_count(self) -> int: ...


class HealthProbe:
    """The bounded /healthz verdict over one app's databases and MCP fan-out.

    One probe per lifespan, so every task it holds belongs to the loop that
    built it; aclose() runs before that loop ends.
    """

    def __init__(
        self,
        budget: HealthBudget,
        *,
        pool: ProbePool,
        db_targets: Sequence[tuple[str, Path]],
        traverse: Callable[[], Awaitable[object]],
    ) -> None:
        budget.require_fits(len(db_targets))
        self._budget = budget
        self._pool = pool
        self._db_targets = tuple(db_targets)
        self._traverse = traverse
        self._started = time.monotonic()
        # Strong references that keep abandoned DB probes and live fan-out
        # probes alive until they end, per
        # shared/src/shared/asyncio_tasks.py::track_task.
        self._abandoned: set[asyncio.Task] = set()
        self._fanout_tasks: set[asyncio.Task] = set()
        self._live: _LiveProbe | None = None
        self._last_ok: float | None = None

    @property
    def budget(self) -> HealthBudget:
        return self._budget

    @property
    def pending_tasks(self) -> frozenset[asyncio.Task]:
        return frozenset(self._abandoned | self._fanout_tasks)

    async def check(self) -> HealthReport:
        """Detect thread leaks, unresponsive DB connections and a wedged fan-out.

        Always returns a verdict within ``budget.total_seconds``, no matter
        how badly a backing DB connection is wedged, and states that budget
        plus whether any probe hit its deadline (``budget_seconds`` /
        ``deadline_exceeded``) so an operator reading a 503 doesn't have to
        read the source to recover facts the check already had in hand.
        ``deadline_exceeded`` reflects budget expiry ONLY: a probe that fails
        fast by raising is ``'error'``.
        """
        budget = self._budget
        checks: dict[str, object] = {}

        thread_count = threading.active_count()
        threads_ok = thread_count < THREAD_LIMIT
        checks['threads'] = {'count': thread_count, 'limit': THREAD_LIMIT, 'ok': threads_ok}
        checks['connections'] = {'open': self._pool.open_count}
        healthy = threads_ok
        deadline_exceeded = False

        # Each _probe_db covers acquire + execute + fetch under ONE deadline,
        # so a stalled pool.get() can't hang the check any more than a slow
        # query can.
        legs: list[tuple[str, Callable[[float], Awaitable[ProbeVerdict]], float]] = [
            (f'db_{name}', functools.partial(self._probe_db, db_path), budget.db_probe_seconds)
            for name, db_path in self._db_targets
        ]
        # DATA-PLANE CHECK (task 4884 / #4790), inside the SAME deadline as the
        # DB probes.
        #
        # THE RESTART DECISION, stated here so it cannot be silently reversed: a
        # data-plane failure surfaces as this 503 with a named check and
        # deliberately does NOT trip the watchdog's restart path. Three reasons,
        # each with its evidence:
        #
        #  1. scripts/dashboard-watchdog.py::PROBE_URL already defaults to the
        #     SHALLOW /api/health handler, not /healthz. The task text's premise
        #     ("FAIL_STREAK consecutive /healthz failures") does not describe the
        #     shipped watchdog.
        #  2. Probing /healthz WAS the 2026-07-30 defect -- 192 restarts in 3
        #     hours, ~27% downtime, from a service that was serving requests
        #     throughout -- and moving off it was the fix. /healthz is
        #     deliberately wired to nothing that kills
        #     (plans/dashboard-availability-prd.md task epsilon,
        #     Resolved-decision 1).
        #  3. Task 4789 has since bounded the refresh latch
        #     (ttl_cache.py::DEFAULT_LOCK_ACQUIRE_TIMEOUT_SECONDS = 15.0, plus a
        #     tracked self-healing bypass), so the specific unbounded wedge a restart once
        #     cleared can no longer persist. The residual is a slow or hung MCP
        #     SUBSTRATE, which is not in this process -- restarting the dashboard
        #     does not fix it, and MAX_RESTARTS/RATE_WINDOW_SECS would merely
        #     rate-limit the flapping.
        #
        # THE COUNTER-ARGUMENT, named so a future reader can re-open this on
        # evidence rather than rediscover it: a restart DID clear the 2026-08-27
        # wedge. It no longer applies, for reason 3 -- what a restart cleared then
        # was the never-released latch, which cannot recur. If a wedge is ever
        # observed that a restart clears AND that 4789's bypass does not, that is
        # new evidence and this decision should be re-opened, not worked around.
        #
        # Pinned by test_watchdog_probes_the_shallow_endpoint_not_healthz.
        legs.append(('mcp_fanout', self._probe_fanout, budget.mcp_probe_seconds))

        loop = asyncio.get_running_loop()
        deadline = loop.time() + budget.total_seconds
        for key, probe, per_probe_seconds in legs:
            remaining = deadline - loop.time()
            if remaining <= 0:
                verdict = ProbeVerdict.DEADLINE_EXCEEDED
            else:
                verdict = await probe(min(remaining, per_probe_seconds))
            checks[key] = verdict
            healthy = healthy and verdict.is_healthy
            deadline_exceeded = deadline_exceeded or verdict.is_deadline

        checks['uptime_seconds'] = round(time.monotonic() - self._started, 1)
        checks['budget_seconds'] = budget.total_seconds
        checks['deadline_exceeded'] = deadline_exceeded
        return HealthReport(healthy=healthy, checks=checks)

    async def _probe_db(self, db_path: Path, budget_s: float) -> ProbeVerdict:
        """Probe one database under a single deadline covering acquire + execute + fetch.

        Never raises for any DB-level failure; the single exception is caller
        cancellation, which is propagated deliberately. TIMEOUT means the probe
        did not finish inside *budget_s*; ERROR means it finished fast by
        RAISING, kept distinct so ``deadline_exceeded`` means what it says.
        Only the verdict reaches the payload, so the exception itself is logged
        at WARNING with exc_info.

        Runs the probe in its own task and ABANDONS it — rather than awaiting
        its cancellation — on EVERY exceptional exit from the ``asyncio.wait``:
        budget expiry, or the caller being cancelled out from under it. A
        deadline wrapped around ``async with conn.execute(...)`` is not
        hang-free: when it fires mid-fetch, the cancellation is consumed
        unwinding into the cursor's ``__aexit__``, which issues a NEW
        ``await cursor.close()`` that nothing will cancel a second time.
        ``asyncio.wait_for``/``asyncio.timeout`` both await that unwinding;
        ``asyncio.wait(..., timeout=...)`` does not.

        Abandoning does not repair a wedged connection: /healthz reports, it
        does not repair, and per-DB caps mean a poisoned connection costs one
        per-probe budget, never the whole check. Nor does it leak one (tasks
        3466 and 4089): DbPool adopts an in-flight ``aiosqlite.connect()`` when
        the abandoned task is cancelled inside ``pool.get()``, so /healthz does
        not manufacture the thread leaks its THREAD_LIMIT check detects.
        """

        async def _inner() -> ProbeVerdict:
            conn = await self._pool.get(db_path)
            if conn is None:
                return ProbeVerdict.UNAVAILABLE
            # Explicit await + close on the success path only — no `async with`,
            # so cancellation never triggers a second, uncancellable close().
            cursor = await conn.execute('SELECT 1')
            row = await cursor.fetchone()
            await cursor.close()
            return ProbeVerdict.OK if row is not None else ProbeVerdict.FAILED

        task = asyncio.create_task(_inner())
        try:
            done, _pending = await asyncio.wait({task}, timeout=budget_s)
        except BaseException:
            # asyncio.wait() does not cancel what it waits on, and BaseException
            # (not just CancelledError) so no exceptional exit leaves the task
            # untracked. A cancelled caller must stay cancelled, never be
            # laundered into a TIMEOUT verdict.
            abandon_task(task, self._abandoned)
            raise
        if task not in done:
            abandon_task(task, self._abandoned)
            return ProbeVerdict.TIMEOUT  # ONLY a real budget expiry is a TIMEOUT
        try:
            return task.result()
        except Exception:
            logger.warning('/healthz probe failed for %s', db_path, exc_info=True)
            return ProbeVerdict.ERROR

    async def _probe_fanout(self, budget_s: float) -> ProbeVerdict:
        """Probe whether a caller can traverse the MCP fan-out, inside *budget_s*.

        TIMEOUT means the FAN-OUT PATH could not be traversed inside the
        budget. It is NOT a claim about fused-memory's reachability, nor that a
        fetch failed. PROBING means strictly less: a fan-out is in flight and
        has not yet demonstrated anything either way.

        Both obvious probes are wrong, and the 2026-08-27 incident proves it.
        fused-memory was REACHABLE for all 19.8 hours of that wedge, so a probe
        keyed on reachability would have reported healthy throughout.
        Conversely a probe keyed on the fetch SUCCEEDING false-alarms: the
        journal's routine ReadTimeout/recovered cycles return the
        ``{'offline': True, ...}`` marker after ~2.0s. So a COMPLETED fan-out
        is OK whatever it returned, the offline marker included.

        Two signals, cheapest first:

        1. GRACE -- a completion observed within ``mcp_ok_grace_seconds``.
        2. PROBE -- start, or JOIN if one is already live, a single-flight
           background traversal and wait at most *budget_s* using
           ``asyncio.wait`` (NOT ``wait_for``, for _probe_db's reason).

        The traversal is deliberately RAW and uncached: a stored value must
        never answer for a traversal (one-datum-one-path PRD decision 17).

        The task is NOT cancelled on expiry and NOT relaunched while live. A
        healthy-but-COLD system reports PROBING while its fetch runs and OK
        from the moment it lands; a WEDGED key never lands, so once the probe
        has been outstanding for ``mcp_outstanding_limit_seconds`` the verdict
        becomes TIMEOUT and STAYS there -- the 19.8h fact nothing reported.
        """
        budget = self._budget
        loop = asyncio.get_running_loop()

        last_ok = self._last_ok
        if last_ok is not None and (loop.time() - last_ok) < budget.mcp_ok_grace_seconds:
            return ProbeVerdict.OK

        live = self._live
        if live is None:
            task = asyncio.create_task(self._completion())
            live = _LiveProbe(task=task, started_at=loop.time())
            self._live = live
            track_task(task, self._fanout_tasks)

        done, _pending = await asyncio.wait({live.task}, timeout=budget_s)
        if live.task not in done:
            # STILL RUNNING -- leave it alone, deliberately (see above). Whether
            # that is news depends ONLY on how long it has been outstanding.
            if (loop.time() - live.started_at) < budget.mcp_outstanding_limit_seconds:
                return ProbeVerdict.PROBING
            return ProbeVerdict.TIMEOUT  # ONLY an outstanding probe past its limit is a wedge

        # It completed, now or between calls. Consume it exactly once.
        self._live = None
        try:
            completed_at = live.task.result()
        except asyncio.CancelledError:
            # Only aclose() or loop shutdown cancels a probe; report it rather
            # than laundering it into a verdict about the data plane.
            return ProbeVerdict.ERROR
        except Exception:
            logger.warning('/healthz MCP fan-out probe raised', exc_info=True)
            return ProbeVerdict.ERROR
        self._last_ok = completed_at
        return ProbeVerdict.OK

    async def _completion(self) -> float:
        """Run ONE traversal; return the loop time at which it COMPLETED.

        Stamping the instant INSIDE the task is what makes the grace mean what
        its name says. Nothing consumes a finished probe until the next
        /healthz happens to run, which can be minutes later; dating the grace
        from that OBSERVATION would hand a full fresh window to a fan-out that
        finished long ago, and so mask a wedge that began in between.
        """
        await self._traverse()
        return asyncio.get_running_loop().time()

    async def aclose(self) -> None:
        """Forget the grace and the live probe, and cancel every probe task."""
        self._live = None
        self._last_ok = None
        pending = self.pending_tasks
        if not pending:
            return
        survivors = await cancel_all_within(pending, timeout_secs=_ACLOSE_TIMEOUT_SECONDS)
        if survivors:
            logger.warning(
                '/healthz: %d probe task(s) survived cancellation at close: %r',
                len(survivors), survivors,
            )


def build_health_probe(
    config: DashboardConfig,
    pool: DbPool,
    http_client: httpx.AsyncClient,
    budget: HealthBudget = DEFAULT_HEALTH_BUDGET,
) -> HealthProbe:
    return HealthProbe(
        budget,
        pool=pool,
        db_targets=db_targets(config),
        traverse=functools.partial(traverse_task_read, http_client, config),
    )


def install_health(app: FastAPI, probe: HealthProbe) -> None:
    app.state.health = probe


def app_health(app: FastAPI) -> HealthProbe:
    return app.state.health


router = APIRouter()


@router.get('/healthz')
async def healthz(request: Request) -> JSONResponse:
    """Deep health check — detects thread leaks, unresponsive DB connections
    and a wedged MCP fan-out.

    A deep diagnostic/readiness surface — deliberately NOT a liveness probe,
    and deliberately wired to nothing that kills (see
    plans/dashboard-availability-prd.md task epsilon, Resolved-decision 1).
    Always returns a verdict within the probe's budget and states it, plus
    whether any probe hit its deadline (``checks['budget_seconds']`` /
    ``checks['deadline_exceeded']``).
    """
    report = await app_health(request.app).check()
    return JSONResponse(content=report.body, status_code=report.status_code)
