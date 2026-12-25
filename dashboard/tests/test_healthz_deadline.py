"""Regression + characterization tests for /healthz's whole-check deadline.

``/healthz`` probes three SQLite databases per request
(``dashboard/src/dashboard/api/health.py::HealthProbe``). Before task 3309,
only ``cursor.fetchone()`` carried a timeout — the connection acquire
(``pool.get``), the query execute itself, and cursor cleanup on cancellation
were all unbounded, so a single wedged connection could hang the whole
endpoint indefinitely (measured: a 503 arriving at 50.6s against a
``curl --max-time 5`` caller — see ``plans/dashboard-availability-prd.md``
task epsilon).

Every test in this module builds a :class:`HealthProbe` with fakes and calls
``probe.check()`` through :func:`_call_check`, which wraps the call in
``asyncio.wait_for`` and turns expiry into an explicit ``pytest.fail``. This
is deliberate: the house route-test pattern (the synchronous ``TestClient``
fixture in conftest.py) cannot be wrapped in ``asyncio.wait_for``, so a RED
test against a hanging probe would wedge the whole suite instead of failing
fast.

The cancellation test is a deliberate exception: it runs
``asyncio.create_task(probe.check())`` itself, because it must own the task
object to ``.cancel()`` it. This is still bounded: every DB target there
blocks for at most the probe budget before yielding, and the module-wide
``pytest-timeout`` (60s, see ``pyproject.toml``) kills the process outright if
that assumption is ever wrong.

The fakes below (``_BlockingConn``, ``_BlockingCursorCtx``, ``_BlockingPool``)
model aiosqlite 0.22.1's actual shape, verified via ``inspect``:
``Connection.execute`` is a *synchronous* method (wrapped in aiosqlite's own
``@contextmanager`` helper) returning an object that is both directly
awaitable and usable as an async context manager — the real query execution
happens inside ``__aenter__`` (or the awaited coroutine), not at call time.
Exiting the ``async with`` form always closes the cursor, including when an
exception (such as a cancellation) propagates through the block — that close
is a *new* ``await``, which is why a deadline wrapped around the ``async
with`` block alone does not make it hang-free.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import logging
import sqlite3
import time
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock, patch

import aiosqlite
import pytest
from _dashboard_helpers import apply_isolated_env
from fastapi import FastAPI

import dashboard.data.tasks as tasks_module
from dashboard.api.health import (
    DEFAULT_HEALTH_BUDGET,
    HealthBudget,
    HealthProbe,
    HealthReport,
    ProbeConnection,
    ProbePool,
    ProbeVerdict,
    app_health,
    db_targets,
    install_health,
)
from dashboard.app import lifespan
from dashboard.config import DashboardConfig
from dashboard.data.db import DbPool

pytestmark = pytest.mark.medium

# ---------------------------------------------------------------------------
# HealthBudget and ProbeVerdict: the contract the probe is built from
# ---------------------------------------------------------------------------

# A budget that fits: 0.25 * 2 + 0.5 == 1.0 exactly.
_FITTING = {
    'total_seconds': 1.0,
    'db_probe_seconds': 0.25,
    'db_probe_count': 2,
    'mcp_probe_seconds': 0.5,
    'mcp_ok_grace_seconds': 1.0,
    'mcp_outstanding_limit_seconds': 1.0,
}


def test_a_budget_whose_probes_overrun_the_total_is_refused():
    """Boundary row 16: per-probe timeouts that exceed the total -> ValueError.

    0.4 * 3 + 0.1 = 1.3 > 1.0. The message names every term and its value,
    so the refusal says what to change without reading the source.
    """
    with pytest.raises(ValueError) as excinfo:
        HealthBudget(
            total_seconds=1.0,
            db_probe_seconds=0.4,
            db_probe_count=3,
            mcp_probe_seconds=0.1,
            mcp_ok_grace_seconds=1.0,
            mcp_outstanding_limit_seconds=1.0,
        )
    message = str(excinfo.value)
    for term in ('db_probe_seconds', 'db_probe_count', 'mcp_probe_seconds', 'total_seconds'):
        assert term in message, f'{term} missing from {message!r}'
    for value in ('0.4', '3', '0.1', '1.0'):
        assert value in message, f'{value} missing from {message!r}'


def test_a_single_probe_longer_than_the_total_is_refused():
    with pytest.raises(ValueError, match='db_probe_seconds'):
        HealthBudget(**{**_FITTING, 'db_probe_seconds': 2.0, 'db_probe_count': 1})


def test_an_exact_fit_is_accepted():
    budget = HealthBudget(**_FITTING)
    assert budget.db_probe_seconds * budget.db_probe_count + budget.mcp_probe_seconds == (
        budget.total_seconds
    )


@pytest.mark.parametrize(
    ('field', 'value'),
    [
        ('total_seconds', 0.0),
        ('total_seconds', -1.0),
        ('db_probe_seconds', 0.0),
        ('mcp_probe_seconds', 0.0),
        ('db_probe_count', -1),
        ('mcp_ok_grace_seconds', -1.0),
        ('mcp_outstanding_limit_seconds', -1.0),
    ],
)
def test_a_budget_field_out_of_range_is_refused(field, value):
    """Probe budgets must be > 0 (a zero one makes the fit vacuous); counts,
    grace and the outstanding limit must be >= 0 (zero is legal and used)."""
    with pytest.raises(ValueError) as excinfo:
        HealthBudget(**{**_FITTING, field: value})
    message = str(excinfo.value)
    assert field in message
    assert str(value) in message


def test_zero_grace_and_zero_outstanding_limit_are_legal():
    budget = HealthBudget(
        **{**_FITTING, 'mcp_ok_grace_seconds': 0.0, 'mcp_outstanding_limit_seconds': 0.0}
    )
    assert budget.mcp_ok_grace_seconds == 0.0
    assert budget.mcp_outstanding_limit_seconds == 0.0


def test_budget_validation_cannot_be_bypassed_after_construction():
    with pytest.raises(ValueError):
        dataclasses.replace(DEFAULT_HEALTH_BUDGET, db_probe_seconds=5.0)
    pytest.raises(
        dataclasses.FrozenInstanceError, setattr, DEFAULT_HEALTH_BUDGET, 'total_seconds', 10.0,
    )


def test_the_default_budget_is_the_shipped_one():
    shipped = HealthBudget(
        total_seconds=3.0,
        db_probe_seconds=0.9,
        db_probe_count=3,
        mcp_probe_seconds=0.2,
        mcp_ok_grace_seconds=30.0,
        mcp_outstanding_limit_seconds=20.0,
    )
    assert shipped == DEFAULT_HEALTH_BUDGET


def test_probe_verdict_values_and_folds():
    assert {v.value for v in ProbeVerdict} == {
        'ok', 'failed', 'timeout', 'error', 'unavailable', 'probing', 'deadline_exceeded',
    }
    assert {v for v in ProbeVerdict if v.is_healthy} == {
        ProbeVerdict.OK, ProbeVerdict.UNAVAILABLE, ProbeVerdict.PROBING,
    }
    assert {v for v in ProbeVerdict if v.is_deadline} == {
        ProbeVerdict.TIMEOUT, ProbeVerdict.DEADLINE_EXCEEDED,
    }
    # The payload stays byte-identical: a verdict serialises as its string.
    assert json.dumps({'v': ProbeVerdict.TIMEOUT}) == '{"v": "timeout"}'

# ---------------------------------------------------------------------------
# Shared harness
# ---------------------------------------------------------------------------

# How long the fakes below block for when configured to hang. Bounded (so
# nothing leaks a truly-eternal task) but far beyond any budget under test —
# real interruption must come from cancellation, not from this ever elapsing.
_BLOCK_SECONDS = 60.0

# Sentinel for _BlockingPool behaviors: get() itself blocks for
# _BLOCK_SECONDS, modelling a stalled aiosqlite.connect() or per-path
# open-lock contention (DbPool.get, dashboard/src/dashboard/data/db.py:66-119).
_BLOCK_IN_GET = object()


class _BlockingCursor:
    """Fake aiosqlite.Cursor — fetchone() and close() each independently
    blockable via *block_on*."""

    def __init__(self, block_on: str | None) -> None:
        self._block_on = block_on

    async def fetchone(self) -> tuple[int]:
        if self._block_on in ('fetch', 'fetch_and_close'):
            await asyncio.sleep(_BLOCK_SECONDS)
        return (1,)

    async def close(self) -> None:
        if self._block_on in ('close', 'fetch_and_close'):
            await asyncio.sleep(_BLOCK_SECONDS)


class _BlockingCursorCtx:
    """Fake for aiosqlite's ``Connection.execute(...)`` return value.

    Real aiosqlite's equivalent (``aiosqlite.context.Result``) supports two
    protocols, and this fake must too since step-8's fix uses the direct-await
    form to sidestep auto-close entirely:

    - ``async with conn.execute(...) as cursor:`` — blocks in ``__aenter__``
      when ``block_on == 'execute'``; always closes the cursor on exit
      (``__aexit__``), which blocks when ``block_on`` is ``'close'`` or
      ``'fetch_and_close'`` — *including* when the block is being exited due
      to a cancellation, which is precisely the trap steps 7/8 exist to
      remove.
    - ``cursor = await conn.execute(...)`` — same blocking-on-open behaviour,
      but never auto-closes (mirrors ``Result.__await__``, which just returns
      the cursor).
    """

    def __init__(self, block_on: str | None) -> None:
        self._block_on = block_on
        self._cursor: _BlockingCursor | None = None

    async def _open(self) -> _BlockingCursor:
        if self._block_on == 'execute':
            await asyncio.sleep(_BLOCK_SECONDS)
        return _BlockingCursor(self._block_on)

    def __await__(self):
        return self._open().__await__()

    async def __aenter__(self) -> _BlockingCursor:
        self._cursor = await self._open()
        return self._cursor

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        assert self._cursor is not None
        await self._cursor.close()


class _BlockingConn:
    """Fake aiosqlite.Connection. ``execute()`` is a plain sync method
    returning a ``_BlockingCursorCtx`` — matching aiosqlite's own
    ``@contextmanager``-wrapped shape (verified via
    ``inspect.getsource(aiosqlite.Connection.execute)``)."""

    def __init__(self, block_on: str | None = None) -> None:
        self._block_on = block_on

    def execute(self, sql: str, parameters: object = None) -> _BlockingCursorCtx:
        return _BlockingCursorCtx(self._block_on)


class _RaisingCursorCtx:
    """Fake for ``Connection.execute(...)`` that RAISES instead of blocking.

    Mirrors :class:`_BlockingCursorCtx`'s dual protocol (directly awaitable
    *and* usable as an async context manager), but ``_open()`` raises the
    configured exception. Raising from ``_open`` rather than from
    ``execute()`` matches aiosqlite: a sqlite error surfaces from the worker
    thread at the AWAIT point, not at call time.
    """

    def __init__(self, exc: BaseException) -> None:
        self._exc = exc

    async def _open(self) -> _BlockingCursor:
        raise self._exc

    def __await__(self):
        return self._open().__await__()

    async def __aenter__(self) -> _BlockingCursor:
        return await self._open()

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        return None


class _RaisingConn:
    """Fake aiosqlite.Connection whose queries fail FAST by raising.

    Models a corrupt database (``DatabaseError: database disk image is
    malformed``), a connection closed under us (``ProgrammingError``), or a
    disk I/O error — failures that return in ~0ms and so are emphatically
    *not* the handler exceeding its budget.
    """

    def __init__(self, exc: BaseException) -> None:
        self._exc = exc

    def execute(self, sql: str, parameters: object = None) -> _RaisingCursorCtx:
        return _RaisingCursorCtx(self._exc)


class _BlockingPool:
    """Stands in for ``DbPool`` with per-db-path-configurable ``get()``.

    *behaviors* maps a db_path to one of:
      - a ``_BlockingConn`` instance   -> get() returns it immediately
      - ``None``                       -> get() returns None ('unavailable')
      - ``_BLOCK_IN_GET``               -> get() itself blocks for _BLOCK_SECONDS
      - a ``BaseException`` instance   -> get() raises it, modelling a failing
        acquire (``aiosqlite.connect`` raising ``OperationalError: unable to
        open database file``)
      - a real ``aiosqlite.Connection`` -> returned as-is (step-9's hybrid pool)

    A db_path absent from *behaviors* defaults to 'unavailable' (None), same
    as the real DbPool.get() for a nonexistent file.
    """

    def __init__(self, behaviors: dict[Path, object] | None = None, *, open_count: int = 0) -> None:
        self._behaviors = behaviors or {}
        self.open_count = open_count

    async def get(self, db_path: Path) -> ProbeConnection | None:
        behavior = self._behaviors.get(db_path)
        if behavior is _BLOCK_IN_GET:
            await asyncio.sleep(_BLOCK_SECONDS)
            return None  # pragma: no cover — a real caller cap always fires first
        if isinstance(behavior, BaseException):
            raise behavior
        assert behavior is None or isinstance(behavior, _FAKE_CONNECTIONS), behavior
        return behavior


class _SwallowingConn:
    """Fake aiosqlite.Connection whose execute waits on *gate* and absorbs the
    FIRST cancellation, so an abandoned probe outlives abandon_task's cancel.

    ``absorbed_cancel`` records that the cancel ARRIVED: the task finishing
    normally afterwards would otherwise hide whether expiry cancelled it at all.
    """

    def __init__(self, gate: asyncio.Event) -> None:
        self.gate = gate
        self.absorbed_cancel = False

    def execute(self, sql: str, parameters: object = None) -> _SwallowingCursorCtx:
        return _SwallowingCursorCtx(self)


class _SwallowingCursorCtx:
    def __init__(self, conn: _SwallowingConn) -> None:
        self._conn = conn

    async def _open(self) -> _BlockingCursor:
        try:
            await self._conn.gate.wait()
        except asyncio.CancelledError:
            self._conn.absorbed_cancel = True
            await self._conn.gate.wait()
        return _BlockingCursor(None)

    def __await__(self):
        return self._open().__await__()


@pytest.mark.timing(
    reason='a synchronous loop stall spends the whole check deadline; '
    'the remaining<=0 backstop is the behaviour under test'
)
class _StallingPool(_BlockingPool):
    """A pool whose get() for *stalled* blocks the LOOP synchronously, the
    honest model of overhead that spends the total before any await."""

    def __init__(self, stalled: Path, stall_seconds: float) -> None:
        super().__init__()
        self._stalled = stalled
        self._stall_seconds = stall_seconds

    async def get(self, db_path: Path) -> ProbeConnection | None:
        if db_path == self._stalled:
            time.sleep(self._stall_seconds)
        return None


# Every connection double _BlockingPool may hand out, plus the real thing.
_FAKE_CONNECTIONS = (_BlockingConn, _RaisingConn, _SwallowingConn, aiosqlite.Connection)


async def _completes() -> None:
    """A fan-out traversal that completes at once: these tests are about the
    DB legs, and the fan-out has its own module (test_healthz_data_plane.py)."""


# Small budgets that still satisfy the constructor, so a blocked probe costs a
# fraction of the shipped 0.9 s. Fakes only: every probe under _SMALL is pure
# asyncio. _ROOMY leaves real aiosqlite work room to finish under load.
_SMALL = HealthBudget(
    total_seconds=1.0,
    db_probe_seconds=0.25,
    db_probe_count=3,
    mcp_probe_seconds=0.05,
    mcp_ok_grace_seconds=30.0,
    mcp_outstanding_limit_seconds=20.0,
)
_ROOMY = dataclasses.replace(_SMALL, total_seconds=2.0, db_probe_seconds=0.6)


@pytest.fixture
async def make_probe():
    """Build HealthProbes for one test; aclose every one of them at teardown.

    A fresh probe per test is the isolation: all probe state is the instance's.
    """
    probes: list[HealthProbe] = []

    def _make(
        config: DashboardConfig,
        pool: ProbePool,
        budget: HealthBudget = DEFAULT_HEALTH_BUDGET,
        *,
        traverse=_completes,
    ) -> HealthProbe:
        probe = HealthProbe(
            budget, pool=pool, db_targets=db_targets(config), traverse=traverse,
        )
        probes.append(probe)
        return probe

    yield _make
    for probe in probes:
        await probe.aclose()


async def _call_check(probe: HealthProbe, *, hard_cap: float) -> tuple[HealthReport, float]:
    """Run ``probe.check()`` under a hard external cap; fail fast+loud on hang.

    Every test in this module goes through this wrapper rather than awaiting
    ``check()`` directly, so a RED test against a hung probe fails within
    *hard_cap* seconds with an explicit diagnosis instead of wedging the suite.

    Returns ``(report, elapsed_seconds)`` so tests can assert the budget was
    honoured, not just that a report eventually came back.
    """
    start = time.monotonic()
    try:
        report = await asyncio.wait_for(probe.check(), timeout=hard_cap)
    except TimeoutError:
        pytest.fail(
            f'/healthz did not return within {hard_cap}s — the probe has no '
            'whole-check deadline and hung instead of returning a verdict'
        )
    return report, time.monotonic() - start


def _make_real_dbs(config: DashboardConfig) -> None:
    """Create real on-disk sqlite files for every /healthz probe target.

    A real ``DbPool()`` handed these paths returns responsive read-only
    connections, which is what the happy-path characterization test needs.
    """
    for db_path in (config.reconciliation_db, config.write_journal_db, config.runs_db):
        db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(db_path))
        conn.execute('SELECT 1')
        conn.commit()
        conn.close()


# ---------------------------------------------------------------------------
# The shipped budget must be structurally deliverable to the tightest
# real caller (`curl -sf --max-time 5`, dark-factory-dashboard-watchdog.service:6)
# ---------------------------------------------------------------------------


def test_healthz_budget_is_structurally_deliverable(tmp_path):
    """The shipped budget must fit under the tightest real caller.

    dark-factory-dashboard-watchdog.service:6 calls `curl -sf --max-time 5`.
    The total must stay strictly below that ceiling, or the
    15s-behind-a-5s-caller bug (measured: 503 delivered at 50.6s) can
    silently return. The parts-fit-the-whole arithmetic is the constructor's
    (HealthBudget.require_fits); this pins only that the shipped budget
    declares as many DB probes as are actually probed, so adding a 4th
    database without re-budgeting fails here too.
    """
    budget = DEFAULT_HEALTH_BUDGET

    assert budget.total_seconds < 5.0, (
        'the whole-handler budget must stay strictly below the tightest real '
        "caller's ceiling (curl -sf --max-time 5, "
        'dark-factory-dashboard-watchdog.service:6) or its degraded verdict '
        'is undeliverable'
    )
    assert budget.db_probe_count == len(db_targets(DashboardConfig(project_root=tmp_path)))


def test_healthz_data_plane_budget_is_structurally_deliverable(tmp_path):
    """The MCP fan-out probe must fit INSIDE the existing /healthz envelope.

    Sibling of :func:`test_healthz_budget_is_structurally_deliverable`: the
    SHIPPED budget only, no fakes, no event loop. Task 4884 added a
    data-plane check by FITTING it into the budget that already existed,
    never by widening one; these are the standing guards against widening.
    """
    budget = DEFAULT_HEALTH_BUDGET

    # STANDING GUARD: this work may not buy its headroom by widening.
    assert budget.total_seconds <= 3.0, (
        f'total_seconds was widened to {budget.total_seconds}. The /healthz '
        'envelope is not a free knob: the whole-handler budget exists because '
        'a degraded verdict must be DELIVERABLE to `curl -sf --max-time 5` '
        '(dark-factory-dashboard-watchdog.service:6), measured arriving at '
        '50.6s before it existed. Task 4884 added the MCP fan-out probe by '
        'fitting it inside this envelope; a later probe must do the same.'
    )
    assert budget.db_probe_seconds <= 0.9, (
        f'db_probe_seconds was widened to {budget.db_probe_seconds}. '
        'Widening a per-probe budget spends the same headroom the total '
        'guards. See the 2026-07-30 incident (192 dashboard restarts in 3 '
        'hours, ~27% downtime, from a service that was serving throughout) '
        'for what happens when /healthz stops being a bounded, honest '
        'diagnostic.'
    )

    # A probe younger than the outstanding limit reports 'probing'; it
    # must outlive one healthy task read, or a cold-but-healthy fetch
    # is reported as a wedge.
    assert budget.mcp_outstanding_limit_seconds >= tasks_module.DEFAULT_WHOLE_OPERATION_BUDGET, (
        f'mcp_outstanding_limit_seconds ({budget.mcp_outstanding_limit_seconds}) '
        f'is below tasks.DEFAULT_WHOLE_OPERATION_BUDGET '
        f'({tasks_module.DEFAULT_WHOLE_OPERATION_BUDGET}), the bound on one '
        'healthy task read. The invariant is limit >= budget: a '
        'probe still inside that budget has demonstrated nothing, so reporting '
        "it as 'timeout' would call a cold but healthy read a wedge."
    )




# ---------------------------------------------------------------------------
# Happy-path characterization
# ---------------------------------------------------------------------------


async def test_healthz_reports_healthy_when_all_dbs_respond(dashboard_config, make_probe):
    """Baseline characterization: all three DBs responsive -> 200 healthy.

    Pins the response contract: the per-DB ``checks`` keys, the
    ``threads``/``connections``/``uptime_seconds`` shape, and the
    200/``healthy`` mapping.
    """
    config = dashboard_config
    _make_real_dbs(config)
    pool = DbPool()
    try:
        probe = make_probe(config, pool)

        report, _elapsed = await _call_check(probe, hard_cap=8.0)
        body = report.body

        assert report.status_code == 200
        assert body['status'] == 'healthy'
        checks = body['checks']
        assert checks['db_reconciliation'] == 'ok'
        assert checks['db_write_journal'] == 'ok'
        assert checks['db_runs'] == 'ok'
        assert checks['mcp_fanout'] == 'ok'
        assert set(checks['threads']) == {'count', 'limit', 'ok'}
        assert 'open' in checks['connections']
        assert 'uptime_seconds' in checks
        assert checks['budget_seconds'] == probe.budget.total_seconds
        assert checks['deadline_exceeded'] is False
    finally:
        # A real DbPool's aiosqlite connections each own a non-daemon worker
        # thread — without this in a `finally`, an assertion failure above
        # leaks those threads and hangs process/session teardown rather than
        # just failing the test.
        await pool.close_all()


# ---------------------------------------------------------------------------
# conn.execute(...) itself blocking (not just cursor.fetchone()) must not hang
# the check
# ---------------------------------------------------------------------------


async def test_healthz_returns_degraded_when_execute_blocks(dashboard_config, make_probe):
    """conn.execute('SELECT 1') blocking in __aenter__ must not hang /healthz.

    All three DB targets block there. Uses the SHIPPED budget so this asserts
    the real user-observable signal from the PRD, not an artificially shrunk
    one.
    """
    config = dashboard_config
    pool = _BlockingPool(
        {
            config.reconciliation_db: _BlockingConn(block_on='execute'),
            config.write_journal_db: _BlockingConn(block_on='execute'),
            config.runs_db: _BlockingConn(block_on='execute'),
        }
    )
    probe = make_probe(config, pool)

    report, elapsed = await _call_check(probe, hard_cap=8.0)
    body = report.body

    assert report.status_code == 503
    assert body['status'] == 'degraded'
    # The check is bounded at the 3.0 s total; ~2.0 s of slack below the 5.0 s
    # curl --max-time ceiling absorbs event-loop scheduling and serialisation.
    assert elapsed < 5.0, (
        f'elapsed {elapsed:.3f}s >= 5.0s — verdict undeliverable to curl --max-time 5'
    )
    checks = body['checks']
    assert checks['db_reconciliation'] == 'timeout'
    assert checks['db_write_journal'] == 'timeout'
    assert checks['db_runs'] == 'timeout'


# ---------------------------------------------------------------------------
# The deadline must also cover the connection-acquire step (pool.get)
# ---------------------------------------------------------------------------


async def test_healthz_deadline_covers_the_connection_acquire_step(dashboard_config, make_probe):
    """A stalled pool.get(db_path) must not hang the check either.

    DbPool.get (dashboard/src/dashboard/data/db.py::DbPool.get) has two
    unbounded awaits of its own: the per-path open-lock, and
    aiosqlite.connect(). Only the `reconciliation` target's acquire blocks; the
    other two targets are promptly-responsive, so one wedged acquire must not
    starve its neighbours of a real verdict.
    """
    config = dashboard_config
    pool = _BlockingPool(
        {
            config.reconciliation_db: _BLOCK_IN_GET,
            config.write_journal_db: _BlockingConn(),
            config.runs_db: _BlockingConn(),
        }
    )
    probe = make_probe(config, pool, _SMALL)

    report, elapsed = await _call_check(probe, hard_cap=8.0)
    body = report.body

    assert report.status_code == 503
    assert body['status'] == 'degraded'
    assert elapsed < 5.0, f'elapsed {elapsed:.3f}s against a {_SMALL.total_seconds}s total'
    checks = body['checks']
    assert checks['db_reconciliation'] == 'timeout'
    assert checks['db_write_journal'] == 'ok'
    assert checks['db_runs'] == 'ok'


# ---------------------------------------------------------------------------
# The deepest trap — a deadline around `async with conn.execute(...)` is not
# hang-free, because cancellation-triggered cursor cleanup issues a NEW,
# uncancelled await
# ---------------------------------------------------------------------------


async def test_healthz_returns_verdict_when_cursor_cleanup_blocks(dashboard_config, make_probe):
    """Cursor cleanup blocking on cancellation must not hang /healthz.

    When a deadline fires, CancelledError is raised at whatever await is in
    progress. If that's `fetchone()`, the exception unwinds through the
    `async with conn.execute(...) as cursor:` block's `__aexit__`, which
    issues a NEW `await cursor.close()` — a fresh await that the
    ALREADY-FIRED (one-shot) timeout will not cancel again.
    `block_on='fetch_and_close'` reproduces this precisely.
    """
    config = dashboard_config
    pool = _BlockingPool(
        {
            config.reconciliation_db: _BlockingConn(block_on='fetch_and_close'),
            config.write_journal_db: _BlockingConn(block_on='fetch_and_close'),
            config.runs_db: _BlockingConn(block_on='fetch_and_close'),
        }
    )
    probe = make_probe(config, pool, _SMALL)

    report, elapsed = await _call_check(probe, hard_cap=8.0)
    body = report.body

    assert report.status_code == 503
    assert body['status'] == 'degraded'
    assert elapsed < 5.0, f'elapsed {elapsed:.3f}s against a {_SMALL.total_seconds}s total'
    checks = body['checks']
    assert checks['db_reconciliation'] == 'timeout'
    assert checks['db_write_journal'] == 'timeout'
    assert checks['db_runs'] == 'timeout'


# ---------------------------------------------------------------------------
# /healthz must STATE its budget and flag deadline expiry, not just enforce it
# ---------------------------------------------------------------------------


async def test_healthz_states_its_budget_and_flags_deadline_expiry(dashboard_config, make_probe):
    """An operator reading a 503 must be able to see the budget, not just infer it.

    `checks['db_x'] == 'timeout'` alone cannot distinguish "this DB is slow"
    from "the check ran out of its own budget", nor reveal what that budget
    was. Mixed scenario (one blocking DB, two real responsive temp DBs via a
    hybrid pool) also re-confirms a blown probe does not poison its
    neighbours.
    """
    config = dashboard_config
    _make_real_dbs(config)
    real_pool = DbPool()
    try:
        write_journal_conn = await real_pool.get(config.write_journal_db)
        runs_conn = await real_pool.get(config.runs_db)
        pool = _BlockingPool(
            {
                config.reconciliation_db: _BlockingConn(block_on='execute'),
                config.write_journal_db: write_journal_conn,
                config.runs_db: runs_conn,
            }
        )
        probe = make_probe(config, pool, _ROOMY)

        report, elapsed = await _call_check(probe, hard_cap=8.0)
        body = report.body

        assert report.status_code == 503
        assert body['status'] == 'degraded'
        assert elapsed < 5.0, f'elapsed {elapsed:.3f}s against a {_ROOMY.total_seconds}s total'
        checks = body['checks']
        assert checks['db_reconciliation'] == 'timeout'
        assert checks['db_write_journal'] == 'ok'
        assert checks['db_runs'] == 'ok'
        assert checks['budget_seconds'] == _ROOMY.total_seconds
        assert checks['deadline_exceeded'] is True
    finally:
        # real_pool owns two real aiosqlite connections, each a non-daemon
        # worker thread; skipping close_all() on assertion failure leaks them
        # and hangs process teardown.
        await real_pool.close_all()


# ---------------------------------------------------------------------------
# A probe that fails FAST by raising is an 'error', not a 'timeout' — and must
# not claim the check blew its budget
# ---------------------------------------------------------------------------


@pytest.mark.parametrize('inject_at', ['acquire', 'execute'])
async def test_healthz_reports_error_not_timeout_when_probe_raises(
    dashboard_config, make_probe, caplog, inject_at
):
    """A probe that RAISES must report 'error', not a budget expiry.

    A corrupt DB (``sqlite3.DatabaseError: database disk image is
    malformed``), a connection closed under us, or a disk I/O error all
    return in ~0ms. Reporting them as 'timeout' would point the operator at
    latency and budgets when the fact in hand was an exception; swallowing the
    exception unlogged would make the real cause unrecoverable anywhere (INV-2
    ``structured-facts-at-failure``, docs/legibility/design-invariants.md).

    Both failure-injection sites are covered: raising during the connection
    acquire and raising during the query execute.

    The ``elapsed`` bound is structural: strictly below ONE per-DB budget of
    the shipped budget, so if it holds no probe can have reached its deadline,
    which makes ``deadline_exceeded is False`` a fact about the code rather
    than a coincidence.
    """
    config = dashboard_config
    targets = (config.reconciliation_db, config.write_journal_db, config.runs_db)

    def _make_exc() -> sqlite3.DatabaseError:
        # A fresh instance per target: re-raising one shared instance would
        # chain three tracebacks onto the same object.
        return sqlite3.DatabaseError('database disk image is malformed')

    behaviors: dict[Path, object]
    if inject_at == 'acquire':
        behaviors = {path: _make_exc() for path in targets}
    else:
        behaviors = {path: _RaisingConn(_make_exc()) for path in targets}

    probe = make_probe(config, _BlockingPool(behaviors))

    with caplog.at_level(logging.WARNING, logger='dashboard.api.health'):
        report, elapsed = await _call_check(probe, hard_cap=8.0)
    body = report.body

    checks = body['checks']
    assert checks['db_reconciliation'] == 'error'
    assert checks['db_write_journal'] == 'error'
    assert checks['db_runs'] == 'error'
    assert checks['deadline_exceeded'] is False, (
        'a probe that failed fast by raising must not be reported as the '
        'check having exceeded its budget — that sends the operator to look '
        'at latency when the fact in hand was an exception'
    )
    # An errored probe must STILL flip healthy: a corrupt DB is not healthy.
    assert report.status_code == 503
    assert body['status'] == 'degraded'
    assert elapsed < DEFAULT_HEALTH_BUDGET.db_probe_seconds, (
        f'elapsed {elapsed:.3f}s >= one per-DB budget '
        f'({DEFAULT_HEALTH_BUDGET.db_probe_seconds}s) — a raising probe returns '
        'immediately, so deadline_exceeded being False must be provable'
    )

    warning_records = [
        r for r in caplog.records
        if r.levelno == logging.WARNING and r.name == 'dashboard.api.health'
    ]
    assert len(warning_records) == len(targets), (
        f'expected one WARNING per failing probe ({len(targets)}), got '
        f'{len(warning_records)} — the payload carries only a status string, '
        'so an unlogged exception is unrecoverable everywhere'
    )
    for db_path, rec in zip(targets, warning_records, strict=True):
        assert str(db_path) in rec.getMessage(), (
            f'WARNING must name the failing db path: {rec.getMessage()!r}'
        )
        assert rec.exc_info is not None, (
            'the payload carries only the status string "error", so the '
            'exception TYPE must survive in the logs'
        )


# ---------------------------------------------------------------------------
# The total is enforced at run time, and no exit path strands a probe task
# ---------------------------------------------------------------------------


async def test_a_stalled_loop_spends_the_budget_and_launches_no_probe(
    dashboard_config, make_probe,
):
    """With the total spent, later checks report the miss and start NO work.

    The first target's acquire stalls the whole loop past the total, so every
    later check finds nothing remaining. Launching a probe it has no time left
    to observe would cost an MCP round trip per watchdog tick and still report
    nothing. Load can only lengthen the stall, so the test is one-directional.
    """
    budget = HealthBudget(
        total_seconds=0.3,
        db_probe_seconds=0.08,
        db_probe_count=3,
        mcp_probe_seconds=0.05,
        mcp_ok_grace_seconds=30.0,
        mcp_outstanding_limit_seconds=20.0,
    )
    config = dashboard_config

    async def _must_not_traverse() -> None:
        pytest.fail(
            '/healthz launched an MCP probe with none of its budget left — '
            'the remaining<=0 branch must report the miss, not start work it '
            'cannot wait for'
        )

    pool = _StallingPool(config.reconciliation_db, budget.total_seconds + 0.05)
    probe = make_probe(config, pool, budget, traverse=_must_not_traverse)

    report, _elapsed = await _call_check(probe, hard_cap=8.0)
    checks = report.body['checks']

    assert checks['db_write_journal'] == 'deadline_exceeded'
    assert checks['db_runs'] == 'deadline_exceeded'
    assert checks['mcp_fanout'] == 'deadline_exceeded'
    assert checks['deadline_exceeded'] is True
    assert report.status_code == 503


async def test_a_db_probe_abandoned_at_expiry_is_tracked_until_it_ends(
    dashboard_config, make_probe,
):
    """Budget expiry abandons the probe task, and the probe holds it until it ends.

    The event loop holds only a WEAK reference to a Task, so an abandoned
    probe that nothing references can be garbage-collected mid-flight. This
    fake absorbs abandon_task's cancel, so the task outlives the check, and
    records that the cancel arrived, so expiry is proven to cancel, not only track.
    """
    config = dashboard_config
    gate = asyncio.Event()
    conn = _SwallowingConn(gate)
    pool = _BlockingPool({config.reconciliation_db: conn})
    probe = make_probe(config, pool, _SMALL)

    report, _elapsed = await _call_check(probe, hard_cap=8.0)
    assert report.body['checks']['db_reconciliation'] == 'timeout'
    assert conn.absorbed_cancel, (
        'budget expiry must CANCEL the abandoned probe (abandon_task), not '
        'merely track it: an uncancelled probe stays live per /healthz call '
        'against a wedged connection (tasks 3466 and 4089)'
    )

    pending = probe.pending_tasks
    assert len(pending) == 1, f'expected the one abandoned DB probe, got {pending}'
    (abandoned,) = pending
    assert not abandoned.done()

    gate.set()
    await asyncio.wait({abandoned}, timeout=5.0)
    assert abandoned.done()
    assert abandoned not in probe.pending_tasks, (
        'the abandoned probe task leaked: still held after it finished'
    )


async def test_cancelling_a_running_check_strands_no_probe_task(dashboard_config, make_probe):
    """Cancelling the whole check must not strand a probe task (task 4089).

    The production trigger: uvicorn's ``--timeout-graceful-shutdown`` force-
    cancels remaining request tasks at every restart, and a client disconnect
    reaches the same path. All three DB targets block in ``execute()`` so the
    check is still parked on the FIRST target's probe when cancellation lands.
    """
    config = dashboard_config
    pool = _BlockingPool(
        {
            config.reconciliation_db: _BlockingConn(block_on='execute'),
            config.write_journal_db: _BlockingConn(block_on='execute'),
            config.runs_db: _BlockingConn(block_on='execute'),
        }
    )
    probe = make_probe(config, pool)

    before = asyncio.all_tasks()
    running = asyncio.create_task(probe.check())
    await asyncio.sleep(0.01)
    new_tasks = (asyncio.all_tasks() - before) - {running}
    assert len(new_tasks) == 1, f'expected exactly one in-flight inner probe task, got {new_tasks}'
    inner = next(iter(new_tasks))

    running.cancel()
    with pytest.raises(asyncio.CancelledError):
        await running

    assert inner in probe.pending_tasks, 'cancelling the check stranded an untracked probe task'
    await asyncio.wait({inner}, timeout=5.0)
    assert inner.cancelled(), 'stranded probe task was tracked but never actually cancelled'
    assert inner not in probe.pending_tasks, (
        'inner probe task leaked: still held after it finished'
    )


def test_a_probe_whose_targets_overrun_its_budget_is_refused(dashboard_config):
    """The fit is checked again at use, against the targets actually probed.

    The budget declares one DB probe and fits; three targets do not
    (0.4 * 3 + 0.1 = 1.3 > 0.6).
    """
    budget = HealthBudget(
        total_seconds=0.6,
        db_probe_seconds=0.4,
        db_probe_count=1,
        mcp_probe_seconds=0.1,
        mcp_ok_grace_seconds=30.0,
        mcp_outstanding_limit_seconds=20.0,
    )
    with pytest.raises(ValueError) as excinfo:
        HealthProbe(
            budget,
            pool=_BlockingPool(),
            db_targets=db_targets(dashboard_config),
            traverse=_completes,
        )
    message = str(excinfo.value)
    for value in ('0.4', '3', '0.1', '0.6'):
        assert value in message, f'{value} missing from {message!r}'


async def test_aclose_cancels_a_live_fanout_probe(dashboard_config, make_probe):
    """A fan-out probe still in flight does not outlive aclose()."""
    gate = asyncio.Event()

    async def _hangs() -> None:
        await gate.wait()

    probe = make_probe(dashboard_config, _BlockingPool(), traverse=_hangs)

    report, _elapsed = await _call_check(probe, hard_cap=8.0)
    assert report.body['checks']['mcp_fanout'] == 'probing'
    live = set(probe.pending_tasks)
    assert live, 'the probing fan-out task must be held by the probe'

    await probe.aclose()

    assert all(task.cancelled() for task in live)
    assert probe.pending_tasks == frozenset()


# ---------------------------------------------------------------------------
# Wiring: the lifespan installs the probe the route serves
# ---------------------------------------------------------------------------


async def test_the_lifespan_installs_a_probe_on_the_default_budget(tmp_path, monkeypatch):
    apply_isolated_env(monkeypatch, tmp_path)
    app = FastAPI(lifespan=lifespan)

    with (
        patch('dashboard.loops.collect_snapshot', new=AsyncMock(return_value=None)),
        patch('dashboard.loops.collect_metrics_snapshot', new=AsyncMock(return_value=None)),
    ):
        async with lifespan(app):
            probe = app_health(app)
            assert isinstance(probe, HealthProbe)
            assert probe.budget == DEFAULT_HEALTH_BUDGET


def test_get_healthz_serves_the_installed_probe(client):
    """The route reads app.state.health rather than building its own probe."""
    app = cast(FastAPI, client.app)
    install_health(
        app,
        HealthProbe(
            _SMALL,
            pool=_BlockingPool({}),
            db_targets=db_targets(app.state.config),
            traverse=_completes,
        ),
    )

    resp = client.get('/healthz')

    assert resp.status_code == 200, resp.text
    checks = resp.json()['checks']
    assert checks['budget_seconds'] == _SMALL.total_seconds
    assert checks['db_reconciliation'] == 'unavailable'
    assert checks['db_write_journal'] == 'unavailable'
    assert checks['db_runs'] == 'unavailable'
    assert checks['mcp_fanout'] == 'ok'
    assert set(checks) == {
        'threads', 'connections', 'db_reconciliation', 'db_write_journal', 'db_runs',
        'mcp_fanout', 'uptime_seconds', 'budget_seconds', 'deadline_exceeded',
    }
