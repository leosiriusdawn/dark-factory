"""Acceptance tests for /healthz's MCP fan-out (data-plane) check — task 4884 / #4790.

THE BLIND SPOT THIS CLOSES. On 2026-08-27 the dashboard's task fan-out was
wedged for 19.8 hours and ``/healthz`` reported healthy for all of it, because
every check it ran was a CONTROL-PLANE check: thread count, connection count,
three local SQLite probes. Not one of them touched the path that was actually
broken.

THE TRAP, and why both obvious probes are wrong. fused-memory was REACHABLE
throughout the incident — ``/api/v2/dashboard/{memory,scheduler}`` served fine
from the same MCP server over the same shared httpx client — so a probe keyed
on REACHABILITY would have passed for all 19.8 hours. Conversely a probe keyed
on the fetch SUCCEEDING false-alarms: the journal shows routine
ReadTimeout/recovered cycles against localhost:8002 that return the
``{'offline': True, ...}`` marker after ~2.0s, longer than any budget that fits
inside the /healthz total budget. Only "could a caller get THROUGH to the
substrate, inside a bound" separates the two, and that is the property the
incident actually violated.

So the probe keys on TRAVERSAL, through a raw uncached read of one row of the
snapshot unit's row query (PRD decision 17, task 6321). A completed fan-out is ``'ok'`` whatever it returned, the offline marker
included.

Every test builds a :class:`~dashboard.api.health.HealthProbe` over the REAL
traversal (``traverse_task_read``) with only the network leg below it replaced,
and calls ``probe.check()`` through :func:`_call_check`, which wraps it in
``asyncio.wait_for`` and turns expiry into an explicit ``pytest.fail``. The
rationale is ``test_healthz_deadline.py``'s module docstring: the house
route-test pattern (the synchronous ``TestClient`` fixture in conftest.py)
cannot be wrapped in ``asyncio.wait_for``, so a RED test against a hanging
probe would wedge the whole suite instead of failing fast. A fresh probe per
test is the isolation: the single-flight probe and the grace stamp are the
instance's state.
"""

from __future__ import annotations

import asyncio
import dataclasses
import functools
import logging
import threading
import time
from pathlib import Path

import httpx
import pytest
from _canned_mcp import CannedMCP, _raw_row
from shared.testing_virtual_clock import virtual_clock_test

import dashboard.data.task_snapshot as task_snapshot
import dashboard.data.tasks as tasks_module
from dashboard.api.health import (
    DEFAULT_HEALTH_BUDGET,
    HealthBudget,
    HealthProbe,
    HealthReport,
    db_targets,
    traverse_task_read,
)
from dashboard.config import DashboardConfig
from dashboard.data.datum import DatumState
from dashboard.data.utils import resolve_now

# asyncio_mode = "auto" (dashboard/pyproject.toml) collects the async tests
# below without a per-test marker, so no module-level pytestmark is needed --
# and adding one would mis-mark the synchronous test at the end.

# ---------------------------------------------------------------------------
# Harness
# ---------------------------------------------------------------------------


class _NoDbPool:
    """A DbPool stand-in whose every target is simply absent.

    The probe maps a ``None`` connection to ``'unavailable'``, which it
    deliberately does NOT treat as unhealthy — so every DB check in this
    module contributes nothing to the verdict and the only thing under test is
    the ``mcp_fanout`` check.
    """

    open_count = 0

    async def get(self, _db_path: Path):
        return None


# In production a LIVE probe younger than mcp_outstanding_limit_seconds (20.0s)
# reports 'probing' rather than 'timeout' -- see
# test_an_unattended_dashboard_is_never_reported_wedged for the false alarm it
# prevents. Most tests below are about what /healthz says once that allowance
# is spent, so they zero it instead of waiting 20s each. Zero rather than a
# small positive number: the assertion is then a property of the code path,
# not of how fast the host got through it.
_WEDGE_AT_ONCE = dataclasses.replace(DEFAULT_HEALTH_BUDGET, mcp_outstanding_limit_seconds=0.0)


def _build_probe(
    config: DashboardConfig, budget: HealthBudget, client: httpx.AsyncClient,
) -> HealthProbe:
    """A probe over the REAL traversal; no DB contributes to its verdict."""
    return HealthProbe(
        budget,
        pool=_NoDbPool(),
        db_targets=db_targets(config),
        traverse=functools.partial(traverse_task_read, client, config),
    )


@pytest.fixture
def config(tmp_path) -> DashboardConfig:
    return DashboardConfig(project_root=tmp_path)


@pytest.fixture
async def make_probe(config, dummy_client):
    """Build probes for one test; aclose every one of them at teardown."""
    probes: list[HealthProbe] = []

    def _make(budget: HealthBudget = DEFAULT_HEALTH_BUDGET) -> HealthProbe:
        probe = _build_probe(config, budget, dummy_client)
        probes.append(probe)
        return probe

    yield _make
    for probe in probes:
        await probe.aclose()


async def _call_check(probe: HealthProbe, *, hard_cap: float = 10.0) -> tuple[dict, int, float]:
    """Run ``probe.check()`` under a hard external cap; fail fast+loud on a hang.

    Returns ``(body, status_code, elapsed_seconds)``.
    """
    start = time.monotonic()
    try:
        report: HealthReport = await asyncio.wait_for(probe.check(), timeout=hard_cap)
    except TimeoutError:
        pytest.fail(
            f'/healthz did not return within {hard_cap}s. The probe is '
            'expected to deliver a verdict inside its total budget '
            f'({probe.budget.total_seconds}s) no matter how badly the '
            'MCP fan-out is wedged — that bound is the whole point of the '
            'data-plane probe, not an aspiration.'
        )
    elapsed = time.monotonic() - start
    return report.body, report.status_code, elapsed


def _hanging_network_leg(
    entered: list[str] | None = None, gate: asyncio.Event | None = None,
):
    """A ``tasks.first_success`` stub — the NETWORK leg, below every task read.

    Patching here rather than at the read the probe issues is what lets a test
    exercise the REAL read the probe issues while still performing no I/O:
    everything above the fan-out is the shipped code, and only the leg that
    would touch the network is replaced. It also leaves the tests indifferent
    to WHICH task read the probe uses, which is the probe's business.

    *entered* records each arrival, so a test can assert the probe actually
    reached the network rather than being answered above it.

    It never returns until *gate* is set. ``await asyncio.Event().wait()`` with
    nothing to set it is the task-4788 hang idiom: it has NO duration at all,
    so no choice of budget value can make a pre-fix implementation pass a test
    built on it.
    """
    ev = gate if gate is not None else asyncio.Event()

    async def _hang(*_args, **_kwargs):
        if entered is not None:
            entered.append('enter')
        await ev.wait()
        return []

    return _hang


# ---------------------------------------------------------------------------
# ACCEPTANCE 1 — a wedged fan-out is REPORTED
# ---------------------------------------------------------------------------


async def test_a_hung_raw_read_is_reported_degraded(make_probe, monkeypatch):
    """ACCEPTANCE 1 — the incident shape: the probe's own read never returns.

    Only the NETWORK leg is replaced, so the shipped read runs and the hang the
    probe meets is the substrate's. A caller that cannot get through inside the
    budget is wedged from its own point of view, and reporting otherwise is
    what made the incident invisible. A fan-out that never completes never
    stamps the grace, so no later probe is answered for free and the wedge
    stays reported for as long as it lasts.
    """
    entered_network: list[str] = []
    monkeypatch.setattr(
        tasks_module, 'first_success', _hanging_network_leg(entered_network),
    )

    body, status, _elapsed = await _call_check(make_probe(_WEDGE_AT_ONCE))

    assert entered_network == ['enter'], (
        'the probe never reached the network leg, so whatever it reported was '
        'not a traversal of the read it exists to watch'
    )
    assert status == 503, body
    assert body['status'] == 'degraded'
    assert body['checks']['mcp_fanout'] == 'timeout', (
        'a caller that cannot traverse the task read inside the budget is a '
        'wedged data plane, and /healthz must say so — reporting healthy here '
        'is precisely the 19.8h blind spot'
    )
    assert body['checks']['deadline_exceeded'] is True


@pytest.mark.usefixtures('fresh_task_snapshot_state')
async def test_the_probe_asks_the_unit_row_question_for_one_row(
    config, dummy_client, make_probe, monkeypatch,
):
    """The probe crosses the request path's own row query, and ships ONE row of it.

    Rationale: ``plans/dashboard-one-datum-one-path-prd.md``, the note "The
    ``/healthz`` probe reads one row of the unit's row query (task 6321)".
    """
    canned = CannedMCP(
        rows=[_raw_row(1, 'pending'), _raw_row(2, 'in-progress'), _raw_row(3, 'done')],
        status_map={1: 'pending', 2: 'in-progress', 3: 'done'},
    )
    monkeypatch.setattr(tasks_module, 'mcp_tool_call', canned)

    await task_snapshot.acquire_snapshot(
        dummy_client, config, config.project_root, now=resolve_now(None),
    )
    unit_args = canned.calls_to('get_tasks')[0]['args']
    canned.calls = []

    body, _status, _elapsed = await _call_check(make_probe())

    assert unit_args.get('statuses') and 'page_size' not in unit_args, (
        f'the unit row read sent {unit_args!r}; this test needs it to be the '
        'unpaged, status-narrowed read the request path issues. A '
        '`statuses=[]` never reaches SQL, so a probe copying one would '
        'traverse nothing'
    )
    probe_reads = canned.calls_to('get_tasks')
    assert len(probe_reads) == 1, (
        f'/healthz issued {len(probe_reads)} get_tasks reads; the probe is '
        'ONE raw read per launch'
    )
    probe_args = probe_reads[0]['args']
    assert probe_args == {**unit_args, 'page_size': 1, 'offset': 0}, (
        f'the probe sent {probe_args!r} against the unit row read '
        f'{unit_args!r}. It must be the SAME query apart from a one-row window: '
        'only the unit\'s own statuses narrow the SERVER READ onto the SQL the '
        'request path runs, and only page_size=1, offset=0 narrows the '
        'TRANSFER, since the verdict needs a completed traversal, not its rows'
    )
    assert body['checks']['mcp_fanout'] == 'ok', body


@pytest.mark.usefixtures('fresh_task_snapshot_state')
async def test_a_stored_route_read_never_answers_the_probe(
    config, dummy_client, make_probe, monkeypatch,
):
    """A snapshot unit stored within its TTL never answers for the probe.

    PRD decision 17, pinned against the one store left on the task-read path,
    the snapshot unit's cache: the probe is the one raw, uncached traversal,
    and a stored value must never answer for a traversal.  A unit some route
    acquired moments ago proves nothing about whether a caller can get through
    NOW, so /healthz must still go to the network leg.
    """
    monkeypatch.setattr(tasks_module, 'mcp_tool_call', CannedMCP(
        rows=[_raw_row(1, 'pending')], status_map={1: 'pending'},
    ))
    unit = await task_snapshot.acquire_snapshot(
        dummy_client, config, config.project_root, now=resolve_now(None),
    )
    assert unit.rows.state is DatumState.FRESH

    entered: list[str] = []
    monkeypatch.setattr(tasks_module, 'first_success', _hanging_network_leg(entered))

    body, status, _elapsed = await _call_check(make_probe(_WEDGE_AT_ONCE))

    assert entered == ['enter'], (
        'the probe never reached the network leg: a unit another caller '
        'stored earlier answered for it, so a wedge that began since would '
        'be reported healthy'
    )
    assert body['checks']['mcp_fanout'] == 'timeout', body
    assert status == 503, body


# ---------------------------------------------------------------------------
# ACCEPTANCE 2 — routine slowness must NOT trip it
# ---------------------------------------------------------------------------


async def test_offline_marker_is_still_a_completed_fanout(make_probe, monkeypatch):
    """ACCEPTANCE 2b — routine MCP slowness must not flip the verdict.

    The journal's routine cycle is ``fetch_tasks[...] failed for
    http://localhost:8002: ReadTimeout`` followed by a recovery. That returns
    the ``{'offline': True, ...}`` marker — a COMPLETED traversal, which is the
    property under test. Keying on the fetch SUCCEEDING would
    false-alarm on every one of those cycles AND would have passed throughout
    the 19.8h wedge, since fused-memory was reachable the whole time.
    """

    async def _offline(*_args, **_kwargs):
        await asyncio.sleep(0.01)
        return {'offline': True, 'error': 'ReadTimeout'}

    monkeypatch.setattr(tasks_module, 'first_success', _offline)

    body, status, _elapsed = await _call_check(make_probe())

    assert status == 200, body
    assert body['status'] == 'healthy'
    assert body['checks']['mcp_fanout'] == 'ok', (
        'the offline MARKER is a completed fan-out: the caller got through and '
        'back with an answer. /healthz reports whether the data '
        'plane is traversable, not whether the substrate is happy.'
    )


async def _complete_then_hang(probe: HealthProbe, monkeypatch) -> tuple[dict, int]:
    """One completed fan-out, then a hanging one: only the grace can answer it."""

    async def _fast(*_args, **_kwargs):
        await asyncio.sleep(0.01)
        return []

    monkeypatch.setattr(tasks_module, 'first_success', _fast)
    body, status, _ = await _call_check(probe)
    assert status == 200 and body['checks']['mcp_fanout'] == 'ok', body

    monkeypatch.setattr(tasks_module, 'first_success', _hanging_network_leg())
    body, status, _ = await _call_check(probe)
    return body, status


async def test_grace_absorbs_a_blip(make_probe, monkeypatch):
    """ACCEPTANCE 2c — a recently-observed completion answers the next probe.

    That is what stops one routine 2.0s ReadTimeout from reading as a wedge.
    """
    body, status = await _complete_then_hang(make_probe(_WEDGE_AT_ONCE), monkeypatch)

    assert status == 200, body
    assert body['checks']['mcp_fanout'] == 'ok', (
        'a completion observed within mcp_ok_grace_seconds must absorb the '
        'next probe, or one routine slow fan-out would be reported as a wedge'
    )


async def test_the_grace_window_is_read_and_bounded(make_probe, monkeypatch):
    """The SAME sequence with zero grace reports the hang.

    A grace that does not move when its budget does was never read, and a
    grace that is not bounded would let a system that completed once at boot
    report healthy forever.
    """
    no_grace = dataclasses.replace(_WEDGE_AT_ONCE, mcp_ok_grace_seconds=0.0)

    body, status = await _complete_then_hang(make_probe(no_grace), monkeypatch)

    assert status == 503, body
    assert body['checks']['mcp_fanout'] == 'timeout', (
        'with the grace window at 0.0 a stamp must answer for nothing; once '
        'it lapses, a hung fan-out is reported again'
    )


@virtual_clock_test
async def test_an_unattended_dashboard_is_never_reported_wedged(tmp_path, monkeypatch):
    """ACCEPTANCE 2d — an idle but healthy dashboard must not 503 on a cadence.

    Only a completed probe stamps the grace, so it lapses every 30s on a
    perfectly healthy system, and every /healthz arriving after it does starts
    a probe it cannot observe inside 0.2s. Reporting THAT as a wedge hands an
    operator polling /healthz a strict 503/200 alternation on an idle
    dashboard — a false alarm on the exact signal this check adds, and the
    surest way to teach them to ignore it before the next real wedge.

    Runs on a virtual clock with the SHIPPED budget: its outstanding limit is
    what is under test, and the clock lets the same live probe age past it
    without a real 20 s wait.
    """
    budget = DEFAULT_HEALTH_BUDGET
    entered: list[str] = []
    monkeypatch.setattr(tasks_module, 'first_success', _hanging_network_leg(entered=entered))
    async with httpx.AsyncClient() as client:
        probe = _build_probe(DashboardConfig(project_root=tmp_path), budget, client)
        try:
            report = await probe.check()

            assert report.status_code == 200, report.body
            checks = report.body['checks']
            assert checks['mcp_fanout'] == 'probing', (
                "a probe started moments ago has demonstrated nothing, and 'timeout' "
                'claims it has — on an unattended dashboard that claim recurs every '
                'time the grace lapses, for as long as the dashboard stays healthy'
            )
            assert checks['deadline_exceeded'] is False

            # NOT an unconditional pass: the SAME live probe, once it has been
            # outstanding past the limit, is reported — otherwise this would
            # reopen the 19.8h blind spot it sits inside.
            await asyncio.sleep(budget.mcp_outstanding_limit_seconds)
            report = await probe.check()

            assert report.status_code == 503, report.body
            checks = report.body['checks']
            assert checks['mcp_fanout'] == 'timeout'
            assert checks['deadline_exceeded'] is True
            assert len(entered) == 1, (
                f'the probe reached the network leg {len(entered)} times; both verdicts above '
                'must describe the SAME single-flight probe, not two'
            )
        finally:
            await probe.aclose()


# ---------------------------------------------------------------------------
# ACCEPTANCE 3 — worst case stays inside the envelope
# ---------------------------------------------------------------------------


async def test_worst_case_stays_inside_the_total_budget(make_probe, monkeypatch):
    """ACCEPTANCE 3 — a wedged fan-out costs the budget, and leaks no thread.

    The whole design constraint of this probe is that it fits inside the
    EXISTING envelope: 0.9*3 + 0.2 = 2.9 <= 3.0. Nothing was widened to make
    room.
    """
    monkeypatch.setattr(tasks_module, 'first_success', _hanging_network_leg())
    threads_before = threading.active_count()

    body, status, elapsed = await _call_check(make_probe(_WEDGE_AT_ONCE))

    assert status == 503
    assert body['checks']['mcp_fanout'] == 'timeout'
    total = DEFAULT_HEALTH_BUDGET.total_seconds
    assert elapsed <= total + 0.5, (
        f'/healthz took {elapsed:.3f}s against a wedged fan-out, over its own '
        f'stated budget of {total}s. A verdict that arrives after the caller '
        'gave up is not a verdict (measured 50.6s before the whole-handler '
        'deadline existed).'
    )

    for _ in range(50):
        if threading.active_count() <= threads_before:
            break
        await asyncio.sleep(0.02)
    assert threading.active_count() <= threads_before, (
        'the fan-out probe leaked a thread; /healthz must not manufacture the '
        'very leak its thread-limit check exists to detect'
    )


async def test_probe_is_single_flight(make_probe, monkeypatch):
    """Three /healthz checks against a wedged fan-out cost ONE network-leg entry.

    The watchdog timer fires every 30s. A probe that launched a fresh doomed
    task per call would leak one task per tick for as long as the wedge lasted
    — 19.8 hours of them, in the incident that motivated this check.
    """
    entered: list[str] = []
    monkeypatch.setattr(tasks_module, 'first_success', _hanging_network_leg(entered=entered))
    probe = make_probe(_WEDGE_AT_ONCE)

    for _ in range(3):
        body, status, _ = await _call_check(probe)
        assert status == 503
        assert body['checks']['mcp_fanout'] == 'timeout'

    assert len(entered) == 1, (
        f'the probe reached the network leg {len(entered)} times across three /healthz '
        'calls; EXACTLY one is the claim, and both directions are failures: 0 '
        'means the probe never launched a fetch at all (so the three 503s '
        'above were reported without probing anything, and this test would '
        'pass against a probe that had stopped probing), >1 means it started '
        'a new doomed task per call instead of JOINING the in-flight one'
    )


async def test_probe_task_is_not_cancelled_at_expiry(make_probe, monkeypatch):
    """NO-CANCEL — a healthy-but-cold system self-heals in one cycle.

    Budget expiry means "not yet", not "abort". The background task is left
    running, so the very next /healthz observes its completion for free. A
    probe that cancelled on expiry would relaunch a doomed task every call and
    a cold system could never report healthy; a wedged key still never
    completes, so ``'timeout'`` persists — which is exactly the fact the 19.8h
    blind spot needed reported.
    """
    entered: list[str] = []
    gate = asyncio.Event()
    monkeypatch.setattr(tasks_module, 'first_success', _hanging_network_leg(entered=entered, gate=gate))
    probe = make_probe(_WEDGE_AT_ONCE)

    body, status, _ = await _call_check(probe)
    assert status == 503
    assert body['checks']['mcp_fanout'] == 'timeout'

    pending = probe.pending_tasks
    assert len(pending) == 1, (
        'the event loop holds only a WEAK reference to a Task, so an '
        'unreferenced one can be garbage-collected mid-flight; the probe must '
        f'hold its one live task strongly, got {pending}'
    )
    (live,) = pending
    assert not live.done(), (
        'the probe task must still be live after budget expiry — it was '
        'cancelled or dropped'
    )

    # Let the SAME task finish. Nothing is re-entered.
    gate.set()
    await asyncio.wait({live}, timeout=5)

    body, status, _ = await _call_check(probe)
    assert status == 200, body
    assert body['checks']['mcp_fanout'] == 'ok'
    assert len(entered) == 1, (
        f'the probe reached the network leg {len(entered)} times; the completion the '
        'second call observed must be the FIRST call\'s abandoned task, not a '
        'relaunch — that is what makes a cold start self-heal in one cycle '
        'instead of costing an MCP call per watchdog tick forever'
    )


# ---------------------------------------------------------------------------
# The non-'timeout' failure verdicts
# ---------------------------------------------------------------------------


async def test_a_raising_fetch_is_error_and_not_a_missed_deadline(
    make_probe, monkeypatch, caplog,
):
    """A probe that fails FAST is 'error', and must NOT set deadline_exceeded.

    ``deadline_exceeded`` is keyed on budget expiry ALONE. Folding ``'error'``
    into it would make the field lie about WHICH bound was hit, and an
    operator reading a 503 would go looking for a slow fan-out instead of a
    raising one.
    """

    async def _boom(*_args, **_kwargs):
        raise RuntimeError('fused-memory transport exploded')

    monkeypatch.setattr(tasks_module, 'first_success', _boom)

    with caplog.at_level(logging.WARNING):
        body, status, _ = await _call_check(make_probe())

    assert status == 503, body
    assert body['checks']['mcp_fanout'] == 'error'
    assert body['checks']['deadline_exceeded'] is False, (
        'the probe RAISED — it did not blow the budget. deadline_exceeded is '
        'the flag an operator reads to decide whether the handler ran out of '
        'time, and it must mean exactly that.'
    )
    assert any('MCP fan-out probe raised' in r.getMessage() for r in caplog.records), (
        'the payload can only carry a status string, so an exception that is '
        'not logged here is unrecoverable: the operator sees "error" and has '
        f'no traceback to act on. Saw: {[r.getMessage() for r in caplog.records]}'
    )


async def test_a_cancelled_probe_is_reported_error_not_laundered(make_probe, monkeypatch):
    """A probe cancelled out from under the check is reported, not absorbed.

    Only aclose() or loop shutdown cancels a probe, so a cancelled one means
    something about THIS PROCESS is unusual — reporting it as 'ok' (or as a
    wedge) would launder a fact about the dashboard into a verdict about the
    data plane, which is exactly the confusion the 'timeout' vs 'error' split
    exists to prevent.
    """
    monkeypatch.setattr(tasks_module, 'first_success', _hanging_network_leg())
    probe = make_probe(_WEDGE_AT_ONCE)

    body, _status, _ = await _call_check(probe)
    assert body['checks']['mcp_fanout'] == 'timeout'

    pending = probe.pending_tasks
    assert len(pending) == 1, 'the expired probe must still be held for the next call'
    (live,) = pending
    live.cancel()
    # Let the cancellation LAND — a cancel that has only been requested leaves
    # the task pending, and the next call would report 'timeout' again.
    await asyncio.wait({live}, timeout=5)
    assert live.cancelled()

    body, status, _ = await _call_check(probe)

    assert status == 503, body
    assert body['checks']['mcp_fanout'] == 'error'
    assert body['checks']['deadline_exceeded'] is False, (
        'a cancelled probe did not blow the budget'
    )


# ---------------------------------------------------------------------------
# The probe budget must be READ, which only a behavioural test can show
# ---------------------------------------------------------------------------


async def test_the_probe_budget_is_read_not_merely_declared(make_probe, monkeypatch):
    """Widening mcp_probe_seconds must widen the observed wait."""
    monkeypatch.setattr(tasks_module, 'first_success', _hanging_network_leg())
    short = dataclasses.replace(
        DEFAULT_HEALTH_BUDGET,
        db_probe_seconds=0.1,
        mcp_probe_seconds=0.01,
        mcp_outstanding_limit_seconds=0.0,
    )
    long_budget = 0.6
    long = dataclasses.replace(short, mcp_probe_seconds=long_budget)

    body, _status, instant = await _call_check(make_probe(short))
    assert body['checks']['mcp_fanout'] == 'timeout'

    body, _status, waited = await _call_check(make_probe(long))
    assert body['checks']['mcp_fanout'] == 'timeout'

    # A LOWER bound, which is the race-free half: asyncio.wait cannot return
    # before its own timeout, so a probe that ignored this budget (or that
    # pinned the shipped 0.2) could not possibly spend 0.6s here.
    assert waited >= long_budget, (
        f'/healthz answered a wedged fan-out in {waited:.3f}s with '
        f'mcp_probe_seconds={long_budget} — the probe is not waiting on the '
        'budget it claims to be bounded by'
    )
    # The pairing rules out a probe that simply always waits.
    assert instant < long_budget, (
        f'a {short.mcp_probe_seconds}s-budget probe took {instant:.3f}s; the '
        'wait above is not coming from mcp_probe_seconds at all'
    )


# ---------------------------------------------------------------------------
# THE RESTART DECISION (#4790 acceptance 4), pinned as configuration
# ---------------------------------------------------------------------------


def test_watchdog_probes_the_shallow_endpoint_not_healthz(monkeypatch):
    """A data-plane 503 must NOT become an automatic dashboard restart.

    This is a CONFIGURATION assertion, not a prose pin: it fails the moment
    someone repoints the watchdog at ``/healthz``, which is exactly the change
    that would convert this task's new 503 into a restart loop — and it forces
    them to read the decision comment on ``healthz``'s ``mcp_fanout`` check
    before doing it.

    Probing ``/healthz`` WAS the 2026-07-30 defect: 192 restarts in 3 hours,
    ~27% downtime, from a service that was serving requests throughout. Moving
    the watchdog to the shallow ``/api/health`` handler was the fix. Repointing
    it requires RE-OPENING that decision on evidence, not deleting this test.
    """
    import importlib.util
    import pathlib

    monkeypatch.delenv('DASHBOARD_WATCHDOG_PROBE_URL', raising=False)
    scripts_dir = pathlib.Path(__file__).parents[2] / 'scripts'
    # sys.path[0] when ExecStart runs the watchdog directly, so `from _systemd import` resolves.
    monkeypatch.syspath_prepend(str(scripts_dir))
    watchdog_path = scripts_dir / 'dashboard-watchdog.py'
    spec = importlib.util.spec_from_file_location('dashboard_watchdog', watchdog_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    assert mod.PROBE_URL.endswith('/api/health'), (
        f'dashboard-watchdog.py PROBE_URL defaults to {mod.PROBE_URL!r}; it '
        'must remain the SHALLOW no-I/O handler. See the 2026-07-30 incident '
        '(192 restarts in 3h, ~27% downtime).'
    )
    assert 'healthz' not in mod.PROBE_URL, (
        f'the watchdog is probing {mod.PROBE_URL!r}. /healthz is a deep '
        'diagnostic wired to nothing that kills '
        '(plans/dashboard-availability-prd.md task epsilon, Resolved-decision '
        '1), and task 4884 added an MCP fan-out check to it. Pointing the '
        'restart path at it would make a fused-memory outage restart the '
        'dashboard in a loop — which fixes nothing, because the substrate is '
        'not in this process.'
    )

