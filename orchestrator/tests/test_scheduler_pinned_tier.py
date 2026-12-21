"""'pinned' inside the scheduler (task 9939, plans/priority-at-later-gates-prd.md D5-D8).

A pin reaches every unfinished prerequisite of the pinned task: each reads
'pinned' with the smallest pin order among its pinned dependents, while its
base tier (pins ignored) stays what score, parks and lock events read. The
base tier still inherits the ordinary tiers of its dependents, so the worlds
below give a pinned dependent a lower tier than its prerequisites wherever a
prerequisite's own base tier is asserted.

Every module is a single-segment ``.py`` file, so its lock key is its own name.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _orch_helpers import HermeticMcpSession
from _park_test_helpers import ParkWorld, event_data_for, event_payloads, make_task, park_world
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers
from shared.task_priorities import PINNED

from orchestrator.main_health_fix_owner import SIGNATURE_KEY
from orchestrator.pause_policy import PauseClass
from orchestrator.run_slots import DispatchScope
from orchestrator.scheduler import Scheduler
from orchestrator.scheduler_priority_lookup import PAUSED_PIN_REFRESH_SECS


def _task(tid: str, priority: str, files: list[str], *deps: str, status: str = 'pending') -> dict:
    task = make_task(tid, priority, files, status=status)
    task['dependencies'] = list(deps)
    return task


def _world(
    schedulers: Schedulers, tmp_path: Path, tasks: list[dict], *, pinned: tuple[str, ...] = (),
    **config_overrides: Any,
) -> ParkWorld:
    w = park_world(schedulers, tmp_path, pinned=pinned, **config_overrides)
    w.scheduler.get_tasks = AsyncMock(return_value=tasks)
    return w


def _pin_order(w: ParkWorld, task_id: str) -> int:
    row = w.overrides.get_overrides(w.root)[task_id]
    assert row.pinned and row.pin_order is not None
    return row.pin_order


# ---------------------------------------------------------------------------
# The snapshot exports the pinned tier (rows 15/16, snapshot half)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_an_unfinished_prerequisite_of_a_pin_reads_pinned_with_its_order(
    schedulers: Schedulers, tmp_path: Path,
) -> None:
    w = _world(schedulers, tmp_path, [
        _task('A', 'low', ['a.py']),
        _task('B', 'polish', ['b.py'], 'A'),
    ], pinned=('B',))

    await w.scheduler.acquire_next()

    snap = w.scheduler.get_state_snapshot()
    order = _pin_order(w, 'B')
    assert snap.effective_priorities['A'] == PINNED
    assert snap.effective_priorities['B'] == PINNED
    assert snap.pin_orders['A'] == snap.pin_orders['B'] == order
    assert snap.base_tiers['A'] == 'low'
    assert snap.base_tiers['B'] == 'polish'
    assert [e.task_id for e in snap.pin_queue] == ['B'], 'pin_queue lists stored pins only'


@pytest.mark.asyncio
async def test_the_pin_reaches_prerequisites_transitively(
    schedulers: Schedulers, tmp_path: Path,
) -> None:
    w = _world(schedulers, tmp_path, [
        _task('A', 'low', ['a.py']),
        _task('B', 'polish', ['b.py'], 'A'),
        _task('C', 'polish', ['c.py'], 'B'),
    ], pinned=('C',))

    await w.scheduler.acquire_next()

    snap = w.scheduler.get_state_snapshot()
    order = _pin_order(w, 'C')
    assert snap.effective_priorities['A'] == snap.effective_priorities['B'] == PINNED
    assert snap.pin_orders['A'] == snap.pin_orders['B'] == order
    assert snap.base_tiers['A'] == 'low'
    assert snap.base_tiers['B'] == 'polish'


@pytest.mark.asyncio
async def test_a_prerequisite_of_a_finished_pin_keeps_its_base_tier(
    schedulers: Schedulers, tmp_path: Path,
) -> None:
    w = _world(schedulers, tmp_path, [
        _task('A', 'low', ['a.py']),
        _task('B', 'medium', ['b.py'], 'A', status='done'),
    ], pinned=('B',))

    await w.scheduler.acquire_next()

    snap = w.scheduler.get_state_snapshot()
    assert snap.effective_priorities['A'] == 'low'
    assert 'A' not in snap.pin_orders


@pytest.mark.asyncio
async def test_an_unpinned_task_with_no_pinned_dependent_reads_its_base_tier(
    schedulers: Schedulers, tmp_path: Path,
) -> None:
    w = _world(schedulers, tmp_path, [
        _task('A', 'low', ['a.py']),
        _task('B', 'medium', ['b.py'], 'A'),
        _task('D', 'high', ['d.py']),
    ], pinned=('B',))

    await w.scheduler.acquire_next()

    snap = w.scheduler.get_state_snapshot()
    assert snap.effective_priorities['D'] == 'high'
    assert snap.base_tiers['D'] == 'high'
    assert 'D' not in snap.pin_orders


# ---------------------------------------------------------------------------
# The lookup answers an inherited pin; the start-up fill restores it (PRD 6.2)
# ---------------------------------------------------------------------------


def _prerequisite_world(
    schedulers: Schedulers, tmp_path: Path, **kwargs: Any,
) -> ParkWorld:
    """B (polish) pinned, depending on A (low); A's own dependency Z is unfinished, so nothing dispatches."""
    return _world(schedulers, tmp_path, [
        _task('Z', 'low', ['z.py'], 'Y'),
        _task('Y', 'low', ['y.py'], status='blocked'),
        _task('A', 'low', ['a.py'], 'Z'),
        _task('B', 'polish', ['b.py'], 'A'),
    ], pinned=('B',), **kwargs)


@pytest.mark.asyncio
async def test_the_lookup_answers_an_inherited_pin_after_a_tick(
    schedulers: Schedulers, tmp_path: Path,
) -> None:
    w = _prerequisite_world(schedulers, tmp_path)

    await w.scheduler.acquire_next()

    order = _pin_order(w, 'B')
    a = w.scheduler.task_priority('A')
    assert (a.tier, a.base_tier, a.pinned, a.pin_order) == (PINNED, 'low', False, order)
    b = w.scheduler.task_priority('B')
    assert (b.tier, b.pinned, b.pin_order) == (PINNED, True, order)


@pytest.mark.asyncio
async def test_a_restart_restores_an_inherited_pin_before_any_tick(
    schedulers: Schedulers, tmp_path: Path,
) -> None:
    snapshot_path = tmp_path / 'scheduler_state.json'
    w = _prerequisite_world(schedulers, tmp_path, state_snapshot_path=snapshot_path)
    await w.scheduler.acquire_next()
    await w.scheduler.flush_state_snapshot()

    restarted = schedulers.own(Scheduler(
        w.scheduler.config,
        override_store=w.overrides,
        state_snapshot_path=snapshot_path,
        mcp_session=HermeticMcpSession(),
    ))

    a = restarted.task_priority('A')
    assert (a.tier, a.base_tier, a.pinned, a.pin_order) == (PINNED, 'low', False, _pin_order(w, 'B'))


@pytest.mark.asyncio
async def test_while_paused_an_own_pin_stays_fresh_and_an_inherited_one_is_the_last_ticks(
    schedulers: Schedulers, tmp_path: Path,
) -> None:
    now = [1000.0]
    w = _prerequisite_world(schedulers, tmp_path, time_source=lambda: now[0])
    await w.scheduler.acquire_next()
    w.scheduler.pause('test', PauseClass.OPERATOR)

    w.overrides.clear_override(w.root, 'B', 'pinned')
    now[0] += PAUSED_PIN_REFRESH_SECS
    assert await w.scheduler.acquire_next() is None

    b = w.scheduler.task_priority('B')
    assert (b.tier, b.pinned, b.pin_order) == ('polish', False, None)
    assert w.scheduler.task_priority('A').tier == PINNED, (
        'an inherited pin is as old as the last tick (PRD 6.2)'
    )


# ---------------------------------------------------------------------------
# One ranked dispatch order: the pinned tier first by pin order, then score
# (rows 15, 16, 19)
# ---------------------------------------------------------------------------


def _ticks(w: ParkWorld) -> list[dict]:
    return [payload['data'] for payload in event_payloads(w.store, 'scheduler_tick')]


async def _dispatch_order(w: ParkWorld, ticks: int) -> list[str | None]:
    order: list[str | None] = []
    for _ in range(ticks):
        result = await w.scheduler.acquire_next()
        order.append(None if result is None else result.task_id)
    return order


@pytest.mark.asyncio
async def test_row_15_a_pinned_tasks_prerequisite_goes_before_a_critical_task(
    schedulers: Schedulers, tmp_path: Path,
) -> None:
    w = _world(schedulers, tmp_path, [
        _task('A', 'low', ['a.py']),
        _task('B', 'polish', ['b.py'], 'A'),
        _task('C', 'critical', ['c.py']),
    ], pinned=('B',))

    first = await w.scheduler.acquire_next()

    assert first is not None and first.task_id == 'A'
    assert _ticks(w)[-1]['terminal_phase'] == 'select_pins'
    assert [d['priority'] for d in event_data_for(w.store, 'lock_acquired', 'A')] == ['low'], (
        'lock_acquired carries the base tier'
    )
    second = await w.scheduler.acquire_next()
    assert second is not None and second.task_id == 'C'


@pytest.mark.asyncio
async def test_row_16_prerequisites_dispatch_in_their_pin_order(
    schedulers: Schedulers, tmp_path: Path,
) -> None:
    w = _world(schedulers, tmp_path, [
        _task('A1', 'low', ['a1.py']),
        _task('A2', 'low', ['a2.py']),
        _task('B', 'polish', ['b.py'], 'A1'),
        _task('C', 'polish', ['c.py'], 'A2'),
    ], pinned=('C', 'B'))
    assert (_pin_order(w, 'C'), _pin_order(w, 'B')) == (1, 2)

    assert await _dispatch_order(w, 2) == ['A2', 'A1']


@pytest.mark.asyncio
async def test_inside_one_pin_order_the_score_decides(
    schedulers: Schedulers, tmp_path: Path,
) -> None:
    w = _world(schedulers, tmp_path, [
        _task('1', 'low', ['lo.py']),
        _task('2', 'high', ['hi.py']),
        _task('B', 'polish', ['b.py'], '1', '2'),
    ], pinned=('B',))

    assert await _dispatch_order(w, 2) == ['2', '1']


@pytest.mark.asyncio
async def test_a_lock_blocked_pinned_tier_candidate_does_not_stop_the_next(
    schedulers: Schedulers, tmp_path: Path,
) -> None:
    w = _world(schedulers, tmp_path, [
        _task('H', 'low', ['h.py'], status='in-progress'),
        _task('A1', 'high', ['h.py']),
        _task('A2', 'low', ['a2.py']),
        _task('C', 'critical', ['c.py']),
        _task('B', 'polish', ['b.py'], 'A1', 'A2'),
    ], pinned=('B',))
    assert w.scheduler.lock_table.try_acquire('H', ['h.py'])

    result = await w.scheduler.acquire_next()

    assert result is not None and result.task_id == 'A2'


@pytest.mark.asyncio
async def test_row_19_stored_pins_dispatch_in_pin_order(
    schedulers: Schedulers, tmp_path: Path,
) -> None:
    w = _world(schedulers, tmp_path, [
        _task('P1', 'low', ['p1.py']),
        _task('P2', 'critical', ['p2.py']),
        _task('P3', 'high', ['p3.py']),
    ], pinned=('P1', 'P2', 'P3'))

    assert await _dispatch_order(w, 3) == ['P1', 'P2', 'P3']


def _fix(tid: str, priority: str, files: list[str]) -> dict:
    """A main-health fix: the one kind of task a MAIN_HEALTH_FIX-scoped tick admits."""
    task = _task(tid, priority, files)
    task['metadata'].update({SIGNATURE_KEY: f'sig-{tid}', 'merge_lane': 'high'})
    return task


@pytest.mark.parametrize(('pinned', 'expected'), [
    pytest.param(('B',), 'FL', id='pinned-tier-first'),
    pytest.param((), 'FT', id='contrast-score-order'),
])
@pytest.mark.asyncio
async def test_a_scoped_tick_tries_the_pinned_tier_first_with_no_pin_duties(
    schedulers: Schedulers, tmp_path: Path, pinned: tuple[str, ...], expected: str,
) -> None:
    """A tick restricted to a scope scans the whole ranked order, pinned tier first, but takes no pin duties.

    FB and FL are fixes and unfinished prerequisites of B; FB is lock-blocked
    by H.  FT, an unpinned fix, outscores FL.  With B pinned, FL dispatches
    ahead of FT, and the blocked FB neither reports ``pin_blocked`` nor
    reserves.  Unpinned, the same tick dispatches FT by score.
    """
    w = _world(schedulers, tmp_path, [
        _task('H', 'low', ['h.py'], status='in-progress'),
        _fix('FB', 'high', ['h.py']),
        _fix('FL', 'low', ['l.py']),
        _fix('FT', 'critical', ['t.py']),
        _task('B', 'polish', ['b.py'], 'FB', 'FL'),
    ], pinned=pinned)
    assert w.scheduler.lock_table.try_acquire('H', ['h.py'])

    result = await w.scheduler.acquire_next(DispatchScope.MAIN_HEALTH_FIX)

    assert result is not None and result.task_id == expected
    assert _ticks(w)[-1]['terminal_phase'] == 'select_scored'
    assert event_payloads(w.store, 'pin_blocked') == []
    assert dict(w.scheduler.get_state_snapshot().pin_reservations) == {}


# ---------------------------------------------------------------------------
# Fairness is unchanged by a pin: the score-top accrues the skip (row 18)
# ---------------------------------------------------------------------------


def _skips(w: ParkWorld) -> dict[str, int]:
    return dict(w.scheduler.get_state_snapshot().skip_counts)


@pytest.mark.asyncio
async def test_the_score_top_accrues_a_skip_when_a_pinned_tier_candidate_dispatches(
    schedulers: Schedulers, tmp_path: Path,
) -> None:
    w = _world(schedulers, tmp_path, [
        _task('A1', 'low', ['a1.py']),
        _task('A2', 'low', ['a2.py']),
        _task('B', 'polish', ['b.py'], 'A1', 'A2'),
        _task('C', 'critical', ['c.py']),
    ], pinned=('B',))

    first = await w.scheduler.acquire_next()
    assert first is not None and first.task_id == 'A1'
    assert _skips(w) == {'C': 1}
    assert [
        (d['skip_count'], d['priority']) for d in event_data_for(w.store, 'task_skipped', 'C')
    ] == [(1, 'critical')]

    second = await w.scheduler.acquire_next()
    assert second is not None and second.task_id == 'A2'
    assert _skips(w) == {'C': 2}


@pytest.mark.asyncio
async def test_a_lock_blocked_score_top_still_accrues_a_skip_on_a_pinned_tier_dispatch(
    schedulers: Schedulers, tmp_path: Path,
) -> None:
    w = _world(schedulers, tmp_path, [
        _task('H', 'low', ['c.py'], status='in-progress'),
        _task('A', 'low', ['a.py']),
        _task('B', 'polish', ['b.py'], 'A'),
        _task('C', 'critical', ['c.py']),
    ], pinned=('B',))
    assert w.scheduler.lock_table.try_acquire('H', ['c.py'])

    result = await w.scheduler.acquire_next()

    assert result is not None and result.task_id == 'A'
    assert _skips(w) == {'C': 1}


@pytest.mark.asyncio
async def test_no_skip_when_the_pinned_tier_winner_is_the_score_top(
    schedulers: Schedulers, tmp_path: Path,
) -> None:
    w = _world(schedulers, tmp_path, [
        _task('A', 'critical', ['a.py']),
        _task('B', 'polish', ['b.py'], 'A'),
        _task('L', 'low', ['l.py']),
    ], pinned=('B',))

    result = await w.scheduler.acquire_next()

    assert result is not None and result.task_id == 'A'
    assert _skips(w) == {}


@pytest.mark.asyncio
async def test_a_waiting_pin_does_not_stop_the_score_top_earning_its_skip(
    schedulers: Schedulers, tmp_path: Path,
) -> None:
    w = _world(schedulers, tmp_path, [
        _task('H', 'low', ['a.py', 'c.py'], status='in-progress'),
        _task('A', 'low', ['a.py']),
        _task('B', 'polish', ['b.py'], 'A'),
        _task('C', 'critical', ['c.py']),
        _task('L', 'low', ['l.py']),
    ], pinned=('B',))
    assert w.scheduler.lock_table.try_acquire('H', ['a.py', 'c.py'])

    result = await w.scheduler.acquire_next()

    assert result is not None and result.task_id == 'L'
    assert _skips(w) == {'C': 1}, 'the score-top accrues the skip, not the waiting pinned-tier candidate'
