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
from _park_test_helpers import ParkWorld, make_task, park_world
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers
from shared.task_priorities import PINNED

from orchestrator.pause_policy import PauseClass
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
