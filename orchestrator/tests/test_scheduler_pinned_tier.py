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
from _park_test_helpers import ParkWorld, make_task, park_world
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers
from shared.task_priorities import PINNED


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
