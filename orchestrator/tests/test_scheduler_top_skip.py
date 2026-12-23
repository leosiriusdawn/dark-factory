"""The scored scan's strict top is counted when passed over, and earns nothing else.

Leo's ruling at gate task 10128 kept the skip-triggered automatic file
reservation off, and task 12326 made that the shipped behaviour: a top that
loses a tick bumps its skip counter (the starvation watchdog and the
dashboard read it) and may emit ``task_skipped``, but it parks no module, at
any tier.

Every module is a single-segment ``.py`` file, so its lock key is its own name.
Holders take their locks through ``lock_table.try_acquire`` and appear in the
task list as ``in-progress``: they own no parks and are never candidates.
"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
from _park_test_helpers import event_data_for, make_task, park_world
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers

pytestmark = pytest.mark.asyncio

TIERS = ['critical', 'high', 'medium', 'low', 'polish']


def _blocked_top_world(schedulers: Schedulers, tmp_path, tier: str):
    """T, of *tier*, needs a.py (held by H) and b.py (free); it is the only candidate."""
    w = park_world(schedulers, tmp_path)
    assert w.scheduler.lock_table.try_acquire('H', ['a.py'])
    w.scheduler.get_tasks = AsyncMock(return_value=[
        make_task('T', tier, ['a.py', 'b.py']),
        make_task('H', 'low', ['a.py'], status='in-progress'),
    ])
    return w


@pytest.mark.parametrize('tier', TIERS)
async def test_a_passed_over_top_earns_no_park(schedulers: Schedulers, tmp_path, tier):
    w = _blocked_top_world(schedulers, tmp_path, tier)

    for tick in range(5):
        assert await w.scheduler.acquire_next() is None, f'tick {tick}: T is blocked by H'

    assert 'T' not in w.scheduler.lock_table.snapshot_parks(), (
        'a passed-over top parks no module at any tier'
    )
    assert event_data_for(w.store, 'reservation_installed', 'T') == []
    assert w.scheduler.get_state_snapshot().skip_counts['T'] == 5, (
        'the skip counter is kept: the starvation watchdog and the dashboard read it'
    )


async def test_a_passed_over_top_holds_no_free_module_against_a_lower_tier(
    schedulers: Schedulers, tmp_path,
):
    w = park_world(schedulers, tmp_path)
    assert w.scheduler.lock_table.try_acquire('H', ['a.py'])
    tasks = [
        make_task('T', 'critical', ['a.py', 'b.py']),
        make_task('L1', 'low', ['b.py']),
        make_task('L2', 'low', ['b.py']),
        make_task('H', 'low', ['a.py'], status='in-progress'),
    ]
    w.scheduler.get_tasks = AsyncMock(return_value=tasks)

    result = await w.scheduler.acquire_next()
    assert result is not None and result.task_id == 'L1', 'tick 1: L1 takes b.py'
    assert len(event_data_for(w.store, 'task_skipped', 'T')) == 1, 'tick 1: T is passed over'

    w.scheduler.release('L1')
    w.scheduler.get_tasks = AsyncMock(return_value=[t for t in tasks if t['id'] != 'L1'])
    result = await w.scheduler.acquire_next()

    assert result is not None and result.task_id == 'L2', (
        'tick 2: the lower tier still takes the module the blocked top would need'
    )


@pytest.mark.parametrize('tier', TIERS)
async def test_task_skipped_is_geometric_for_every_tier(schedulers: Schedulers, tmp_path, tier):
    w = _blocked_top_world(schedulers, tmp_path, tier)

    for _ in range(12):
        assert await w.scheduler.acquire_next() is None

    skipped = event_data_for(w.store, 'task_skipped', 'T')
    assert [d['skip_count'] for d in skipped] == [1, 10], (
        'task_skipped is emitted only at the geometric counts, whatever the tier'
    )
    assert all(set(d) == {'skip_count', 'modules', 'priority'} for d in skipped), (
        'task_skipped carries no threshold: there is no skip threshold any more'
    )
