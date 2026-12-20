"""A dispatch ends its task's park episode on every dispatch path (task 5308).

Whether the pin loop or the scored loop dispatches a task, and whether it was
the scored top or not, its own parks are cleared at that moment
(``reservation_used``, plus ``reservation_restored`` for every shadow the clear
exposes).  A running task's park would otherwise keep blocking the installs
of every owner it outranks (INV-3) until release (task 4541).

Every module is a single-segment ``.py`` file, so its lock key is its own name
at any ``lock_depth``.
"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
from _park_test_helpers import (
    event_data_for,
    event_index,
    event_payloads,
    make_task,
    make_withheld_task,
    park_world,
)
from _recording_event_store import _RecordingEventStore
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers

from orchestrator.config import PRIORITY_RANK, OrchestratorConfig
from orchestrator.park_eviction_requests import ParkEvictionRequestStore
from orchestrator.scheduler import Scheduler


def _stack_owners(scheduler: Scheduler) -> set[str]:
    return {
        entry['owner']
        for stack in scheduler.lock_table.snapshot_park_stacks().values()
        for entry in stack
    }


# ---------------------------------------------------------------------------
# Dispatch settles the dispatched task's own parks
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_pin_dispatch_clears_its_own_park_and_restores_the_shadow(schedulers: Schedulers, tmp_path):
    w = park_world(schedulers, tmp_path, pinned=('P',))
    w.scheduler.lock_table.install_parks('L', ['p1.py'], 'low')
    w.scheduler.lock_table.install_parks('P', ['p1.py', 'p2.py'], 'high')
    tasks = [
        make_task('P', 'high', ['p1.py', 'p2.py']),
        make_task('L', 'low', ['p1.py']),
        make_task('B', 'critical', ['b1.py']),
    ]
    w.scheduler.get_tasks = AsyncMock(return_value=tasks)

    result = await w.scheduler.acquire_next()

    assert result is not None and result.task_id == 'P', (
        'pin dispatch: the pin loop must dispatch P ahead of the critical B'
    )
    assert 'P' not in _stack_owners(w.scheduler), 'pin dispatch: P keeps no park entry'
    used = event_data_for(w.store, 'reservation_used', 'P')
    assert len(used) == 1, 'pin dispatch: exactly one reservation_used for P'
    assert used[0]['priority'] == 'high', 'pin dispatch: reservation_used priority'
    restored = [e['data'] for e in event_payloads(w.store, 'reservation_restored')]
    assert restored == [{'restored_owner': 'L', 'modules': ['p1.py'], 'source': 'fairness'}], (
        "pin dispatch: clearing P's park restores L on p1"
    )
    assert event_index(w.store, 'reservation_used', 'P') < event_index(
        w.store, 'lock_acquired', 'P'
    ), 'pin dispatch: reservation_used precedes lock_acquired'


@pytest.mark.asyncio
async def test_a_non_top_scored_dispatch_clears_its_own_park(schedulers: Schedulers, tmp_path):
    w = park_world(schedulers, tmp_path)
    assert w.scheduler.lock_table.try_acquire('seed', ['t1.py'])
    w.scheduler.lock_table.install_parks('N', ['n1.py'], 'medium')
    tasks = [make_task('T', 'critical', ['t1.py']), make_task('N', 'medium', ['n1.py'])]
    w.scheduler.get_tasks = AsyncMock(return_value=tasks)

    result = await w.scheduler.acquire_next()

    assert result is not None and result.task_id == 'N', 'non-top dispatch: N dispatches'
    assert 'N' not in _stack_owners(w.scheduler), 'non-top dispatch: N keeps no park entry'
    assert event_data_for(w.store, 'reservation_used', 'N') == [
        {'modules': ['n1.py'], 'priority': 'medium', 'source': 'fairness'},
    ], 'non-top dispatch: reservation_used for N'
    assert len(event_data_for(w.store, 'task_skipped', 'T')) == 1, (
        'non-top dispatch: the passed-over top T is bumped'
    )


@pytest.mark.asyncio
async def test_a_dispatch_restarts_the_blocked_install_streak(schedulers: Schedulers, tmp_path):
    """T, the second pin head, is blocked on b by F's earlier pin reservation.

    F waits on HF's f.py, so it stays a lock-blocked head that reserves b
    whenever it is pinned; unpinning F and clearing its parks unblocks T.
    """
    w = park_world(schedulers, tmp_path, pinned=('F', 'T'), pin_reservation_max_active=2)
    lock_table = w.scheduler.lock_table
    assert lock_table.try_acquire('HF', ['f.py'])
    w.scheduler.get_tasks = AsyncMock(return_value=[
        make_task('T', 'high', ['a.py', 'b.py']),
        make_task('F', 'high', ['b.py', 'f.py']),
        make_task('HF', 'low', ['f.py'], status='in-progress'),
    ])

    def block_t() -> None:
        assert lock_table.try_acquire('seed', ['a.py'])
        w.overrides.set_override(w.root, 'F', pinned=True, pin_order=1)

    block_t()
    for _ in range(3):
        assert await w.scheduler.acquire_next() is None, 'streak: T is held off'
    lock_table.release('seed')
    assert w.overrides.clear_override(w.root, 'F', field='pinned')
    lock_table.clear_parks_for('F')
    result = await w.scheduler.acquire_next()
    assert result is not None and result.task_id == 'T', 'streak: T dispatches once unblocked'
    w.scheduler.release('T')

    block_t()
    assert await w.scheduler.acquire_next() is None, 'streak: T is held off again'

    attempts = [d['attempts'] for d in event_data_for(w.store, 'reservation_install_blocked', 'T')]
    assert attempts == [1, 1], (
        "streak: T's dispatch restarts the count, so its next blocked attempt reports again"
    )


# ---------------------------------------------------------------------------
# Release clears only parks installed after dispatch
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_release_clears_a_park_installed_after_dispatch_and_restores_the_shadow(schedulers: Schedulers, tmp_path):
    w = park_world(schedulers, tmp_path)
    low = make_task('L', 'low', ['r1.py'])
    w.scheduler.get_tasks = AsyncMock(return_value=[make_task('R', 'medium', ['r1.py']), low])
    result = await w.scheduler.acquire_next()
    assert result is not None and result.task_id == 'R', 'post-dispatch park: R dispatches'

    running = make_task('R', 'medium', ['r1.py'], status='in-progress')
    w.scheduler.get_tasks = AsyncMock(return_value=[running, low])
    assert await w.scheduler.acquire_next() is None, 'post-dispatch park: L is held off r1'
    w.scheduler.lock_table.install_parks('L', ['r1.py'], 'low')
    w.scheduler.lock_table.install_parks('R', ['r1.py'], 'medium')
    stacks = w.scheduler.lock_table.snapshot_park_stacks()
    assert [entry['owner'] for entry in stacks['r1.py']] == ['L', 'R'], (
        'post-dispatch park: premise — a park installed on the running R shadows L on r1'
    )

    w.scheduler.release('R')

    assert 'R' not in _stack_owners(w.scheduler), 'post-dispatch park: release clears R'
    assert [e['data'] for e in event_payloads(w.store, 'reservation_restored')] == [
        {'restored_owner': 'L', 'modules': ['r1.py'], 'source': 'fairness'},
    ], 'post-dispatch park: release restores L on r1'


# ---------------------------------------------------------------------------
# reserve_now installs at the effective tier
# ---------------------------------------------------------------------------


def _a_entries(scheduler: Scheduler, module: str) -> list[dict]:
    stack = scheduler.lock_table.snapshot_park_stacks().get(module, [])
    return [entry for entry in stack if entry['owner'] == 'A']


@pytest.mark.asyncio
async def test_reserve_now_parks_at_the_boosted_tier(schedulers: Schedulers, tmp_path):
    w = park_world(schedulers, tmp_path)
    assert w.scheduler.lock_table.try_acquire('seed', ['r1.py', 'r2.py'])
    w.overrides.set_override(w.root, 'A', boost_tier='critical', reserve_now=True)
    w.scheduler.get_tasks = AsyncMock(return_value=[make_task('A', 'medium', ['r1.py', 'r2.py'])])

    assert await w.scheduler.acquire_next() is None, 'reserve_now tier: A is held off'

    for module in ('r1.py', 'r2.py'):
        assert [e['rank'] for e in _a_entries(w.scheduler, module)] == [
            PRIORITY_RANK['critical']
        ], f'reserve_now tier: A parks {module} once, at the boosted rank'
    consumed = event_data_for(w.store, 'reserve_now_consumed', 'A')
    assert [d['priority'] for d in consumed] == ['critical'], (
        'reserve_now tier: reserve_now_consumed reports the effective tier'
    )
    installed, _ = w.scheduler.lock_table.install_parks('C', ['r1.py'], 'critical')
    assert installed == [], 'reserve_now tier: a same-tier competitor cannot shadow A'


@pytest.mark.asyncio
async def test_reserve_now_never_duplicates_a_park_the_owner_already_holds(schedulers: Schedulers, tmp_path):
    w = park_world(schedulers, tmp_path)
    assert w.scheduler.lock_table.try_acquire('seed', ['r1.py', 'r2.py'])
    w.scheduler.lock_table.install_parks('A', ['r1.py'], 'critical')
    w.overrides.set_override(w.root, 'A', boost_tier='critical', reserve_now=True)
    w.scheduler.get_tasks = AsyncMock(return_value=[make_task('A', 'medium', ['r1.py', 'r2.py'])])

    assert await w.scheduler.acquire_next() is None, 'reserve_now dedupe: A is held off'

    assert [e['rank'] for e in _a_entries(w.scheduler, 'r1.py')] == [
        PRIORITY_RANK['critical']
    ], 'reserve_now dedupe: r1 keeps exactly one critical A entry'
    assert _a_entries(w.scheduler, 'r2.py'), 'reserve_now dedupe: A now parks r2'
    assert [d['modules'] for d in event_data_for(w.store, 'reserve_now_consumed', 'A')] == [
        ['r2.py']
    ], 'reserve_now dedupe: only the newly parked r2 is reported'


@pytest.mark.asyncio
async def test_reserve_now_raises_a_lower_tier_park_to_the_boosted_rank(schedulers: Schedulers, tmp_path):
    w = park_world(schedulers, tmp_path)
    assert w.scheduler.lock_table.try_acquire('seed', ['r1.py', 'r2.py'])
    w.scheduler.lock_table.install_parks('A', ['r1.py'], 'medium')
    w.overrides.set_override(w.root, 'A', boost_tier='critical', reserve_now=True)
    w.scheduler.get_tasks = AsyncMock(return_value=[make_task('A', 'medium', ['r1.py', 'r2.py'])])

    assert await w.scheduler.acquire_next() is None, 'reserve_now upgrade: A is held off'

    for module in ('r1.py', 'r2.py'):
        assert [e['rank'] for e in _a_entries(w.scheduler, module)] == [
            PRIORITY_RANK['critical']
        ], f'reserve_now upgrade: A parks {module} once, at the boosted rank'
    assert [d['modules'] for d in event_data_for(w.store, 'reserve_now_consumed', 'A')] == [
        ['r1.py', 'r2.py']
    ], 'reserve_now upgrade: the re-ranked r1 is reported with the new r2'
    installed, _ = w.scheduler.lock_table.install_parks('C', ['r1.py'], 'high')
    assert installed == [], 'reserve_now upgrade: a high competitor cannot shadow A on r1'


# ---------------------------------------------------------------------------
# Every reservation_* event names its source (task 6040)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_park_gc_expiry_and_restore_carry_the_fairness_source(schedulers: Schedulers, tmp_path):
    w = park_world(schedulers, tmp_path)
    w.scheduler.lock_table.install_parks('L', ['g.py'], 'low')
    w.scheduler.lock_table.install_parks('D', ['g.py'], 'high')
    w.scheduler.get_tasks = AsyncMock(return_value=[
        make_task('D', 'high', ['g.py'], status='done'),
        make_withheld_task('L', 'low', ['g.py']),
    ])

    await w.scheduler.acquire_next()

    assert event_data_for(w.store, 'reservation_expired', 'D') == [
        {'reason': 'terminal:done', 'source': 'fairness'},
    ]
    assert [e['data'] for e in event_payloads(w.store, 'reservation_restored')] == [
        {'restored_owner': 'L', 'modules': ['g.py'], 'source': 'fairness'},
    ]


@pytest.mark.asyncio
async def test_the_park_eviction_drain_carries_the_fairness_source(schedulers: Schedulers, tmp_path):
    config = OrchestratorConfig(max_per_module=1, lock_depth=2, project_root=tmp_path)
    evictions = ParkEvictionRequestStore(tmp_path / 'park_eviction_requests.db')
    store = _RecordingEventStore()
    scheduler = schedulers.own(Scheduler(
        config,
        event_store=store,  # type: ignore[arg-type]
        park_eviction_store=evictions,
    ))
    scheduler.finish_startup()
    scheduler.lock_table.install_parks('L', ['e.py'], 'low')
    scheduler.lock_table.install_parks('X', ['e.py'], 'high')
    evictions.enqueue('X', str(config.project_root))
    scheduler.get_tasks = AsyncMock(return_value=[
        make_task('X', 'high', ['e.py'], status='cancelled'),
        make_withheld_task('L', 'low', ['e.py']),
    ])

    await scheduler.acquire_next()

    assert event_data_for(store, 'reservation_force_evicted', 'X') == [
        {'owner': 'X', 'modules': ['e.py'], 'source': 'fairness'},
    ]
    assert [e['data'] for e in event_payloads(store, 'reservation_restored')] == [
        {'restored_owner': 'L', 'modules': ['e.py'], 'source': 'fairness'},
    ]
