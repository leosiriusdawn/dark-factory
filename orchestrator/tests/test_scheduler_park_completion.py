"""The park completion rule and its single emission decision (task 5308).

The rule's one caller is the pin phase (task 6040; the skip-earned trigger was
retired by task 12326): a lock-blocked pin head asks for parks on every module
it has not parked yet — the REMAINDER — on every tick, so a module that frees
up is parked on the next one.  ``reservation_installed`` fires only when that
attempt newly parked something and carries only that increment;
``reservation_install_blocked`` fires, geometrically rate-limited on the
owner's consecutive blocked attempts, whenever it parked fewer modules than it
asked for.

The head under test is T, pinned second.  What blocks its install is F's
reservation: F is pinned first and is a lock-blocked head too (it waits on
HF's ``f.py``), and a better pin rank is the only park that outranks a pin
head.  ``pin_reservation_max_active=2`` lets both hold one.

Every module is a single-segment ``.py`` file, so its lock key is its own name
at any ``lock_depth`` (an extension-less name would be stripped as a directory
by ``derive_modules`` and fall back to the synthetic ``task-<id>`` lock).
"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
from _park_test_helpers import ParkWorld, event_data_for, event_payloads, make_task, park_world
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers

from orchestrator.scheduler import Scheduler

pytestmark = pytest.mark.asyncio

M1, M2, M3, M4 = 'm1.py', 'm2.py', 'm3.py', 'm4.py'
MF = 'f.py'


def _world(schedulers: Schedulers, tmp_path, *pinned: str) -> ParkWorld:
    """A started Scheduler with *pinned* pinned in order and two heads allowed."""
    return park_world(schedulers, tmp_path, pinned=pinned, pin_reservation_max_active=2)


def _blocked_by_f(
    schedulers: Schedulers, tmp_path, f_files: list[str], t_files: list[str],
) -> tuple[ParkWorld, list[dict]]:
    """F (pin 1) needs *f_files* plus HF's f.py; T (pin 2) needs *t_files*.

    Returns the world and the task list it installed on ``get_tasks``.
    """
    w = _world(schedulers, tmp_path, 'F', 'T')
    assert w.scheduler.lock_table.try_acquire('HF', [MF])
    tasks = [
        make_task('F', 'high', [*f_files, MF]),
        make_task('T', 'high', t_files),
        make_task('HF', 'low', [MF], status='in-progress'),
    ]
    w.scheduler.get_tasks = AsyncMock(return_value=tasks)
    return w, tasks


def _owners(scheduler: Scheduler, module: str) -> list[str]:
    stacks = scheduler.lock_table.snapshot_park_stacks()
    return [entry['owner'] for entry in stacks.get(module, [])]


def _replace(w: ParkWorld, current: list[dict], *tasks: dict) -> list[dict]:
    """Install *current* with each of *tasks* swapped in for the task with its id.

    A task whose id is not in *current* is appended.  Returns the installed list.
    """
    by_id = {t['id']: t for t in tasks}
    new = [*[by_id.pop(t['id'], t) for t in current], *by_id.values()]
    w.scheduler.get_tasks = AsyncMock(return_value=new)
    return new


async def test_an_empty_install_emits_no_reservation_installed_and_one_blocked_event(
    schedulers: Schedulers, tmp_path,
):
    w, _ = _blocked_by_f(schedulers, tmp_path, [M1, M2], [M1, M2])

    assert await w.scheduler.acquire_next() is None, 'empty install: T must not dispatch'

    assert event_data_for(w.store, 'reservation_installed', 'T') == [], (
        'empty install: no reservation_installed for T, least of all modules == []'
    )
    blocked = event_payloads(w.store, 'reservation_install_blocked')
    assert [e['task_id'] for e in blocked] == ['T'], 'empty install: one blocked event, for T'
    assert blocked[0]['data'] == {
        'requested': [M1, M2],
        'installed': [],
        'blocked': [M1, M2],
        'attempts': 1,
        'skip_count': 0,
        'pin_order': 2,
        'source': 'pin',
    }, 'empty install: blocked payload'
    assert 'T' not in w.scheduler.lock_table.snapshot_parks(), 'empty install: T parks nothing'


async def test_a_blocked_install_is_retried_every_tick_but_reported_geometrically(
    schedulers: Schedulers, tmp_path,
):
    w, _ = _blocked_by_f(schedulers, tmp_path, [M1, M2], [M1, M2])

    for _ in range(12):
        assert await w.scheduler.acquire_next() is None, 'non-storming: T must not dispatch'

    attempts = [d['attempts'] for d in event_data_for(w.store, 'reservation_install_blocked', 'T')]
    assert attempts == [1, 10], 'non-storming: blocked events only at geometric attempts'
    assert event_data_for(w.store, 'reservation_installed', 'T') == [], (
        'non-storming: nothing was ever parked, so no reservation_installed'
    )


async def test_a_partial_install_parks_what_it_can_and_reports_the_rest(
    schedulers: Schedulers, tmp_path,
):
    w, tasks = _blocked_by_f(schedulers, tmp_path, [M2], [M1, M2])

    assert await w.scheduler.acquire_next() is None, 'partial install: T must not dispatch'

    assert event_data_for(w.store, 'reservation_installed', 'T') == [
        {'modules': [M1], 'skip_count': 0, 'pin_order': 2, 'source': 'pin'},
    ], 'partial install: reservation_installed carries only the parked module'
    blocked = event_data_for(w.store, 'reservation_install_blocked', 'T')
    assert len(blocked) == 1, 'partial install: one blocked event'
    assert blocked[0]['requested'] == [M1, M2], 'partial install: requested'
    assert blocked[0]['installed'] == [M1], 'partial install: installed'
    assert blocked[0]['blocked'] == [M2], 'partial install: blocked'
    assert blocked[0]['attempts'] == 1, 'partial install: attempts'

    _replace(w, tasks, make_task('L', 'low', [M1]))
    result = await w.scheduler.acquire_next()
    assert result is None or result.task_id != 'L', (
        "partial install: T's park on m1 must refuse the lower-tier L"
    )


async def test_a_partial_park_is_completed_once_the_foreign_reservation_clears(
    schedulers: Schedulers, tmp_path,
):
    w, tasks = _blocked_by_f(schedulers, tmp_path, [M3], [M1, M2, M3])
    assert w.scheduler.lock_table.try_acquire('seed', [M1])

    assert await w.scheduler.acquire_next() is None
    assert sorted(w.scheduler.lock_table.snapshot_parks()['T']['modules']) == [M1, M2], (
        'completion: tick 1 parks m1 and m2 only'
    )

    assert w.overrides.clear_override(w.root, 'F', field='pinned')
    for _ in range(2):
        result = await w.scheduler.acquire_next()
        assert result is None or result.task_id != 'T', 'completion: T is still held off m1'
    assert 'F' not in w.scheduler.lock_table.snapshot_pin_reservations(), (
        "completion: premise — unpinning F released its reservation"
    )

    assert event_data_for(w.store, 'reservation_installed', 'T')[-1]['modules'] == [M3], (
        'completion: once F is gone T parks only the remainder'
    )
    for module in (M1, M2, M3):
        assert _owners(w.scheduler, module) == ['T'], (
            f'completion: exactly one T entry on {module}'
        )
    assert len(event_data_for(w.store, 'reservation_install_blocked', 'T')) == 1, (
        'completion: a fully parked remainder reports nothing blocked'
    )

    tasks = _replace(w, tasks, make_task('L', 'low', [M3]))
    result = await w.scheduler.acquire_next()
    assert result is None or result.task_id != 'L', (
        "completion: T's completed park on m3 must refuse L"
    )

    w.overrides.set_override(w.root, 'F', pinned=True, pin_order=0)
    _replace(
        w,
        tasks,
        make_task('F', 'high', [M4, MF]),
        make_task('T', 'high', [M1, M2, M3, M4]),
    )
    assert await w.scheduler.acquire_next() is None
    blocked = event_data_for(w.store, 'reservation_install_blocked', 'T')[-1]
    assert blocked['blocked'] == [M4], 'completion: the grown lock set is blocked on m4 alone'
    assert blocked['attempts'] == 1, (
        'completion: the blocked-attempt streak restarted once nothing was blocked'
    )


async def test_a_fully_parked_head_makes_no_further_install_attempt(
    schedulers: Schedulers, tmp_path,
):
    w = _world(schedulers, tmp_path, 'T')
    assert w.scheduler.lock_table.try_acquire('seed', [M1])
    w.scheduler.get_tasks = AsyncMock(return_value=[make_task('T', 'high', [M1, M2])])

    assert await w.scheduler.acquire_next() is None
    assert sorted(w.scheduler.lock_table.snapshot_parks()['T']['modules']) == [M1, M2], (
        'full coverage: premise — T parks all its modules on tick 1'
    )
    installed_before = len(event_payloads(w.store, 'reservation_installed'))
    stacks_before = w.scheduler.lock_table.snapshot_park_stacks()

    for tick in range(3):
        assert await w.scheduler.acquire_next() is None
        assert w.scheduler.lock_table.snapshot_park_stacks() == stacks_before, (
            f'full coverage: park stacks unchanged on extra tick {tick}'
        )

    assert len(event_payloads(w.store, 'reservation_installed')) == installed_before, (
        'full coverage: no reservation_installed once T is fully parked'
    )
    assert event_payloads(w.store, 'reservation_install_blocked') == [], (
        'full coverage: no reservation_install_blocked once T is fully parked'
    )


async def test_a_grown_lock_set_is_parked_on_the_next_tick(schedulers: Schedulers, tmp_path):
    w = _world(schedulers, tmp_path, 'T')
    assert w.scheduler.lock_table.try_acquire('seed', [M1])
    w.scheduler.get_tasks = AsyncMock(return_value=[make_task('T', 'high', [M1, M2])])

    assert await w.scheduler.acquire_next() is None
    assert sorted(w.scheduler.lock_table.snapshot_parks()['T']['modules']) == [M1, M2], (
        'expansion: premise — T is fully parked on m1, m2'
    )

    w.scheduler.get_tasks = AsyncMock(return_value=[make_task('T', 'high', [M1, M2, M4])])
    assert await w.scheduler.acquire_next() is None

    assert event_data_for(w.store, 'reservation_installed', 'T')[-1]['modules'] == [M4], (
        'expansion: the grown lock set parks only the new module'
    )
    assert _owners(w.scheduler, M4) == ['T'], 'expansion: T now parks m4'
