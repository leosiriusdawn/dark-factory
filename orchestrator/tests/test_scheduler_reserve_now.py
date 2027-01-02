"""A reserve_now reservation lives in its override row (task 15761)."""
from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _park_test_helpers import ParkWorld, event_data_for, make_task, park_world
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers
from shared.scheduler_overrides import ParkEvictionRequestStore

from orchestrator.pin_reservation import is_pin_rank

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

OWNER = make_task('A', 'high', ['a.py', 'b.py'])
HOLDER = make_task('H', 'low', ['b.py'], status='in-progress')
RIVAL = make_task('L', 'low', ['a.py'])


def scene(schedulers: Schedulers, tmp_path: Path, **park_world_args: Any) -> ParkWorld:
    """H holds b.py, so A cannot start; L wants only a.py, so L starts unless A's reservation keeps it out."""
    w = park_world(schedulers, tmp_path, **park_world_args)
    assert w.scheduler.lock_table.try_acquire('H', ['b.py'])
    return w


def arm(w: ParkWorld) -> None:
    w.overrides.set_override(w.root, 'A', reserve_now=True)


def armed(w: ParkWorld) -> bool:
    return w.overrides.get_overrides(w.root)['A'].reserve_now


def reserved_modules(w: ParkWorld) -> list[str]:
    """Every module A holds a park on, pin reservations and shadowed parks included."""
    stacks = w.scheduler.lock_table.snapshot_park_stacks()
    return sorted(module for module, stack in stacks.items() if any(entry['owner'] == 'A' for entry in stack))


async def pick(w: ParkWorld, *rows: dict) -> str | None:
    """The task one pass over *rows* dispatches."""
    w.scheduler.get_tasks = AsyncMock(return_value=list(rows))
    assignment = await w.scheduler.acquire_next()
    return None if assignment is None else assignment.task_id


async def test_the_row_stays_armed_while_its_park_holds(schedulers: Schedulers, tmp_path: Path) -> None:
    w = scene(schedulers, tmp_path)
    arm(w)

    for _ in range(2):
        assert await pick(w, OWNER, HOLDER, RIVAL) is None
        assert armed(w)
        assert reserved_modules(w) == ['a.py', 'b.py']

    assert event_data_for(w.store, 'reserve_now_consumed', 'A') == [
        {'modules': ['a.py', 'b.py'], 'priority': 'high'},
    ]


@pytest.mark.defect('followup:14553:37dbd0cdcf4e4dbb')
@pytest.mark.parametrize('main_health_fix', [True, False])
async def test_a_failed_install_keeps_the_reservation_and_its_owner(
    schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
    main_health_fix: bool,
) -> None:
    w = scene(schedulers, tmp_path, pin_reservations_enabled=False)
    if main_health_fix:
        w.overrides.pin_main_health_fix(w.root, 'A')
    else:
        arm(w)
    before = w.overrides.get_overrides(w.root)['A']

    def refuse(*_args: Any) -> None:
        raise RuntimeError('boom')

    with monkeypatch.context() as patch, caplog.at_level(logging.WARNING, logger='orchestrator.scheduler'):
        patch.setattr(w.scheduler.lock_table, 'install_parks', refuse)
        await pick(w, OWNER, HOLDER)

    assert [r for r in caplog.records if r.exc_info and 'task A' in r.getMessage()]
    assert w.overrides.get_overrides(w.root)['A'] == before
    assert reserved_modules(w) == []

    assert await pick(w, OWNER, HOLDER, RIVAL) is None
    assert reserved_modules(w) == ['a.py', 'b.py']


async def test_a_dispatched_owner_still_read_as_pending_is_not_parked_again(
    schedulers: Schedulers, tmp_path: Path,
) -> None:
    w = park_world(schedulers, tmp_path)
    assert await pick(w, OWNER) == 'A'
    arm(w)

    assert await pick(w, OWNER) is None

    assert reserved_modules(w) == []


async def assert_a_running_owner_is_refused_and_its_next_attempt_reserves_nothing(w: ParkWorld) -> None:
    """A is running with its row armed."""
    for _ in range(2):
        await pick(w, {**OWNER, 'status': 'in-progress'})
    assert not armed(w)
    assert event_data_for(w.store, 'reserve_now_refused', 'A') == [{'reason': 'not_pending:in-progress'}]

    w.scheduler.release('A')
    assert w.scheduler.lock_table.try_acquire('H', ['b.py'])
    assert await pick(w, OWNER, HOLDER, RIVAL) == 'L'
    assert reserved_modules(w) == []


async def test_arming_a_running_owner_is_refused(schedulers: Schedulers, tmp_path: Path) -> None:
    w = park_world(schedulers, tmp_path)
    assert await pick(w, OWNER) == 'A'
    arm(w)

    await assert_a_running_owner_is_refused_and_its_next_attempt_reserves_nothing(w)


async def test_a_start_whose_store_write_failed_is_disarmed_by_the_next_pass(
    schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = park_world(schedulers, tmp_path)
    arm(w)

    def refuse(*_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError('boom')

    with monkeypatch.context() as patch:
        patch.setattr(w.overrides, 'settle_dispatch', refuse)
        assert await pick(w, OWNER) == 'A'
    assert armed(w)

    await assert_a_running_owner_is_refused_and_its_next_attempt_reserves_nothing(w)


async def reserved_scene(schedulers: Schedulers, tmp_path: Path, **park_world_args: Any) -> ParkWorld:
    """:func:`scene` after the pass that parked both of A's modules."""
    w = scene(schedulers, tmp_path, **park_world_args)
    arm(w)
    assert await pick(w, OWNER, HOLDER, RIVAL) is None
    assert reserved_modules(w) == ['a.py', 'b.py']
    return w


async def test_the_owner_s_start_ends_the_reservation(schedulers: Schedulers, tmp_path: Path) -> None:
    w = await reserved_scene(schedulers, tmp_path)
    w.scheduler.lock_table.release('H')

    assert await pick(w, OWNER, RIVAL) == 'A'
    assert not armed(w)

    await pick(w, OWNER, RIVAL)
    assert reserved_modules(w) == []


BLOCKED_OWNER = {**OWNER, 'status': 'blocked'}


@pytest.mark.parametrize(('owner', 'reason'), [
    (BLOCKED_OWNER, 'not_pending:blocked'),
    ({**OWNER, 'dependencies': ['H']}, 'deps_unsatisfied'),
])
async def test_an_owner_that_may_no_longer_hold_parks_is_disarmed_and_reported_once(
    schedulers: Schedulers, tmp_path: Path, owner: dict, reason: str,
) -> None:
    w = await reserved_scene(schedulers, tmp_path)

    assert await pick(w, owner, HOLDER, RIVAL) == 'L'

    assert not armed(w)
    assert event_data_for(w.store, 'reservation_expired', 'A') == [{'reason': reason, 'source': 'fairness'}]
    assert event_data_for(w.store, 'reserve_now_refused', 'A') == []


@pytest.mark.parametrize('final_status', ['done', 'cancelled'])
async def test_a_finished_owner_leaves_no_row_and_no_park(
    schedulers: Schedulers, tmp_path: Path, final_status: str,
) -> None:
    w = await reserved_scene(schedulers, tmp_path)

    assert await pick(w, {**OWNER, 'status': final_status}, HOLDER, RIVAL) == 'L'

    assert 'A' not in w.overrides.get_overrides(w.root)
    assert reserved_modules(w) == []


async def test_an_operator_eviction_disarms_the_row_and_is_reported_once(
    schedulers: Schedulers, tmp_path: Path,
) -> None:
    evictions = ParkEvictionRequestStore(tmp_path / 'evictions.db')
    w = await reserved_scene(schedulers, tmp_path, park_eviction_store=evictions)
    evictions.enqueue('A', w.root)

    assert await pick(w, BLOCKED_OWNER, HOLDER, RIVAL) == 'L'

    assert not armed(w)
    assert len(event_data_for(w.store, 'reservation_force_evicted', 'A')) == 1
    assert event_data_for(w.store, 'reserve_now_refused', 'A') == []


def clear_the_flag(w: ParkWorld) -> None:
    w.overrides.clear_override(w.root, 'A', field='reserve_now')


def clear_the_row(w: ParkWorld) -> None:
    w.overrides.clear_override(w.root, 'A')


def let_the_ttl_pass(w: ParkWorld) -> None:
    w.overrides.set_override(w.root, 'A', ttl_until=datetime.now(UTC) - timedelta(hours=1))


WITHDRAWN = {'reason': 'reserve_now_withdrawn', 'source': 'fairness'}


@pytest.mark.parametrize('withdraw', [clear_the_flag, clear_the_row, let_the_ttl_pass])
async def test_a_withdrawn_row_ends_the_reservation_on_the_next_pass(
    schedulers: Schedulers, tmp_path: Path, withdraw: Callable[[ParkWorld], None],
) -> None:
    w = await reserved_scene(schedulers, tmp_path)
    withdraw(w)

    assert await pick(w, OWNER, HOLDER, RIVAL) == 'L'
    assert reserved_modules(w) == []

    await pick(w, OWNER, HOLDER)
    assert event_data_for(w.store, 'reservation_expired', 'A') == [WITHDRAWN]


async def test_withdrawing_reserve_now_leaves_the_owner_s_pin_reservation(
    schedulers: Schedulers, tmp_path: Path,
) -> None:
    w = await reserved_scene(schedulers, tmp_path, pinned=('A',))
    lock_table = w.scheduler.lock_table

    def ranks_by_kind() -> tuple[int, int]:
        """A's (pin, tier) park entries over all stacks."""
        ranks = [
            entry['rank'] for stack in lock_table.snapshot_park_stacks().values()
            for entry in stack if entry['owner'] == 'A'
        ]
        pins = sum(is_pin_rank(rank) for rank in ranks)
        return pins, len(ranks) - pins

    assert ranks_by_kind() == (2, 2)
    clear_the_flag(w)

    assert await pick(w, OWNER, HOLDER, RIVAL) is None

    assert lock_table.snapshot_pin_reservations()['A']['modules'] == ['a.py', 'b.py']
    assert ranks_by_kind() == (2, 0)
    assert event_data_for(w.store, 'reservation_expired', 'A') == [WITHDRAWN]
