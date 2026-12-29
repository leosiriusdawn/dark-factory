"""``TaskInterceptor.reconcile_carries``: the sweep that ends every carry its host can no longer deliver.

Contract: plans/followup-riders-prd.md §3 decision 18 and §4.6 rows 13, 13h, 13i, 13r and 13s, on
the real submit stack and a real git repository (``_rider_carry_fixtures``).
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest
from _rider_carry_fixtures import CARRY_STAMPS, RiderWorld
from _rider_carry_fixtures import rider_guard as rider_guard
from _rider_carry_fixtures import world as world
from _submit_stack import curator_creates as curator_creates
from _submit_stack import passthrough_main_checkout as passthrough_main_checkout
from shared.rider_ledger import RIDER_OF_METADATA_KEY
from shared.task_transitions import ActorClass

from fused_memory.middleware.rider_carry import ReconcileReport
from fused_memory.models.reconciliation import EventType
from fused_memory.models.scope import resolve_project_id

pytestmark = [
    pytest.mark.medium, pytest.mark.asyncio, pytest.mark.usefixtures('curator_creates', 'rider_guard'),
]

MISSING = 999
_DEFERRAL = {'kind': 'until_condition', 'condition': 'x'}
_BLOCK_STAMPS = {'needs_recheck_against_main': True, 'parent_cancelled_relation': 'dependent'}


async def _sweep(world: RiderWorld) -> ReconcileReport:
    return await world.stack.interceptor.reconcile_carries(world.root)


def _report(world: RiderWorld, **lists: list[int]) -> ReconcileReport:
    return ReconcileReport(
        project_id=resolve_project_id(world.root),
        **{name: tuple(lists.get(name, [])) for name in ('closed', 'released', 'unblocked')},
    )


async def _set_behind_the_interceptor(world: RiderWorld, task_id: int, status: str, **metadata: Any) -> None:
    """Land *status* in the store alone, as a host whose own transition settled nothing would stand."""
    if metadata:
        await world.stack.backend.set_status_and_stamp_audit(
            str(task_id), status, world.root, audit_fields=metadata, actor=ActorClass.HUMAN,
        )
    else:
        await world.stack.backend.set_task_status(str(task_id), status, world.root, actor=ActorClass.HUMAN)


async def test_row_13_a_landed_host_closes_what_it_delivered_and_releases_the_rest(world: RiderWorld) -> None:
    host, stamped, bare = await world.carried('Tidy a', 'Tidy b')
    assert await world.stamp(host, stamped)
    provenance = {'kind': 'merged', 'commit': world.commit_on_main()}
    await _set_behind_the_interceptor(world, host, 'done', done_provenance=provenance)

    report = await _sweep(world)

    assert report == _report(world, closed=[stamped], released=[bare])
    metadata = await world.metadata(stamped)
    assert (await world.status(stamped), metadata['done_provenance']) == ('done', provenance)
    assert RIDER_OF_METADATA_KEY not in metadata
    assert CARRY_STAMPS.isdisjoint(metadata['rider_ledger'])
    await world.assert_released(bare, 'not_deliverable')
    assert {'task_id': str(stamped), 'old_status': 'pending', 'new_status': 'done', 'done_provenance': provenance} in (
        await world.events(EventType.task_status_changed)
    )


async def test_row_13_a_cancelled_host_releases_its_rider(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    await _set_behind_the_interceptor(world, host, 'cancelled')

    assert await _sweep(world) == _report(world, released=[rider])

    await world.assert_released(rider, 'host_cancelled')


async def test_row_13_a_host_the_store_no_longer_has_releases_its_rider(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    await world.write_metadata(rider, {RIDER_OF_METADATA_KEY: MISSING})
    await world.stack.backend.remove_dependency(str(rider), str(host), world.root)

    assert await _sweep(world) == _report(world, released=[rider])

    await world.assert_released(rider, 'host_cancelled')


@pytest.mark.parametrize('status', ['pending', 'blocked', 'deferred'])
async def test_row_13s_a_carry_its_host_does_not_move_is_released_after_the_reserve(
    world: RiderWorld, status: str,
) -> None:
    host, rider = await world.carried('Tidy a')
    await _set_behind_the_interceptor(world, host, status)
    await world.age_carry(rider, days=13)
    assert await _sweep(world) == _report(world)
    await world.age_carry(rider, days=15)

    assert await _sweep(world) == _report(world, released=[rider])

    await world.assert_released(rider, 'host_stalled')
    await world.carry(await world.file_host('Ship the cache key'), rider)


@pytest.mark.parametrize('status', ['in-progress', 'merge-deferred'])
async def test_row_13i_a_host_at_work_keeps_its_rider_at_any_age(world: RiderWorld, status: str) -> None:
    host, rider = await world.carried('Tidy a')
    await _set_behind_the_interceptor(world, host, status)
    await world.age_carry(rider, days=20)
    assert await _sweep(world) == _report(world)
    assert await world.rider_of(rider) == host

    await _set_behind_the_interceptor(world, host, 'pending')

    assert await _sweep(world) == _report(world, released=[rider])


async def test_row_13h_the_clock_leaves_a_rider_a_human_deferred(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    await world.set_status(rider, 'deferred', deferral=_DEFERRAL)
    await _set_behind_the_interceptor(world, host, 'blocked')
    await world.age_carry(rider, days=20)
    assert await _sweep(world) == _report(world)
    assert await world.rider_of(rider) == host

    await _set_behind_the_interceptor(world, host, 'cancelled')

    assert await _sweep(world) == _report(world, released=[rider])
    await world.assert_released(rider, 'host_cancelled', status='deferred')


async def test_a_rider_the_hosts_cancel_blocked_goes_back_to_pending(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    await _set_behind_the_interceptor(world, host, 'cancelled')
    await _set_behind_the_interceptor(world, rider, 'blocked', parent_cancelled=str(host), **_BLOCK_STAMPS)

    assert await _sweep(world) == _report(world, released=[rider], unblocked=[rider])

    await world.assert_released(rider, 'host_cancelled')
    assert {'parent_cancelled', *_BLOCK_STAMPS}.isdisjoint(await world.metadata(rider))


async def test_a_rider_blocked_for_another_reason_stays_blocked(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    await _set_behind_the_interceptor(world, host, 'cancelled')
    await _set_behind_the_interceptor(world, rider, 'blocked', parent_cancelled='77', **_BLOCK_STAMPS)

    assert await _sweep(world) == _report(world, released=[rider])

    await world.assert_released(rider, 'host_cancelled', status='blocked')
    assert (await world.metadata(rider))['parent_cancelled'] == '77'


async def test_each_pass_reports_once_and_a_second_changes_nothing(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    await _set_behind_the_interceptor(world, host, 'cancelled')

    await _sweep(world)
    settled = await world.row(rider)
    await _sweep(world)

    assert await world.row(rider) == settled
    project = resolve_project_id(world.root)
    assert await world.events(EventType.rider_reconciled) == [
        {'project': project, 'closed': [], 'released': [rider], 'unblocked': []},
        {'project': project, 'closed': [], 'released': [], 'unblocked': []},
    ]


async def test_one_host_that_fails_does_not_stop_the_others(
    world: RiderWorld, monkeypatch: pytest.MonkeyPatch,
) -> None:
    broken, stuck = await world.carried('Tidy a')
    other, rider = await world.carried('Tidy b', host_title='Ship the cache key')
    for host in (broken, other):
        await _set_behind_the_interceptor(world, host, 'cancelled')
    get_task = world.stack.backend.get_task

    async def failing(task_id: str, *args: Any, **kwargs: Any) -> Any:
        if task_id == str(broken):
            raise RuntimeError('task table locked')
        return await get_task(task_id, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(world.stack.backend, 'get_task', failing)
        report = await _sweep(world)

    assert report == _report(world, released=[rider])
    assert await world.rider_of(stuck) == broken


async def test_row_13r_a_sweep_after_the_landing_finds_nothing_to_do(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    assert await world.stamp(host, rider)
    await world.land(host, world.commit_on_main())

    assert await _sweep(world) == _report(world)

    assert await world.status(rider) == 'done'
    assert await world.events(EventType.rider_released) == []


async def test_row_13r_a_sweep_racing_the_landing_settles_the_rider_once(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    assert await world.stamp(host, rider)
    await world.age_carry(rider, days=20)
    commit = world.commit_on_main()

    await asyncio.gather(world.land(host, commit), _sweep(world))

    assert await world.rider_of(rider) is None
    closed, released = (
        await world.events(event_type) for event_type in (EventType.rider_closed, EventType.rider_released)
    )
    outcome = await world.status(rider)
    assert (outcome, len(closed), len(released)) in {('done', 1, 0), ('pending', 0, 1)}
