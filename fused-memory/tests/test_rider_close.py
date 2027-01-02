"""A host's own ``done`` or ``cancelled`` settles its riders in the same write.

Contract: plans/followup-riders-prd.md §3 decisions 9-11, §4.5 and §4.6 rows 8f, 8h, 8r, 8x, 11,
11b and 12. Every row drives ``set_task_status`` on the real submit stack and a real git repository
(``_rider_carry_fixtures``), and faults are injected by SQLite triggers on one row.
"""

from __future__ import annotations

from typing import Any

import pytest
from _rider_carry_fixtures import CARRY_STAMPS, HOST_DETAILS, RiderWorld, rider_item_key
from _rider_carry_fixtures import rider_guard as rider_guard
from _rider_carry_fixtures import world as world
from _submit_stack import curator_creates as curator_creates
from _submit_stack import passthrough_main_checkout as passthrough_main_checkout
from shared.rider_ledger import RIDER_OF_METADATA_KEY

from fused_memory.models.reconciliation import EventType

pytestmark = [
    pytest.mark.medium, pytest.mark.asyncio, pytest.mark.usefixtures('curator_creates', 'rider_guard'),
]

_DEFERRAL = {'kind': 'until_condition', 'condition': 'x'}
_RIDER_EVENTS = (EventType.rider_closed, EventType.rider_released, EventType.rider_close_failed)


async def _rider_events(world: RiderWorld) -> dict[str, list[dict[str, Any]]]:
    """The journaled rider events by type, types with none left out."""
    found = {event_type.value: await world.events(event_type) for event_type in _RIDER_EVENTS}
    return {name: events for name, events in found.items() if events}


async def _deliverable(world: RiderWorld, *titles: str) -> tuple[int, ...]:
    host, *riders = await world.carried(*titles)
    for rider in riders:
        assert await world.stamp(host, rider)
    return host, *riders


async def _cancel(world: RiderWorld, host: int, **children: dict[str, Any]) -> dict[str, Any]:
    reply = await world.set_status(
        host, 'cancelled', cancel_reason={'kind': 'moot'},
        children={key.removeprefix('t'): value for key, value in children.items()},
    )
    assert 'error' not in reply, reply
    return reply


async def _assert_closed(world: RiderWorld, host: int, rider: int, commit: str) -> None:
    row, metadata = await world.row(rider), await world.metadata(rider)
    assert row['status'] == 'done', row
    assert metadata['done_provenance'] == {'kind': 'merged', 'commit': commit}
    assert await world.promotion(rider) == {'by': 'rider', 'ref': str(host)}
    assert RIDER_OF_METADATA_KEY not in metadata
    assert CARRY_STAMPS.isdisjoint(metadata['rider_ledger'])
    assert metadata['rider_ledger']['last_host'] == host
    assert await world.dependencies(rider) == set()


async def test_row_8h_a_merged_host_closes_its_deliverable_rider(world: RiderWorld) -> None:
    host, rider = await _deliverable(world, 'Tidy a')
    text = (await world.row(host))['details']
    commit = world.commit_on_main()

    await world.land(host, commit)

    assert await world.status(host) == 'done'
    await _assert_closed(world, host, rider, commit)
    assert (await world.row(host))['details'] == text
    assert await world.item_keys(host) == [rider_item_key('Tidy a')]
    assert await _rider_events(world) == {'rider_closed': [{'host': host, 'rider': rider, 'commit': commit}]}
    assert await world.events(EventType.followup_promoted) == [{'task_id': str(rider), 'by': 'rider', 'ref': str(host)}]
    assert {
        'task_id': str(rider), 'old_status': 'pending', 'new_status': 'done',
        'done_provenance': {'kind': 'merged', 'commit': commit},
    } in await world.events(EventType.task_status_changed)


async def test_a_landing_indexes_its_rider_as_it_does_its_host(world: RiderWorld) -> None:
    host, _rider = await _deliverable(world, 'Tidy a')

    await world.land(host, world.commit_on_main())

    assert await world.stack.backend.unindexed_merged_completions(world.root) == []


@pytest.mark.parametrize('lost', [EventType.rider_closed, EventType.task_status_changed])
async def test_a_close_that_could_not_be_journaled_fails_neither_the_landing_nor_the_next_close(
    world: RiderWorld, lost: EventType,
) -> None:
    host, first, second = await _deliverable(world, 'Tidy a', 'Tidy b')

    with world.unjournaled(first, lost):
        await world.land(host, world.commit_on_main())

    assert [await world.status(task) for task in (host, first, second)] == ['done'] * 3
    journaled = {event['task_id'] for event in await world.events(EventType.task_status_changed)}
    assert {str(host), str(second)} <= journaled
    assert second in {event['rider'] for event in await world.events(EventType.rider_closed)}


async def test_row_11_a_host_found_on_main_closes_its_rider_as_merged(world: RiderWorld) -> None:
    host, rider = await _deliverable(world, 'Tidy a')
    commit = world.commit_on_main()

    await world.land(host, commit, kind='found_on_main', note='landed under another task')

    await _assert_closed(world, host, rider, commit)


async def test_row_11b_a_rider_without_the_stamp_is_released(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')

    await world.land(host, world.commit_on_main())

    assert await world.status(host) == 'done'
    await world.assert_released(rider, 'not_deliverable')
    assert (await world.row(host))['details'] == HOST_DETAILS
    assert await _rider_events(world) == {
        'rider_released': [{'host': host, 'rider': rider, 'reason': 'not_deliverable'}],
    }


async def test_a_host_done_without_a_landed_commit_releases_every_rider(world: RiderWorld) -> None:
    host, stamped, bare = await world.carried('Tidy a', 'Tidy b')
    assert await world.stamp(host, stamped)
    gate = world.stack.file_resolved_gate(str(host), 'checked by hand')

    reply = await world.set_status(host, 'done', done_provenance={
        'kind': 'operational-verified', 'escalation_id': gate, 'note': 'checked by hand',
    })

    assert 'error' not in reply, reply
    for rider in (stamped, bare):
        await world.assert_released(rider, 'host_not_merged')


async def test_row_12_a_cancelled_host_releases_its_rider(world: RiderWorld) -> None:
    host, rider = await _deliverable(world, 'Tidy a')

    await _cancel(world, host, **{f't{rider}': {'action': 'keep'}})

    assert await world.status(host) == 'cancelled'
    await world.assert_released(rider, 'host_cancelled')


async def test_row_8r_a_deferred_promotion_is_overtaken_by_the_close(world: RiderWorld) -> None:
    host, rider = await _deliverable(world, 'Tidy a')
    dependent = await world.file_host('Build on a')
    added = await world.stack.call('add_dependency', id=str(dependent), depends_on=str(rider))
    assert 'error' not in added, added
    assert (await world.ledger(rider))['deferred_promotion']['by'] == 'dependent'
    commit = world.commit_on_main()

    await world.land(host, commit)

    await _assert_closed(world, host, rider, commit)
    assert [event['by'] for event in await world.events(EventType.followup_promoted)] == ['rider']


async def test_row_8f_a_rider_a_human_deferred_is_released(world: RiderWorld) -> None:
    host, rider = await _deliverable(world, 'Tidy a')
    await world.set_status(rider, 'deferred', deferral=_DEFERRAL)

    await world.land(host, world.commit_on_main())

    assert await world.status(host) == 'done'
    await world.assert_released(rider, 'close_failed', status='deferred')
    events = await _rider_events(world)
    [failed] = events['rider_close_failed']
    assert (failed['host'], failed['rider']) == (host, rider)
    assert 'deferred' in failed['error']
    assert events['rider_released'] == [{'host': host, 'rider': rider, 'reason': 'close_failed'}]


@pytest.mark.parametrize('fault', ['refusing', 'losing'])
async def test_a_close_the_store_refuses_becomes_a_release(world: RiderWorld, fault: str) -> None:
    host, rider = await _deliverable(world, 'Tidy a')
    commit = world.commit_on_main()

    async with getattr(world, fault)(rider, status='done'):
        await world.land(host, commit)

    assert await world.status(host) == 'done'
    await world.assert_released(rider, 'close_failed')
    events = await _rider_events(world)
    assert set(events) == {'rider_close_failed', 'rider_released'}
    assert events['rider_close_failed'][0]['error']


async def test_a_rider_nothing_can_write_does_not_hold_up_its_host(world: RiderWorld) -> None:
    host, stuck, other = await _deliverable(world, 'Tidy a', 'Tidy b')
    commit = world.commit_on_main()

    async with world.refusing(stuck):
        await world.land(host, commit)

    assert await world.status(host) == 'done'
    await _assert_closed(world, host, other, commit)
    assert await world.rider_of(stuck) == host
    events = await _rider_events(world)
    assert [event['rider'] for event in events['rider_close_failed']] == [stuck]
    assert 'rider_released' not in events


async def test_a_host_text_the_store_refuses_does_not_hold_up_the_host(world: RiderWorld) -> None:
    """The first write to the host is its new text, so a fault on any write but the done one hits only that."""
    host, rider = await world.carried('Tidy a')

    async with world.refusing(host, status='pending'):
        await world.land(host, world.commit_on_main())

    assert await world.status(host) == 'done'
    await world.assert_released(rider, 'not_deliverable')
    assert f'rider {rider}:' in (await world.row(host))['details']


async def test_row_8x_a_refused_host_write_leaves_the_rider_carried(world: RiderWorld) -> None:
    host, closing, releasing = await world.carried('Tidy a', 'Tidy b')
    assert await world.stamp(host, closing)
    before = [await world.row(task_id) for task_id in (host, closing, releasing)]

    async with world.refusing(host, status='done'):
        reply = await world.set_status(
            host, 'done', done_provenance={'kind': 'merged', 'commit': world.commit_on_main()},
        )

    assert reply['error'] == 'refused', reply
    assert [await world.row(task_id) for task_id in (host, closing, releasing)] == before
    assert await _rider_events(world) == {}


async def test_row_8x_a_lost_host_write_leaves_the_rider_carried(world: RiderWorld) -> None:
    host, closing, releasing = await world.carried('Tidy a', 'Tidy b')
    assert await world.stamp(host, closing)
    before = [await world.row(task_id) for task_id in (host, closing, releasing)]

    async with world.losing(host, status='done'):
        reply = await world.set_status(
            host, 'done', done_provenance={'kind': 'merged', 'commit': world.commit_on_main()},
        )

    assert reply['error'] == 'status_write_not_persisted', reply
    assert [await world.row(task_id) for task_id in (host, closing, releasing)] == before
    assert await _rider_events(world) == {}
    assert await world.events(EventType.task_status_changed) == []


async def test_a_rider_a_human_unheld_closes_without_a_second_promotion(world: RiderWorld) -> None:
    host, rider = await _deliverable(world, 'Tidy a')
    await world.stack.call('remove_dependency', id=str(rider), depends_on=str(await world.holder()))
    commit = world.commit_on_main()

    await world.land(host, commit)

    assert await world.status(rider) == 'done'
    assert await world.promotion(rider) == {'by': 'human', 'ref': 'remove_dependency'}
    assert await world.dependencies(rider) == set()
    assert [event['by'] for event in await world.events(EventType.followup_promoted)] == ['human']


async def test_one_rider_closes_and_the_other_is_released(world: RiderWorld) -> None:
    host, closing, releasing = await world.carried('Tidy a', 'Tidy b')
    assert await world.stamp(host, closing)
    commit = world.commit_on_main()

    await world.land(host, commit)

    await _assert_closed(world, host, closing, commit)
    await world.assert_released(releasing, 'not_deliverable')
    details = (await world.row(host))['details']
    assert (f'rider {closing}:' in details, f'rider {releasing}:' in details) == (True, False)
    assert await world.item_keys(host) == [rider_item_key('Tidy a')]


async def test_a_release_applies_the_promotion_the_carry_deferred(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    cited = await world.stack.call(
        'update_task', id=str(rider), metadata={'x_finding_key': 'F-1'}, metadata_mode='merge',
    )
    assert 'error' not in cited, cited

    await world.land(host, world.commit_on_main())

    assert await world.promotion(rider) == {'by': 'citation', 'ref': 'F-1'}
    assert await world.dependencies(rider) == set()


async def test_a_status_that_ends_nothing_leaves_the_rider_carried(world: RiderWorld) -> None:
    host, rider = await _deliverable(world, 'Tidy a')
    before = await world.row(rider)

    for status in ('in-progress', 'blocked', 'pending'):
        assert 'error' not in await world.set_status(host, status)

    assert await world.row(rider) == before
    assert await _rider_events(world) == {}


async def test_an_unreadable_carried_set_leaves_the_host_free_to_land(
    world: RiderWorld, monkeypatch: pytest.MonkeyPatch,
) -> None:
    host, rider = await _deliverable(world, 'Tidy a')
    find = world.stack.backend.find_tasks_by_metadata

    async def unreadable(project_root: str, key: str, *args: Any, **kwargs: Any) -> Any:
        if key == RIDER_OF_METADATA_KEY:
            raise RuntimeError('task table locked')
        return await find(project_root, key, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(world.stack.backend, 'find_tasks_by_metadata', unreadable)
        await world.land(host, world.commit_on_main())

    assert await world.status(host) == 'done'
    assert await world.rider_of(rider) == host
