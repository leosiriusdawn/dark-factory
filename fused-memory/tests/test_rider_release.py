"""How a carry ends early: the deliverability stamp, ``release_rider`` and the promotions a carry defers.

Contract: plans/followup-riders-prd.md §3 decisions 9 and 11, §4.5 and §4.6 rows 8r, 9, 9d, 13r and
17. Driven over the real submit stack on a real git repository (``_rider_carry_fixtures``).
"""

from __future__ import annotations

from datetime import datetime

import pytest
from _rider_carry_fixtures import HOST_DETAILS, HOST_TEXT, RiderWorld, rider_item_key
from _rider_carry_fixtures import rider_guard as rider_guard
from _rider_carry_fixtures import world as world
from _submit_stack import curator_creates as curator_creates
from _submit_stack import passthrough_main_checkout as passthrough_main_checkout
from shared.followup_items import FOLLOWUP_ITEMS_METADATA_KEY
from shared.rider_ledger import (
    RIDER_LEDGER_METADATA_KEY,
    RIDER_OF_METADATA_KEY,
    RiderRelease,
    RiderReleaseReason,
    names_carried_riders,
)
from shared.task_text_fingerprint import task_text_fingerprint

from fused_memory.backends.row_patch import RowPatchError
from fused_memory.models.reconciliation import EventType

pytestmark = [pytest.mark.medium, pytest.mark.asyncio, pytest.mark.usefixtures('curator_creates')]

MISSING = 999


# -- the deliverability stamp -----------------------------------------------------------------------


async def test_a_rider_is_stamped_deliverable_and_a_repeat_writes_nothing(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')

    assert await world.stamp(host, rider)
    stamped = await world.row(rider)
    assert await world.stamp(host, rider)

    assert datetime.fromisoformat((await world.ledger(rider))['deliverable_at']).utcoffset() is not None
    assert await world.row(rider) == stamped


async def test_a_stamp_is_withdrawn(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    before = await world.ledger(rider)
    assert await world.stamp(host, rider)

    assert await world.stamp(host, rider, deliverable=False)

    assert await world.ledger(rider) == before


async def test_a_rider_the_host_does_not_carry_is_not_stamped(world: RiderWorld) -> None:
    host, _ = await world.carried('Tidy a')
    other = await world.file_host('Ship the cache key')
    loose = await world.file_rider('Tidy b')
    await world.carry(other, elsewhere := await world.file_rider('Tidy c'))
    before = [await world.row(rider) for rider in (loose, elsewhere)]

    assert [await world.stamp(host, rider) for rider in (loose, elsewhere, MISSING)] == [False] * 3

    assert [await world.row(rider) for rider in (loose, elsewhere)] == before


async def test_a_malformed_ledger_is_not_stamped(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    await world.corrupt_metadata(rider, RIDER_LEDGER_METADATA_KEY, {'offers': 'many'})
    before = await world.row(rider)

    assert not await world.stamp(host, rider)

    assert await world.row(rider) == before


# -- release_rider ----------------------------------------------------------------------------------


async def test_row_9_a_released_rider_goes_back_to_the_pool_and_leaves_the_host(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    assert await world.stamp(host, rider)

    answer = await world.release(host, rider, RiderReleaseReason.STEPS_UNDONE)

    assert answer.released
    await world.assert_released(rider, 'steps_undone')
    ledger = await world.ledger(rider)
    assert (ledger['releases'], ledger['offers'], ledger['last_host']) == (1, 1, host)
    assert (await world.row(host))['details'] == HOST_DETAILS
    assert FOLLOWUP_ITEMS_METADATA_KEY not in await world.metadata(host)
    assert await world.events(EventType.rider_released) == [{'host': host, 'rider': rider, 'reason': 'steps_undone'}]


async def test_the_other_rider_keeps_its_line_and_its_items(world: RiderWorld) -> None:
    host, gone, stays = await world.carried('Tidy a', 'Tidy b')

    await world.release(host, gone, RiderReleaseReason.HUMAN)

    details = (await world.row(host))['details']
    assert (f'rider {gone}:' in details, f'rider {stays}:' in details) == (False, True)
    assert await world.item_keys(host) == [rider_item_key('Tidy b')]
    assert await world.rider_of(stays) == host


async def test_the_hosts_text_names_riders_exactly_while_it_carries_one(world: RiderWorld) -> None:
    async def names_riders() -> bool:
        return names_carried_riders((await world.row(host))['details'])

    host, *riders = [await world.file_host(), await world.file_rider('Tidy a'), await world.file_rider('Tidy b')]
    found = [await names_riders()]
    await world.carry(host, *riders)
    found.append(await names_riders())
    for rider in riders:
        await world.release(host, rider, RiderReleaseReason.HUMAN)
        found.append(await names_riders())

    assert found == [False, True, True, False]


async def test_an_item_the_other_rider_also_carries_stays(world: RiderWorld) -> None:
    host, gone, stays = await world.carried('Tidy a', 'Tidy b')
    items = {FOLLOWUP_ITEMS_METADATA_KEY: (await world.metadata(host))[FOLLOWUP_ITEMS_METADATA_KEY]}
    await world.write_metadata(stays, items)

    await world.release(host, gone, RiderReleaseReason.HUMAN)

    assert await world.item_keys(host) == [rider_item_key('Tidy a'), rider_item_key('Tidy b')]


async def test_the_hosts_own_items_stay(world: RiderWorld) -> None:
    own = {'summary': 'Own work', 'files': ['seed.txt']}
    host = await world.file_host(followup_items=[own])
    own_keys = await world.item_keys(host)
    rider = await world.file_rider('Tidy a')
    await world.carry(host, rider)

    await world.release(host, rider, RiderReleaseReason.HUMAN)

    assert await world.item_keys(host) == own_keys != []


async def test_row_17_a_rider_that_waited_on_the_host_before_keeps_that_edge(world: RiderWorld) -> None:
    host, rider = await world.file_host(), await world.file_rider('Tidy a')
    await world.stack.backend.add_dependency(str(rider), str(host), world.root)
    await world.carry(host, rider)

    await world.release(host, rider, RiderReleaseReason.HUMAN)

    assert await world.rider_of(rider) is None
    assert await world.dependencies(rider) == {await world.holder(), host}


async def test_a_rider_a_human_deferred_is_released_and_stays_deferred(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    await world.set_status(rider, 'deferred', deferral={'kind': 'until_condition', 'condition': 'x'})

    answer = await world.release(host, rider, RiderReleaseReason.HUMAN)

    assert answer.released
    assert await world.status(rider) == 'deferred'
    assert await world.rider_of(rider) is None
    assert host not in await world.dependencies(rider)


async def test_row_13r_a_rider_the_host_does_not_carry_is_left_alone(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    other = await world.file_host('Ship the cache key')
    before = [await world.row(task_id) for task_id in (host, rider, other)]

    answers = [
        await world.release(other, rider, RiderReleaseReason.STEPS_UNDONE),
        await world.release(host, MISSING, RiderReleaseReason.STEPS_UNDONE),
    ]

    assert [answer.released for answer in answers] == [False, False]
    assert [await world.row(task_id) for task_id in (host, rider, other)] == before
    assert await world.events(EventType.rider_released) == []
    standing = answers[0].host
    assert standing is not None
    assert standing.text_fp_before == standing.text_fp_after == task_text_fingerprint(HOST_TEXT, HOST_DETAILS)
    assert (standing.details, standing.followup_items) == (HOST_DETAILS, ())


async def test_the_reply_describes_the_host_before_and_after(world: RiderWorld) -> None:
    host, gone, _ = await world.carried('Tidy a', 'Tidy b')
    before = await world.row(host)

    answer = await world.release(host, gone, RiderReleaseReason.HUMAN)

    after = await world.row(host)
    assert answer.host is not None
    assert answer.host.details == after['details']
    assert answer.host.text_fp_before == task_text_fingerprint(before['description'], before['details'])
    assert answer.host.text_fp_after == task_text_fingerprint(after['description'], after['details'])
    assert [item.key for item in answer.host.followup_items] == [rider_item_key('Tidy b')]


async def test_a_host_the_store_no_longer_has_is_none_in_the_reply(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    await world.write_metadata(rider, {RIDER_OF_METADATA_KEY: MISSING})

    answer = await world.release(MISSING, rider, RiderReleaseReason.HUMAN)

    assert answer == RiderRelease(host_id=MISSING, rider_id=rider, released=True, host=None)
    assert await world.rider_of(rider) is None
    assert await world.dependencies(rider) == {await world.holder(), host}


@pytest.mark.parametrize('refused', ['host', 'rider'])
async def test_a_store_refusal_on_either_row_leaves_both(world: RiderWorld, refused: str) -> None:
    host, rider = await world.carried('Tidy a')
    before = [await world.row(task_id) for task_id in (host, rider)]

    async with world.refusing(host if refused == 'host' else rider):
        with pytest.raises(RowPatchError):
            await world.release(host, rider, RiderReleaseReason.HUMAN)

    assert [await world.row(task_id) for task_id in (host, rider)] == before
    assert await world.events(EventType.rider_released) == []


async def test_an_unreadable_host_bundle_does_not_stop_the_release(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    await world.corrupt_metadata(host, FOLLOWUP_ITEMS_METADATA_KEY, [{'key': 'k'}])

    answer = await world.release(host, rider, RiderReleaseReason.HUMAN)

    assert answer.released
    await world.assert_released(rider, 'human')
    assert (await world.row(host))['details'] == HOST_DETAILS
    assert (await world.metadata(host))[FOLLOWUP_ITEMS_METADATA_KEY] == [{'key': 'k'}]


async def test_an_unreadable_ledger_does_not_stop_the_release(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    await world.corrupt_metadata(rider, RIDER_LEDGER_METADATA_KEY, {'offers': 'many'})

    answer = await world.release(host, rider, RiderReleaseReason.HUMAN)

    assert answer.released
    assert await world.rider_of(rider) is None
    assert await world.dependencies(rider) == {await world.holder()}
    assert await world.ledger(rider) == {'offers': 'many'}


# -- the promotions a carry defers (decision 11) ----------------------------------------------------


async def _depend_on(world: RiderWorld, task: int, dependency: int) -> None:
    answer = await world.stack.call('add_dependency', id=str(task), depends_on=str(dependency))
    assert 'error' not in answer, answer


async def _cite(world: RiderWorld, task: int, finding: str) -> None:
    answer = await world.stack.call('update_task', id=str(task), metadata={'x_finding_key': finding}, metadata_mode='merge')
    assert 'error' not in answer, answer


async def _assert_deferred(world: RiderWorld, rider: int, *, by: str, ref: str) -> None:
    assert await world.is_held(rider)
    assert await world.promotion(rider) is None
    deferred = (await world.ledger(rider))['deferred_promotion']
    assert datetime.fromisoformat(deferred.pop('at')).utcoffset() is not None
    assert deferred == {'by': by, 'ref': ref, 'guard': 'rider'}


@pytest.mark.usefixtures('rider_guard')
async def test_row_8r_a_dependent_of_a_carried_rider_waits_for_its_carry(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    dependent = await world.file_host('Build on a')

    await _depend_on(world, dependent, rider)

    await _assert_deferred(world, rider, by='dependent', ref=str(dependent))
    assert await world.rider_of(rider) == host
    [event] = await world.events(EventType.followup_promotion_deferred)
    assert (event['task_id'], event['by'], event['ref'], event['guard']) == (
        str(rider), 'dependent', str(dependent), 'rider',
    )


@pytest.mark.usefixtures('rider_guard')
async def test_the_first_deferred_cause_stands(world: RiderWorld) -> None:
    _, rider = await world.carried('Tidy a')

    await _cite(world, rider, 'F-1')
    first = await world.ledger(rider)
    await _depend_on(world, await world.file_host('Build on a'), rider)

    await _assert_deferred(world, rider, by='citation', ref='F-1')
    assert await world.ledger(rider) == first
    assert len(await world.events(EventType.followup_promotion_deferred)) == 2


@pytest.mark.usefixtures('rider_guard')
async def test_a_human_removal_of_the_holder_edge_is_not_deferred(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')

    answer = await world.stack.call('remove_dependency', id=str(rider), depends_on=str(await world.holder()))

    assert 'error' not in answer, answer
    assert await world.promotion(rider) == {'by': 'human', 'ref': 'remove_dependency'}
    assert await world.rider_of(rider) == host
    assert await world.dependencies(rider) == {host}


@pytest.mark.usefixtures('rider_guard')
async def test_a_held_task_no_host_carries_is_promoted_as_before(world: RiderWorld) -> None:
    held = await world.file_rider('Tidy a')

    await _cite(world, held, 'F-1')

    assert await world.promotion(held) == {'by': 'citation', 'ref': 'F-1'}
    assert not await world.is_held(held)


@pytest.mark.usefixtures('rider_guard')
async def test_an_unreadable_ledger_still_defers(world: RiderWorld) -> None:
    _, rider = await world.carried('Tidy a')
    await world.corrupt_metadata(rider, RIDER_LEDGER_METADATA_KEY, {'offers': 'many'})

    await _cite(world, rider, 'F-1')

    assert await world.is_held(rider)
    assert await world.ledger(rider) == {'offers': 'many'}


@pytest.mark.usefixtures('rider_guard')
async def test_row_9d_a_release_applies_the_deferred_promotion(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    await _cite(world, rider, 'F-1')

    await world.release(host, rider, RiderReleaseReason.STEPS_UNDONE)

    assert await world.promotion(rider) == {'by': 'citation', 'ref': 'F-1'}
    assert await world.dependencies(rider) == set()
    assert await world.stack.dependencies_satisfied(str(rider))
    assert 'deferred_promotion' not in await world.ledger(rider)
    assert await world.events(EventType.followup_promoted) == [{'task_id': str(rider), 'by': 'citation', 'ref': 'F-1'}]


@pytest.mark.usefixtures('rider_guard')
async def test_a_promotion_that_fails_leaves_the_release_standing(
    world: RiderWorld, monkeypatch: pytest.MonkeyPatch,
) -> None:
    host, rider = await world.carried('Tidy a')
    await _cite(world, rider, 'F-1')

    async def refused(*args: object, **kwargs: object) -> None:
        raise RuntimeError('task table locked')

    with monkeypatch.context() as patch:
        patch.setattr(world.stack.backend, 'drop_edges_with_metadata', refused)
        answer = await world.release(host, rider, RiderReleaseReason.HUMAN)

    assert answer.released
    await world.assert_released(rider, 'human')


# -- the MCP verbs ----------------------------------------------------------------------------------


async def test_the_release_verb_answers_the_record_and_defaults_to_human(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')

    reply = await world.stack.call('release_rider', host_id=host, rider_id=rider)

    await world.assert_released(rider, 'human')
    stored = await world.row(host)
    fingerprint = task_text_fingerprint(stored['description'], stored['details'])
    assert reply == {
        'host_id': host, 'rider_id': rider, 'released': True,
        'host': {
            'text_fp_before': reply['host']['text_fp_before'], 'text_fp_after': fingerprint,
            'details': HOST_DETAILS, 'followup_items': [],
        },
    }
    assert RiderRelease.model_validate(reply).released


async def test_the_release_verb_takes_a_callers_reason(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')

    await world.stack.call('release_rider', host_id=host, rider_id=rider, reason='file_dropped')

    await world.assert_released(rider, 'file_dropped')


@pytest.mark.parametrize('reason', ['host_stalled', 'close_failed', 'because'])
async def test_the_release_verb_refuses_a_reason_no_caller_may_give(world: RiderWorld, reason: str) -> None:
    host, rider = await world.carried('Tidy a')
    before = [await world.row(task_id) for task_id in (host, rider)]

    reply = await world.stack.call('release_rider', host_id=host, rider_id=rider, reason=reason)

    assert set(reply) >= {'error', 'error_type'}
    assert reason in reply['error']
    assert [await world.row(task_id) for task_id in (host, rider)] == before


async def test_the_stamp_verb_answers_the_record(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')

    replies = [
        await world.stack.call('stamp_rider_deliverability', host_id=host, rider_id=task_id, deliverable=True)
        for task_id in (rider, MISSING)
    ]

    assert replies == [
        {'host_id': host, 'rider_id': rider, 'stamped': True},
        {'host_id': host, 'rider_id': MISSING, 'stamped': False},
    ]
    assert 'deliverable_at' in await world.ledger(rider)
