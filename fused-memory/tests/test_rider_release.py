"""How a carry ends early: the deliverability stamp, ``release_rider`` and the promotions a carry defers.

Contract: plans/followup-riders-prd.md §3 decisions 9 and 11, §4.5 and §4.6 rows 8r, 9, 9d, 13r and
17. Driven over the real submit stack on a real git repository (``_rider_carry_fixtures``).
"""

from __future__ import annotations

from datetime import datetime

import pytest
from _rider_carry_fixtures import HOST_DETAILS, HOST_TEXT, RiderWorld, rider_item_key
from _rider_carry_fixtures import world as world
from _submit_stack import curator_creates as curator_creates
from _submit_stack import passthrough_main_checkout as passthrough_main_checkout
from shared.followup_items import FOLLOWUP_ITEMS_METADATA_KEY
from shared.rider_ledger import (
    RIDER_LEDGER_METADATA_KEY,
    RIDER_OF_METADATA_KEY,
    RiderRelease,
    RiderReleaseReason,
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
