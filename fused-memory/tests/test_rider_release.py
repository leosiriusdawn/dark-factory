"""How a carry ends early: the deliverability stamp, ``release_rider`` and the promotions a carry defers.

Contract: plans/followup-riders-prd.md §3 decisions 9 and 11, §4.5 and §4.6 rows 8r, 9, 9d, 13r and
17. Driven over the real submit stack on a real git repository (``_rider_carry_fixtures``).
"""

from __future__ import annotations

from datetime import datetime

import pytest
from _rider_carry_fixtures import RiderWorld
from _rider_carry_fixtures import world as world
from _submit_stack import curator_creates as curator_creates
from _submit_stack import passthrough_main_checkout as passthrough_main_checkout
from shared.rider_ledger import RIDER_LEDGER_METADATA_KEY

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
