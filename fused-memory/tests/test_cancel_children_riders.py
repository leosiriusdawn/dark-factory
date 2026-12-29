"""The cancel-children gate meets a host's carried riders: PRD row 12e of plans/followup-riders-prd.md §4.6.

A carried rider needs no disposition: its host's own cancel releases it. So the gate stamps it
``keep`` unless the caller says otherwise, and never asks about it. Every row drives the public MCP
tools on the real submit stack (``_rider_carry_fixtures``).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from _rider_carry_fixtures import RiderWorld
from _rider_carry_fixtures import world as world
from _submit_stack import curator_creates as curator_creates
from _submit_stack import passthrough_main_checkout as passthrough_main_checkout
from escalation.queue import EscalationQueue
from shared.rider_ledger import RIDER_OF_METADATA_KEY

from fused_memory.models.scope import ProjectRoot, resolve_project_id
from fused_memory.recon_state.journal import ReconciliationJournal
from fused_memory.reconciliation.cancel_backstop import CancelBackstop

pytestmark = [pytest.mark.medium, pytest.mark.asyncio, pytest.mark.usefixtures('curator_creates')]


async def _cancel(world: RiderWorld, *tasks: int, **args: Any) -> dict[str, Any]:
    return await world.stack.call(
        'set_task_status', id=','.join(map(str, tasks)), status='cancelled', cancel_reason={'kind': 'moot'}, **args,
    )


async def _disposition(world: RiderWorld, rider: int, host: int) -> str:
    """The action of the one cancel_dispositions entry *host* stamped on *rider*."""
    [entry] = (await world.metadata(rider))['cancel_dispositions']
    assert entry['parent'] == f'{resolve_project_id(world.root)}:{host}'
    return entry['action']


async def test_row_12e_a_host_with_only_a_rider_cancels_without_naming_it(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')

    reply = await _cancel(world, host)

    assert 'error' not in reply, reply
    assert reply['defaulted_keep'] == [str(rider)]
    assert await world.status(host) == 'cancelled'
    assert await _disposition(world, rider, host) == 'keep'
    await world.assert_released(rider, 'host_cancelled')


async def test_the_view_does_not_ask_about_a_rider(world: RiderWorld) -> None:
    host, _ = await world.carried('Tidy a')
    dependent = await world.file_host('Build on the host')
    await world.stack.call('add_dependency', id=str(dependent), depends_on=str(host))

    view = await world.stack.call('get_cancel_children', id=str(host))

    assert [child['id'] for child in view['children']] == [dependent]


async def test_an_ordinary_dependent_is_still_refused_and_alone(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    dependent = await world.file_host('Build on the host')
    await world.stack.call('add_dependency', id=str(dependent), depends_on=str(host))
    before = await world.row(rider)

    reply = await _cancel(world, host)

    assert reply['error'] == 'cancel_children_undispositioned', reply
    assert reply['undispositioned'] == [str(dependent)]
    assert await world.row(rider) == before


async def test_an_explicit_disposition_wins_over_the_default(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')

    reply = await _cancel(world, host, children={str(rider): {'action': 'moot', 'reason': 'the host was the point'}})

    assert 'error' not in reply, reply
    assert reply['defaulted_keep'] == []
    assert await world.status(rider) == 'cancelled'
    assert await _disposition(world, rider, host) == 'moot'
    assert RIDER_OF_METADATA_KEY not in await world.metadata(rider)


async def test_a_rider_cancelled_in_the_same_batch_is_co_cancelled(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')

    await _cancel(world, host, rider)

    assert (await world.status(host), await world.status(rider)) == ('cancelled', 'cancelled')
    assert await _disposition(world, rider, host) == 'co_cancelled'
    assert RIDER_OF_METADATA_KEY not in await world.metadata(rider)


async def test_the_backstop_leaves_a_released_child_of_the_host_alone(world: RiderWorld, tmp_path: Path) -> None:
    host = await world.file_host()
    rider = await world.file_rider('Tidy a', spawned_from=str(host))
    await world.carry(host, rider)
    await _cancel(world, host)
    released = await world.row(rider)
    assert released['status'] == 'pending'
    journal = ReconciliationJournal(tmp_path / 'backstop')
    await journal.initialize()
    backstop = CancelBackstop(
        tasks=world.stack.interceptor, journal=journal, escalation_queue_factory=EscalationQueue,
    )

    await backstop.sweep(parent_id=str(host), project_root=ProjectRoot(world.root), run_id='run-1')

    assert world.stack.pending_escalations() == []
    assert await world.row(rider) == released
