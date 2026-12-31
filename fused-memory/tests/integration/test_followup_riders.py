"""The follow-up riders gate, store side: plans/followup-riders-prd.md §4.6, end to end.

Each ``test_row_<n>_...`` is the §4.6 row it names. Every row drives the public MCP tools on the real
submit stack and a real git repository (``_rider_carry_fixtures``), with the rider guard registered
and the carry sweep started as a deployed server does it, and reads the rows and events they leave.
What the tools cannot do is seeded straight in the store: a carry's age, and a host that landed
before any rider code ran. After every row the ``gate`` fixture checks the whole store
(:func:`_assert_every_carry_agrees`).

The rows, or halves of rows, that need a dispatch are in orchestrator/tests:

- 1, 20, 21: test_rider_offers_at_plan.py, and test_simple_task_workflow.py for the simple path;
- 2 to 7b: test_rider_pass.py, with the plan tools' own refusals in test_plan_tools_riders.py;
- 14 to 16: test_riders.py;
- 8, 9, 10, 10r, 10c: test_rider_carry_e2e.py, against this server.

Row 22 is task 8441's.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from _pack_sweep_fixtures import LOCK_DEPTH, build_curator, no_pending_tickets
from _rider_carry_fixtures import HOST_DETAILS, RiderWorld, rider_item_key, rider_world
from _rider_carry_fixtures import rider_guard as rider_guard
from _submit_stack import curator_creates as curator_creates
from _submit_stack import passthrough_main_checkout as passthrough_main_checkout
from shared.followup_items import FOLLOWUP_ITEMS_METADATA_KEY
from shared.rider_ledger import RIDER_LEDGER_METADATA_KEY, RIDER_OF_METADATA_KEY
from shared.task_statuses import TERMINAL
from shared.task_transitions import ActorClass

from fused_memory.middleware.followup_packing import PackExclusion
from fused_memory.middleware.pack_ledger import LEDGER_FILENAME, PackLedger
from fused_memory.middleware.pack_sweep import PackSweep
from fused_memory.models.reconciliation import EventType
from fused_memory.models.scope import resolve_project_id
from fused_memory.server.background_loops import start_rider_carry_sweep

pytestmark = [pytest.mark.medium, pytest.mark.asyncio, pytest.mark.usefixtures('curator_creates')]

_DEFERRAL = {'kind': 'until_condition', 'condition': 'the operator says so'}
_ENDINGS = (EventType.rider_closed, EventType.rider_released, EventType.rider_close_failed)


@pytest_asyncio.fixture
async def gate(tmp_path: Path, rider_guard: None) -> AsyncIterator[RiderWorld]:
    """A project with a deployed server's rider wiring, whose every carry must agree when the row is over."""
    async with rider_world(tmp_path) as world:
        yield world
        await _assert_every_carry_agrees(world)


async def _assert_every_carry_agrees(world: RiderWorld) -> None:
    """``rider_of``, ``carried_at`` and the host edge stand or fall together, and no carry outlives its host."""
    rows = {int(row['id']): row for row in (await world.stack.call('get_tasks'))['tasks']}
    for task_id, row in rows.items():
        metadata = row.get('metadata') or {}
        host = metadata.get(RIDER_OF_METADATA_KEY)
        carried_at = (metadata.get(RIDER_LEDGER_METADATA_KEY) or {}).get('carried_at')
        assert (host is None) == (carried_at is None), row
        if host is not None:
            assert host in {int(dependency) for dependency in row['dependencies']}, row
            assert rows[host]['status'] not in TERMINAL, f'task {task_id} is still carried by finished host {host}'


async def _call(world: RiderWorld, tool: str, **args: Any) -> dict[str, Any]:
    answer = await world.stack.call(tool, **args)
    assert 'error' not in answer, answer
    return answer


async def _answer(world: RiderWorld, host: int, mode: str, *offers: dict[str, Any]) -> list[str]:
    """``apply_rider_verdicts`` for *offers*, ranked in order; what each offer came to."""
    ranked = [{'rank': rank, **offer} for rank, offer in enumerate(offers, 1)]
    reply = await _call(world, 'apply_rider_verdicts', host_id=host, mode=mode, offers=ranked)
    return [outcome['applied'] for outcome in reply['outcomes']]


async def _stamp(world: RiderWorld, host: int, rider: int) -> None:
    answer = await _call(world, 'stamp_rider_deliverability', host_id=host, rider_id=rider, deliverable=True)
    assert answer == {'host_id': host, 'rider_id': rider, 'stamped': True}


async def _release(world: RiderWorld, host: int, rider: int, **reason: str) -> bool:
    return (await _call(world, 'release_rider', host_id=host, rider_id=rider, **reason))['released']


async def _delivered(world: RiderWorld) -> tuple[int, int]:
    """A host carrying one rider whose steps are all done."""
    host, rider = await world.carried('Tidy a')
    await _stamp(world, host, rider)
    return host, rider


async def _cancel(world: RiderWorld, host: int) -> dict[str, Any]:
    reply = await world.set_status(host, 'cancelled', cancel_reason={'kind': 'moot'})
    assert 'error' not in reply, reply
    return reply


async def _set_behind_the_interceptor(world: RiderWorld, host: int, status: str, **audit: Any) -> None:
    """*host* as a server without rider code would have left it."""
    await world.stack.backend.set_status_and_stamp_audit(
        str(host), status, world.root, audit_fields=audit, actor=ActorClass.HUMAN,
    )


async def _sweep(world: RiderWorld) -> dict[str, Any]:
    """One pass of the started carry sweep; the one ``rider_reconciled`` event it journaled."""
    passes = len(await world.events(EventType.rider_reconciled))
    swept = asyncio.Event()

    async def sleep(_seconds: float) -> None:
        swept.set()
        await asyncio.Event().wait()

    task = start_rider_carry_sweep(
        world.stack.config, world.stack.interceptor.reconcile_carries, [world.root], sleep=sleep,
    )
    await swept.wait()
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task
    reports = await world.events(EventType.rider_reconciled)
    assert len(reports) == passes + 1
    return reports[-1]


def _swept(world: RiderWorld, **lists: list[int]) -> dict[str, Any]:
    return {
        'project': resolve_project_id(world.root),
        **{name: lists.get(name, []) for name in ('closed', 'released', 'unblocked')},
    }


async def _endings(world: RiderWorld) -> list[tuple[str, dict[str, Any]]]:
    """Every journaled event about the end of a carry, by type."""
    return [(event_type.value, event) for event_type in _ENDINGS for event in await world.events(event_type)]


async def _assert_landed_with(world: RiderWorld, host: int, rider: int, commit: str) -> None:
    metadata = await world.metadata(rider)
    assert await world.status(rider) == 'done'
    assert metadata['done_provenance'] == {'kind': 'merged', 'commit': commit}
    assert await world.promotion(rider) == {'by': 'rider', 'ref': str(host)}
    assert await world.dependencies(rider) == set()
    assert ('rider_closed', {'host': host, 'rider': rider, 'commit': commit}) in await _endings(world)


# -- a carry begins ---------------------------------------------------------------------------------


async def test_row_2_an_accept_is_carried_and_a_decline_is_counted(gate: RiderWorld) -> None:
    host = await gate.file_host()
    accepted, declined = await gate.file_rider('Tidy a'), await gate.file_rider('Tidy b')
    files = (await gate.metadata(host))['files']

    applied = await _answer(
        gate, host, 'offer', {'rider_id': accepted, 'verdict': 'accept'},
        {'rider_id': declined, 'verdict': 'decline', 'reason': 'different_intent'},
    )

    assert applied == ['carried', 'declined']
    assert await gate.dependencies(accepted) == {await gate.holder(), host}
    assert await gate.rider_of(accepted) == host
    assert datetime.fromisoformat((await gate.ledger(accepted))['carried_at']).utcoffset() is not None
    assert await gate.item_keys(host) == [rider_item_key('Tidy a')]
    details = (await gate.row(host))['details']
    assert details.startswith(HOST_DETAILS)
    assert f'rider {accepted}:' in details
    ledger = await gate.ledger(declined)
    assert (ledger['offers'], ledger['declines'], ledger['last_decline_reason']) == (1, 1, 'different_intent')
    assert (await gate.metadata(host))['files'] == files


async def test_row_2s_shadow_verdicts_count_the_offers_alone(gate: RiderWorld) -> None:
    host = await gate.file_host()
    riders = await gate.file_rider('Tidy a'), await gate.file_rider('Tidy b')
    before = await gate.row(host)

    applied = await _answer(
        gate, host, 'shadow', {'rider_id': riders[0], 'verdict': 'accept'},
        {'rider_id': riders[1], 'verdict': 'decline', 'reason': 'too_large'},
    )

    assert applied == ['shadow', 'shadow']
    assert await gate.row(host) == before
    for rider in riders:
        assert await gate.dependencies(rider) == {await gate.holder()}
        assert await gate.rider_of(rider) is None
        ledger = await gate.ledger(rider)
        assert (ledger['offers'], ledger['declines']) == (1, 0)


async def _assert_stale(world: RiderWorld, host: int, rider: int) -> None:
    before, dependencies = await world.row(host), await world.dependencies(rider)

    assert await _answer(world, host, 'offer', {'rider_id': rider, 'verdict': 'accept'}) == ['stale_offer']

    assert await world.row(host) == before
    assert await world.dependencies(rider) == dependencies
    assert await world.rider_of(rider) is None
    assert (await world.ledger(rider))['last_decline_reason'] == 'stale_offer'


async def test_row_6_a_rider_promoted_since_its_offer_is_not_carried(gate: RiderWorld) -> None:
    host, rider = await gate.file_host(), await gate.file_rider('Tidy a')
    await _call(gate, 'update_task', id=str(rider), metadata={'x_finding_key': 'F-1'}, metadata_mode='merge')
    assert await gate.promotion(rider) == {'by': 'citation', 'ref': 'F-1'}

    await _assert_stale(gate, host, rider)


async def test_row_6h_a_rider_a_human_released_since_its_offer_is_not_carried(gate: RiderWorld) -> None:
    host, rider = await gate.file_host(), await gate.file_rider('Tidy a')
    await _call(gate, 'remove_dependency', id=str(rider), depends_on=str(await gate.holder()))

    await _assert_stale(gate, host, rider)


# -- the host lands ---------------------------------------------------------------------------------


async def test_row_8h_a_host_stamped_merged_by_hand_closes_its_rider_in_that_call(gate: RiderWorld) -> None:
    host, rider = await _delivered(gate)
    commit = gate.commit_on_main()

    await gate.land(host, commit)

    await _assert_landed_with(gate, host, rider, commit)
    assert [name for name, _event in await _endings(gate)] == ['rider_closed']


async def test_row_8r_a_dependent_filed_on_a_carried_rider_waits_for_the_landing(gate: RiderWorld) -> None:
    host, rider = await _delivered(gate)
    dependent = await gate.file_host('Build on a')

    await _call(gate, 'add_dependency', id=str(dependent), depends_on=str(rider))

    [deferred] = await gate.events(EventType.followup_promotion_deferred)
    assert (deferred['task_id'], deferred['by'], deferred['guard']) == (str(rider), 'dependent', 'rider')
    assert (await gate.ledger(rider))['deferred_promotion']['by'] == 'dependent'
    assert await gate.is_held(rider)
    assert not await gate.stack.dependencies_satisfied(str(rider))
    commit = gate.commit_on_main()
    await gate.land(host, commit)
    await _assert_landed_with(gate, host, rider, commit)
    assert await gate.stack.dependencies_satisfied(str(dependent))


async def test_row_8f_a_rider_a_human_deferred_costs_its_host_nothing(gate: RiderWorld) -> None:
    host, rider = await _delivered(gate)
    await _call(gate, 'set_task_status', id=str(rider), status='deferred', deferral=_DEFERRAL)

    await gate.land(host, gate.commit_on_main())

    assert await gate.status(host) == 'done'
    await gate.assert_released(rider, 'close_failed', status='deferred')
    released, failed = await _endings(gate)
    assert released == ('rider_released', {'host': host, 'rider': rider, 'reason': 'close_failed'})
    assert (failed[0], failed[1]['rider']) == ('rider_close_failed', rider)
    assert gate.stack.pending_escalations() == []


async def test_row_8x_a_host_write_that_fails_leaves_the_rider_as_it_was(gate: RiderWorld) -> None:
    host, rider = await _delivered(gate)
    before = await gate.row(host), await gate.row(rider)

    async with gate.refusing(host, status='done'):
        reply = await gate.set_status(
            host, 'done', done_provenance={'kind': 'merged', 'commit': gate.commit_on_main()},
        )

    assert 'error' in reply, reply
    assert (await gate.row(host), await gate.row(rider)) == before
    assert await _endings(gate) == []


async def test_row_11_a_host_found_on_main_closes_the_rider_it_delivered(gate: RiderWorld) -> None:
    host, rider = await _delivered(gate)
    commit = gate.commit_on_main()

    await gate.land(host, commit, kind='found_on_main', note='landed by an earlier branch')

    await _assert_landed_with(gate, host, rider, commit)


async def test_row_11b_a_host_found_on_main_without_an_execute_releases_its_rider(gate: RiderWorld) -> None:
    host, rider = await gate.carried('Tidy a')

    await gate.land(host, gate.commit_on_main(), kind='found_on_main', note='landed by an earlier branch')

    await gate.assert_released(rider, 'not_deliverable')
    assert await _endings(gate) == [('rider_released', {'host': host, 'rider': rider, 'reason': 'not_deliverable'})]


# -- the rider is let go ----------------------------------------------------------------------------


async def test_row_9_a_rider_whose_steps_were_not_done_goes_back_to_the_pool(gate: RiderWorld) -> None:
    host, rider = await gate.carried('Tidy a')

    assert await _release(gate, host, rider, reason='steps_undone')

    await gate.assert_released(rider, 'steps_undone')
    assert await gate.item_keys(host) == []
    assert (await gate.row(host))['details'] == HOST_DETAILS
    assert await _endings(gate) == [('rider_released', {'host': host, 'rider': rider, 'reason': 'steps_undone'})]


async def test_row_9d_a_release_applies_the_promotion_the_carry_deferred(gate: RiderWorld) -> None:
    host, rider = await gate.carried('Tidy a')
    await _call(gate, 'update_task', id=str(rider), metadata={'x_finding_key': 'F-1'}, metadata_mode='merge')
    assert await gate.is_held(rider)

    assert await _release(gate, host, rider, reason='steps_undone')

    assert await gate.promotion(rider) == {'by': 'citation', 'ref': 'F-1'}
    assert await gate.stack.dependencies_satisfied(str(rider))


async def test_row_12_a_cancelled_hosts_rider_is_free_for_another_host(gate: RiderWorld) -> None:
    host, rider = await gate.carried('Tidy a')

    await _cancel(gate, host)

    await gate.assert_released(rider, 'host_cancelled')
    assert gate.stack.pending_escalations() == []
    assert await _answer(gate, await gate.file_host('Ship the cache key'), 'offer', {'rider_id': rider, 'verdict': 'accept'}) == ['carried']


async def test_row_12e_a_host_cancels_without_a_disposition_for_its_rider(gate: RiderWorld) -> None:
    host, rider = await gate.carried('Tidy a')
    assert (await _call(gate, 'get_cancel_children', id=str(host)))['children'] == []

    reply = await _cancel(gate, host)

    assert reply['defaulted_keep'] == [str(rider)]
    [disposition] = (await gate.metadata(rider))['cancel_dispositions']
    assert disposition['action'] == 'keep'
    await gate.assert_released(rider, 'host_cancelled')


async def test_row_17_a_child_of_the_host_keeps_its_parent_edge(gate: RiderWorld) -> None:
    host, lands = await gate.file_host(), await gate.file_host('Ship the cache key')
    released = await gate.file_rider('Tidy a', spawned_from=str(host))
    closed = await gate.file_rider('Tidy b', spawned_from=str(lands))
    parent_edges = {rider: await gate.dependencies(rider) for rider in (released, closed)}
    assert parent_edges == {released: {await gate.holder(), host}, closed: {await gate.holder(), lands}}
    await gate.carry(host, released)
    await gate.carry(lands, closed)
    await _stamp(gate, lands, closed)
    assert {rider: await gate.dependencies(rider) for rider in (released, closed)} == parent_edges

    assert await _release(gate, host, released)
    await gate.land(lands, gate.commit_on_main())

    assert await gate.dependencies(released) == parent_edges[released]
    assert await gate.dependencies(closed) == {lands}


# -- the sweep --------------------------------------------------------------------------------------


async def test_row_13_a_host_that_landed_without_rider_code_is_settled_by_the_sweep(gate: RiderWorld) -> None:
    host, rider = await _delivered(gate)
    commit = gate.commit_on_main()
    await _set_behind_the_interceptor(gate, host, 'done', done_provenance={'kind': 'merged', 'commit': commit})

    assert await _sweep(gate) == _swept(gate, closed=[rider])

    await _assert_landed_with(gate, host, rider, commit)


@pytest.mark.parametrize('status', ['pending', 'blocked'])
async def test_row_13s_a_host_that_stands_still_loses_its_rider_after_the_reserve(gate: RiderWorld, status: str) -> None:
    host, rider = await gate.carried('Tidy a')
    await _set_behind_the_interceptor(gate, host, status)
    await gate.age_carry(rider, days=15)

    assert await _sweep(gate) == _swept(gate, released=[rider])

    await gate.assert_released(rider, 'host_stalled')
    assert await _answer(gate, host, 'offer', {'rider_id': rider, 'verdict': 'accept'}) == ['carried']


async def test_row_13i_a_host_at_work_keeps_its_rider_at_any_age(gate: RiderWorld) -> None:
    host, rider = await gate.carried('Tidy a')
    await _call(gate, 'set_task_status', id=str(host), status='in-progress')
    await gate.age_carry(rider, days=20)

    assert await _sweep(gate) == _swept(gate)
    assert (await gate.rider_of(rider), await _endings(gate)) == (host, [])

    await _set_behind_the_interceptor(gate, host, 'pending')
    assert await _sweep(gate) == _swept(gate, released=[rider])


async def test_row_13r_a_release_that_lost_to_the_landing_does_nothing(gate: RiderWorld) -> None:
    host, rider = await _delivered(gate)
    await gate.age_carry(rider, days=20)
    commit = gate.commit_on_main()
    await gate.land(host, commit)
    before = await gate.row(rider)

    assert not await _release(gate, host, rider)
    assert await _sweep(gate) == _swept(gate)

    assert await gate.row(rider) == before
    assert [name for name, _event in await _endings(gate)] == ['rider_closed']
    await _assert_landed_with(gate, host, rider, commit)


async def test_row_13h_the_clock_leaves_a_rider_a_human_deferred_to_its_hosts_end(gate: RiderWorld) -> None:
    host, rider = await gate.carried('Tidy a')
    await _call(gate, 'set_task_status', id=str(rider), status='deferred', deferral=_DEFERRAL)
    await _set_behind_the_interceptor(gate, host, 'blocked')
    await gate.age_carry(rider, days=15)

    assert await _sweep(gate) == _swept(gate)
    assert await gate.rider_of(rider) == host

    await _cancel(gate, host)
    await gate.assert_released(rider, 'host_cancelled', status='deferred')


# -- the seams with other PRDs ----------------------------------------------------------------------


@pytest.mark.parametrize('forged', [{'rider_of': 1}, {'rider_ledger': {'offers': 1}}], ids=['rider_of', 'rider_ledger'])
async def test_row_18_no_caller_may_write_a_rider_key(gate: RiderWorld, forged: dict[str, Any]) -> None:
    task = await gate.file_host()
    before = await gate.stack.task_count(), await gate.row(task)

    answers = [
        await gate.stack.call('submit_task', title='Forged', description='d', metadata={'files': ['a.py'], **forged}),
        await gate.stack.call('update_task', id=str(task), metadata=json.dumps(forged), metadata_mode='merge'),
    ]

    assert [answer.get('error_type') for answer in answers] == ['RiderWriteAuthorityError'] * 2
    assert (await gate.stack.task_count(), await gate.row(task)) == before


async def test_row_19_the_packer_leaves_riders_and_reserved_follow_ups_alone(gate: RiderWorld, tmp_path: Path) -> None:
    await gate.carried('Tidy a')
    await gate.file_rider('Tidy b')
    fileless = await gate.stack.file_normal(
        title='Tidy something', description='An observation that names no file.', priority='low',
        metadata={'source': 'agent-followup', 'spawn_context': 'agent_followup', 'spawned_from': '101'},
    )
    assert FOLLOWUP_ITEMS_METADATA_KEY not in await gate.metadata(int(fileless))
    config = gate.stack.config
    config.curator.lock_depth = LOCK_DEPTH
    config.curator.pack_sweep.mode = 'observe'
    curator = build_curator(config, tmp_path, AsyncMock(side_effect=AssertionError('no pack to judge')))
    ledger = PackLedger(tmp_path / 'data' / LEDGER_FILENAME)
    project = resolve_project_id(gate.root)

    async def filing_curator() -> Any:
        return curator

    await PackSweep(
        config, tasks=gate.stack.backend, ledger=ledger, curator=filing_curator,
        projects_with_pending_tickets=no_pending_tickets, known_projects={project: gate.root},
        clock=lambda: datetime.now(UTC) + timedelta(days=3),
    ).tick()

    [run] = ledger.runs(project)
    assert run.tally is not None
    assert run.tally.held == 3
    assert run.tally.exclusions == {PackExclusion.RIDER: 1, PackExclusion.RIDER_RESERVED: 1}
