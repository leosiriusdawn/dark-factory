"""``TaskInterceptor.reconcile_carries``: the sweep that ends every carry its host can no longer deliver.

Contract: plans/followup-riders-prd.md §3 decision 18 and §4.6 rows 13, 13h, 13i, 13r and 13s, on
the real submit stack and a real git repository (``_rider_carry_fixtures``).
"""

from __future__ import annotations

import ast
import asyncio
import contextlib
from pathlib import Path
from typing import Any

import pytest
from _ast_guard import calls_named
from _rider_carry_fixtures import CARRY_STAMPS, RiderWorld
from _rider_carry_fixtures import rider_guard as rider_guard
from _rider_carry_fixtures import world as world
from _run_server_ast import run_server_ast
from _submit_stack import curator_creates as curator_creates
from _submit_stack import passthrough_main_checkout as passthrough_main_checkout
from pydantic import ValidationError
from shared.rider_ledger import RIDER_OF_METADATA_KEY
from shared.task_transitions import ActorClass

from fused_memory.config.schema import FusedMemoryConfig, RiderCarryConfig
from fused_memory.middleware.rider_carry import ReconcileReport
from fused_memory.models.reconciliation import EventType
from fused_memory.models.scope import resolve_project_id
from fused_memory.server.background_loops import start_rider_carry_sweep

pytestmark = [pytest.mark.medium, pytest.mark.usefixtures('curator_creates')]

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


@pytest.mark.asyncio
@pytest.mark.usefixtures('rider_guard')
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


@pytest.mark.asyncio
@pytest.mark.usefixtures('rider_guard')
async def test_row_13_a_cancelled_host_releases_its_rider(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    await _set_behind_the_interceptor(world, host, 'cancelled')

    assert await _sweep(world) == _report(world, released=[rider])

    await world.assert_released(rider, 'host_cancelled')


@pytest.mark.asyncio
@pytest.mark.usefixtures('rider_guard')
async def test_row_13_a_host_the_store_no_longer_has_releases_its_rider(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    await world.write_metadata(rider, {RIDER_OF_METADATA_KEY: MISSING})
    await world.stack.backend.remove_dependency(str(rider), str(host), world.root)

    assert await _sweep(world) == _report(world, released=[rider])

    await world.assert_released(rider, 'host_cancelled')


@pytest.mark.parametrize('status', ['pending', 'blocked', 'deferred'])
@pytest.mark.asyncio
@pytest.mark.usefixtures('rider_guard')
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
@pytest.mark.asyncio
@pytest.mark.usefixtures('rider_guard')
async def test_row_13i_a_host_at_work_keeps_its_rider_at_any_age(world: RiderWorld, status: str) -> None:
    host, rider = await world.carried('Tidy a')
    await _set_behind_the_interceptor(world, host, status)
    await world.age_carry(rider, days=20)
    assert await _sweep(world) == _report(world)
    assert await world.rider_of(rider) == host

    await _set_behind_the_interceptor(world, host, 'pending')

    assert await _sweep(world) == _report(world, released=[rider])


@pytest.mark.asyncio
@pytest.mark.usefixtures('rider_guard')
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


@pytest.mark.asyncio
@pytest.mark.usefixtures('rider_guard')
async def test_a_rider_the_hosts_cancel_blocked_goes_back_to_pending(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    await _set_behind_the_interceptor(world, host, 'cancelled')
    await _set_behind_the_interceptor(world, rider, 'blocked', parent_cancelled=str(host), **_BLOCK_STAMPS)

    assert await _sweep(world) == _report(world, released=[rider], unblocked=[rider])

    await world.assert_released(rider, 'host_cancelled')
    assert {'parent_cancelled', *_BLOCK_STAMPS}.isdisjoint(await world.metadata(rider))


@pytest.mark.asyncio
@pytest.mark.usefixtures('rider_guard')
async def test_a_rider_blocked_for_another_reason_stays_blocked(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    await _set_behind_the_interceptor(world, host, 'cancelled')
    await _set_behind_the_interceptor(world, rider, 'blocked', parent_cancelled='77', **_BLOCK_STAMPS)

    assert await _sweep(world) == _report(world, released=[rider])

    await world.assert_released(rider, 'host_cancelled', status='blocked')
    assert (await world.metadata(rider))['parent_cancelled'] == '77'


@pytest.mark.asyncio
@pytest.mark.usefixtures('rider_guard')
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


@pytest.mark.asyncio
@pytest.mark.usefixtures('rider_guard')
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


@pytest.mark.parametrize('lost', [EventType.rider_closed, EventType.task_status_changed])
@pytest.mark.asyncio
@pytest.mark.usefixtures('rider_guard')
async def test_a_close_that_could_not_be_journaled_is_still_reported_and_the_next_one_journaled(
    world: RiderWorld, caplog: pytest.LogCaptureFixture, lost: EventType,
) -> None:
    host, first, second = await world.carried('Tidy a', 'Tidy b')
    for rider in (first, second):
        assert await world.stamp(host, rider)
    provenance = {'kind': 'merged', 'commit': world.commit_on_main()}
    await _set_behind_the_interceptor(world, host, 'done', done_provenance=provenance)

    with world.unjournaled(first, lost):
        report = await _sweep(world)

    assert report == _report(world, closed=[first, second])
    assert [event['closed'] for event in await world.events(EventType.rider_reconciled)] == [[first, second]]
    assert str(second) in {event['task_id'] for event in await world.events(EventType.task_status_changed)}
    assert second in {event['rider'] for event in await world.events(EventType.rider_closed)}
    assert 'no space left on device' in caplog.text
    assert 'could not settle' not in caplog.text


@pytest.mark.asyncio
@pytest.mark.usefixtures('rider_guard')
async def test_row_13r_a_sweep_after_the_landing_finds_nothing_to_do(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    assert await world.stamp(host, rider)
    await world.land(host, world.commit_on_main())

    assert await _sweep(world) == _report(world)

    assert await world.status(rider) == 'done'
    assert await world.events(EventType.rider_released) == []


@pytest.mark.asyncio
@pytest.mark.usefixtures('rider_guard')
async def test_row_13r_a_sweep_racing_the_landing_settles_the_rider_once(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')
    assert await world.stamp(host, rider)
    await world.age_carry(rider, days=20)
    commit = world.commit_on_main()

    await asyncio.gather(world.land(host, commit), _sweep(world))

    assert await world.rider_of(rider) is None
    closed = await world.events(EventType.rider_closed)
    released = await world.events(EventType.rider_released)
    outcome = await world.status(rider)
    assert (outcome, len(closed), len(released)) in {('done', 1, 0), ('pending', 0, 1)}


# -- wiring -----------------------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_importing_the_module_registers_no_guard(world: RiderWorld) -> None:
    host, rider = await world.carried('Tidy a')

    await world.stack.call('update_task', id=str(rider), metadata={'x_finding_key': 'F-1'}, metadata_mode='merge')

    assert await world.promotion(rider) == {'by': 'citation', 'ref': 'F-1'}
    assert await world.rider_of(rider) == host


def test_the_sweep_runs_hourly_and_its_interval_is_positive() -> None:
    assert FusedMemoryConfig().riders.carry_sweep_interval_secs == 3600
    for interval in (0, -1):
        with pytest.raises(ValidationError):
            RiderCarryConfig(carry_sweep_interval_secs=interval)


@pytest.mark.asyncio
async def test_the_loop_sweeps_every_root_at_once_and_then_at_the_interval(tmp_path: Path) -> None:
    roots = [str(tmp_path / name) for name in ('raising', 'fine')]
    for root in roots:
        Path(root).mkdir()
    config = FusedMemoryConfig()
    config.riders = RiderCarryConfig(carry_sweep_interval_secs=7)
    swept: list[str] = []
    slept: list[float] = []
    second_pass = asyncio.Event()

    async def reconcile(root: str) -> None:
        swept.append(root)
        if len(swept) == 2 * len(roots):
            second_pass.set()
        if root == roots[0]:
            raise RuntimeError('task table locked')

    async def sleep(seconds: float) -> None:
        slept.append(seconds)
        await asyncio.sleep(0)
        if len(slept) == 2:
            await asyncio.Event().wait()

    task = start_rider_carry_sweep(config, reconcile, roots, sleep=sleep)
    await second_pass.wait()
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task

    assert swept == roots * 2
    assert set(slept) == {7}


def test_run_server_registers_the_guard_before_the_backfill_and_owns_the_sweep() -> None:
    run_server = run_server_ast()
    [registration] = calls_named(run_server, 'register_promotion_guard')
    [backfill] = calls_named(run_server, 'backfill_followup_holds_at_startup')
    [sweep] = calls_named(run_server, 'start_rider_carry_sweep')
    [repromote] = calls_named(run_server, 'start_followup_repromote_sweep')

    assert [ast.unparse(argument) for argument in registration.args] == ['rider_promotion_guard']
    assert registration.lineno < backfill.lineno < sweep.lineno
    assert ast.dump(sweep.args[-1]) == ast.dump(repromote.args[-1])
    cancelled = [ast.unparse(call.func.value) for call in calls_named(run_server, 'cancel') if isinstance(call.func, ast.Attribute)]
    awaited = [ast.unparse(node.value) for node in ast.walk(run_server) if isinstance(node, ast.Await)]
    assert 'rider_carry_task' in cancelled
    assert 'rider_carry_task' in awaited
