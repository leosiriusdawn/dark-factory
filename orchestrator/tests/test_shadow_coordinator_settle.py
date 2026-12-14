"""The coordinator's settle path (plans/live-shadow-eval-prd.md C2/C4, rows 4 and 5).

A cell settles exactly once: on a landing's live notice, or from whatever is
observable when its run completes or the periodic sweep passes: a landing
recorded since it opened, or a live record that says cancelled. A production run
that ends blocked or cancelled settles nothing: such a task is routinely
re-dispatched and lands.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime, timedelta

import pytest
import pytest_asyncio
from _orch_helpers import wait_responsive
from _poll_responsive import poll_responsive
from _shadow_coordinator_doubles import (
    PROJECT_ID,
    RUN_ID,
    START,
    CoordinatorRig,
    FakeClock,
    build_coordinator,
    completed,
    make_task,
    shadow_config,
)
from _train_landing_events import emit_attributed_train_landing, emit_coalesced_train_landing
from shared.cost_store import CostStore

from orchestrator.event_store import EventType
from orchestrator.run_reports import TaskReport
from orchestrator.run_store import ShadowCell, ShadowCellQuery
from orchestrator.shadow_scoring import ShadowReference, score_implementer_cell
from orchestrator.shadow_types import ReferenceKind, ShadowCellState, ShadowShape
from orchestrator.workflow_types import WorkflowOutcome, WorkflowState

_S = ShadowCellState
_SHA = 'f' * 40
_CANDIDATE = 'claude-sonnet-max'
_SECOND = 'minimax-m3.1-flash-endpoint'


@pytest_asyncio.fixture
async def costs(tmp_path):
    async with CostStore(tmp_path / 'runs.db') as store:
        yield store


@pytest_asyncio.fixture
async def rig(tmp_path, costs) -> CoordinatorRig:
    return build_coordinator(tmp_path, costs)


def _cells(rig: CoordinatorRig, task_id: str | None = None) -> list[ShadowCell]:
    return rig.store.find_shadow_cells(ShadowCellQuery(project_id=PROJECT_ID, task_id=task_id))


async def _awaiting_cell(rig: CoordinatorRig, task_id: str = '5387') -> ShadowCell:
    [cell_id] = await rig.coordinator.on_phase(make_task(task_id), WorkflowState.PLAN, entering=False)
    await rig.coordinator.join()
    cell = rig.store.get_shadow_cell(cell_id)
    assert cell is not None
    assert cell.state is _S.AWAITING_REFERENCE
    return cell


def _merge_payload(task_id: str, state: str, merge_sha: str | None = _SHA) -> dict:
    return {
        'request_id': f'req-{task_id}',
        'task_id': task_id,
        'branch': f'task/{task_id}',
        'state': state,
        'merge_sha': merge_sha,
        'superseded_by': None,
    }


def _settled_events(rig: CoordinatorRig) -> list[dict]:
    return rig.events_of(EventType.shadow_cell_settled)


@pytest.mark.parametrize('state', ['done', 'done_wip_recovery'])
@pytest.mark.asyncio
async def test_a_landing_settles_the_awaiting_cell_landed(rig, state):
    cell = await _awaiting_cell(rig)
    rig.clock.advance(timedelta(hours=2))

    settled = await rig.coordinator.on_merge_finalized(_merge_payload('5387', state))

    assert settled == [cell.cell_id]
    row = rig.store.get_shadow_cell(cell.cell_id)
    assert row is not None
    assert row.state is _S.SETTLED
    assert (row.reference_kind, row.reference_sha) == (ReferenceKind.LANDED, _SHA)
    assert row.settled_at == rig.clock.now()
    [event] = _settled_events(rig)
    assert event['task_id'] == '5387'
    assert event['data'] == {
        'cell_id': cell.cell_id,
        'shape': ShadowShape.IMPLEMENTER.value,
        'candidate': _CANDIDATE,
        'reference_kind': 'landed',
        'reference_sha': _SHA,
    }


@pytest.mark.asyncio
async def test_a_cell_settles_exactly_once(rig):
    cell = await _awaiting_cell(rig)
    await rig.coordinator.on_merge_finalized(_merge_payload('5387', 'done'))
    first = rig.store.get_shadow_cell(cell.cell_id)
    rig.clock.advance(timedelta(hours=1))

    again = await rig.coordinator.on_merge_finalized(_merge_payload('5387', 'done'))

    assert again == []
    assert rig.store.get_shadow_cell(cell.cell_id) == first
    assert len(_settled_events(rig)) == 1


@pytest.mark.parametrize(
    'state,merge_sha',
    [
        ('conflict', None),
        ('blocked', None),
        ('superseded', None),
        ('abandoned', None),
        ('error', None),
        ('already_merged', None),
        ('done', None),
        ('done', '  '),
    ],
)
@pytest.mark.asyncio
async def test_a_non_landing_merge_state_settles_nothing(rig, state, merge_sha):
    cell = await _awaiting_cell(rig)

    settled = await rig.coordinator.on_merge_finalized(_merge_payload('5387', state, merge_sha))

    assert settled == []
    row = rig.store.get_shadow_cell(cell.cell_id)
    assert row is not None
    assert row.state is _S.AWAITING_REFERENCE
    assert _settled_events(rig) == []


@pytest.mark.parametrize(
    'payload',
    [
        {'state': 'done', 'merge_sha': _SHA},
        {'task_id': '', 'state': 'done', 'merge_sha': _SHA},
        {'task_id': '5387', 'merge_sha': _SHA},
        {'task_id': 5387, 'state': 'done', 'merge_sha': _SHA},
    ],
    ids=['no-task-id', 'blank-task-id', 'no-state', 'non-str-task-id'],
)
@pytest.mark.asyncio
async def test_a_malformed_payload_settles_nothing_and_never_raises(rig, payload):
    cell = await _awaiting_cell(rig)

    assert await rig.coordinator.on_merge_finalized(payload) == []
    row = rig.store.get_shadow_cell(cell.cell_id)
    assert row is not None
    assert row.state is _S.AWAITING_REFERENCE


@pytest.mark.asyncio
async def test_a_running_cell_is_never_settled(rig):
    release = asyncio.Event()
    rig.runner.script(ShadowShape.IMPLEMENTER, _CANDIDATE, block=release)
    [cell_id] = await rig.coordinator.on_phase(make_task('5387'), WorkflowState.PLAN, entering=False)
    await wait_responsive(rig.runner.run_started.wait(), label='the shadow implementer run starts')
    rig.reader.tasks['5387'] = _with_status('5387', 'cancelled')

    assert await rig.coordinator.settle_observed() == []
    row = rig.store.get_shadow_cell(cell_id)
    assert row is not None
    assert row.state is _S.RUNNING

    release.set()
    await rig.coordinator.join()


@pytest.mark.asyncio
async def test_a_failed_cell_is_never_settled(rig):
    rig.runner.script(ShadowShape.IMPLEMENTER, _CANDIDATE, run_raises=RuntimeError('boom'))
    [cell_id] = await rig.coordinator.on_phase(make_task('5387'), WorkflowState.PLAN, entering=False)
    await rig.coordinator.join()

    assert await rig.coordinator.on_merge_finalized(_merge_payload('5387', 'done')) == []
    row = rig.store.get_shadow_cell(cell_id)
    assert row is not None
    assert row.state is _S.FAILED
    assert row.settled_at is None


@pytest.mark.asyncio
async def test_a_landing_recorded_while_the_cell_ran_settles_it_at_completion(rig):
    def land_production(request) -> None:
        rig.events.emit(
            EventType.merge_finalized,
            task_id=request.cell.task_id,
            phase='merge',
            data=_merge_payload(request.cell.task_id, 'done'),
        )

    rig.runner.script(
        ShadowShape.IMPLEMENTER, _CANDIDATE, outcome=completed(), before_return=land_production,
    )

    [cell_id] = await rig.coordinator.on_phase(make_task('5387'), WorkflowState.PLAN, entering=False)
    await rig.coordinator.join()

    row = rig.store.get_shadow_cell(cell_id)
    assert row is not None
    assert row.state is _S.SETTLED
    assert (row.reference_kind, row.reference_sha) == (ReferenceKind.LANDED, _SHA)
    assert len(_settled_events(rig)) == 1


def _record_production_outcome(
    rig: CoordinatorRig, task_id: str, completed_at,
    outcome: WorkflowOutcome = WorkflowOutcome.CANCELLED,
) -> None:
    rig.store.start_run(RUN_ID, PROJECT_ID, START.isoformat())
    rig.store.save_task_result(
        RUN_ID,
        TaskReport(
            task_id=task_id,
            title='t',
            outcome=outcome,
            completed_at=completed_at.isoformat(),
        ),
        PROJECT_ID,
    )


def _with_status(task_id: str, status: str) -> dict:
    return {**make_task(task_id), 'status': status}


@pytest.mark.defect('review:5388:c57dbfb63c97')
@pytest.mark.parametrize('status', ['blocked', 'in-progress'])
@pytest.mark.parametrize('outcome', [WorkflowOutcome.BLOCKED, WorkflowOutcome.CANCELLED])
@pytest.mark.asyncio
async def test_a_run_that_ended_while_the_cell_ran_leaves_it_for_the_landing(rig, outcome, status):
    def end_production_run(request) -> None:
        task_id = request.cell.task_id
        _record_production_outcome(rig, task_id, START + timedelta(hours=1), outcome)
        rig.reader.tasks[task_id] = _with_status(task_id, status)

    rig.runner.script(
        ShadowShape.IMPLEMENTER, _CANDIDATE, outcome=completed(), before_return=end_production_run,
    )

    [cell_id] = await rig.coordinator.on_phase(make_task('5387'), WorkflowState.PLAN, entering=False)
    await rig.coordinator.join()

    row = rig.store.get_shadow_cell(cell_id)
    assert row is not None
    assert row.state is _S.AWAITING_REFERENCE

    assert await rig.coordinator.on_merge_finalized(_merge_payload('5387', 'done')) == [cell_id]
    row = rig.store.get_shadow_cell(cell_id)
    assert row is not None
    assert (row.state, row.reference_kind, row.reference_sha) == (
        _S.SETTLED, ReferenceKind.LANDED, _SHA,
    )


@pytest.mark.asyncio
async def test_a_task_cancelled_while_the_cell_ran_settles_it_none_at_completion(rig):
    def cancel_the_task(request) -> None:
        rig.reader.tasks[request.cell.task_id] = _with_status(request.cell.task_id, 'cancelled')

    rig.runner.script(
        ShadowShape.IMPLEMENTER, _CANDIDATE, outcome=completed(), before_return=cancel_the_task,
    )

    [cell_id] = await rig.coordinator.on_phase(make_task('5387'), WorkflowState.PLAN, entering=False)
    await rig.coordinator.join()

    row = rig.store.get_shadow_cell(cell_id)
    assert row is not None
    assert row.state is _S.SETTLED
    assert (row.reference_kind, row.reference_sha) == (ReferenceKind.NONE, None)


@pytest.mark.asyncio
async def test_a_terminal_recorded_before_the_cell_opened_is_ignored(rig):
    _record_production_outcome(rig, '5387', START - timedelta(hours=1))

    cell = await _awaiting_cell(rig)

    assert cell.state is _S.AWAITING_REFERENCE
    assert _settled_events(rig) == []


@pytest.mark.asyncio
async def test_settling_one_task_never_touches_another(rig):
    cell_t = await _awaiting_cell(rig, '5387')
    cell_u = await _awaiting_cell(rig, '5388')

    assert await rig.coordinator.on_merge_finalized(_merge_payload('5387', 'done')) == [cell_t.cell_id]
    rig.reader.tasks['5387'] = _with_status('5387', 'cancelled')
    rig.reader.tasks['5388'] = _with_status('5388', 'in-progress')
    assert await rig.coordinator.settle_observed() == []

    row_u = rig.store.get_shadow_cell(cell_u.cell_id)
    assert row_u is not None
    assert row_u.state is _S.AWAITING_REFERENCE
    assert [c.state for c in _cells(rig, '5387')] == [_S.SETTLED]


# -- the observed-reference settle sweep (row 5's live trigger) ---------------


@pytest_asyncio.fixture
async def two_candidate_rig(tmp_path, costs) -> CoordinatorRig:
    return build_coordinator(tmp_path, costs, config=shadow_config(candidates=[_CANDIDATE, _SECOND]))


async def _awaiting_cells(rig: CoordinatorRig, task_id: str) -> list[str]:
    """Every candidate's cell for *task_id*, run to awaiting while the task has no record."""
    opened = await rig.coordinator.on_phase(make_task(task_id), WorkflowState.PLAN, entering=False)
    await rig.coordinator.join()
    assert {cell.state for cell in _cells(rig, task_id)} == {_S.AWAITING_REFERENCE}
    return opened


@pytest.mark.asyncio
async def test_the_sweep_settles_a_cancelled_tasks_awaiting_cells_none(two_candidate_rig):
    rig = two_candidate_rig
    opened = await _awaiting_cells(rig, '5387')
    assert len(opened) == 2
    rig.reader.tasks['5387'] = _with_status('5387', 'cancelled')
    rig.clock.advance(timedelta(hours=3))

    settled = await rig.coordinator.settle_observed()

    assert sorted(settled) == sorted(opened)
    for cell_id in opened:
        row = rig.store.get_shadow_cell(cell_id)
        assert row is not None
        assert row.state is _S.SETTLED
        assert (row.reference_kind, row.reference_sha) == (ReferenceKind.NONE, None)
        assert row.settled_at == rig.clock.now()
    metrics = rig.runner.default.metrics
    assert metrics is not None
    assert score_implementer_cell(metrics, ShadowReference.none()).composite_score is None
    events = _settled_events(rig)
    assert [event['data']['reference_kind'] for event in events] == ['none', 'none']


@pytest.mark.parametrize(
    'record',
    [
        *[_with_status('5387', status) for status in (
            'blocked', 'pending', 'in-progress', 'deferred', 'done', 'merge-deferred',
        )],
        make_task('5387'),
        _with_status('5387', 'abandoned-ish'),
    ],
    ids=[
        'blocked', 'pending', 'in-progress', 'deferred', 'done', 'merge-deferred',
        'no-status', 'unknown-status',
    ],
)
@pytest.mark.asyncio
async def test_the_sweep_settles_nothing_unless_the_record_says_cancelled(rig, record):
    cell = await _awaiting_cell(rig)
    rig.reader.tasks['5387'] = record

    assert await rig.coordinator.settle_observed() == []
    row = rig.store.get_shadow_cell(cell.cell_id)
    assert row is not None
    assert row.state is _S.AWAITING_REFERENCE
    assert _settled_events(rig) == []


@pytest.mark.asyncio
async def test_the_sweep_reads_each_task_once(two_candidate_rig):
    rig = two_candidate_rig
    await _awaiting_cells(rig, '5387')
    await _awaiting_cells(rig, '5388')
    rig.reader.tasks['5387'] = _with_status('5387', 'in-progress')
    rig.reader.tasks['5388'] = _with_status('5388', 'in-progress')
    rig.reader.reads.clear()

    await rig.coordinator.settle_observed()

    assert sorted(rig.reader.reads) == ['5387', '5388']


@pytest.mark.parametrize('unreadable', ['raises', 'no-record'])
@pytest.mark.asyncio
async def test_an_unreadable_task_is_skipped_and_the_sweep_goes_on(rig, unreadable):
    cell_t = await _awaiting_cell(rig, '5387')
    cell_u = await _awaiting_cell(rig, '5388')
    if unreadable == 'raises':
        rig.reader.raises_for['5387'] = RuntimeError('task store down')
    rig.reader.tasks['5388'] = _with_status('5388', 'cancelled')

    settled = await rig.coordinator.settle_observed()

    assert settled == [cell_u.cell_id]
    row_t = rig.store.get_shadow_cell(cell_t.cell_id)
    assert row_t is not None
    assert row_t.state is _S.AWAITING_REFERENCE


def _record_landing(rig: CoordinatorRig, task_id: str) -> None:
    rig.events.emit(
        EventType.merge_finalized, task_id=task_id, phase='merge', data=_merge_payload(task_id, 'done'),
    )


@pytest.mark.asyncio
async def test_the_sweep_settles_a_landing_whose_notice_never_arrived(two_candidate_rig):
    rig = two_candidate_rig
    opened = await _awaiting_cells(rig, '5387')
    _record_landing(rig, '5387')
    rig.reader.reads.clear()

    settled = await rig.coordinator.settle_observed()

    assert sorted(settled) == sorted(opened)
    for cell_id in opened:
        row = rig.store.get_shadow_cell(cell_id)
        assert row is not None
        assert (row.state, row.reference_kind, row.reference_sha) == (
            _S.SETTLED, ReferenceKind.LANDED, _SHA,
        )
    assert rig.reader.reads == []


@pytest.mark.asyncio
async def test_a_landing_outranks_a_later_cancellation_in_the_sweep(rig):
    cell = await _awaiting_cell(rig)
    _record_landing(rig, '5387')
    rig.reader.tasks['5387'] = _with_status('5387', 'cancelled')

    assert await rig.coordinator.settle_observed() == [cell.cell_id]
    row = rig.store.get_shadow_cell(cell.cell_id)
    assert row is not None
    assert (row.reference_kind, row.reference_sha) == (ReferenceKind.LANDED, _SHA)


@pytest.mark.asyncio
async def test_a_deleted_tasks_cell_waits_for_expiry_without_a_warning_each_pass(rig, caplog):
    cell = await _awaiting_cell(rig)
    rig.reader.tasks.pop('5387', None)

    with caplog.at_level(logging.WARNING, logger='orchestrator.shadow_eval'):
        assert await rig.coordinator.settle_observed() == []

    row = rig.store.get_shadow_cell(cell.cell_id)
    assert row is not None
    assert row.state is _S.AWAITING_REFERENCE
    assert caplog.records == []


@pytest.mark.asyncio
async def test_the_sweep_leaves_a_cancelled_tasks_running_and_failed_cells(two_candidate_rig):
    rig = two_candidate_rig
    release = asyncio.Event()
    rig.runner.script(ShadowShape.IMPLEMENTER, _CANDIDATE, block=release)
    rig.runner.script(ShadowShape.IMPLEMENTER, _SECOND, run_raises=RuntimeError('boom'))
    await rig.coordinator.on_phase(make_task('5387'), WorkflowState.PLAN, entering=False)
    await poll_responsive(
        lambda: sorted(cell.state for cell in _cells(rig, '5387')) == sorted([_S.RUNNING, _S.FAILED]),
        label='one cell running and the other failed',
    )
    rig.reader.tasks['5387'] = _with_status('5387', 'cancelled')
    rig.reader.reads.clear()

    assert await rig.coordinator.settle_observed() == []
    assert sorted(cell.state for cell in _cells(rig, '5387')) == sorted([_S.RUNNING, _S.FAILED])
    assert rig.reader.reads == []

    release.set()
    await rig.coordinator.join()


# -- train landings: recorded only as train_merged, settled by the sweep or catch-up --


def _record_coalesced_landing(rig: CoordinatorRig, member: str, sha: str = _SHA) -> None:
    """*member* lands as a non-tip member of a coalesced train whose tip is 5388."""
    rig.events.emit(
        EventType.merge_finalized,
        task_id=member,
        phase='merge',
        data={**_merge_payload(member, 'superseded', None), 'superseded_by': 'coalesce-5388-abcd1234'},
    )
    emit_coalesced_train_landing(rig.events, tip='5388', members=[member, '5388'], sha=sha)


def _assert_settled_landed(rig: CoordinatorRig, cell_ids: list[str], sha: str = _SHA) -> None:
    for cell_id in cell_ids:
        row = rig.store.get_shadow_cell(cell_id)
        assert row is not None
        assert (row.state, row.reference_kind, row.reference_sha) == (
            _S.SETTLED, ReferenceKind.LANDED, sha,
        )


@pytest.mark.asyncio
async def test_the_sweep_settles_a_coalesced_train_members_cells_landed(two_candidate_rig):
    rig = two_candidate_rig
    opened = await _awaiting_cells(rig, '5387')
    _record_coalesced_landing(rig, '5387')

    settled = await rig.coordinator.settle_observed()

    assert sorted(settled) == sorted(opened)
    _assert_settled_landed(rig, opened)
    assert [event['data']['reference_kind'] for event in _settled_events(rig)] == ['landed', 'landed']


@pytest.mark.asyncio
async def test_the_sweep_settles_an_attributed_train_passer_landed(rig):
    cell = await _awaiting_cell(rig)
    emit_attributed_train_landing(rig.events, task_id='5387', sha=_SHA)

    assert await rig.coordinator.settle_observed() == [cell.cell_id]
    _assert_settled_landed(rig, [cell.cell_id])


@pytest.mark.asyncio
async def test_a_train_landing_recorded_before_the_cell_opened_is_ignored(tmp_path, costs):
    rig = build_coordinator(tmp_path, costs, clock=FakeClock(datetime.now(UTC) + timedelta(days=1)))
    _record_coalesced_landing(rig, '5387')

    cell = await _awaiting_cell(rig)

    assert await rig.coordinator.settle_observed() == []
    row = rig.store.get_shadow_cell(cell.cell_id)
    assert row is not None
    assert row.state is _S.AWAITING_REFERENCE


@pytest.mark.asyncio
async def test_a_train_landing_recorded_while_the_cell_ran_settles_it_at_completion(rig):
    rig.runner.script(
        ShadowShape.IMPLEMENTER, _CANDIDATE, outcome=completed(),
        before_return=lambda request: _record_coalesced_landing(rig, request.cell.task_id),
    )

    [cell_id] = await rig.coordinator.on_phase(make_task('5387'), WorkflowState.PLAN, entering=False)
    await rig.coordinator.join()

    _assert_settled_landed(rig, [cell_id])
    assert len(_settled_events(rig)) == 1


@pytest.mark.parametrize('afterwards', ['lands_through_a_train', 'record_cancelled'])
@pytest.mark.asyncio
async def test_a_cancelled_run_settles_on_what_the_task_does_next(rig, afterwards):
    def cancel_production_run(request) -> None:
        task_id = request.cell.task_id
        _record_production_outcome(rig, task_id, START + timedelta(hours=1))
        rig.reader.tasks[task_id] = _with_status(task_id, 'pending')

    rig.runner.script(
        ShadowShape.IMPLEMENTER, _CANDIDATE, outcome=completed(), before_return=cancel_production_run,
    )
    [cell_id] = await rig.coordinator.on_phase(make_task('5387'), WorkflowState.PLAN, entering=False)
    await rig.coordinator.join()
    row = rig.store.get_shadow_cell(cell_id)
    assert row is not None
    assert row.state is _S.AWAITING_REFERENCE

    if afterwards == 'lands_through_a_train':
        _record_coalesced_landing(rig, '5387')
        expected = (ReferenceKind.LANDED, _SHA)
    else:
        rig.reader.tasks['5387'] = _with_status('5387', 'cancelled')
        expected = (ReferenceKind.NONE, None)

    assert await rig.coordinator.settle_observed() == [cell_id]
    row = rig.store.get_shadow_cell(cell_id)
    assert row is not None
    assert (row.state, row.reference_kind, row.reference_sha) == (_S.SETTLED, *expected)


@pytest.mark.parametrize('newer', ['train', 'direct'])
@pytest.mark.asyncio
async def test_the_newer_of_a_direct_and_a_train_landing_is_the_reference(rig, newer):
    train_sha = 'e' * 40
    cell = await _awaiting_cell(rig)
    if newer == 'train':
        _record_landing(rig, '5387')
        emit_attributed_train_landing(rig.events, task_id='5387', sha=train_sha)
        expected_sha = train_sha
    else:
        emit_attributed_train_landing(rig.events, task_id='5387', sha=train_sha)
        _record_landing(rig, '5387')
        expected_sha = _SHA

    assert await rig.coordinator.settle_observed() == [cell.cell_id]
    _assert_settled_landed(rig, [cell.cell_id], expected_sha)
