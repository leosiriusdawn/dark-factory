"""The coordinator's synchronous notify entry points and its phase-edge rule (task 5388).

The workflow reports raw machine moves and the merge lane reports settled
requests from synchronous code, so ``notify_transition``,
``notify_merge_finalized`` and ``notify_production_terminal`` return at once
and do their work in a trigger task the coordinator owns. Which moves are
phase edges is the pure ``phase_edges`` rule; ``SHAPE_TRIGGERS`` still decides
which edge opens which shape.

Real RunStore/EventStore/CostStore on one tmp runs.db; the runner, clock,
host sample, isolation probe and live task read are faked.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime

import pytest
import pytest_asyncio
from _orch_helpers import wait_responsive
from _shadow_coordinator_doubles import (
    PROJECT_ID,
    CoordinatorRig,
    build_coordinator,
    make_task,
    shadow_config,
)
from shared.cost_store import CostStore

from orchestrator.event_store import EventType
from orchestrator.run_store import ShadowCell, ShadowCellQuery
from orchestrator.shadow_eval import CellRunOutcome, RunEnd, phase_edges, run_end_change
from orchestrator.shadow_types import ReferenceKind, ShadowCellState, ShadowShape, ShadowStormCause
from orchestrator.workflow_types import WorkflowOutcome, WorkflowState

_S = ShadowCellState
_W = WorkflowState
_SHA = 'f' * 40
_TASK = '5387'
_METERED = 'claude-sonnet-max'
_SECOND = 'minimax-m3.1-flash-endpoint'


@pytest_asyncio.fixture
async def costs(tmp_path):
    async with CostStore(tmp_path / 'runs.db') as store:
        yield store


@pytest_asyncio.fixture
async def rig(tmp_path, costs) -> CoordinatorRig:
    rig = build_coordinator(tmp_path, costs)
    rig.reader.tasks[_TASK] = make_task(_TASK)
    return rig


def _cells(rig: CoordinatorRig) -> list[ShadowCell]:
    return rig.store.find_shadow_cells(ShadowCellQuery(project_id=PROJECT_ID))


def _skip_reasons(rig: CoordinatorRig) -> list[str]:
    return [row['data']['reason'] for row in rig.events_of(EventType.shadow_cell_skipped)]


async def _planning_done(rig: CoordinatorRig, task_id: str = _TASK) -> None:
    rig.coordinator.notify_transition(task_id, _W.PLAN, _W.EXECUTE)
    await rig.coordinator.join()


class TestPhaseEdges:
    def test_re_entering_planning_starts_it_again_and_ends_nothing(self):
        assert phase_edges(_W.PLAN, _W.PLAN) == ((_W.PLAN, True),)

    def test_moving_on_to_work_ends_planning_and_enters_execute(self):
        assert phase_edges(_W.PLAN, _W.EXECUTE) == ((_W.PLAN, False), (_W.EXECUTE, True))

    @pytest.mark.parametrize('stop', [_W.BLOCKED, _W.CANCELLED, _W.ESCALATED, _W.DONE])
    def test_leaving_planning_for_a_stop_is_no_completion(self, stop):
        assert phase_edges(_W.PLAN, stop) == ((stop, True),)

    @pytest.mark.parametrize('settled', [_W.DONE, _W.BLOCKED])
    @pytest.mark.parametrize('new', [_W.PLAN, _W.EXECUTE, _W.MERGE])
    def test_a_move_out_of_done_or_blocked_exits_nothing(self, settled, new):
        assert phase_edges(settled, new) == ((new, True),)


@pytest.mark.asyncio
class TestTransitionsOpenCells:
    async def test_the_task_start_self_move_opens_nothing(self, rig):
        rig.coordinator.notify_transition(_TASK, _W.PLAN, _W.PLAN)
        await rig.coordinator.join()

        assert _cells(rig) == []
        assert rig.reader.reads == []

    async def test_leaving_planning_opens_the_implementer_cell_from_the_live_record(self, rig):
        live = make_task(_TASK, base_sha='c' * 40)
        rig.reader.tasks[_TASK] = live

        await _planning_done(rig)

        [cell] = _cells(rig)
        assert cell.shape is ShadowShape.IMPLEMENTER
        assert cell.base_sha == 'c' * 40
        assert cell.state is _S.AWAITING_REFERENCE
        [request] = rig.runner.ran
        assert request.task == live

    async def test_a_resume_leaving_planning_again_opens_no_second_cell(self, rig):
        await _planning_done(rig)
        await _planning_done(rig)

        assert len(_cells(rig)) == 1
        assert _skip_reasons(rig) == ['already_open']
        assert len(rig.runner.ran) == 1

    async def test_every_sampled_candidate_runs_at_once(self, tmp_path, costs):
        rig = build_coordinator(
            tmp_path, costs, config=shadow_config(candidates=[_METERED, _SECOND]),
        )
        rig.reader.tasks[_TASK] = make_task(_TASK)
        gate = asyncio.Event()
        for name in (_METERED, _SECOND):
            rig.runner.script(ShadowShape.IMPLEMENTER, name, block=gate)

        rig.coordinator.notify_transition(_TASK, _W.PLAN, _W.EXECUTE)
        await wait_responsive(_both_running(rig), timeout=30, label='both cells running')

        assert {cell.state for cell in _cells(rig)} == {_S.RUNNING}
        assert {request.candidate.name for request in rig.runner.ran} == {_METERED, _SECOND}
        gate.set()
        await rig.coordinator.join()
        assert {cell.state for cell in _cells(rig)} == {_S.AWAITING_REFERENCE}


async def _both_running(rig: CoordinatorRig) -> None:
    while len(rig.runner.ran) < 2:
        await asyncio.sleep(0.01)


@pytest.mark.asyncio
class TestAnUnreadableTaskOpensNothing:
    async def test_a_missing_record_is_logged_by_task(self, rig, caplog):
        del rig.reader.tasks[_TASK]

        with caplog.at_level(logging.WARNING, logger='orchestrator.shadow_eval'):
            await _planning_done(rig)

        assert _cells(rig) == []
        assert any(_TASK in record.getMessage() for record in caplog.records)

    async def test_a_raising_read_is_logged_by_task(self, rig, caplog):
        rig.reader.raises = RuntimeError('task store down')

        with caplog.at_level(logging.WARNING, logger='orchestrator.shadow_eval'):
            await _planning_done(rig)

        assert _cells(rig) == []
        assert any(_TASK in record.getMessage() for record in caplog.records)


@pytest.mark.asyncio
class TestNotifiesSettle:
    async def test_a_landing_settles_the_awaiting_cell(self, rig):
        await _planning_done(rig)

        rig.coordinator.notify_merge_finalized({
            'task_id': _TASK, 'request_id': 'req-1', 'branch': _TASK,
            'state': 'done', 'merge_sha': _SHA,
        })
        await rig.coordinator.join()

        [cell] = _cells(rig)
        assert cell.state is _S.SETTLED
        assert (cell.reference_kind, cell.reference_sha) == (ReferenceKind.LANDED, _SHA)

    async def test_a_cancelled_production_settles_it_unreferenced(self, rig):
        await _planning_done(rig)

        rig.coordinator.notify_production_terminal(_TASK, WorkflowOutcome.CANCELLED)
        await rig.coordinator.join()

        [cell] = _cells(rig)
        assert cell.state is _S.SETTLED
        assert cell.reference_kind is ReferenceKind.NONE


@pytest.mark.asyncio
class TestNotifiesAreSynchronousAndSafe:
    async def test_every_notify_returns_none_even_for_garbage(self, rig):
        returned = [
            rig.coordinator.notify_transition(_TASK, _W.PLAN, _W.EXECUTE),
            rig.coordinator.notify_merge_finalized({'state': 'done'}),
            rig.coordinator.notify_production_terminal(_TASK, WorkflowOutcome.DONE),
        ]
        await rig.coordinator.join()

        assert returned == [None, None, None]

    async def test_a_notify_after_close_has_begun_does_nothing(self, rig):
        await rig.coordinator.aclose()

        rig.coordinator.notify_transition(_TASK, _W.PLAN, _W.EXECUTE)
        rig.coordinator.notify_merge_finalized({'task_id': _TASK, 'state': 'done', 'merge_sha': _SHA})
        rig.coordinator.notify_production_terminal(_TASK, WorkflowOutcome.CANCELLED)
        await rig.coordinator.join()

        assert rig.reader.reads == []
        assert _cells(rig) == []

    async def test_close_cancels_a_trigger_blocked_in_the_read_and_fails_held_cells(self, rig):
        gate = asyncio.Event()
        rig.runner.script(ShadowShape.IMPLEMENTER, _METERED, block=gate)
        rig.coordinator.notify_transition(_TASK, _W.PLAN, _W.EXECUTE)
        await wait_responsive(rig.runner.run_started.wait(), timeout=30, label='cell running')
        rig.reader.block = asyncio.Event()
        rig.reader.read_started.clear()
        rig.reader.tasks['5388'] = make_task('5388')
        rig.coordinator.notify_transition('5388', _W.PLAN, _W.EXECUTE)
        await wait_responsive(rig.reader.read_started.wait(), timeout=30, label='read blocked')

        await wait_responsive(rig.coordinator.aclose(), timeout=30, label='aclose')

        [cell] = _cells(rig)
        assert cell.task_id == _TASK
        assert cell.state is _S.FAILED
        assert cell.reason == 'cancelled_at_shutdown'


class TestProviderLimit:
    def test_a_provider_limit_run_is_cap_excluded_by_its_own_reason(self):
        change = run_end_change(CellRunOutcome(RunEnd.PROVIDER_LIMIT), datetime(2026, 12, 8, tzinfo=UTC))

        assert change.state is _S.CAP_EXCLUDED
        assert change.reason == 'provider_limit'


async def _finish(rig: CoordinatorRig, task_id: str, **script) -> None:
    rig.runner.script(ShadowShape.IMPLEMENTER, _METERED, **script)
    rig.reader.tasks[task_id] = make_task(task_id)
    await _planning_done(rig, task_id)


_FAILS = {'run_raises': RuntimeError('runner broke')}
_PROVIDER_LIMIT = {'outcome': CellRunOutcome(RunEnd.PROVIDER_LIMIT)}


@pytest.mark.asyncio
class TestProviderLimitAndTheFailureStreak:
    async def test_it_does_not_extend_a_streak(self, tmp_path, costs):
        rig = build_coordinator(tmp_path, costs, config=shadow_config(failure_streak_pause=3))

        for task_id, script in (('t1', _FAILS), ('t2', _FAILS), ('t3', _PROVIDER_LIMIT)):
            await _finish(rig, task_id, **script)

        assert rig.escalator.trips == []
        assert [cell.reason for cell in _cells(rig) if cell.state is _S.CAP_EXCLUDED] == ['provider_limit']

    async def test_it_does_not_break_a_streak(self, tmp_path, costs):
        rig = build_coordinator(tmp_path, costs, config=shadow_config(failure_streak_pause=3))

        for task_id, script in (
            ('t1', _FAILS), ('t2', _FAILS), ('t3', _PROVIDER_LIMIT), ('t4', _FAILS),
        ):
            await _finish(rig, task_id, **script)

        assert [trip.cause for trip in rig.escalator.trips] == [ShadowStormCause.FAILURE_STREAK]
