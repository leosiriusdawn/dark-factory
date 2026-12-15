"""The coordinator's synchronous notify entry points (task 5388).

The workflow reports raw machine moves, the merge lane settled requests and
production's steward its L0s, all from synchronous code. So each notify door
returns at once and never raises, and it spawns a trigger task the
coordinator owns only for a move that opens an enabled shape, a landing, or
an L0 the steward shape pairs (task 13289). The phase-edge rule itself is
tested in test_shadow_open_decision.py.

An implementer cell runs production's plan as it stood at the PLAN -> EXECUTE
edge, so ``notify_transition`` reads that plan inside the workflow's own call
(task 13285), before production can write to it again.

Real RunStore/EventStore/CostStore on one tmp runs.db; the runner, clock,
host sample, isolation probe, live task read and plan read are faked.
"""

from __future__ import annotations

import asyncio
import copy
import logging
from collections.abc import Callable, Mapping
from typing import Any, cast

import pytest
import pytest_asyncio
from _orch_helpers import wait_responsive
from _poll_responsive import poll_responsive
from _shadow_coordinator_doubles import (
    PROJECT_ID,
    CoordinatorRig,
    architect_role_config,
    build_coordinator,
    make_task,
    shadow_config,
)
from _steward_shadow_doubles import LINEAGE_ID, steward_l0
from shared.cost_store import CostStore

from orchestrator.event_store import EventType
from orchestrator.run_store import ShadowCell, ShadowCellQuery
from orchestrator.shadow_run_contract import CellRunOutcome, RunEnd
from orchestrator.shadow_types import ReferenceKind, ShadowCellState, ShadowShape, ShadowStormCause
from orchestrator.steward_session_mode import StewardSessionMode
from orchestrator.workflow_types import StewardResolved, WorkflowState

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
        await poll_responsive(lambda: len(rig.runner.ran) >= 2, label='both cells running')

        assert {cell.state for cell in _cells(rig)} == {_S.RUNNING}
        assert {request.candidate.name for request in rig.runner.ran} == {_METERED, _SECOND}
        gate.set()
        await rig.coordinator.join()
        assert {cell.state for cell in _cells(rig)} == {_S.AWAITING_REFERENCE}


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


@pytest.mark.asyncio
class TestNotifiesAreSynchronousAndSafe:
    async def test_every_notify_returns_none_even_for_garbage(self, rig):
        returned = [
            rig.coordinator.notify_transition(_TASK, _W.PLAN, _W.EXECUTE),
            rig.coordinator.notify_merge_finalized({'state': 'done'}),
        ]
        await rig.coordinator.join()

        assert returned == [None, None]

    async def test_a_door_that_cannot_read_its_input_returns_none_and_schedules_nothing(self, rig, tmp_path):
        no_mode = steward_l0(worktree=tmp_path, production_mode=cast(StewardSessionMode, 'neither'))
        returned: list[object] = []

        added = _tasks_added_by(lambda: returned.extend([
            rig.coordinator.notify_steward_l0(no_mode),
            rig.coordinator.notify_merge_finalized(cast(Mapping[str, Any], None)),
        ]))

        assert returned == [None, None]
        assert added == set()

    async def test_a_notify_after_close_has_begun_does_nothing(self, rig):
        await rig.coordinator.aclose()

        rig.coordinator.notify_transition(_TASK, _W.PLAN, _W.EXECUTE)
        rig.coordinator.notify_merge_finalized({'task_id': _TASK, 'state': 'done', 'merge_sha': _SHA})
        await rig.coordinator.join()

        assert rig.reader.reads == []
        assert rig.plans.reads == []
        assert _cells(rig) == []

    async def test_close_cancels_a_trigger_blocked_in_the_read_and_fails_held_cells(self, rig):
        gate = asyncio.Event()
        rig.runner.script(ShadowShape.IMPLEMENTER, _METERED, block=gate)
        rig.coordinator.notify_transition(_TASK, _W.PLAN, _W.EXECUTE)
        await wait_responsive(rig.runner.run_started.wait(), label='cell running')
        rig.reader.block = asyncio.Event()
        rig.reader.read_started.clear()
        rig.reader.tasks['5388'] = make_task('5388')
        rig.coordinator.notify_transition('5388', _W.PLAN, _W.EXECUTE)
        await wait_responsive(rig.reader.read_started.wait(), label='read blocked')

        await wait_responsive(rig.coordinator.aclose(), label='aclose')

        [cell] = _cells(rig)
        assert cell.task_id == _TASK
        assert cell.state is _S.FAILED
        assert cell.reason == 'cancelled_at_shutdown'


@pytest.mark.asyncio
class TestJoin:
    async def test_join_returns_when_a_trigger_ended_in_the_loop_turn_join_was_called(self, rig):
        rig.coordinator.notify_transition('absent-task', _W.PLAN, _W.EXECUTE)
        # One loop turn: the absent record is answered without suspending, so
        # the trigger's only step ends it first, and join runs while its
        # done-callback is still queued for the next turn.
        await asyncio.sleep(0)
        await rig.coordinator.join()

        assert rig.reader.reads == ['absent-task']
        assert _cells(rig) == []


def _tasks_added_by(notify: Callable[[], None]) -> set[asyncio.Task]:
    """The tasks a synchronous notify call scheduled, by asyncio's own view."""
    before = asyncio.all_tasks()
    notify()
    return asyncio.all_tasks() - before


_LANDING = {'task_id': _TASK, 'request_id': 'req-1', 'branch': _TASK, 'state': 'done', 'merge_sha': _SHA}


@pytest.mark.asyncio
class TestANotifyThatOpensNothingSpawnsNothing:
    async def test_a_transition_while_shadow_eval_is_off(self, tmp_path, costs):
        rig = build_coordinator(tmp_path, costs, config=shadow_config(enabled=False))

        added = _tasks_added_by(lambda: rig.coordinator.notify_transition(_TASK, _W.PLAN, _W.EXECUTE))
        await rig.coordinator.join()

        assert added == set()
        assert rig.plans.reads == []

    @pytest.mark.parametrize(('prev', 'new'), [(_W.PLAN, _W.PLAN), (_W.EXECUTE, _W.VERIFY)])
    async def test_a_transition_whose_edges_open_no_listed_shape(self, rig, prev, new):
        added = _tasks_added_by(lambda: rig.coordinator.notify_transition(_TASK, prev, new))

        assert added == set()

    async def test_a_merge_outcome_that_landed_nothing(self, rig):
        payload = {'task_id': _TASK, 'state': 'superseded', 'merge_sha': None}

        added = _tasks_added_by(lambda: rig.coordinator.notify_merge_finalized(payload))

        assert added == set()

    async def test_an_unreadable_merge_payload_is_logged_by_payload(self, rig, caplog):
        payload = {'state': 'done'}

        with caplog.at_level(logging.WARNING, logger='orchestrator.shadow_eval'):
            added = _tasks_added_by(lambda: rig.coordinator.notify_merge_finalized(payload))

        assert added == set()
        [record] = [r for r in caplog.records if r.name == 'orchestrator.shadow_eval']
        assert record.levelno == logging.WARNING
        assert repr(payload) in record.getMessage()

    async def test_a_landing_still_settles_after_shadow_eval_is_switched_off(self, tmp_path, costs, rig):
        await _planning_done(rig)
        off = build_coordinator(tmp_path, costs, config=shadow_config(enabled=False), store=rig.store)

        added = _tasks_added_by(lambda: off.coordinator.notify_merge_finalized(_LANDING))
        await off.coordinator.join()

        assert len(added) == 1
        [cell] = _cells(rig)
        assert cell.state is _S.SETTLED
        assert (cell.reference_kind, cell.reference_sha) == (ReferenceKind.LANDED, _SHA)

    async def test_an_l0_while_the_steward_shape_is_unlisted(self, rig, tmp_path):
        l0 = steward_l0(worktree=tmp_path)

        added = _tasks_added_by(lambda: rig.coordinator.notify_steward_l0(l0))

        assert added == set()

    async def test_a_steward_conclusion_and_end_are_owed_whatever_the_config(self, rig):
        concluded = _tasks_added_by(lambda: rig.coordinator.notify_steward_concluded(
            LINEAGE_ID, 'esc-4242-1', StewardResolved('ruled'),
        ))
        ended = _tasks_added_by(lambda: rig.coordinator.notify_steward_ended(LINEAGE_ID))
        await rig.coordinator.join()

        assert (len(concluded), len(ended)) == (1, 1)


_ACCEPTED_PLAN = {
    'task_id': _TASK,
    '_session_id': f'{_TASK}-planning',
    '_created_at': '2026-12-09T10:00:00+00:00',
    'steps': [
        {'id': 'step-1', 'type': 'test', 'description': 'RED: pin it', 'status': 'pending'},
        {'id': 'step-2', 'type': 'impl', 'description': 'GREEN: build it', 'status': 'pending'},
    ],
}


def _written_after_the_edge(plan: dict) -> dict:
    """What production writes to plan.json once it is executing."""
    edited = copy.deepcopy(plan)
    edited['_created_at'] = '2026-12-09T10:05:00+00:00'
    edited['steps'][0].update(status='done', commit='b' * 40, deviations=[{'kind': 'other'}])
    edited['steps'][1]['description'] = 'GREEN: build it differently (amended)'
    return edited


@pytest.mark.asyncio
class TestTheImplementerCellFreezesTheEdgePlan:
    async def test_the_cell_runs_the_plan_production_had_when_planning_ended(self, rig):
        accepted = copy.deepcopy(_ACCEPTED_PLAN)
        rig.plans.plans[_TASK] = accepted

        rig.coordinator.notify_transition(_TASK, _W.PLAN, _W.EXECUTE)
        rig.plans.plans[_TASK] = _written_after_the_edge(accepted)
        await rig.coordinator.join()

        [request] = rig.runner.prepared
        assert request.plan == _ACCEPTED_PLAN
        assert rig.plans.reads == [_TASK]

    @pytest.mark.parametrize('new', [_W.PLAN, _W.BLOCKED])
    async def test_a_move_that_opens_no_implementer_cell_reads_no_plan(self, rig, new):
        rig.plans.plans[_TASK] = copy.deepcopy(_ACCEPTED_PLAN)

        rig.coordinator.notify_transition(_TASK, _W.PLAN, new)
        await rig.coordinator.join()

        assert rig.plans.reads == []

    async def test_an_architect_cell_is_handed_no_plan(self, tmp_path, costs):
        rig = build_coordinator(
            tmp_path, costs, config=shadow_config(
                shapes=[ShadowShape.ARCHITECT], candidates=[architect_role_config().name],
            ),
        )
        rig.reader.tasks[_TASK] = make_task(_TASK)
        rig.plans.plans[_TASK] = copy.deepcopy(_ACCEPTED_PLAN)

        rig.coordinator.notify_transition(_TASK, _W.PLAN, _W.PLAN)
        await rig.coordinator.join()

        [request] = rig.runner.prepared
        assert request.cell.shape is ShadowShape.ARCHITECT
        assert request.plan is None
        assert rig.plans.reads == []

    async def test_an_unreadable_plan_is_logged_by_task_and_the_cell_gets_none(
        self, rig, caplog,
    ):
        rig.plans.raises = OSError('plan.json unreadable')

        with caplog.at_level(logging.WARNING, logger='orchestrator.shadow_eval'):
            await _planning_done(rig)

        [record] = [r for r in caplog.records if 'production plan' in r.getMessage()]
        assert record.levelno == logging.WARNING
        assert _TASK in record.args
        assert record.exc_info is not None
        assert record.exc_info[1] is rig.plans.raises
        [request] = rig.runner.prepared
        assert request.plan is None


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
