"""A host's carries against its plan: what ends one, and what stays (plans/followup-riders-prd.md §4.5).

``_rider_plan_scene.py`` driven to the points where a carry is judged: the review top, the plan
boundary, a review replan and a merge-gate narrowing. The host's branch is a real one, so which files
it touched is git's answer. Sketch rows 8, 9, 10, 10r and 10c, orchestrator half.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _orch_helpers import mcp_tool_envelope
from _rider_plan_scene import (
    ARCHITECT_SUCCESS,
    CLEAN_REVIEW,
    HOST,
    PACKAGE_DEPTH,
    R1,
    R2,
    R3,
    A,
    B,
    C,
    D,
    RiderPlanScene,
    item_of,
    make_scene,
    planned,
    put_on_a_branch,
    reviewed,
    submitted,
)
from shared.cli_result import AgentResult
from shared.rider_ledger import RiderVerdictKind

from orchestrator.artifacts import ReviewAggregation
from orchestrator.config import RidersConfig
from orchestrator.event_store import EventType
from orchestrator.mcp import plan_tools
from orchestrator.plan_riders import RiderAuthority, RiderVerdict, rider_verdicts
from orchestrator.plan_text_drift import PlanTextDriftSite, find_plan_text_drift
from orchestrator.riders import RiderCarriesUnsettled
from orchestrator.workflow import WorkflowOutcome

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]

#: Two riders outside the scene's held pool, so no offer of the same dispatch is about them.
RIDER, OTHER = 8598, 8599


def host_step(status: str = 'done') -> dict[str, Any]:
    return {'id': 'step-1', 'type': 'impl', 'description': 'd', 'status': status, 'commit': None}


def rider_step(rider: int, status: str) -> dict[str, Any]:
    return {**host_step(status), 'id': f'rider-{rider}', 'rider_id': rider}


def accepted(rider: int, *added_files: str) -> dict[str, Any]:
    return RiderVerdict(
        rider_id=rider, verdict=RiderVerdictKind.ACCEPT, step_ids=(f'rider-{rider}',), added_files=added_files,
        merged_keys=(f'k{rider}',), authority=RiderAuthority.ARCHITECT,
    ).to_dict()


async def _scene(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    carried: dict[int, tuple[str, ...]],
    touched: Sequence[str] = (A, B),
    plan: dict[str, Any],
    **scene: Any,
) -> RiderPlanScene:
    """A host whose store carries *carried*, whose branch touched *touched*, and whose stamped plan is *plan*'s."""
    f = make_scene(
        tmp_path, monkeypatch, **{'revalidation_skip_enabled': True, 'lock_depth': PACKAGE_DEPTH, **scene},
    )
    f.carries.files.update(carried)
    f.wf.task['details'] = f.carries.details
    f.wf.task['metadata']['followup_items'] = [item_of(rider).model_dump(mode='json') for rider in carried]
    f.stage_stamped_plan(**{'_task_text_fp': f.carries.text_fp, **plan})
    await put_on_a_branch(f, tmp_path / 'repo', touched)
    return f


def _released(f: RiderPlanScene) -> list[dict[str, Any]]:
    return f.events_of(EventType.rider_released)


def _lookup() -> tuple[str, dict[str, Any]]:
    return 'find_tasks_by_metadata', {'key': 'rider_of', 'value': HOST, 'include_rows': True}


def _stamp(rider: int, *, deliverable: bool) -> tuple[str, dict[str, Any]]:
    return 'stamp_rider_deliverability', {'host_id': HOST, 'rider_id': rider, 'deliverable': deliverable}


def _release(rider: int, reason: str) -> tuple[str, dict[str, Any]]:
    return 'release_rider', {'host_id': HOST, 'rider_id': rider, 'reason': reason}


def _step_ids(plan: dict[str, Any]) -> list[str]:
    return [step['id'] for step in plan['steps']]


#: A host done with its own step, whose rider's step was never done; the rider brought file C.
UNDONE = {
    'steps': [host_step(), rider_step(RIDER, 'pending')], 'files': [A, B, C], '_riders': [accepted(RIDER, C)],
}
CARRIES_ONE = {RIDER: (A, C)}


class TestTheReviewTop:
    async def test_row_8_a_rider_with_every_step_done_is_stamped_and_stays(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        plan = {'steps': [host_step(), rider_step(RIDER, 'done')], '_riders': [accepted(RIDER)]}
        f = await _scene(tmp_path, monkeypatch, carried={RIDER: (A,)}, plan=plan)

        assert await reviewed(f, monkeypatch) is WorkflowOutcome.DONE

        assert f.carry_calls() == [_lookup(), _stamp(RIDER, deliverable=True)]
        assert _step_ids(f.plan()) == ['step-1', f'rider-{RIDER}']
        assert [verdict.rider_id for verdict in rider_verdicts(f.plan())] == [RIDER]
        assert _released(f) == []

    async def test_row_9_an_undone_rider_is_released_and_then_leaves_the_plan(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        plan = UNDONE | {'files': [A, B, C, D], '_riders': [accepted(RIDER, C, D)]}
        f = await _scene(tmp_path, monkeypatch, carried={RIDER: (A, C, D)}, plan=plan, touched=(A, B, D))
        plans_at_release: list[dict[str, Any]] = []

        def release(arguments: dict[str, Any]) -> dict[str, Any]:
            plans_at_release.append(f.plan())
            return f.carries.release(arguments)

        f.scheduler.dispatch_tool_replies['release_rider'] = release

        assert await reviewed(f, monkeypatch) is WorkflowOutcome.DONE

        [carrying] = plans_at_release
        assert _step_ids(carrying) == ['step-1', f'rider-{RIDER}']
        assert [verdict.rider_id for verdict in rider_verdicts(carrying)] == [RIDER]
        assert carrying['files'] == [A, B, C, D]
        assert _step_ids(f.plan()) == ['step-1']
        assert rider_verdicts(f.plan()) == ()
        assert f.plan()['files'] == [A, B, D], 'the branch touched D, so the host keeps it'
        assert f.wf.plan == f.plan()
        assert f.carry_calls() == [_lookup(), _release(RIDER, 'steps_undone')]
        assert _released(f) == [{'host': HOST, 'rider': RIDER, 'reason': 'steps_undone'}]
        assert {row['phase'] for row in f.rows(EventType.rider_released)} == {'review'}

    async def test_an_unreadable_branch_history_costs_the_plan_no_file(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, carried=CARRIES_ONE, plan=UNDONE)
        monkeypatch.setattr(f.wf, '_own_work_base', AsyncMock(return_value='0' * 40))

        assert await reviewed(f, monkeypatch) is WorkflowOutcome.DONE

        assert _step_ids(f.plan()) == ['step-1']
        assert f.plan()['files'] == [A, B, C]
        assert [row['rider'] for row in _released(f)] == [RIDER]

    async def test_row_10c_a_carry_the_plan_has_no_record_of_is_released(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, carried={RIDER: (A,)}, plan={'steps': [host_step()]})

        assert await reviewed(f, monkeypatch) is WorkflowOutcome.DONE

        assert f.carry_calls('release_rider') == [_release(RIDER, 'records_lost')]
        assert _released(f) == [{'host': HOST, 'rider': RIDER, 'reason': 'records_lost'}]

    async def test_a_release_the_store_did_not_make_writes_no_row(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, carried=CARRIES_ONE, plan=UNDONE)

        def released_meanwhile(arguments: dict[str, Any]) -> dict[str, Any]:
            f.carries.files.clear()
            return f.carries.release(arguments)

        f.scheduler.dispatch_tool_replies['release_rider'] = released_meanwhile

        assert await reviewed(f, monkeypatch) is WorkflowOutcome.DONE

        assert _step_ids(f.plan()) == ['step-1']
        assert _released(f) == []

    async def test_a_host_carrying_nothing_makes_one_store_call(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, carried={}, plan={'steps': [host_step()]})
        before = f.plan()

        assert await reviewed(f, monkeypatch) is WorkflowOutcome.DONE

        assert f.carry_calls() == [_lookup()]
        assert f.plan()['steps'] == before['steps']
        assert f.plan()['files'] == before['files']

    async def test_riders_switched_off_still_end_the_carries_there_are(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(
            tmp_path, monkeypatch, carried=CARRIES_ONE, plan=UNDONE, riders=RidersConfig(enabled=False),
        )

        assert await reviewed(f, monkeypatch) is WorkflowOutcome.DONE

        assert f.carry_calls('release_rider') == [_release(RIDER, 'steps_undone')]

    async def test_a_host_whose_id_is_no_integer_asks_the_store_nothing(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Every eval cell is one, and its stub session raises on a tool it does not know."""
        f = await _scene(tmp_path, monkeypatch, carried=CARRIES_ONE, plan=UNDONE)
        f.wf.task_id = 'df_task_12'

        assert await reviewed(f, monkeypatch) is WorkflowOutcome.DONE

        assert f.carry_calls() == []
        assert _step_ids(f.plan()) == ['step-1', f'rider-{RIDER}']


class TestTheReleasedHost:
    async def test_the_task_copy_takes_the_new_details_and_items(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        plan = UNDONE | {
            'steps': [*UNDONE['steps'], rider_step(OTHER, 'done')], '_riders': [accepted(RIDER, C), accepted(OTHER)],
        }
        f = await _scene(tmp_path, monkeypatch, carried=CARRIES_ONE | {OTHER: (A,)}, plan=plan)

        await reviewed(f, monkeypatch)

        assert f.wf.task['details'] == f'Riders: [{OTHER}]'
        assert f.wf.task['metadata']['followup_items'] == [item_of(OTHER).model_dump(mode='json')]

    async def test_the_last_items_leave_the_task_copy_with_their_rider(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, carried=CARRIES_ONE, plan=UNDONE)

        await reviewed(f, monkeypatch)

        assert f.wf.task['details'] == ''
        assert 'followup_items' not in f.wf.task['metadata']

    async def test_a_plan_written_for_the_text_before_the_releases_follows_them(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        plan = UNDONE | {
            'steps': [*UNDONE['steps'], rider_step(OTHER, 'pending')], '_riders': [accepted(RIDER, C), accepted(OTHER)],
        }
        f = await _scene(tmp_path, monkeypatch, carried=CARRIES_ONE | {OTHER: (A,)}, plan=plan)

        await reviewed(f, monkeypatch)

        assert f.carries.files == {}
        assert f.plan()['_task_text_fp'] == f.wf.task['metadata']['plan_text_fp'] == f.carries.text_fp

    async def test_an_unconfirmed_plan_takes_no_stamp_and_every_release_is_made(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A raw edit in EXECUTE can leave one, and it stays unconfirmed until an architect's next pass."""
        plan = UNDONE | {
            'steps': [*UNDONE['steps'], rider_step(OTHER, 'pending')], '_riders': [accepted(RIDER, C), accepted(OTHER)],
        }
        f = await _scene(tmp_path, monkeypatch, carried=CARRIES_ONE | {OTHER: (A,)}, plan=plan)
        carried_fp = f.carries.text_fp

        async def edited() -> WorkflowOutcome:
            f.artifacts.write_plan({key: value for key, value in f.plan().items() if key != '_finalized_at'})
            return WorkflowOutcome.DONE

        await reviewed(f, monkeypatch, execute=edited)

        assert [row['rider'] for row in _released(f)] == [RIDER, OTHER]
        assert f.plan()['_task_text_fp'] == carried_fp

    async def test_an_edit_made_meanwhile_stays_visible_as_drift(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, carried=CARRIES_ONE, plan=UNDONE | {'_task_text_fp': 'tfp:older'})

        await reviewed(f, monkeypatch)

        assert f.plan()['_task_text_fp'] == 'tfp:older'


def _error_reply(_arguments: dict[str, Any]) -> dict[str, Any]:
    return mcp_tool_envelope({'error': 'store is down', 'error_type': 'TaskmasterError'})


def _unreachable(_arguments: dict[str, Any]) -> dict[str, Any]:
    raise ConnectionError('store is down')


class TestAStoreThatFails:
    """Whatever the store does, the host goes on to its review, and its plan still names a rider it could not release."""

    @pytest.mark.parametrize('fail', [_error_reply, _unreachable], ids=['error-reply', 'raises'])
    @pytest.mark.parametrize('tool', ['find_tasks_by_metadata', 'stamp_rider_deliverability', 'release_rider'])
    async def test_a_failed_call_is_logged_and_the_review_runs(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
        tool: str, fail: Callable[[dict[str, Any]], dict[str, Any]],
    ) -> None:
        plan = UNDONE | {
            'steps': [*UNDONE['steps'], rider_step(OTHER, 'done')], '_riders': [accepted(RIDER, C), accepted(OTHER)],
        }
        f = await _scene(tmp_path, monkeypatch, carried=CARRIES_ONE | {OTHER: (A,)}, plan=plan)
        f.scheduler.dispatch_tool_replies[tool] = fail

        with caplog.at_level(logging.WARNING, logger='orchestrator.workflow'):
            assert await reviewed(f, monkeypatch) is WorkflowOutcome.DONE

        assert any(tool in record.getMessage() and 'store is down' in record.getMessage() for record in caplog.records)
        released = tool == 'stamp_rider_deliverability'
        assert (f'rider-{RIDER}' in _step_ids(f.plan())) is not released
        assert (RIDER in {verdict.rider_id for verdict in rider_verdicts(f.plan())}) is not released
        assert len(_released(f)) == released

    async def test_a_failed_release_keeps_its_rider_in_the_plan_and_does_not_stop_the_next(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        plan = UNDONE | {
            'steps': [*UNDONE['steps'], rider_step(OTHER, 'pending')], '_riders': [accepted(RIDER, C), accepted(OTHER)],
        }
        f = await _scene(tmp_path, monkeypatch, carried=CARRIES_ONE | {OTHER: (A,)}, plan=plan)

        def first_fails(arguments: dict[str, Any]) -> dict[str, Any]:
            return _error_reply(arguments) if arguments['rider_id'] == RIDER else f.carries.release(arguments)

        f.scheduler.dispatch_tool_replies['release_rider'] = first_fails

        assert await reviewed(f, monkeypatch) is WorkflowOutcome.DONE

        assert [row['rider'] for row in _released(f)] == [OTHER]
        assert _step_ids(f.plan()) == ['step-1', f'rider-{RIDER}']
        assert [verdict.rider_id for verdict in rider_verdicts(f.plan())] == [RIDER]
        assert f.plan()['files'] == [A, B, C]


class TestThePlanBoundary:
    """A re-dispatch over the plan it carried riders on, before it is offered any."""

    async def test_a_rider_the_store_let_go_leaves_the_plan(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, carried={}, plan=UNDONE)

        assert await planned(f) is WorkflowOutcome.PLANNED

        assert _step_ids(f.plan()) == ['step-1']
        assert f.plan()['files'] == [A, B]
        assert rider_verdicts(f.plan()) == ()
        assert f.carry_calls() == [_lookup()]
        assert _released(f) == []
        assert [row['rider'] for row in f.offered()] == [R1, R2, R3]

    async def test_a_rider_with_steps_to_come_is_kept_and_not_deliverable(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, carried=CARRIES_ONE, plan=UNDONE)

        assert await planned(f) is WorkflowOutcome.PLANNED

        assert _step_ids(f.plan()) == ['step-1', f'rider-{RIDER}']
        assert [name for name, _arguments in f.scheduler.dispatch_tool_calls] == [
            'find_tasks_by_metadata', 'stamp_rider_deliverability', 'apply_rider_verdicts',
        ]
        assert f.carry_calls() == [_lookup(), _stamp(RIDER, deliverable=False)]

    async def test_a_release_there_is_recorded_under_plan(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, carried=CARRIES_ONE, plan=UNDONE | {'steps': [host_step('pending')]})

        assert await planned(f) is WorkflowOutcome.PLANNED

        assert _released(f) == [{'host': HOST, 'rider': RIDER, 'reason': 'step_removed'}]
        assert {row['phase'] for row in f.rows(EventType.rider_released)} == {'plan'}

    async def test_an_architects_own_plan_is_reconciled_too(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The scene's architect plans afresh, so the rider's steps and verdict are both gone."""
        f = await _scene(
            tmp_path, monkeypatch, carried=CARRIES_ONE, plan=UNDONE, revalidation_skip_enabled=False,
        )
        f.artifacts.artifact_path('plan.json').unlink()

        assert await planned(f) is WorkflowOutcome.PLANNED

        assert f.carry_calls('release_rider') == [_release(RIDER, 'records_lost')]
        assert f.scheduler.dispatch_tool_calls[-1][0] == 'apply_rider_verdicts'


BLOCKING_REVIEW = ReviewAggregation(
    has_blocking_issues=True, suggestions=[], reviews={},
    blocking_issues=[{
        'reviewer': 'reviewer_comprehensive', 'severity': 'blocking', 'location': f'{A}:1',
        'category': 'missing_edge_case', 'description': 'needs a fix',
    }],
)
#: A host whose own step and both riders' steps are done; RIDER brought file C.
BOTH_DONE = {
    'steps': [host_step(), rider_step(RIDER, 'done'), rider_step(OTHER, 'done')],
    'files': [A, B, C], '_riders': [accepted(RIDER, C), accepted(OTHER)],
}
CARRIES_BOTH = {RIDER: (C,), OTHER: (A,)}


def _done(answer: dict[str, Any]) -> None:
    assert answer['status'] == 'ok', answer


def _replanning(f: RiderPlanScene, monkeypatch: pytest.MonkeyPatch, *, keeps: Sequence[int]) -> None:
    """Script the architect of the review replan: a whole new plan, with a pending step for each of *keeps*."""
    async def architect(*_args: Any, **_kwargs: Any) -> AgentResult:
        _done(plan_tools._create_plan(f.artifacts, str(HOST), 'Host', 'replanned', [A, B, C]))
        _done(plan_tools._add_plan_step(f.artifacts, 'fix-1', 'impl', 'fix the finding'))
        for rider in keeps:
            _done(plan_tools._add_plan_step(f.artifacts, f'again-{rider}', 'impl', 'd', rider_id=str(rider)))
        _done(plan_tools._confirm_plan(f.artifacts))
        return ARCHITECT_SUCCESS

    f.config.review_blocker_severity_check = False
    f.briefing.build_replan_prompt = AsyncMock(return_value='REPLAN PROMPT')
    monkeypatch.setattr(f.wf, '_invoke', architect)


async def _replanned(
    f: RiderPlanScene, monkeypatch: pytest.MonkeyPatch, *, keeps: Sequence[int],
) -> dict[str, Any]:
    """The loop through a blocking review, a replan and a clean review, every step done by the second EXECUTE; the replanned plan."""
    _replanning(f, monkeypatch, keeps=keeps)
    executes: list[dict[str, Any]] = []

    async def execute() -> WorkflowOutcome:
        executes.append(f.plan())
        for step in f.artifacts.get_pending_steps():
            f.artifacts.update_step_status(step['id'], 'done', 'c0ffee1')
        return WorkflowOutcome.DONE

    outcome = await reviewed(f, monkeypatch, execute=execute, reviews=(BLOCKING_REVIEW, CLEAN_REVIEW))
    assert outcome is WorkflowOutcome.DONE
    _first, replanned = executes
    return replanned


class TestAReviewReplan:
    async def test_row_10r_a_rider_the_replan_drops_is_released_and_the_others_stay(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, carried=CARRIES_BOTH, plan=BOTH_DONE, touched=(A, B))

        replanned = await _replanned(f, monkeypatch, keeps=[OTHER])

        assert _released(f) == [{'host': HOST, 'rider': RIDER, 'reason': 'step_removed'}]
        assert [verdict.rider_id for verdict in rider_verdicts(replanned)] == [OTHER]
        assert _step_ids(replanned) == ['fix-1', f'again-{OTHER}']

    async def test_a_rider_with_a_new_step_loses_its_stamp_until_the_step_is_done(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, carried={RIDER: (C,)}, plan=BOTH_DONE | {
            'steps': BOTH_DONE['steps'][:2], '_riders': [accepted(RIDER, C)],
        })

        await _replanned(f, monkeypatch, keeps=[RIDER])

        assert f.carry_calls('stamp_rider_deliverability') == [
            _stamp(RIDER, deliverable=True), _stamp(RIDER, deliverable=False), _stamp(RIDER, deliverable=True),
        ]
        assert _released(f) == []

    async def test_the_replanned_plan_is_written_for_the_text_the_release_left(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, carried=CARRIES_BOTH, plan=BOTH_DONE)

        replanned = await _replanned(f, monkeypatch, keeps=[OTHER])

        assert replanned['_task_text_fp'] == f.carries.text_fp
        assert f.wf.task['details'] == f'Riders: [{OTHER}]'
        f.config.plan_text_fp_gate_enabled = True
        plan = f.artifacts.read_plan_model()
        assert plan is not None
        assert find_plan_text_drift(plan, f.wf.task, site=PlanTextDriftSite.REVALIDATION) is None

    async def test_the_scope_that_follows_is_the_plans_after_the_release(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, carried=CARRIES_BOTH, plan=BOTH_DONE, touched=(A, B))

        replanned = await _replanned(f, monkeypatch, keeps=[OTHER])

        assert replanned['files'] == [A, B]
        [persisted] = [
            metadata['files'] for _task, metadata in f.scheduler.update_task_calls
            if isinstance(metadata, dict) and 'files' in metadata
        ]
        assert persisted == [A, B]


def _narrowing(f: RiderPlanScene, monkeypatch: pytest.MonkeyPatch, *, succeeds: bool) -> AsyncMock:
    """Script the merge gate's narrowing architect to drop file C; the ``_mark_blocked`` spy the gate reports to."""
    async def architect(*_args: Any, **_kwargs: Any) -> AgentResult:
        _done(plan_tools._drop_plan_file(f.artifacts, C, 'nothing on the branch needs it'))
        return AgentResult(success=succeeds, output='')

    f.briefing.build_plan_tightening_prompt = AsyncMock(return_value='NARROWING PROMPT')
    monkeypatch.setattr(f.wf, '_invoke', architect)
    blocked = AsyncMock(return_value=WorkflowOutcome.BLOCKED)
    monkeypatch.setattr(f.wf, '_mark_blocked', blocked)
    return blocked


#: The branch touched A and B, so the gate flags only C, which RIDER brought, and passes the narrowed plan.
ONLY_THE_RIDERS_FILE_UNTOUCHED = {'touched': (A, B), 'carried': CARRIES_BOTH, 'plan': BOTH_DONE}
#: The branch touched A alone, so the gate flags B, the host's own, and C, which RIDER brought.
UNTOUCHED_BY_THE_BRANCH = {'touched': (A,), 'carried': CARRIES_BOTH, 'plan': BOTH_DONE}


class TestAMergeGateNarrowing:
    async def test_row_10_a_rider_whose_only_file_goes_is_released(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, **UNTOUCHED_BY_THE_BRANCH)
        blocked = _narrowing(f, monkeypatch, succeeds=True)

        assert await submitted(f) is WorkflowOutcome.BLOCKED

        assert _released(f) == [{'host': HOST, 'rider': RIDER, 'reason': 'file_dropped'}]
        assert {row['phase'] for row in f.rows(EventType.rider_released)} == {'merge'}
        assert [verdict.rider_id for verdict in rider_verdicts(f.plan())] == [OTHER]
        assert f.wf.plan['files'] == f.plan()['files'] == [A, B]
        [refusal] = blocked.await_args_list
        reason = refusal.args[0]
        assert B in reason
        assert C not in reason

    async def test_a_declined_narrowing_leaves_every_carry_alone(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, **UNTOUCHED_BY_THE_BRANCH)
        _narrowing(f, monkeypatch, succeeds=False)

        assert await submitted(f) is WorkflowOutcome.BLOCKED

        assert f.carry_calls() == []
        assert f.plan()['files'] == [A, B, C]

    @pytest.mark.parametrize('fail', [_error_reply, _unreachable], ids=['error-reply', 'raises'])
    @pytest.mark.parametrize('tool', [
        pytest.param('find_tasks_by_metadata', marks=pytest.mark.defect('review:8440:e6b48dbdb260')),
        pytest.param('release_rider', marks=pytest.mark.defect('review:8440:e6b48dbdb260')),
        'stamp_rider_deliverability',
    ])
    async def test_a_call_the_store_keeps_failing_holds_the_branch_back(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        tool: str, fail: Callable[[dict[str, Any]], dict[str, Any]],
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, **ONLY_THE_RIDERS_FILE_UNTOUCHED)
        _narrowing(f, monkeypatch, succeeds=True)
        f.scheduler.dispatch_tool_replies[tool] = fail

        with pytest.raises(RiderCarriesUnsettled):
            await submitted(f)

        assert f.wf.merge_queue.mock_calls == []
