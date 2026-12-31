"""A host's carries against its plan: what ends one, and what stays (plans/followup-riders-prd.md §4.5).

``TaskWorkflow`` over ``_rider_plan_scene.py`` at the points where a carry is judged: the review top,
through ``_execute_verify_review_loop`` with EXECUTE and VERIFY stubbed, and the plan boundary, through
``_plan``. The host's branch is a real one, so which files it touched is git's answer. Sketch rows 8, 9
and 10c, orchestrator half.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _git import run
from _git_fixtures import seed_repo
from _rider_plan_scene import HOST, A, B, C, RiderPlanScene, item_of, make_scene
from shared.rider_ledger import RiderVerdictKind

from orchestrator.artifacts import ReviewAggregation
from orchestrator.config import RidersConfig
from orchestrator.event_store import EventType
from orchestrator.plan_riders import RiderAuthority, RiderVerdict, rider_verdicts
from orchestrator.workflow import WorkflowOutcome

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]

#: Two riders outside the scene's held pool, so no offer of the same dispatch is about them.
RIDER, OTHER = 8598, 8599
D = 'pkg/src/pkg/d.py'
CLEAN_REVIEW = ReviewAggregation(has_blocking_issues=False, blocking_issues=[], suggestions=[], reviews={})


def host_step(status: str = 'done') -> dict[str, Any]:
    return {'id': 'step-1', 'type': 'impl', 'description': 'd', 'status': status, 'commit': None}


def rider_step(rider: int, status: str) -> dict[str, Any]:
    return {**host_step(status), 'id': f'rider-{rider}', 'rider_id': rider}


def accepted(rider: int, *added_files: str) -> dict[str, Any]:
    return RiderVerdict(
        rider_id=rider, verdict=RiderVerdictKind.ACCEPT, step_ids=(f'rider-{rider}',), added_files=added_files,
        merged_keys=(f'k{rider}',), authority=RiderAuthority.ARCHITECT,
    ).to_dict()


async def _branch_touching(repo: Path, files: Sequence[str]) -> None:
    """A branch off ``main`` in *repo* whose one commit writes *files*."""
    seed_repo(repo)
    for path in files:
        (repo / path).parent.mkdir(parents=True, exist_ok=True)
        (repo / path).write_text('# touched\n')
    for command in (['checkout', '-q', '-b', f'task/{HOST}'], ['add', '-A'], ['commit', '-q', '-m', 'work']):
        rc, _out, err = await run(['git', *command], cwd=repo)
        assert rc == 0, err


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
    f = make_scene(tmp_path, monkeypatch, **{'revalidation_skip_enabled': True, **scene})
    f.carries.files.update(carried)
    f.wf.task['details'] = f.carries.details
    f.wf.task['metadata']['followup_items'] = [item_of(rider).model_dump(mode='json') for rider in carried]
    f.stage_stamped_plan(_task_text_fp=f.carries.text_fp, **plan)
    repo = tmp_path / 'repo'
    await _branch_touching(repo, touched)
    f.wf.worktree = f.wf.git_ops.project_root = repo
    f.wf.git_ops.own_delta_cut = AsyncMock(return_value=None)
    return f


async def _reviewed(f: RiderPlanScene, monkeypatch: pytest.MonkeyPatch) -> WorkflowOutcome:
    """Run the host's loop from an EXECUTE and a VERIFY that succeed at once to a clean review."""
    f.wf.plan = f.artifacts.stamp_plan_provenance(f.wf.session_id).to_json()
    f.wf.git_ops.get_head_tree_hash = AsyncMock(return_value='tree')
    for name, value in (
        ('_execute_iterations', WorkflowOutcome.DONE), ('_verify_debugfix_loop', WorkflowOutcome.DONE),
        ('_review', CLEAN_REVIEW), ('_write_suggestions_to_memory', None),
    ):
        monkeypatch.setattr(f.wf, name, AsyncMock(return_value=value))
    return await f.wf._execute_verify_review_loop()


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

        assert await _reviewed(f, monkeypatch) is WorkflowOutcome.DONE

        assert f.carry_calls() == [_lookup(), _stamp(RIDER, deliverable=True)]
        assert _step_ids(f.plan()) == ['step-1', f'rider-{RIDER}']
        assert [verdict.rider_id for verdict in rider_verdicts(f.plan())] == [RIDER]
        assert _released(f) == []

    async def test_row_9_an_undone_rider_leaves_the_plan_and_is_then_released(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        plan = UNDONE | {'files': [A, B, C, D], '_riders': [accepted(RIDER, C, D)]}
        f = await _scene(tmp_path, monkeypatch, carried={RIDER: (A, C, D)}, plan=plan, touched=(A, B, D))
        plans_at_release: list[dict[str, Any]] = []

        def release(arguments: dict[str, Any]) -> dict[str, Any]:
            plans_at_release.append(f.plan())
            return f.carries.release(arguments)

        f.scheduler.dispatch_tool_replies['release_rider'] = release

        assert await _reviewed(f, monkeypatch) is WorkflowOutcome.DONE

        [left] = plans_at_release
        assert _step_ids(left) == ['step-1']
        assert rider_verdicts(left) == ()
        assert left['files'] == [A, B, D], 'the branch touched D, so the host keeps it'
        assert f.wf.plan == f.plan()
        assert f.carry_calls() == [_lookup(), _release(RIDER, 'steps_undone')]
        assert _released(f) == [{'host': HOST, 'rider': RIDER, 'reason': 'steps_undone'}]
        assert {row['phase'] for row in f.rows(EventType.rider_released)} == {'review'}

    async def test_an_unreadable_branch_history_costs_the_plan_no_file(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, carried=CARRIES_ONE, plan=UNDONE)
        monkeypatch.setattr(f.wf, '_own_work_base', AsyncMock(return_value='0' * 40))

        assert await _reviewed(f, monkeypatch) is WorkflowOutcome.DONE

        assert _step_ids(f.plan()) == ['step-1']
        assert f.plan()['files'] == [A, B, C]
        assert [row['rider'] for row in _released(f)] == [RIDER]

    async def test_row_10c_a_carry_the_plan_has_no_record_of_is_released(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, carried={RIDER: (A,)}, plan={'steps': [host_step()]})

        assert await _reviewed(f, monkeypatch) is WorkflowOutcome.DONE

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

        assert await _reviewed(f, monkeypatch) is WorkflowOutcome.DONE

        assert _step_ids(f.plan()) == ['step-1']
        assert _released(f) == []

    async def test_a_host_carrying_nothing_makes_one_store_call(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, carried={}, plan={'steps': [host_step()]})
        before = f.plan()

        assert await _reviewed(f, monkeypatch) is WorkflowOutcome.DONE

        assert f.carry_calls() == [_lookup()]
        assert f.plan()['steps'] == before['steps']
        assert f.plan()['files'] == before['files']

    async def test_riders_switched_off_still_end_the_carries_there_are(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(
            tmp_path, monkeypatch, carried=CARRIES_ONE, plan=UNDONE, riders=RidersConfig(enabled=False),
        )

        assert await _reviewed(f, monkeypatch) is WorkflowOutcome.DONE

        assert f.carry_calls('release_rider') == [_release(RIDER, 'steps_undone')]

    async def test_a_host_whose_id_is_no_integer_asks_the_store_nothing(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Every eval cell is one, and its stub session raises on a tool it does not know."""
        f = await _scene(tmp_path, monkeypatch, carried=CARRIES_ONE, plan=UNDONE)
        f.wf.task_id = 'df_task_12'

        assert await _reviewed(f, monkeypatch) is WorkflowOutcome.DONE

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

        await _reviewed(f, monkeypatch)

        assert f.wf.task['details'] == f'Riders: [{OTHER}]'
        assert f.wf.task['metadata']['followup_items'] == [item_of(OTHER).model_dump(mode='json')]

    async def test_the_last_items_leave_the_task_copy_with_their_rider(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, carried=CARRIES_ONE, plan=UNDONE)

        await _reviewed(f, monkeypatch)

        assert f.wf.task['details'] == ''
        assert 'followup_items' not in f.wf.task['metadata']

    async def test_a_plan_written_for_the_text_before_the_releases_follows_them(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        plan = UNDONE | {
            'steps': [*UNDONE['steps'], rider_step(OTHER, 'pending')], '_riders': [accepted(RIDER, C), accepted(OTHER)],
        }
        f = await _scene(tmp_path, monkeypatch, carried=CARRIES_ONE | {OTHER: (A,)}, plan=plan)

        await _reviewed(f, monkeypatch)

        assert f.carries.files == {}
        assert f.plan()['_task_text_fp'] == f.wf.task['metadata']['plan_text_fp'] == f.carries.text_fp

    async def test_an_edit_made_meanwhile_stays_visible_as_drift(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, carried=CARRIES_ONE, plan=UNDONE | {'_task_text_fp': 'tfp:older'})

        await _reviewed(f, monkeypatch)

        assert f.plan()['_task_text_fp'] == 'tfp:older'


def _error_reply(_arguments: dict[str, Any]) -> dict[str, Any]:
    return {'jsonrpc': '2.0', 'id': 1, 'error': {'code': -32000, 'message': 'store is down'}}


def _unreachable(_arguments: dict[str, Any]) -> dict[str, Any]:
    raise ConnectionError('store is down')


class TestAStoreThatFails:
    """Whatever the store does, the host goes on to its review; a later reconcile or the sweep repairs the carry."""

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
            assert await _reviewed(f, monkeypatch) is WorkflowOutcome.DONE

        assert any(tool in record.getMessage() and 'store is down' in record.getMessage() for record in caplog.records)
        lookup_failed = tool == 'find_tasks_by_metadata'
        assert (f'rider-{RIDER}' in _step_ids(f.plan())) is lookup_failed
        assert len(_released(f)) == (tool == 'stamp_rider_deliverability')

    async def test_one_failed_release_does_not_stop_the_next(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        plan = UNDONE | {
            'steps': [*UNDONE['steps'], rider_step(OTHER, 'pending')], '_riders': [accepted(RIDER, C), accepted(OTHER)],
        }
        f = await _scene(tmp_path, monkeypatch, carried=CARRIES_ONE | {OTHER: (A,)}, plan=plan)

        def first_fails(arguments: dict[str, Any]) -> dict[str, Any]:
            return _error_reply(arguments) if arguments['rider_id'] == RIDER else f.carries.release(arguments)

        f.scheduler.dispatch_tool_replies['release_rider'] = first_fails

        assert await _reviewed(f, monkeypatch) is WorkflowOutcome.DONE

        assert [row['rider'] for row in _released(f)] == [OTHER]


class TestThePlanBoundary:
    """A re-dispatch over the plan it carried riders on, before it is offered any."""

    async def test_a_rider_the_store_let_go_leaves_the_plan(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, carried={}, plan=UNDONE)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert _step_ids(f.plan()) == ['step-1']
        assert f.plan()['files'] == [A, B]
        assert rider_verdicts(f.plan()) == ()
        assert f.carry_calls() == [_lookup()]
        assert _released(f) == []
        assert len(f.offered()) == 2

    async def test_a_rider_with_steps_to_come_is_kept_and_not_deliverable(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, carried=CARRIES_ONE, plan=UNDONE)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert _step_ids(f.plan()) == ['step-1', f'rider-{RIDER}']
        assert [name for name, _arguments in f.scheduler.dispatch_tool_calls] == [
            'find_tasks_by_metadata', 'stamp_rider_deliverability', 'apply_rider_verdicts',
        ]
        assert f.carry_calls() == [_lookup(), _stamp(RIDER, deliverable=False)]

    async def test_a_release_there_is_recorded_under_plan(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = await _scene(tmp_path, monkeypatch, carried=CARRIES_ONE, plan=UNDONE | {'steps': [host_step('pending')]})

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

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

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.carry_calls('release_rider') == [_release(RIDER, 'records_lost')]
        assert f.scheduler.dispatch_tool_calls[-1][0] == 'apply_rider_verdicts'
