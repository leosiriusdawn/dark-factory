"""A host's carries against its plan: what ends one, and what stays (plans/followup-riders-prd.md §4.5).

``_rider_plan_scene.py`` driven to the points where a carry is judged: the review top and the plan
boundary. The host's branch is a real one, so which files it touched is git's answer. Sketch rows 8, 9
and 10c, orchestrator half.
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
)
from shared.rider_ledger import RiderVerdictKind

from orchestrator.config import RidersConfig
from orchestrator.event_store import EventType
from orchestrator.plan_riders import RiderAuthority, RiderVerdict, rider_verdicts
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

        assert await reviewed(f, monkeypatch) is WorkflowOutcome.DONE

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
            assert await reviewed(f, monkeypatch) is WorkflowOutcome.DONE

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

        assert await reviewed(f, monkeypatch) is WorkflowOutcome.DONE

        assert [row['rider'] for row in _released(f)] == [OTHER]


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
