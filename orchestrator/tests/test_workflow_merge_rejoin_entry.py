"""A stamped restart rejoin sends its task's own workflow straight to the merge phase.

``workflow.py::TaskWorkflow._resume_rejoin_if_stamped`` reads the
``merge_rejoin`` stamp a recovered merge request left (plans/one-merge-request-per-task-prd.md
D18).  With the work and its plan present it consumes the stamp and enters the merge
phase; otherwise it consumes the stamp and runs the full pipeline, naming why.
"""

from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _rejoin_workflow_rig import RejoinWorkflowRig
from _workflow_helpers import _init_git_repo
from escalation.models import Escalation
from shared.merge_rejoin_record import (
    MERGE_REJOIN_METADATA_KEY,
    MergeRejoinRecord,
    RejoinKind,
    RejoinStamp,
)

from orchestrator import rejoin_wait
from orchestrator.merge_rejoin import FallThroughCause, RejoinStep
from orchestrator.requeue_cause import RequeueCause
from orchestrator.task_write import MetadataWriteFailed
from orchestrator.workflow import WorkflowOutcome

pytestmark = pytest.mark.medium

PLAN_FILES = ['pkg/src/pkg/mod.py']
REQUEST_ID = 'mr-0123abcd'
NO_TIP = object()


def _git(worktree: Path, *args: str) -> str:
    return subprocess.run(
        ['git', *args], cwd=worktree, capture_output=True, text=True, check=True,
    ).stdout.strip()


def _orphaned_commit(worktree: Path) -> str:
    """A commit the worktree once had and no longer contains."""
    (worktree / 'lost.txt').write_text('lost\n')
    _git(worktree, 'add', 'lost.txt')
    _git(worktree, 'commit', '-q', '-m', 'lost work')
    lost = _git(worktree, 'rev-parse', 'HEAD')
    _git(worktree, 'reset', '-q', '--hard', 'HEAD~1')
    return lost


def _stamp(tip: str | None) -> RejoinStamp:
    return RejoinStamp(
        request_id=REQUEST_ID,
        outcome_kind=RejoinKind.CONTENT_CONFLICT,
        reason='conflict with main',
        tip=tip,
        stamped_at='2026-12-09T10:00:00+00:00',
        files=tuple(PLAN_FILES),
    )


class _Scene(RejoinWorkflowRig):
    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        worktree = tmp_path / 'wt'
        _init_git_repo(worktree)
        super().__init__(
            worktree=worktree, project_root=tmp_path / 'proj',
            escalations_dir=tmp_path / 'escalations', monkeypatch=monkeypatch,
            task_files=PLAN_FILES,
        )

    def refuse_the_stamp_consume(self, refusal: str) -> None:
        """The store does not land a ``merge_rejoin`` write: it refuses it, or it is unreachable."""
        async def _update_task(task_id: str, metadata: dict | None = None, **kwargs: Any) -> None:
            if isinstance(metadata, dict) and set(metadata) == {MERGE_REJOIN_METADATA_KEY}:
                if refusal == 'raises':
                    raise MetadataWriteFailed.unreachable(task_id, ConnectionError('task store unreachable'))
                raise MetadataWriteFailed.refused(
                    task_id, {'error': 'refused', 'error_type': 'LockCharterViolation'},
                )
        self.f.update_task.side_effect = _update_task

    def stamped(self, *, tip: object = None, plan_files: list[str] | None = PLAN_FILES,
                **metadata: Any) -> None:
        stamp_tip = None if tip is NO_TIP else (self.head if tip is None else tip)
        assert stamp_tip is None or isinstance(stamp_tip, str)
        record = MergeRejoinRecord(count=1, stamp=_stamp(stamp_tip))
        self.stamped_record = record.to_metadata()
        self.wf.task['metadata'] = {
            'files': list(PLAN_FILES),
            MERGE_REJOIN_METADATA_KEY: record.to_metadata(),
            **metadata,
        }
        if plan_files is not None:
            self.artifacts.write_plan({
                'task_id': self.wf.task_id, 'title': 'T', 'files': list(plan_files),
                'steps': [],
            })
        else:
            self.artifacts.artifact_path('plan.json').unlink(missing_ok=True)


def _consumed_count_one() -> dict:
    return MergeRejoinRecord(count=1).to_metadata()


@pytest.fixture
def scene(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Scene:
    return _Scene(tmp_path, monkeypatch)


@pytest.mark.asyncio
class TestAStampWithItsWorkEntersTheMergePhase:
    async def test_it_reaches_the_merge_queue_without_planning(self, scene: _Scene):
        scene.stamped(merge_retry_pending={'branch_head': 'stale', 'base_sha': 'x',
                                           'resolved_at': '2026-12-01T00:00:00+00:00'})

        outcome = await scene.run()

        assert outcome == WorkflowOutcome.DONE
        scene.plan.assert_not_called()
        assert [r.task_files for r in scene.requests] == [PLAN_FILES]
        assert [esc.summary for esc in scene.escalations.get_by_task(scene.wf.task_id)] == []

    async def test_the_stamp_is_consumed_before_the_submit_and_the_count_kept(
        self, scene: _Scene,
    ):
        scene.stamped()

        await scene.run()

        assert scene.rejoin_writes(scene.writes_before_submit) == [_consumed_count_one()]
        assert scene.wf.task['metadata'][MERGE_REJOIN_METADATA_KEY] == _consumed_count_one()

    async def test_a_merge_retry_obligation_is_cleared(self, scene: _Scene):
        scene.stamped(merge_retry_pending={'branch_head': 'stale', 'base_sha': 'x',
                                           'resolved_at': '2026-12-01T00:00:00+00:00'})

        await scene.run()

        assert 'merge_retry_pending' not in scene.wf.task['metadata']

    async def test_one_event_names_the_entry(self, scene: _Scene):
        scene.stamped()

        await scene.run()

        assert scene.rejoin_events() == [{
            'request_id': REQUEST_ID,
            'outcome_kind': RejoinKind.CONTENT_CONFLICT.value,
            'step': RejoinStep.ENTERED_MERGE_PHASE.value,
            'cause': None,
        }]


@pytest.mark.asyncio
class TestAStampWithoutItsWorkFallsThroughToTheFullPipeline:
    @pytest.mark.parametrize(('stamp_args', 'cause'), [
        pytest.param({'plan_files': None}, FallThroughCause.NO_PLAN, id='no_plan'),
        pytest.param({'plan_files': []}, FallThroughCause.PLAN_HAS_NO_FILES,
                     id='plan_has_no_files'),
        pytest.param({'tip': NO_TIP}, FallThroughCause.TIP_UNRECORDED, id='no_tip'),
        pytest.param({'tip': 'orphaned'}, FallThroughCause.WORK_MISSING,
                     id='tip_not_in_head'),
        pytest.param({'tip': 'f' * 40}, FallThroughCause.WORK_UNREADABLE,
                     id='tip_unreadable'),
    ])
    async def test_it_plans_and_names_the_cause(
        self, scene: _Scene, stamp_args: dict, cause: FallThroughCause,
    ):
        if stamp_args.get('tip') == 'orphaned':
            stamp_args = {**stamp_args, 'tip': _orphaned_commit(scene.worktree)}
        scene.stamped(
            merge_retry_pending={'branch_head': scene.head, 'base_sha': 'x',
                                 'resolved_at': '2026-12-01T00:00:00+00:00'},
            **stamp_args,
        )

        await scene.run()

        scene.plan.assert_awaited_once()
        assert scene.requests == []
        assert scene.rejoin_writes() == [_consumed_count_one()]
        assert scene.wf.task['metadata'][MERGE_REJOIN_METADATA_KEY] == _consumed_count_one()
        assert 'merge_retry_pending' not in scene.wf.task['metadata']
        assert scene.rejoin_events() == [{
            'request_id': REQUEST_ID,
            'outcome_kind': RejoinKind.CONTENT_CONFLICT.value,
            'step': RejoinStep.FELL_THROUGH.value,
            'cause': cause.value,
        }]


@pytest.mark.asyncio
async def test_a_malformed_record_takes_the_normal_path(scene: _Scene):
    scene.stamped()
    scene.wf.task['metadata'][MERGE_REJOIN_METADATA_KEY] = {'count': 'many', 'stamp': 'torn'}

    outcome = await scene.run()

    assert outcome == WorkflowOutcome.DONE
    scene.plan.assert_awaited_once()
    assert scene.requests == []
    assert scene.rejoin_writes() == []
    assert scene.rejoin_events() == []


@pytest.mark.asyncio
async def test_a_stamped_train_member_parks_instead_of_submitting(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch,
):
    scene.stamped(train={'id': 'train-1', 'order': 0, 'members': [scene.wf.task_id, '51']})
    enter_merge_deferred = AsyncMock(return_value=WorkflowOutcome.MERGE_DEFERRED)
    monkeypatch.setattr(scene.wf, '_enter_merge_deferred', enter_merge_deferred)

    outcome = await scene.run()

    assert outcome == WorkflowOutcome.MERGE_DEFERRED
    enter_merge_deferred.assert_awaited_once()
    scene.plan.assert_not_called()
    assert scene.requests == []


@pytest.mark.asyncio
class TestNoStampLeavesTheMergeRetryFastPathAlone:
    @pytest.mark.parametrize('record', [
        pytest.param(None, id='record_absent'),
        pytest.param(MergeRejoinRecord(count=1), id='stamp_consumed'),
    ])
    async def test_a_matching_merge_retry_obligation_takes_its_own_fast_path(
        self, scene: _Scene, record: MergeRejoinRecord | None,
    ):
        scene.artifacts.write_plan({
            'task_id': scene.wf.task_id, 'title': 'T', 'files': list(PLAN_FILES), 'steps': [],
        })
        scene.wf.task['metadata'] = {
            'files': list(PLAN_FILES),
            'merge_retry_pending': {'branch_head': scene.head, 'base_sha': 'x',
                                    'resolved_at': '2026-12-01T00:00:00+00:00'},
            **({} if record is None else {MERGE_REJOIN_METADATA_KEY: record.to_metadata()}),
        }

        outcome = await scene.run()

        assert outcome == WorkflowOutcome.DONE
        scene.plan.assert_not_called()
        assert [r.task_files for r in scene.requests] == [PLAN_FILES]
        assert scene.rejoin_writes() == []
        assert scene.rejoin_events() == []


STAMP_UNCONSUMED = 'review:10216:dd839bcef94d'
REFUSALS = [pytest.param('refused', id='write_refused'),
            pytest.param('raises', id='write_raises')]


@pytest.mark.asyncio
@pytest.mark.defect(STAMP_UNCONSUMED)
class TestAStampWhoseConsumeDoesNotLandRequeuesTheTask:
    @pytest.mark.parametrize('refusal', REFUSALS)
    @pytest.mark.parametrize('stamp_args', [
        pytest.param({}, id='would_enter_merge_phase'),
        pytest.param({'plan_files': None}, id='would_fall_through'),
    ])
    async def test_it_neither_plans_nor_merges(
        self, scene: _Scene, refusal: str, stamp_args: dict,
    ):
        scene.stamped(**stamp_args)
        scene.refuse_the_stamp_consume(refusal)

        outcome = await scene.run()

        assert outcome == WorkflowOutcome.REQUEUED
        assert scene.report.requeue_cause is RequeueCause.REJOIN_STAMP_UNCONSUMED
        scene.plan.assert_not_called()
        scene.merge_and_finalise.assert_not_called()
        assert scene.requests == []

    @pytest.mark.parametrize('refusal', REFUSALS)
    @pytest.mark.parametrize('stamp_args', [
        pytest.param({}, id='would_enter_merge_phase'),
        pytest.param({'plan_files': None}, id='would_fall_through'),
    ])
    async def test_the_row_is_pending_and_keeps_its_stamp(
        self, scene: _Scene, refusal: str, stamp_args: dict,
    ):
        scene.stamped(**stamp_args)
        scene.refuse_the_stamp_consume(refusal)

        await scene.run()

        assert scene.f.set_task_status.await_args_list[-1].args == (scene.wf.task_id, 'pending')
        assert scene.wf.task['metadata'][MERGE_REJOIN_METADATA_KEY] == scene.stamped_record
        assert scene.rejoin_events() == []

    async def test_a_stamp_that_outlived_its_rejoin_does_not_skip_review(self, scene: _Scene):
        scene.stamped(plan_files=None)
        scene.refuse_the_stamp_consume('refused')

        first = await scene.run()

        assert first == WorkflowOutcome.REQUEUED
        scene.plan.assert_not_called()

        scene.redispatch()
        second = await scene.run()

        assert second == WorkflowOutcome.DONE
        scene.plan.assert_awaited_once()
        scene.merge_and_finalise.assert_not_called()
        assert scene.rejoin_writes() == [_consumed_count_one()]
        assert [event['step'] for event in scene.rejoin_events()] == [
            RejoinStep.FELL_THROUGH.value,
        ]


def _wait_alarm(scene: _Scene) -> Escalation:
    """The L1 ``RejoinWaitPass`` files for a stamp left waiting."""
    esc = Escalation(
        id=scene.escalations.make_id(scene.wf.task_id), task_id=scene.wf.task_id,
        agent_role=rejoin_wait.AGENT_ROLE, severity='blocking', category=rejoin_wait.CATEGORY,
        summary=f'Task {scene.wf.task_id} has waited 7.0h to rejoin its merge phase',
        detail='', suggested_action='investigate_and_retry', level=1,
    )
    scene.escalations.submit(esc)
    return esc


def _status(scene: _Scene, esc: Escalation) -> str | None:
    record = scene.escalations.get(esc.id)
    return None if record is None else record.status


@pytest.mark.asyncio
class TestTheWaitAlarmClosesWithTheStampConsume:
    @pytest.mark.parametrize('stamp_args', [
        pytest.param({}, id='merge_path'),
        pytest.param({'plan_files': None}, id='fall_through'),
    ])
    async def test_a_landed_consume_resolves_it(self, scene: _Scene, stamp_args: dict):
        scene.stamped(**stamp_args)
        alarm = _wait_alarm(scene)

        await scene.run()

        assert _status(scene, alarm) == 'resolved'

    @pytest.mark.parametrize('refusal', REFUSALS)
    async def test_a_refused_consume_leaves_it_pending(self, scene: _Scene, refusal: str):
        scene.stamped()
        scene.refuse_the_stamp_consume(refusal)
        alarm = _wait_alarm(scene)

        await scene.run()

        assert _status(scene, alarm) == 'pending'
