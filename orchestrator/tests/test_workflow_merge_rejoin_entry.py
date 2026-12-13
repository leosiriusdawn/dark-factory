"""A stamped restart rejoin sends its task's own workflow straight to the merge phase.

``workflow.py::TaskWorkflow._resume_rejoin_if_stamped`` reads the
``merge_rejoin`` stamp a recovered merge request left (plans/one-merge-request-per-task-prd.md
D18).  With the work and its plan present it consumes the stamp and enters the merge
phase; otherwise it consumes the stamp and runs the full pipeline, naming why.
"""

from __future__ import annotations

import asyncio
import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _workflow_helpers import _Fixture, _init_git_repo, _make
from escalation.queue import EscalationQueue
from shared.merge_rejoin_record import (
    MERGE_REJOIN_METADATA_KEY,
    MergeRejoinRecord,
    RejoinKind,
    RejoinStamp,
)

from orchestrator.artifacts import TaskArtifacts
from orchestrator.event_store import EventType
from orchestrator.merge_rejoin import FallThroughCause, RejoinStep
from orchestrator.requeue_cause import RequeueCause
from orchestrator.workflow import WorkflowOutcome

pytestmark = pytest.mark.medium

PLAN_FILES = ['pkg/src/pkg/mod.py']
MERGE_SHA = 'c' * 40
REQUEST_ID = 'mr-0123abcd'
NO_TIP = object()
# A hang guard only: a correct run finishes in well under a second.
WORKFLOW_RUN_HANG_GUARD_SECS = 120.0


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


class _Scene:
    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.tmp_path = tmp_path
        self.monkeypatch = monkeypatch
        self.worktree = tmp_path / 'wt'
        _init_git_repo(self.worktree)
        self.head = _git(self.worktree, 'rev-parse', 'HEAD')
        self._dispatch()

    def redispatch(self) -> None:
        """A later dispatch of the same task: a fresh workflow over the same worktree and row."""
        metadata = dict(self.wf.task.get('metadata') or {})
        self._dispatch()
        self.wf.task['metadata'] = metadata

    def _dispatch(self) -> None:
        tmp_path, monkeypatch = self.tmp_path, self.monkeypatch
        self.f: _Fixture = _make(
            worktree=self.worktree, project_root=tmp_path / 'proj', branch_on_main=False,
        )
        wf = self.f.wf
        wf.worktree = None
        wf.git_ops.create_worktree = AsyncMock(return_value=SimpleNamespace(
            path=self.worktree, reify_debug_port=None, base_commit=self.head,
        ))
        monkeypatch.setattr(wf, '_sync_worktree_venvs', AsyncMock())
        self.artifacts = TaskArtifacts.for_task(self.worktree, wf.task_id)
        self.artifacts.init(wf.task_id, 'T', 'd', base_commit=self.head)
        wf.escalation_queue = self.escalations = EscalationQueue(tmp_path / 'escalations')
        wf.event_store = self.event_store = MagicMock()
        wf.config.unblock_auto.enabled = False
        wf.config.max_merge_retries = 1
        wf.config.max_pre_merge_retries = 1
        wf.config.merge_train_former_enabled = False
        wf.config.timeouts.steward = 0.1
        wf.config.steward_completion_timeout = 0.1
        wf.scheduler.get_task = AsyncMock(side_effect=self._live_row)
        monkeypatch.setattr(wf, '_recover_if_already_merged', AsyncMock(return_value=None))
        self.plan = AsyncMock(return_value=WorkflowOutcome.DONE)
        monkeypatch.setattr(wf, '_plan', self.plan)
        wf.git_ops.is_ancestor = AsyncMock(side_effect=self._is_ancestor)
        wf.git_ops.merge_tree_conflicts = AsyncMock(
            return_value=SimpleNamespace(clean=True, conflicted_paths=[]),
        )
        wf.git_ops.rebase_onto_main = AsyncMock(return_value=False)
        wf.git_ops.rebind_branch_to_head = AsyncMock(return_value=True)
        wf.git_ops.get_merge_commit_diff_files = AsyncMock(return_value=([], None))
        wf.git_ops.get_files_touched_in_branch = AsyncMock(return_value=(list(PLAN_FILES), None))
        wf.git_ops.merge_base_with_main = AsyncMock(return_value=None)
        wf.git_ops.branch_tip_if_no_commits_beyond = AsyncMock(return_value=None)
        wf.git_ops.release_lane_for_terminal_task = AsyncMock()
        wf.merge_queue = self.merge_queue = asyncio.Queue()
        self.merge_and_finalise = AsyncMock(wraps=wf._merge_and_finalise)
        monkeypatch.setattr(wf, '_merge_and_finalise', self.merge_and_finalise)
        self.requests: list[Any] = []
        self.writes_before_submit: list[Any] = []
        self.report: Any = None

    def refuse_the_stamp_consume(self, refusal: str) -> None:
        """The store does not land a ``merge_rejoin`` write: it answers False, or raises."""
        async def _update_task(task_id: str, metadata: dict | None = None, **kwargs: Any):
            if isinstance(metadata, dict) and set(metadata) == {MERGE_REJOIN_METADATA_KEY}:
                if refusal == 'raises':
                    raise RuntimeError('task store unreachable')
                return False
            return True
        self.f.update_task.side_effect = _update_task

    @property
    def wf(self):
        return self.f.wf

    async def _live_row(self, task_id: str) -> dict:
        return {'id': task_id, 'metadata': dict(self.wf.task.get('metadata') or {})}

    async def _is_ancestor(self, ancestor: str, descendant: str) -> bool:
        return descendant == self.head and ancestor == self.head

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

    async def run(self) -> WorkflowOutcome:
        async def _merge_worker() -> None:
            req = await self.merge_queue.get()
            self.writes_before_submit = list(self.f.update_task.call_args_list)
            self.requests.append(req)
            req.result.set_result(SimpleNamespace(
                status='done', merge_sha=MERGE_SHA,
                superseded_by=None, reason='', landed_via_chain=None, vouched_by=None,
            ))

        worker = asyncio.create_task(_merge_worker())
        try:
            self.report = await asyncio.wait_for(self.wf.run(), WORKFLOW_RUN_HANG_GUARD_SECS)
            return self.report.outcome
        finally:
            worker.cancel()

    def rejoin_events(self) -> list[dict[str, Any]]:
        return [
            call.kwargs['data'] for call in self.event_store.emit.call_args_list
            if call.args == (EventType.task_rejoined_merge,)
        ]

    def rejoin_writes(self, calls: list[Any] | None = None) -> list[dict]:
        chosen = self.f.update_task.call_args_list if calls is None else calls
        payloads = [
            (call.args[1] if len(call.args) > 1 else call.kwargs.get('metadata'), call.kwargs)
            for call in chosen
        ]
        return [
            metadata[MERGE_REJOIN_METADATA_KEY] for metadata, kwargs in payloads
            if isinstance(metadata, dict)
            and set(metadata) == {MERGE_REJOIN_METADATA_KEY}
            and kwargs.get('metadata_mode', 'merge') == 'merge'
        ]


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
        pytest.param({'tip': NO_TIP}, FallThroughCause.WORK_MISSING, id='no_tip'),
        pytest.param({'tip': 'orphaned'}, FallThroughCause.WORK_MISSING,
                     id='tip_not_in_head'),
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
REFUSALS = [pytest.param('returns_false', id='write_false'),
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
        scene.refuse_the_stamp_consume('returns_false')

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
