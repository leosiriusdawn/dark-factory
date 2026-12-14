"""A started rejoin task takes its merge path after main has moved (task 13822).

The start runs the real ``GitOps.create_worktree`` reuse path, which rebases the
task branch onto main and so gives its commits new ids whenever main moved. The
stamp's work is still recognised by its patch content, and the task enters the
merge phase without planning (plans/one-merge-request-per-task-prd.md D18 and its
2026-12-13 amendment).
"""

from __future__ import annotations

from pathlib import Path

import pytest
import pytest_asyncio
from _git_fixtures import seed_repo
from _rejoin_workflow_rig import RejoinWorkflowRig, git
from shared.merge_rejoin_record import (
    MERGE_REJOIN_METADATA_KEY,
    MergeRejoinRecord,
    RejoinKind,
    RejoinStamp,
)

from orchestrator.config import GitConfig
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane import MergeBlockCategory, MergeOutcome
from orchestrator.merge_rejoin import FallThroughCause, RejoinStep
from orchestrator.recovered_merge_owner import rejoin_kind
from orchestrator.requeue_cause import RequeueCause
from orchestrator.workflow import WorkflowOutcome

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]

TASK_ID = '50'
FILE = 'pkg/mod.py'
REQUEST_ID = 'mr-restored'
MAIN_MOVES = ['unchanged', 'moved_disjoint', 'moved_conflicting']


def _commit(cwd: Path, rel: str, text: str, message: str) -> str:
    path = cwd / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    git(cwd, 'add', rel)
    git(cwd, 'commit', '-q', '-m', message)
    return git(cwd, 'rev-parse', 'HEAD')


class MovedMainScene:
    """A task whose merge request was stamped for a rejoin, its worktree, and a main that may move before it starts."""

    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.tmp_path = tmp_path
        self.monkeypatch = monkeypatch
        self.repo = seed_repo(tmp_path / 'repo')
        _commit(self.repo, '.gitignore', '.task/\n', 'ignore task artifacts')
        _commit(self.repo, FILE, 'base\n', 'base file')
        self.git_ops = GitOps(GitConfig(
            main_branch='main', branch_prefix='task/', remote='origin',
            worktree_dir='.worktrees', push_after_advance=False,
        ), self.repo)
        self.worktree = Path()
        self.tip = ''

    async def submitted_work(self) -> None:
        """The first dispatch: the task's worktree and the one commit its merge request carried."""
        self.worktree = (await self.git_ops.create_worktree(TASK_ID)).path
        self.tip = _commit(self.worktree, FILE, 'task change\n', 'task work')

    def move_main(self, main_move: str, *, salt: str = '') -> None:
        if main_move == 'moved_disjoint':
            _commit(self.repo, f'other{salt}.txt', 'other\n', f'another task landed{salt}')
        elif main_move == 'moved_conflicting':
            _commit(self.repo, FILE, f'main change{salt}\n', f'another task changed the same line{salt}')

    def reset_branch_to_main(self) -> None:
        git(self.worktree, 'reset', '-q', '--hard', 'main')

    def remove_worktree_and_branch(self) -> None:
        git(self.repo, 'worktree', 'remove', '--force', str(self.worktree))
        git(self.repo, 'branch', '-D', f'task/{TASK_ID}')

    def rig(self) -> RejoinWorkflowRig:
        self.rejoin = RejoinWorkflowRig(
            worktree=self.worktree, project_root=self.repo,
            escalations_dir=self.tmp_path / 'escalations', monkeypatch=self.monkeypatch,
            task_files=[FILE], task_id=TASK_ID, git_ops=self.git_ops,
        )
        return self.rejoin

    def stamped(
        self, kind: RejoinKind = RejoinKind.CONTENT_CONFLICT, *, tip_recorded: bool = True,
        reason: str = 'rebase conflict in pkg/mod.py', with_plan: bool = True,
    ) -> MergeRejoinRecord:
        stamp = RejoinStamp(
            request_id=REQUEST_ID, outcome_kind=kind, reason=reason,
            tip=self.tip if tip_recorded else None,
            stamped_at='2026-12-13T10:00:00+00:00', files=(FILE,),
        )
        record = MergeRejoinRecord(count=1, stamp=stamp)
        rig = self.rejoin
        rig.wf.task['metadata'] = {'files': [FILE], MERGE_REJOIN_METADATA_KEY: record.to_metadata()}
        if with_plan:
            rig.artifacts.write_plan({'task_id': TASK_ID, 'title': 'T', 'files': [FILE], 'steps': []})
        elif rig.worktree.exists():
            rig.artifacts.artifact_path('plan.json').unlink(missing_ok=True)
        return record


@pytest_asyncio.fixture
async def scene(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> MovedMainScene:
    moved = MovedMainScene(tmp_path, monkeypatch)
    await moved.submitted_work()
    return moved


def _event(step: RejoinStep, cause: FallThroughCause | None = None,
           kind: RejoinKind = RejoinKind.CONTENT_CONFLICT) -> dict:
    return {
        'request_id': REQUEST_ID, 'outcome_kind': kind.value,
        'step': step.value, 'cause': None if cause is None else cause.value,
    }


ENTERS_DIRECTLY = [
    pytest.param(MergeOutcome('conflict', reason='rebase conflict in pkg/mod.py'), id='content_conflict'),
    pytest.param(
        MergeOutcome(
            'blocked', reason='train suffix needs a rebase onto the landed prefix',
            block_category=MergeBlockCategory.MERGE_NEEDS_REBASE,
        ),
        id='needs_rebase',
    ),
]


@pytest.mark.parametrize('main_move', MAIN_MOVES)
@pytest.mark.parametrize('failed', ENTERS_DIRECTLY)
async def test_a_conflict_or_needed_rebase_rejoin_enters_the_merge_phase_without_planning(
    scene: MovedMainScene, main_move: str, failed: MergeOutcome,
) -> None:
    kind = rejoin_kind(failed)
    assert kind is not None
    scene.move_main(main_move)
    rig = scene.rig()
    scene.stamped(kind, reason=failed.reason)

    outcome = await rig.run()

    assert rig.rejoin_events() == [_event(RejoinStep.ENTERED_MERGE_PHASE)]
    rig.plan.assert_not_called()
    assert [request.task_files for request in rig.requests] == [[FILE]]
    assert outcome == WorkflowOutcome.DONE


async def test_a_branch_reset_to_main_falls_through_as_work_missing(scene: MovedMainScene) -> None:
    scene.move_main('moved_disjoint')
    scene.reset_branch_to_main()
    rig = scene.rig()
    scene.stamped()

    await rig.run()

    assert rig.rejoin_events() == [_event(RejoinStep.FELL_THROUGH, FallThroughCause.WORK_MISSING)]
    rig.plan.assert_awaited_once()
    assert rig.requests == []


async def test_a_removed_worktree_and_branch_fall_through_as_work_missing(scene: MovedMainScene) -> None:
    scene.move_main('moved_disjoint')
    scene.remove_worktree_and_branch()
    rig = scene.rig()
    scene.stamped(with_plan=False)

    await rig.run()

    assert rig.rejoin_events() == [_event(RejoinStep.FELL_THROUGH, FallThroughCause.WORK_MISSING)]
    rig.plan.assert_awaited_once()
    assert rig.requests == []


async def test_a_stamp_without_a_tip_falls_through_as_tip_unrecorded(scene: MovedMainScene) -> None:
    scene.move_main('moved_disjoint')
    rig = scene.rig()
    scene.stamped(tip_recorded=False)

    await rig.run()

    assert rig.rejoin_events() == [_event(RejoinStep.FELL_THROUGH, FallThroughCause.TIP_UNRECORDED)]
    rig.plan.assert_awaited_once()
    assert rig.requests == []


async def test_an_unconsumed_stamp_requeues_and_the_next_start_enters_the_merge_phase_once(
    scene: MovedMainScene,
) -> None:
    scene.move_main('moved_disjoint')
    rig = scene.rig()
    record = scene.stamped()

    async def _refuse_the_consume(task_id: str, metadata: dict | None = None, **kwargs: object) -> bool:
        return not (isinstance(metadata, dict) and set(metadata) == {MERGE_REJOIN_METADATA_KEY})
    rig.f.update_task.side_effect = _refuse_the_consume

    first = await rig.run()

    assert first == WorkflowOutcome.REQUEUED
    assert rig.report.requeue_cause is RequeueCause.REJOIN_STAMP_UNCONSUMED
    rig.plan.assert_not_called()
    assert rig.requests == []
    assert rig.wf.task['metadata'][MERGE_REJOIN_METADATA_KEY] == record.to_metadata()

    scene.move_main('moved_disjoint', salt='-again')
    rig.redispatch()
    second = await rig.run()

    assert second == WorkflowOutcome.DONE
    rig.plan.assert_not_called()
    assert [request.task_files for request in rig.requests] == [[FILE]]
    assert rig.rejoin_events() == [_event(RejoinStep.ENTERED_MERGE_PHASE)]
    assert rig.wf.task['metadata'][MERGE_REJOIN_METADATA_KEY] == record.consumed().to_metadata()


async def test_a_rejoin_that_fell_through_never_skips_planning_at_a_later_start(scene: MovedMainScene) -> None:
    scene.move_main('moved_disjoint')
    rig = scene.rig()
    scene.stamped(with_plan=False)
    rig.plan.return_value = WorkflowOutcome.REQUEUED

    first = await rig.run()

    assert first == WorkflowOutcome.REQUEUED
    assert rig.rejoin_events() == [_event(RejoinStep.FELL_THROUGH, FallThroughCause.NO_PLAN)]

    scene.move_main('moved_disjoint', salt='-again')
    rig.redispatch()
    rig.artifacts.write_plan({'task_id': TASK_ID, 'title': 'T', 'files': [FILE], 'steps': []})
    second = await rig.run()

    assert second == WorkflowOutcome.DONE
    rig.plan.assert_awaited_once()
    rig.merge_and_finalise.assert_not_called()
    assert rig.rejoin_events() == []
    assert git(scene.worktree, 'cherry', 'HEAD', scene.tip) == f'- {scene.tip}'
