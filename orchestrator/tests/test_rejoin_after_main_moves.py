"""A started rejoin task takes its merge path after main has moved (task 13822).

The start runs the real ``GitOps.create_worktree`` reuse path, which rebases the
task branch onto main and so gives its commits new ids whenever main moved. The
stamp's work is still recognised by its patch content, and the task enters the
merge phase without planning (plans/one-merge-request-per-task-prd.md D18 and its
2026-12-13 amendment).
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _git_fixtures import seed_repo
from _rejoin_workflow_rig import RejoinWorkflowRig, git
from shared.merge_rejoin_record import (
    MERGE_REJOIN_METADATA_KEY,
    MergeRejoinRecord,
    RecordedVerifyFailure,
    RejoinKind,
    RejoinStamp,
)

from orchestrator.config import GitConfig
from orchestrator.event_store import EventType
from orchestrator.git_ops import GitOps
from orchestrator.main_health_fix_owner import verify_failure_key
from orchestrator.merge_lane import MergeBlockCategory, MergeOutcome
from orchestrator.merge_lane.disposition import MergeFailureDisposition
from orchestrator.merge_rejoin import FallThroughCause, RejoinStep, recorded_verify_failure
from orchestrator.recovered_merge_owner import rejoin_kind
from orchestrator.requeue_cause import RequeueCause
from orchestrator.task_write import MetadataWriteFailed
from orchestrator.workflow import WorkflowOutcome
from orchestrator.workflow_types import PublishedStewardOutcome, StewardResolved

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

    def rig(self, steward_factory: type | None = None) -> RejoinWorkflowRig:
        self.rejoin = RejoinWorkflowRig(
            worktree=self.worktree, project_root=self.repo,
            escalations_dir=self.tmp_path / 'escalations', monkeypatch=self.monkeypatch,
            task_files=[FILE], task_id=TASK_ID, git_ops=self.git_ops, steward_factory=steward_factory,
        )
        return self.rejoin

    def stamped(
        self, kind: RejoinKind = RejoinKind.CONTENT_CONFLICT, *, tip_recorded: bool = True,
        reason: str = 'rebase conflict in pkg/mod.py', verify_failure: RecordedVerifyFailure | None = None,
        with_plan: bool = True,
    ) -> MergeRejoinRecord:
        stamp = RejoinStamp(
            request_id=REQUEST_ID, outcome_kind=kind, reason=reason,
            tip=self.tip if tip_recorded else None,
            stamped_at='2026-12-13T10:00:00+00:00', files=(FILE,), verify_failure=verify_failure,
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


async def test_a_merge_worker_that_dies_ends_the_run_with_its_own_error(scene: MovedMainScene) -> None:
    scene.move_main('moved_disjoint')
    rig = scene.rig()
    scene.stamped()
    rig.project_root = scene.tmp_path / 'no-such-repo'

    with pytest.raises(FileNotFoundError, match='no-such-repo'):
        await rig.run()

    assert len(rig.requests) == 1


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

    async def _refuse_the_consume(task_id: str, metadata: dict | None = None, **kwargs: object) -> None:
        if isinstance(metadata, dict) and set(metadata) == {MERGE_REJOIN_METADATA_KEY}:
            raise MetadataWriteFailed.refused(
                task_id, {'error': 'refused', 'error_type': 'LockCharterViolation'},
            )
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


def _red_verify(disposition: MergeFailureDisposition = MergeFailureDisposition.BRANCH_BUG) -> MergeOutcome:
    """A task-fault red merge verify, as merge_lane/verify_failure_outcome.py builds one."""
    return MergeOutcome(
        'blocked',
        reason='Post-merge verification failed: 1 test red\n\nFAILED tests/a.py::t - assert 1 == 2',
        failure_category='pytest',
        failure_cause_hint='tests/a.py::t',
        disposition=disposition,
        block_category=MergeBlockCategory.POST_MERGE_VERIFY,
    )


@dataclass(frozen=True)
class HandedEscalation:
    summary: str
    detail: str
    category: str
    verify_failure: Any
    suggested_action: str


@dataclass
class StewardLog:
    """What each steward start was handed, and how many merge requests had been submitted by then."""

    handed: list[list[HandedEscalation]] = field(default_factory=list)
    requests_at_hand_over: list[int] = field(default_factory=list)
    reviews_at_hand_over: list[dict] = field(default_factory=list)


def repairing_steward(scene: MovedMainScene, log: StewardLog) -> type:
    """A steward that records the level-0 escalations it is handed, commits a repair, and resolves them."""

    class _RepairingSteward:
        def __init__(self, worktree: Path, _config_dir: Any) -> None:
            self._worktree = Path(worktree)
            self._outcome_channel: Any = None

        def set_outcome_channel(self, channel: Any) -> None:
            self._outcome_channel = channel

        def set_wip_probe(self, _probe: Any) -> None:
            pass

        def set_cause_resolver(self, resolver) -> None:
            pass

        async def start(self) -> None:
            rig = scene.rejoin
            pending = rig.escalations.get_by_task(TASK_ID, status='pending', level=0)
            log.handed.append([
                HandedEscalation(e.summary, e.detail, e.category, e.verify_failure, e.suggested_action)
                for e in pending
            ])
            log.requests_at_hand_over.append(len(rig.requests))
            log.reviews_at_hand_over.append(
                json.loads(rig.artifacts.artifact_path('reviews/merge.json').read_text()),
            )
            _commit(self._worktree, 'repair.txt', 'repaired\n', 'steward: repair the red merge verify')
            for esc in pending:
                rig.escalations.resolve(esc.id, 'repaired the red verify', resolved_by='fake-steward')
                self._outcome_channel.put_nowait(PublishedStewardOutcome(
                    esc.id, StewardResolved(resolution_text='repaired the red verify'),
                ))

        async def stop(self) -> None:
            pass

    return _RepairingSteward


@dataclass
class RedVerifyRun:
    rig: RejoinWorkflowRig
    log: StewardLog
    outcome: WorkflowOutcome

    def merge_blocked(self) -> list[dict]:
        return [
            call.kwargs['data'] for call in self.rig.event_store.emit.call_args_list
            if call.args == (EventType.merge_blocked,)
        ]

    def level_one(self) -> list[HandedEscalation]:
        return [
            HandedEscalation(e.summary, e.detail, e.category, e.verify_failure, e.suggested_action)
            for e in self.rig.escalations.get_by_task(TASK_ID, status='pending', level=1)
        ]


async def _red_verify_rejoin(scene: MovedMainScene, red: MergeOutcome) -> RedVerifyRun:
    """A start over the stamp RecoveredMergeOwner writes for *red*."""
    log = StewardLog()
    rig = scene.rig(steward_factory=repairing_steward(scene, log))
    rig.wf.config.max_merge_retries = 2
    scene.stamped(
        RejoinKind.RED_VERIFY, reason=red.reason,
        verify_failure=recorded_verify_failure(red, RejoinKind.RED_VERIFY),
    )
    return RedVerifyRun(rig, log, await rig.run())


async def _red_verify_live(scene: MovedMainScene, red: MergeOutcome) -> RedVerifyRun:
    """A start that is not a rejoin enters its merge phase (the merge-retry fast path) and its request comes back *red*."""
    log = StewardLog()
    rig = scene.rig(steward_factory=repairing_steward(scene, log))
    rig.wf.config.max_merge_retries = 2
    rig.answers.append(red)
    rig.wf.task['metadata'] = {
        'files': [FILE],
        'merge_retry_pending': {
            'branch_head': scene.tip, 'base_sha': 'x', 'resolved_at': '2026-12-01T00:00:00+00:00',
        },
    }
    rig.artifacts.write_plan({'task_id': TASK_ID, 'title': 'T', 'files': [FILE], 'steps': []})
    return RedVerifyRun(rig, log, await rig.run())


@pytest.mark.parametrize('main_move', MAIN_MOVES)
async def test_a_red_verify_rejoin_is_repaired_before_its_one_merge_request(
    scene: MovedMainScene, main_move: str,
) -> None:
    scene.move_main(main_move)

    run = await _red_verify_rejoin(scene, _red_verify())

    assert run.rig.rejoin_events() == [_event(RejoinStep.REPAIR_THEN_MERGE, kind=RejoinKind.RED_VERIFY)]
    assert [len(handed) for handed in run.log.handed] == [1]
    assert run.log.requests_at_hand_over == [0]
    assert [request.task_files for request in run.rig.requests] == [[FILE]]
    assert run.outcome == WorkflowOutcome.DONE
    run.rig.plan.assert_not_called()


async def test_the_rejoin_hands_its_repairer_what_the_live_path_hands_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    rejoin_scene = MovedMainScene(tmp_path / 'rejoin', monkeypatch)
    await rejoin_scene.submitted_work()
    live_scene = MovedMainScene(tmp_path / 'live', monkeypatch)
    await live_scene.submitted_work()
    red = _red_verify()

    rejoined = await _red_verify_rejoin(rejoin_scene, red)
    live = await _red_verify_live(live_scene, red)

    assert live.rig.rejoin_events() == []
    assert (live.log.requests_at_hand_over, rejoined.log.requests_at_hand_over) == ([1], [0])
    [[handed]] = live.log.handed
    assert handed.category == 'post_merge_verify'
    assert handed.suggested_action == 'investigate_and_retry'
    assert handed.verify_failure == verify_failure_key(red.failure_category, red.failure_cause_hint)
    assert handed.detail == red.reason
    assert rejoined.log.handed == live.log.handed
    [review] = live.log.reviews_at_hand_over
    assert [(i['category'], i['description']) for i in review['issues']] == [('post_merge_verify', red.reason)]
    assert rejoined.log.reviews_at_hand_over == live.log.reviews_at_hand_over
    assert len(live.merge_blocked()) == 1
    assert rejoined.merge_blocked() == live.merge_blocked()
    assert (live.outcome, rejoined.outcome) == (WorkflowOutcome.DONE, WorkflowOutcome.DONE)


async def test_an_integration_skew_rejoin_goes_to_the_live_paths_human_without_a_merge_request(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    rejoin_scene = MovedMainScene(tmp_path / 'rejoin', monkeypatch)
    await rejoin_scene.submitted_work()
    rejoin_scene.move_main('moved_disjoint')
    live_scene = MovedMainScene(tmp_path / 'live', monkeypatch)
    await live_scene.submitted_work()
    skew = _red_verify(MergeFailureDisposition.INTEGRATION_SKEW)

    rejoined = await _red_verify_rejoin(rejoin_scene, skew)
    live = await _red_verify_live(live_scene, skew)

    assert rejoined.rig.requests == []
    assert rejoined.log.handed == []
    [human] = rejoined.level_one()
    [live_human] = live.level_one()
    assert human.category == 'integration_skew'
    # Each detail ends in its own repo's durable refs (branch base sha), which two scenes never share.
    assert human.detail.startswith(skew.reason) and live_human.detail.startswith(skew.reason)
    assert replace(human, detail='') == replace(live_human, detail='')
    assert (live.outcome, rejoined.outcome) == (WorkflowOutcome.BLOCKED, WorkflowOutcome.BLOCKED)
