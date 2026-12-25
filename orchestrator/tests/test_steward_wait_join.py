"""A steward wait that gives up must never resume beside a live steward (task 12346, reify 10154).

``_mark_blocked`` files an L0, starts the steward and waits a grace period for
its outcome.  When that grace expired mid-invocation, the workflow used to
synthesize an interruption, dismiss the L0 and snapshot the branch tip for the
merge retry while the steward kept running in the same worktree; its fix landed
minutes later, after the retry had already resumed from the stale tip.  These
tests drive the real ``_mark_blocked`` with a real worktree and a real
``EscalationQueue``.  The fake steward commits its fix only when the test
releases it, so the incident's ordering is set by events, not by timing.
"""

from __future__ import annotations

import asyncio
import contextlib
from pathlib import Path

import pytest
from _dispatch_base_scene import commit_file
from _git_fixtures import seed_repo
from _workflow_helpers import (
    GIT_REPO_SEED,
    AgentStub,
    FakeScheduler,
    _build_workflow_with_escalation,
    _config,
    _make_git_ops,
    lib_task_assignment,
    submit_blocking_l0,
)
from escalation.models import Escalation
from escalation.queue import EscalationQueue

from orchestrator.config import TimeoutsConfig, UnblockAutoConfig
from orchestrator.scheduler import TaskAssignment
from orchestrator.workflow import TaskWorkflow, WorkflowOutcome
from orchestrator.workflow_types import (
    PublishedStewardOutcome,
    StewardInterrupted,
    StewardResolved,
    StewardWait,
)

pytestmark = [
    pytest.mark.medium,
    pytest.mark.timing(
        reason='steward grace and one-time extension expiry are the behaviour '
        'under test; real git subprocesses rule out the virtual clock',
    ),
]

TASK_ID = '42'
GRACE = 0.05
EXTENSION = 30.0
BOUND = 10


@pytest.fixture
def git_repo(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'repo', GIT_REPO_SEED)


@pytest.fixture
def task_assignment() -> TaskAssignment:
    return lib_task_assignment(TASK_ID)


def _gated_steward_class(
    queue: EscalationQueue, *, reports_in_hand: bool = True, resolves_on_stop: bool = False,
) -> type:
    """A steward class that holds the pending L0 until the test releases it.

    ``start()`` takes the oldest pending L0 in hand.  Once the class-level
    ``release`` is set, its work commits a fix in the worktree, resolves the L0 and publishes
    ``StewardResolved`` tagged with it, as ``TaskSteward`` does.  Reading
    ``escalation_in_hand`` sets the class-level ``asked``, which is how a test observes the
    workflow consulting the steward.  With *reports_in_hand* False the
    property reads None even while the L0 is held, as an idle-looking steward.
    With *resolves_on_stop*, ``stop()`` first resolves the held L0 without
    publishing, as an agent session whose resolve landed just before the kill.
    ``channel_backlog`` counts publications the workflow never consumed.

    The class is itself the ``steward_factory``; every built instance lands in
    ``instances``, so teardown can stop them without reaching into the workflow.
    """

    class _GatedSteward:
        instances: list[_GatedSteward] = []
        release = asyncio.Event()
        asked = asyncio.Event()

        def __init__(self, wt_path: Path, cfg_dir: Path | None) -> None:
            self.worktree = wt_path
            self.in_hand_id: str | None = None
            self.fix_sha: str | None = None
            self.stopped = False
            self._outcome_channel: asyncio.Queue[PublishedStewardOutcome] | None = None
            self._work: asyncio.Task | None = None
            _GatedSteward.instances.append(self)

        @property
        def escalation_in_hand(self) -> str | None:
            self.asked.set()
            return self.in_hand_id if reports_in_hand else None

        def set_outcome_channel(self, channel) -> None:
            self._outcome_channel = channel

        def set_wip_probe(self, probe) -> None:
            pass

        def set_cause_resolver(self, resolver) -> None:
            pass

        async def start(self) -> None:
            pending = queue.get_by_task(TASK_ID, status='pending', level=0)
            if pending:
                self.in_hand_id = pending[0].id
                self._work = asyncio.create_task(self._fix(pending[0].id))

        async def _fix(self, esc_id: str) -> None:
            await self.release.wait()
            self.fix_sha = commit_file(
                self.worktree, 'steward_fix.txt', 'fixed\n', 'steward fix',
            )
            queue.resolve(esc_id, 'fixed by the steward', resolved_by='fake-steward')
            assert self._outcome_channel is not None
            self._outcome_channel.put_nowait(
                PublishedStewardOutcome(esc_id, StewardResolved('fixed by the steward')),
            )
            self.in_hand_id = None

        @property
        def work_finished(self) -> bool:
            return self._work is None or self._work.done()

        @property
        def channel_backlog(self) -> int:
            return 0 if self._outcome_channel is None else self._outcome_channel.qsize()

        async def stop(self) -> None:
            if resolves_on_stop and not self.stopped and self.in_hand_id is not None:
                queue.resolve(
                    self.in_hand_id, 'fixed just before the kill', resolved_by='fake-steward',
                )
            self.stopped = True
            if self._work is not None:
                self._work.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await self._work

    return _GatedSteward


async def _build_workflow(
    git_repo: Path,
    assignment: TaskAssignment,
    queue: EscalationQueue,
    steward_factory: type,
    tmp_path: Path,
    *,
    grace: float,
    extension: float,
    with_work: bool = True,
) -> tuple[TaskWorkflow, FakeScheduler, str]:
    """The workflow, its scheduler and the branch tip: one commit beyond main,
    or main itself when *with_work* is False."""
    config = _config(
        git_repo,
        steward_completion_timeout=grace,
        timeouts=TimeoutsConfig(steward=extension),
        unblock_auto=UnblockAutoConfig(enabled=False),
    )
    git_ops = _make_git_ops(git_repo)
    workflow, scheduler, _queue = _build_workflow_with_escalation(
        config, git_ops, assignment, AgentStub(), tmp_path,
        spawn_merge_worker=False,
        steward_factory=steward_factory,
        queue=queue,
    )
    worktree = await git_ops.create_worktree(TASK_ID)
    workflow.worktree = worktree.path
    tip = (
        commit_file(workflow.worktree, 'work.txt', 'work\n', 'task work')
        if with_work else worktree.base_commit
    )
    return workflow, scheduler, tip


def _submit_l0(queue: EscalationQueue) -> Escalation:
    return submit_blocking_l0(
        queue, TASK_ID, agent_role='orchestrator', category='task_failure',
        summary='post-merge verify red',
    )


def _merge_retry_branch_head(scheduler: FakeScheduler) -> str:
    [stamp] = [
        metadata['merge_retry_pending']
        for task_id, metadata in scheduler.update_task_calls
        if task_id == TASK_ID and isinstance(metadata, dict)
        and 'merge_retry_pending' in metadata
    ]
    return stamp['branch_head']


async def _stop_all(steward_cls: type) -> None:
    for steward in steward_cls.instances:
        await steward.stop()


@pytest.mark.asyncio
class TestAdjudicationWaitJoinsAStewardMidInvocation:

    async def test_late_steward_commit_after_the_grace_is_what_the_merge_retry_resumes_from(
        self, git_repo, task_assignment, tmp_path,
    ):
        queue = EscalationQueue(tmp_path / 'queue')
        steward_cls = _gated_steward_class(queue)
        workflow, scheduler, stale_tip = await _build_workflow(
            git_repo, task_assignment, queue, steward_cls, tmp_path,
            grace=GRACE, extension=EXTENSION,
        )

        async def _scene() -> WorkflowOutcome:
            mark = asyncio.create_task(
                workflow._mark_blocked('post-merge verify red', merge_phase=True),
            )
            asked = asyncio.create_task(steward_cls.asked.wait())
            await asyncio.wait({mark, asked}, return_when=asyncio.FIRST_COMPLETED)
            asked.cancel()
            steward_cls.release.set()
            return await mark

        try:
            outcome = await asyncio.wait_for(_scene(), BOUND)
            [fake] = steward_cls.instances
            in_hand_at_return = fake.in_hand_id
            backlog_at_return = fake.channel_backlog
        finally:
            await _stop_all(steward_cls)

        assert outcome == WorkflowOutcome.REQUEUED
        [l0] = queue.get_by_task(TASK_ID, level=0)
        assert (l0.status, l0.resolved_by) == ('resolved', 'fake-steward'), (
            'the steward resolved its L0; a grace expiry must not dismiss it '
            f'from under the live steward (status={l0.status!r}, '
            f'resolved_by={l0.resolved_by!r})'
        )
        assert fake.fix_sha is not None
        assert _merge_retry_branch_head(scheduler) == fake.fix_sha != stale_tip, (
            'the merge retry must resume from the steward\'s fix, not the tip '
            'it had before the steward committed'
        )
        assert in_hand_at_return is None
        assert backlog_at_return == 0, (
            'the wait was still open when the steward published its '
            'resolution, so the workflow consumed it; a wait that had already '
            'given up would leave it on the channel'
        )


@pytest.mark.asyncio
class TestDrainGraceWait:

    async def test_drain_grace_wait_neither_extends_nor_stops_the_steward(
        self, git_repo, task_assignment, tmp_path,
    ):
        queue = EscalationQueue(tmp_path / 'queue')
        steward_cls = _gated_steward_class(queue)
        workflow, _scheduler, _tip = await _build_workflow(
            git_repo, task_assignment, queue, steward_cls, tmp_path,
            grace=GRACE, extension=EXTENSION,
        )
        _submit_l0(queue)

        try:
            await workflow._ensure_steward_started()
            [fake] = steward_cls.instances
            assert fake.in_hand_id is not None, 'precondition: the L0 is in hand'
            outcome = await asyncio.wait_for(
                workflow._await_steward_completion(
                    escalation_id=None, wait=StewardWait.DRAIN_GRACE,
                ),
                BOUND,
            )
            stopped, asked = fake.stopped, steward_cls.asked.is_set()
        finally:
            await _stop_all(steward_cls)

        assert isinstance(outcome, StewardInterrupted)
        assert outcome.reason == 'timeout'
        assert not stopped, 'the drain grace leaves the steward to teardown'
        assert not asked, 'the drain grace must not extend on an in-hand record'

    async def test_drain_grace_wait_skips_when_no_steward_work_is_outstanding(
        self, git_repo, task_assignment, tmp_path,
    ):
        queue = EscalationQueue(tmp_path / 'queue')
        steward_cls = _gated_steward_class(queue)
        long_grace = 4 * BOUND
        workflow, _scheduler, _tip = await _build_workflow(
            git_repo, task_assignment, queue, steward_cls, tmp_path,
            grace=long_grace, extension=long_grace,
        )
        esc = _submit_l0(queue)

        try:
            await workflow._ensure_steward_started()
            queue.resolve(esc.id, 'closed elsewhere', resolved_by='human')
            outcome = await asyncio.wait_for(
                workflow._await_steward_completion(
                    escalation_id=None, wait=StewardWait.DRAIN_GRACE,
                ),
                BOUND,
            )
        finally:
            await _stop_all(steward_cls)

        assert outcome == StewardInterrupted('timeout', wip_commits_present=False)


SHORT_EXTENSION = 0.3


@pytest.mark.asyncio
class TestAdjudicationWaitGiveUpStopsTheSteward:

    @pytest.mark.parametrize(
        'reports_in_hand',
        [
            pytest.param(True, id='outlives_extension'),
            pytest.param(False, id='nothing_in_hand'),
        ],
    )
    async def test_a_steward_wait_that_gives_up_stops_the_steward_before_resuming(
        self, git_repo, task_assignment, tmp_path, reports_in_hand,
    ):
        queue = EscalationQueue(tmp_path / 'queue')
        steward_cls = _gated_steward_class(queue, reports_in_hand=reports_in_hand)
        workflow, scheduler, tip = await _build_workflow(
            git_repo, task_assignment, queue, steward_cls, tmp_path,
            grace=GRACE, extension=SHORT_EXTENSION,
        )

        try:
            outcome = await asyncio.wait_for(
                workflow._mark_blocked('post-merge verify red', merge_phase=True),
                BOUND,
            )
            [fake] = steward_cls.instances
            stopped_at_return = fake.stopped
            work_finished_at_return = fake.work_finished
        finally:
            await _stop_all(steward_cls)

        assert outcome == WorkflowOutcome.REQUEUED, (
            'a give-up with work beyond main takes the task-2060 resume arm'
        )
        [l0] = queue.get_by_task(TASK_ID, level=0)
        assert (l0.status, l0.resolved_by) == ('dismissed', 'auto-dismissed')
        assert stopped_at_return and work_finished_at_return, (
            'the steward must be stopped before _mark_blocked returns, so no '
            'steward commit can land after the resume snapshots the tip'
        )
        assert fake.fix_sha is None
        assert _merge_retry_branch_head(scheduler) == tip

    async def test_a_resolve_landing_as_the_steward_is_stopped_settles_the_wait(
        self, git_repo, task_assignment, tmp_path,
    ):
        queue = EscalationQueue(tmp_path / 'queue')
        steward_cls = _gated_steward_class(
            queue, reports_in_hand=False, resolves_on_stop=True,
        )
        workflow, _scheduler, _tip = await _build_workflow(
            git_repo, task_assignment, queue, steward_cls, tmp_path,
            grace=GRACE, extension=SHORT_EXTENSION, with_work=False,
        )

        try:
            outcome = await asyncio.wait_for(
                workflow._mark_blocked('verify red', merge_phase=False),
                BOUND,
            )
        finally:
            await _stop_all(steward_cls)

        [l0] = queue.get_by_task(TASK_ID, level=0)
        assert (l0.status, l0.resolved_by) == ('resolved', 'fake-steward')
        assert outcome == WorkflowOutcome.REQUEUED, (
            'the L0 was resolved before the steward died; the give-up must '
            'settle on that record rather than block the task'
        )
        assert queue.get_by_task(TASK_ID, level=1) == [], (
            'no L1 may be filed for a record that is already resolved'
        )
