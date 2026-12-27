"""Tests for the post-_wait_for_resolution status preservation guard (Fix 1).

When the steward resolves an L0 escalation by setting the task to a terminal
or preserve status (done / cancelled / deferred / blocked), the orchestrator
must NOT resume the implementer.  Without this guard, the resume loop kept
invoking the implementer/debugger until verify-attempt budget exhausted
(see workflow.py ESCALATED branch in run()).

The guard mirrors the inline returns inside _mark_blocked (~L3125–3168) but
runs on the hot resume path so the steward's terminal decision is honored
before the orchestrator burns another iteration's worth of budget.
"""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _git import run as _run
from _git_fixtures import LIB_FUNCTION_SEED, seed_repo
from _session_trigger_doubles import DIRECT_INVOKE_TRIGGER
from _workflow_helpers import (
    FakeBriefing,
    FakeMcp,
    FakeScheduler,
    _make_resolving_steward,
    _make_status_setting_steward,
    built_prompt,
    fixed_prompt,
    same_module_siblings,
)
from escalation.models import Escalation
from escalation.queue import EscalationQueue

from orchestrator.agents.invoke import AgentResult
from orchestrator.artifacts import ImplementerIteration, TaskArtifacts
from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.pin_reservation import Blocker, BlockerKind
from orchestrator.scheduler import BlastRadiusResult, TaskAssignment, files_to_modules
from orchestrator.scope_drift import (
    ScopeBoundary,
    ScopeDriftReason,
    ScopeRequest,
    build_scope_drift_report,
)
from orchestrator.workflow import (
    IMPLEMENTER,
    TaskWorkflow,
    WorkflowOutcome,
    WorkflowState,
    _PriorImplStatus,
)
from orchestrator.workflow_types import PublishedStewardOutcome, StewardResolved

pytestmark = pytest.mark.medium

# ---------------------------------------------------------------------------
# Fixtures (kept local — these tests don't share runtime with test_workflow_e2e)
# ---------------------------------------------------------------------------


@pytest.fixture
def git_repo(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'repo', LIB_FUNCTION_SEED)


@pytest.fixture
def config(git_repo: Path) -> OrchestratorConfig:
    return OrchestratorConfig(
        project_root=git_repo,
        max_concurrent_tasks=1,
        git=GitConfig(
            main_branch='main',
            branch_prefix='task/',
            remote='origin',
            worktree_dir='.worktrees',
        ),
    )


@pytest.fixture
def git_ops(config: OrchestratorConfig) -> GitOps:
    return GitOps(config.git, config.project_root)


@pytest.fixture
def task_assignment() -> TaskAssignment:
    return TaskAssignment(
        task_id='42',
        task={
            'id': '42',
            'title': 'X',
            'description': 'Y',
            'status': 'pending',
            'metadata': {'files': ['lib']},
            'dependencies': [],
        },
        modules=['lib'],
    )


PLAN = {
    'task_id': '42',
    'title': 'X',
    'files': ['lib.py'],
    'analysis': '',
    'prerequisites': [],
    'steps': [
        {
            'id': 'step-1',
            'type': 'impl',
            'description': '',
            'status': 'pending',
            'commit': None,
        },
    ],
    'design_decisions': [],
    'reuse': [],
}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


async def _make_advanced_worktree(git_ops: GitOps, task_id: str) -> Path:
    """Create a worktree on a fresh task branch and add a commit so the
    branch is ONE commit ahead of main.

    Without this, wt_head == main_sha and the already-on-main short-circuit
    fires before Fix 1's status check, masking the behaviour under test.
    """
    wt_info = await git_ops.create_worktree(task_id)
    wt = wt_info.path
    (wt / 'precommit.txt').write_text('test marker\n')
    await _run(['git', 'add', 'precommit.txt'], cwd=wt)
    await _run(['git', 'commit', '-m', 'test marker commit'], cwd=wt)
    return wt


def _build_workflow(
    config: OrchestratorConfig,
    git_ops: GitOps,
    assignment: TaskAssignment,
    queue: EscalationQueue,
    worktree: Path,
    *,
    scheduler: FakeScheduler | None = None,
    steward_factory: type | None = None,
    escalation_event: asyncio.Event | None = None,
) -> tuple[TaskWorkflow, FakeScheduler]:
    """Wire a TaskWorkflow with all fakes for these tests.

    Worktree is set externally (eval-mode path) so run() skips create_worktree
    AND skips merge phase (post-success path runs unconditionally though).
    """
    scheduler = scheduler if scheduler is not None else FakeScheduler()
    workflow = TaskWorkflow(
        assignment=assignment,
        config=config,
        git_ops=git_ops,
        scheduler=scheduler,  # type: ignore[arg-type]
        briefing=FakeBriefing(),  # type: ignore[arg-type]
        mcp=FakeMcp(),  # type: ignore[arg-type]
        escalation_queue=queue,
        initial_plan=dict(PLAN),
        steward_factory=steward_factory,
        escalation_event=escalation_event,
    )
    # Pre-set worktree so run() goes through the eval-mode external path.
    # _worktree_external is then set to True inside run() — MERGE block is
    # skipped, the SUCCESS path still runs after a normal break/loop exit.
    workflow.worktree = worktree
    return workflow, scheduler


def _submit_l0(queue: EscalationQueue, task_id: str, *, category: str = 'task_failure') -> str:
    esc = Escalation(
        id=queue.make_id(task_id),
        task_id=task_id,
        agent_role='implementer',
        severity='blocking',
        category=category,
        summary='synthetic blocker',
        detail='synthetic detail',
    )
    queue.submit(esc)
    return esc.id


def _make_evrl_returner(returns: list[WorkflowOutcome]):
    """Return an AsyncMock that pops successive WorkflowOutcomes per call.

    The last value is reused if the list is exhausted, so a misconfigured
    test does not hang the workflow's outer while-true.
    """
    state = {'count': 0, 'queue': list(returns)}

    async def fake_evrl():
        state['count'] += 1
        q = state['queue']
        if len(q) > 1:
            return q.pop(0)
        return q[0] if q else WorkflowOutcome.DONE

    mock = AsyncMock(side_effect=fake_evrl)
    return mock, state


def _stub_resume_loop(workflow: TaskWorkflow, evrl_mock: AsyncMock) -> AsyncMock:
    """Drive *workflow*'s verify/review loop with *evrl_mock*; return the succeeding invoke mock."""
    workflow._execute_verify_review_loop = evrl_mock  # type: ignore[method-assign]
    invoke_mock = AsyncMock(return_value=AgentResult(success=True, output=''))
    workflow._invoke = invoke_mock  # type: ignore[method-assign]
    return invoke_mock


class _EntryScanSignallingQueue(EscalationQueue):
    """An EscalationQueue that reports its next scan of resolved records, which a wait makes at entry."""

    def __init__(self, queue_dir: Path) -> None:
        super().__init__(queue_dir)
        self._resolved_scan_waiter: tuple[asyncio.AbstractEventLoop, asyncio.Event] | None = None

    def next_resolved_scan(self) -> asyncio.Event:
        scanned = asyncio.Event()
        self._resolved_scan_waiter = (asyncio.get_running_loop(), scanned)
        return scanned

    def get_by_task(
        self, task_id: str, status: str | None = None, level: int | None = None,
        agent_role: str | None = None,
    ) -> list[Escalation]:
        found = super().get_by_task(task_id, status, level, agent_role)
        waiter = self._resolved_scan_waiter
        if status == 'resolved' and waiter is not None:
            self._resolved_scan_waiter = None
            loop, scanned = waiter
            loop.call_soon_threadsafe(scanned.set)
        return found


def _make_granting_steward(
    queue: EscalationQueue, task_id: str, granted_files: list[str], *, during_the_wait: bool = False,
) -> type:
    """Return a steward class that resolves pending L0s with a structured
    ``granted_files`` scope-expansion grant (task 2505).

    Mirrors ``_workflow_helpers._make_resolving_steward`` but forwards the
    grant through ``queue.resolve(..., granted_files=granted_files)`` so the
    resume loop's ``_collect_granted_files``/``_set_task_scope`` consumption
    can be exercised end-to-end via ``workflow.run()``.

    By default it resolves inside ``start()``, before the wait records which
    rulings are this round's. *during_the_wait* resolves once the wait's entry
    scan of resolved records has run, as a live steward does, so the grant
    answers this round; it needs an ``_EntryScanSignallingQueue``.
    """

    class _FakeSteward:
        def __init__(self, wt_path, cfg_dir):
            self._outcome_channel = None
            self._wip_probe = None
            self._resolving: asyncio.Task | None = None

        def set_outcome_channel(self, channel) -> None:
            self._outcome_channel = channel

        def set_wip_probe(self, probe) -> None:
            self._wip_probe = probe

        def set_cause_resolver(self, resolver) -> None:
            pass

        async def start(self) -> None:
            if during_the_wait:
                assert isinstance(queue, _EntryScanSignallingQueue), 'during_the_wait needs an _EntryScanSignallingQueue'
                entry_scanned = queue.next_resolved_scan()
                self._resolving = asyncio.create_task(self._resolve_after(entry_scanned))
            else:
                self._resolve()

        async def _resolve_after(self, entry_scanned: asyncio.Event) -> None:
            await entry_scanned.wait()
            self._resolve()

        def _resolve(self) -> None:
            pending = queue.get_by_task(task_id, status='pending', level=0)
            assert pending, 'expected at least one pending L0 escalation to resolve'
            for esc in pending:
                queue.resolve(
                    esc.id, 'Granted scope expansion',
                    resolved_by='fake-steward', granted_files=granted_files,
                )
                if self._outcome_channel is not None:
                    self._outcome_channel.put_nowait(PublishedStewardOutcome(
                        esc.id,
                        StewardResolved(resolution_text='Granted scope expansion'),
                    ))

        async def stop(self) -> None:
            if self._resolving is not None:
                self._resolving.cancel()

    return _FakeSteward


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestStatusPreservationOnResume:
    """Fix 1: workflow honors steward terminal decisions before resuming.

    Each test drives the ESCALATED branch of run() exactly once via a
    monkeypatched _execute_verify_review_loop, then asserts the outcome
    after the steward has set a particular task status.
    """

    async def test_resume_after_steward_set_deferred_returns_blocked_no_l1(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        """Steward sets status='deferred' → BLOCKED with no L1 and no resume."""
        wt = await _make_advanced_worktree(git_ops, task_assignment.task_id)
        queue = EscalationQueue(tmp_path / 'queue')
        _submit_l0(queue, task_assignment.task_id)
        scheduler = FakeScheduler()
        workflow, _ = _build_workflow(
            config, git_ops, task_assignment, queue, wt,
            scheduler=scheduler,
            steward_factory=_make_status_setting_steward(
                queue, scheduler, task_assignment.task_id, 'deferred',
            ),
        )
        evrl_mock, state = _make_evrl_returner(
            [WorkflowOutcome.ESCALATED, WorkflowOutcome.DONE],
        )
        invoke_mock = _stub_resume_loop(workflow, evrl_mock)

        outcome = (await workflow.run()).outcome

        assert outcome == WorkflowOutcome.BLOCKED, (
            f'Expected BLOCKED, got {outcome!r}; '
            'Fix 1 must short-circuit on steward-set deferred.'
        )
        assert state['count'] == 1, (
            f'_execute_verify_review_loop must be entered exactly once; '
            f'got {state["count"]} entries — resume happened despite deferred.'
        )
        assert invoke_mock.await_count == 0, (
            'Implementer resume must NOT be invoked when steward set deferred.'
        )
        assert not queue.has_open_l1(task_assignment.task_id), (
            'No L1 must be filed for an intentional steward terminal decision.'
        )
        statuses = scheduler.statuses.get(task_assignment.task_id, [])
        assert statuses[-1] == 'deferred', (
            f"Final status must remain 'deferred': {statuses}"
        )
        assert workflow.state == WorkflowState.BLOCKED

    async def test_resume_after_steward_set_cancelled_returns_blocked_no_l1(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        """Steward sets status='cancelled' → BLOCKED with no L1 and no resume."""
        wt = await _make_advanced_worktree(git_ops, task_assignment.task_id)
        queue = EscalationQueue(tmp_path / 'queue')
        _submit_l0(queue, task_assignment.task_id)
        scheduler = FakeScheduler()
        workflow, _ = _build_workflow(
            config, git_ops, task_assignment, queue, wt,
            scheduler=scheduler,
            steward_factory=_make_status_setting_steward(
                queue, scheduler, task_assignment.task_id, 'cancelled',
            ),
        )
        evrl_mock, state = _make_evrl_returner(
            [WorkflowOutcome.ESCALATED, WorkflowOutcome.DONE],
        )
        invoke_mock = _stub_resume_loop(workflow, evrl_mock)

        outcome = (await workflow.run()).outcome

        assert outcome == WorkflowOutcome.BLOCKED
        assert state['count'] == 1
        assert invoke_mock.await_count == 0
        assert not queue.has_open_l1(task_assignment.task_id)
        statuses = scheduler.statuses.get(task_assignment.task_id, [])
        assert statuses[-1] == 'cancelled'
        assert workflow.state == WorkflowState.BLOCKED

    async def test_resume_after_steward_set_done_returns_done(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        """Steward sets status='done' → DONE short-circuit, no resume."""
        wt = await _make_advanced_worktree(git_ops, task_assignment.task_id)
        queue = EscalationQueue(tmp_path / 'queue')
        _submit_l0(queue, task_assignment.task_id)
        scheduler = FakeScheduler()
        workflow, _ = _build_workflow(
            config, git_ops, task_assignment, queue, wt,
            scheduler=scheduler,
            steward_factory=_make_status_setting_steward(
                queue, scheduler, task_assignment.task_id, 'done',
            ),
        )
        evrl_mock, state = _make_evrl_returner(
            [WorkflowOutcome.ESCALATED, WorkflowOutcome.DONE],
        )
        invoke_mock = _stub_resume_loop(workflow, evrl_mock)

        outcome = (await workflow.run()).outcome

        assert outcome == WorkflowOutcome.DONE, (
            f'Expected DONE, got {outcome!r}; '
            'Fix 1 must short-circuit on steward-set done.'
        )
        assert state['count'] == 1
        assert invoke_mock.await_count == 0
        assert not queue.has_open_l1(task_assignment.task_id)
        assert workflow.state == WorkflowState.DONE

    async def test_resume_with_status_in_progress_continues_implementer(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        """Steward leaves status as in-progress → resume the implementer.

        This is the unchanged happy path: when the steward only resolves the
        L0 (does not set a terminal/preserve status), Fix 1 falls through and
        the existing resume-implementer code runs.
        """
        wt = await _make_advanced_worktree(git_ops, task_assignment.task_id)
        queue = EscalationQueue(tmp_path / 'queue')
        _submit_l0(queue, task_assignment.task_id)
        workflow, scheduler = _build_workflow(
            config, git_ops, task_assignment, queue, wt,
            # Resolving steward — does not touch task status.
            steward_factory=_make_resolving_steward(
                queue, task_assignment.task_id,
            ),
        )
        # ESCALATED first, then DONE on the post-resume re-entry.
        evrl_mock, state = _make_evrl_returner(
            [WorkflowOutcome.ESCALATED, WorkflowOutcome.DONE],
        )
        invoke_mock = _stub_resume_loop(workflow, evrl_mock)

        outcome = (await workflow.run()).outcome

        # After resume + DONE second loop iteration + skip-merge (eval-mode),
        # the SUCCESS path runs and writes 'done' to the scheduler.
        assert outcome == WorkflowOutcome.DONE
        assert state['count'] == 2, (
            f'_execute_verify_review_loop must be entered twice (initial '
            f'ESCALATED + post-resume DONE); got {state["count"]}.'
        )
        assert invoke_mock.await_count == 1, (
            'Implementer resume must be invoked exactly once when status is '
            'in-progress (no terminal/preserve status set).'
        )
        # The single _invoke call should be the implementer (resume).
        call_args = invoke_mock.await_args_list[0]
        # First positional arg is the AgentRole; check its name.
        role = call_args.args[0]
        assert getattr(role, 'name', '') == 'implementer', (
            f'Resume invocation must use IMPLEMENTER role; got {role!r}'
        )

    async def test_resume_builder_rereads_the_plan_on_every_build(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        """A retried resume is briefed from plan.json as it is THEN (task 5730)."""
        wt = await _make_advanced_worktree(git_ops, task_assignment.task_id)
        queue = EscalationQueue(tmp_path / 'queue')
        _submit_l0(queue, task_assignment.task_id)
        workflow, _scheduler = _build_workflow(
            config, git_ops, task_assignment, queue, wt,
            steward_factory=_make_resolving_steward(
                queue, task_assignment.task_id,
            ),
        )
        evrl_mock, _state = _make_evrl_returner(
            [WorkflowOutcome.ESCALATED, WorkflowOutcome.DONE],
        )
        workflow._execute_verify_review_loop = evrl_mock  # type: ignore[method-assign]
        rendered: list[str] = []

        async def build_resume_prompt(
            task, plan, escalation_summary, resolution, worktree=None, scope_drift=None,
        ):
            rendered.append(plan.get('analysis'))
            return 'Resume'

        workflow.briefing.build_resume_prompt = build_resume_prompt  # type: ignore[method-assign]

        async def invoke_building_twice(role, build_prompt, cwd, output_schema=None, **_kwargs):
            await build_prompt()
            assert workflow.artifacts is not None
            plan = workflow.artifacts.read_plan()
            plan['analysis'] = 'REWRITTEN-ANALYSIS'
            workflow.artifacts.write_plan(plan)
            await build_prompt()
            return AgentResult(success=True, output='')

        workflow._invoke = invoke_building_twice  # type: ignore[method-assign]

        await workflow.run()

        assert rendered == [PLAN['analysis'], 'REWRITTEN-ANALYSIS']

    async def test_scope_violation_resume_clean_tree_reinvokes_implementer(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        """A scope_violation L0 resolved with a clean/empty branch (tip ==
        base, zero commits) must still resume the implementer — task 2504.

        Before the fix, the ESCALATED-resume guard did a raw
        ``is_ancestor(wt_head, main_sha)`` check with no has-work guard. An
        empty branch trivially satisfies that check (its tip IS main's
        HEAD), so the guard wrongly concluded "already merged" and broke
        straight to MERGE, skipping implementer resume (and verify)
        entirely — the un-implemented branch then failed MERGE's
        plan-files-touched gate. This mirrors
        test_resume_with_status_in_progress_continues_implementer but uses
        a fresh/empty worktree (is_ancestor True, has_work naturally False)
        instead of one commit ahead of main, and a scope_violation category
        to match the observed incident.
        """
        wt_info = await git_ops.create_worktree(task_assignment.task_id)
        wt = wt_info.path
        queue = EscalationQueue(tmp_path / 'queue')
        _submit_l0(queue, task_assignment.task_id, category='scope_violation')
        workflow, scheduler = _build_workflow(
            config, git_ops, task_assignment, queue, wt,
            # Resolving steward — does not touch task status, so it stays
            # in-progress and the resume path is live.
            steward_factory=_make_resolving_steward(
                queue, task_assignment.task_id,
            ),
        )
        # ESCALATED first, then DONE on the post-resume re-entry.
        evrl_mock, state = _make_evrl_returner(
            [WorkflowOutcome.ESCALATED, WorkflowOutcome.DONE],
        )
        invoke_mock = _stub_resume_loop(workflow, evrl_mock)

        outcome = (await workflow.run()).outcome

        assert invoke_mock.await_count >= 1, (
            'Implementer must be resumed on a clean/empty-tree branch — the '
            'raw is_ancestor check must not short-circuit straight to MERGE '
            'for a branch with no prior implementation work.'
        )
        call_args = invoke_mock.await_args_list[0]
        role = call_args.args[0]
        assert getattr(role, 'name', '') == 'implementer', (
            f'Resume invocation must use IMPLEMENTER role; got {role!r}'
        )
        assert outcome == WorkflowOutcome.DONE

    async def test_scope_violation_resume_with_granted_files_widens_scope(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        """A scope_violation L0 resolved with a structured ``granted_files``
        grant must fold the granted file into plan.files/metadata.files/
        locks BEFORE the implementer resumes — task 2505.

        Before the fix, the resume loop never consumed ``granted_files``: the
        grant lived only as free-text resolution prose, plan.json/
        metadata.files/locks were never updated, and the resumed implementer's
        briefing would not reflect the expanded scope.
        """
        wt_info = await git_ops.create_worktree(task_assignment.task_id)
        wt = wt_info.path
        queue = EscalationQueue(tmp_path / 'queue')
        _submit_l0(queue, task_assignment.task_id, category='scope_violation')
        workflow, scheduler = _build_workflow(
            config, git_ops, task_assignment, queue, wt,
            # Granting steward — lock is free (FakeScheduler.blast_radius_result
            # defaults to applied), so the scope-widen must succeed.
            steward_factory=_make_granting_steward(
                queue, task_assignment.task_id, ['new.py'],
            ),
        )
        # ESCALATED first, then DONE on the post-resume re-entry.
        evrl_mock, state = _make_evrl_returner(
            [WorkflowOutcome.ESCALATED, WorkflowOutcome.DONE],
        )
        invoke_mock = _stub_resume_loop(workflow, evrl_mock)

        outcome = (await workflow.run()).outcome

        assert outcome == WorkflowOutcome.DONE
        assert 'new.py' in workflow.plan['files'], (
            f"granted file 'new.py' must be folded into plan.files; got "
            f"{workflow.plan['files']!r}"
        )
        assert any(
            'new.py' in (persist_files or [])
            for _current, _needed, persist_files in scheduler.blast_radius_calls
        ), (
            'expected a handle_blast_radius_expansion call with persist_files '
            f"including 'new.py'; got {scheduler.blast_radius_calls!r}"
        )
        assert invoke_mock.await_count >= 1, (
            'Implementer must be resumed after the scope grant is consumed.'
        )
        call_args = invoke_mock.await_args_list[0]
        role = call_args.args[0]
        assert getattr(role, 'name', '') == 'implementer', (
            f'Resume invocation must use IMPLEMENTER role; got {role!r}'
        )

    async def test_scope_violation_resume_does_not_fold_back_a_dropped_grant(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        """A file an OLDER resolved record granted and the plan has since dropped stays dropped (task 13175)."""
        wt = (await git_ops.create_worktree(task_assignment.task_id)).path
        queue = EscalationQueue(tmp_path / 'queue')
        older = _submit_l0(queue, task_assignment.task_id, category='scope_violation')
        queue.resolve(older, 'Granted', resolved_by='steward', granted_files=['gone.py'])
        _submit_l0(queue, task_assignment.task_id, category='scope_violation')
        workflow, scheduler = _build_workflow(
            config, git_ops, task_assignment, queue, wt,
            steward_factory=_make_granting_steward(queue, task_assignment.task_id, ['new.py']),
        )
        workflow.initial_plan = {
            **dict(PLAN), 'dropped_files': [{'path': 'gone.py', 'reason': 'needed no change'}],
        }
        evrl_mock, _state = _make_evrl_returner([WorkflowOutcome.ESCALATED, WorkflowOutcome.DONE])
        _stub_resume_loop(workflow, evrl_mock)

        assert (await workflow.run()).outcome == WorkflowOutcome.DONE

        assert 'new.py' in workflow.plan['files']
        assert 'gone.py' not in workflow.plan['files']
        assert not any(
            'gone.py' in (persist_files or [])
            for _current, _needed, persist_files in scheduler.blast_radius_calls
        ), scheduler.blast_radius_calls

    async def test_scope_violation_resume_regrant_of_a_dropped_file_lands(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        """This round's ruling is newer than any drop on disk, so its re-grant of a dropped file lands (task 13175)."""
        wt = (await git_ops.create_worktree(task_assignment.task_id)).path
        queue = _EntryScanSignallingQueue(tmp_path / 'queue')
        _submit_l0(queue, task_assignment.task_id, category='scope_violation')
        resolved = asyncio.Event()
        queue.set_resolve_callback(lambda _esc: resolved.set())
        workflow, _scheduler = _build_workflow(
            config, git_ops, task_assignment, queue, wt,
            steward_factory=_make_granting_steward(
                queue, task_assignment.task_id, ['gone.py'], during_the_wait=True,
            ),
            escalation_event=resolved,
        )
        workflow.initial_plan = {
            **dict(PLAN), 'dropped_files': [{'path': 'gone.py', 'reason': 'needed no change'}],
        }
        evrl_mock, _state = _make_evrl_returner([WorkflowOutcome.ESCALATED, WorkflowOutcome.DONE])
        _stub_resume_loop(workflow, evrl_mock)

        assert (await workflow.run()).outcome == WorkflowOutcome.DONE

        assert 'gone.py' in workflow.plan['files']
        assert workflow.artifacts is not None
        on_disk = workflow.artifacts.read_plan()
        assert 'gone.py' in on_disk['files']
        assert 'gone.py' not in [entry.get('path') for entry in on_disk.get('dropped_files') or []]

    async def test_regrant_of_a_dropped_file_lands_when_resolved_before_the_wait(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        """The record that ended the round answers it even when resolved before the wait's entry scan (task 13175)."""
        wt = (await git_ops.create_worktree(task_assignment.task_id)).path
        queue = EscalationQueue(tmp_path / 'queue')
        _submit_l0(queue, task_assignment.task_id, category='scope_violation')
        workflow, _scheduler = _build_workflow(
            config, git_ops, task_assignment, queue, wt,
            steward_factory=_make_granting_steward(queue, task_assignment.task_id, ['gone.py']),
        )
        workflow.initial_plan = {
            **dict(PLAN), 'dropped_files': [{'path': 'gone.py', 'reason': 'needed no change'}],
        }
        evrl_mock, _state = _make_evrl_returner([WorkflowOutcome.ESCALATED, WorkflowOutcome.DONE])
        _stub_resume_loop(workflow, evrl_mock)

        assert (await workflow.run()).outcome == WorkflowOutcome.DONE

        assert workflow.artifacts is not None
        on_disk = workflow.artifacts.read_plan()
        assert 'gone.py' in on_disk['files']
        assert 'gone.py' in workflow.plan['files']

    async def test_resume_implementer_sees_a_grant_already_folded_on_disk(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        """A grant the harness already wrote to plan.json reaches the resumed turn's files though no widen is due (task 13175)."""
        wt = (await git_ops.create_worktree(task_assignment.task_id)).path
        queue = EscalationQueue(tmp_path / 'queue')
        _submit_l0(queue, task_assignment.task_id, category='scope_violation')
        workflow, _scheduler = _build_workflow(
            config, git_ops, task_assignment, queue, wt,
            steward_factory=_make_granting_steward(queue, task_assignment.task_id, ['new.py']),
        )
        outcomes = [WorkflowOutcome.ESCALATED, WorkflowOutcome.DONE]

        async def harness_folds_on_disk_then_escalate() -> WorkflowOutcome:
            if outcomes[0] is WorkflowOutcome.ESCALATED:
                assert workflow.artifacts is not None
                on_disk = workflow.artifacts.read_plan()
                on_disk['files'] = [*on_disk['files'], 'new.py']
                workflow.artifacts.write_plan(on_disk)
            return outcomes.pop(0) if len(outcomes) > 1 else outcomes[0]

        invoke_mock = _stub_resume_loop(workflow, AsyncMock(side_effect=harness_folds_on_disk_then_escalate))
        files_at_resume: list[list[str]] = []
        invoke_mock.side_effect = lambda *_a, **_k: (
            files_at_resume.append(list(workflow.plan['files'])) or AgentResult(success=True, output='')
        )

        assert (await workflow.run()).outcome == WorkflowOutcome.DONE

        assert files_at_resume and 'new.py' in files_at_resume[0]

    async def test_scope_violation_resume_does_not_write_back_a_stale_in_memory_file(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        """The fold widens plan.json as it is on disk, not a stale in-memory copy (task 13175)."""
        wt = (await git_ops.create_worktree(task_assignment.task_id)).path
        queue = EscalationQueue(tmp_path / 'queue')
        _submit_l0(queue, task_assignment.task_id, category='scope_violation')
        workflow, _scheduler = _build_workflow(
            config, git_ops, task_assignment, queue, wt,
            steward_factory=_make_granting_steward(queue, task_assignment.task_id, ['new.py']),
        )
        workflow.initial_plan = {**dict(PLAN), 'files': [*PLAN['files'], 'gone.py']}
        drop = {'path': 'gone.py', 'reason': 'dropped during the last implementer turn'}
        outcomes = [WorkflowOutcome.ESCALATED, WorkflowOutcome.DONE]

        async def drop_on_disk_then_escalate() -> WorkflowOutcome:
            if outcomes[0] is WorkflowOutcome.ESCALATED:
                assert workflow.artifacts is not None
                on_disk = workflow.artifacts.read_plan()
                on_disk['files'] = [path for path in on_disk['files'] if path != 'gone.py']
                on_disk['dropped_files'] = [drop]
                workflow.artifacts.write_plan(on_disk)
                assert 'gone.py' in workflow.plan['files']
            return outcomes.pop(0) if len(outcomes) > 1 else outcomes[0]

        _stub_resume_loop(workflow, AsyncMock(side_effect=drop_on_disk_then_escalate))

        assert (await workflow.run()).outcome == WorkflowOutcome.DONE

        assert workflow.artifacts is not None
        on_disk = workflow.artifacts.read_plan()
        assert 'new.py' in on_disk['files']
        assert 'gone.py' not in on_disk['files']
        assert on_disk['dropped_files'] == [drop]

    async def test_resume_consumes_same_module_grant(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        """A grant for a same-package sibling of an existing plan file must
        STILL be folded into plan.files/metadata.files on resume — task 2505
        (reviewer regression).

        The pre-fix resume-loop gate keyed on ``set(new_modules) !=
        set(self.modules)``; for a same-module grant that set is unchanged, so
        ``_set_task_scope`` was never called and neither plan.files nor
        metadata.files ever reflected the grant. The fix decouples the
        plan.files write from the module-change gate (fires whenever the file
        set actually widens) and persists metadata.files directly when the
        module set is unchanged.
        """
        # Same-package siblings: identical module set at config.lock_depth.
        f1, f2 = same_module_siblings(config.lock_depth)
        assert files_to_modules([f1], config.lock_depth) == files_to_modules(
            [f1, f2], config.lock_depth,
        ), (
            'precondition: F1 and F2 must map to the SAME module set at '
            f'lock_depth={config.lock_depth}'
        )

        wt_info = await git_ops.create_worktree(task_assignment.task_id)
        wt = wt_info.path
        queue = EscalationQueue(tmp_path / 'queue')
        _submit_l0(queue, task_assignment.task_id, category='scope_violation')
        workflow, scheduler = _build_workflow(
            config, git_ops, task_assignment, queue, wt,
            # Granting steward — grant the same-package sibling; lock is free
            # (blast_radius_result defaults to applied, though for a same-module widen no
            # blast-radius call is expected at all).
            steward_factory=_make_granting_steward(
                queue, task_assignment.task_id, [f2],
            ),
        )
        # Seed the plan with F1 only and the matching (single-module) lock set,
        # so the granted sibling F2 does NOT change the module set.
        workflow.initial_plan = {**dict(PLAN), 'files': [f1]}
        workflow.modules = files_to_modules([f1], config.lock_depth)
        evrl_mock, state = _make_evrl_returner(
            [WorkflowOutcome.ESCALATED, WorkflowOutcome.DONE],
        )
        invoke_mock = _stub_resume_loop(workflow, evrl_mock)

        outcome = (await workflow.run()).outcome

        assert outcome == WorkflowOutcome.DONE
        assert f2 in workflow.plan['files'], (
            f"granted same-module sibling {f2!r} must be folded into "
            f"plan.files; got {workflow.plan['files']!r}"
        )
        # Module set unchanged → NO handle_blast_radius_expansion call for the
        # grant (the reconcile no-ops when the module set doesn't change).
        assert all(
            f2 not in (persist_files or [])
            for _current, _needed, persist_files in scheduler.blast_radius_calls
        ), (
            'a same-module grant must not trigger a blast-radius call for the '
            f'grant; got {scheduler.blast_radius_calls!r}'
        )
        # metadata.files persisted DIRECTLY via update_task (blast-radius
        # no-op'd, so the persist must come from _set_task_scope's same-module
        # branch) — plan.files and metadata.files stay in lockstep.
        persisted_files = [
            md.get('files') for _tid, md in scheduler.update_task_calls
            if isinstance(md, dict)
        ]
        assert any(f2 in (files or []) for files in persisted_files), (
            'metadata.files must be persisted including the granted '
            f'sibling {f2!r}; update_task_calls={scheduler.update_task_calls!r}'
        )
        assert invoke_mock.await_count >= 1, (
            'Implementer must be resumed after the same-module grant is consumed.'
        )
        call_args = invoke_mock.await_args_list[0]
        role = call_args.args[0]
        assert getattr(role, 'name', '') == 'implementer', (
            f'Resume invocation must use IMPLEMENTER role; got {role!r}'
        )

    async def test_scope_violation_resume_granted_files_lock_conflict_requeues(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        """A granted scope expansion whose lock is held by a sibling task
        must REQUEUE rather than resume the implementer under a foreign
        lock — task 2505.

        Before the fix, ``_set_task_scope``'s ``False`` return (lock
        conflict) was never checked in the resume loop, so the implementer
        would still be resumed even though the scheduler had already
        requeued the task to pending on its own conflicting-lock branch.
        """
        wt_info = await git_ops.create_worktree(task_assignment.task_id)
        wt = wt_info.path
        queue = EscalationQueue(tmp_path / 'queue')
        _submit_l0(queue, task_assignment.task_id, category='scope_violation')
        workflow, scheduler = _build_workflow(
            config, git_ops, task_assignment, queue, wt,
            steward_factory=_make_granting_steward(
                queue, task_assignment.task_id, ['new.py'],
            ),
        )
        workflow.modules = files_to_modules(PLAN['files'], config.lock_depth)
        # Sibling holds the additional lock the grant needs.
        scheduler.blast_radius_result = BlastRadiusResult(applied=False)
        evrl_mock, state = _make_evrl_returner(
            [WorkflowOutcome.ESCALATED, WorkflowOutcome.DONE],
        )
        invoke_mock = _stub_resume_loop(workflow, evrl_mock)

        report = await workflow.run()

        assert report.outcome == WorkflowOutcome.REQUEUED, (
            f'Expected REQUEUED on a scope-grant lock conflict, got '
            f'{report.outcome!r}'
        )
        assert state['count'] == 1, (
            '_execute_verify_review_loop must be entered exactly once — no '
            'resume re-entry once the scope grant hits a lock conflict.'
        )
        assert invoke_mock.await_count == 0, (
            'Implementer must NOT be resumed while the granted file lock '
            'is held by a sibling task.'
        )

    async def test_a_scope_request_filed_by_the_resumed_implementer_is_applied(
        self, config, git_ops, task_assignment, tmp_path, monkeypatch,
    ):
        """The escalation resume is an implementer session, so it ends at a
        scope-request boundary like an execute iteration does (task 3090).

        Without it, a request the resumed implementer files is left in
        scope_requests.json and the reported file is edited unlocked.
        """
        wt_info = await git_ops.create_worktree(task_assignment.task_id)
        wt = wt_info.path
        queue = EscalationQueue(tmp_path / 'queue')
        _submit_l0(queue, task_assignment.task_id, category='scope_violation')
        workflow, scheduler = _build_workflow(
            config, git_ops, task_assignment, queue, wt,
            steward_factory=_make_resolving_steward(
                queue, task_assignment.task_id,
            ),
        )
        evrl_mock, _state = _make_evrl_returner(
            [WorkflowOutcome.ESCALATED, WorkflowOutcome.DONE],
        )
        monkeypatch.setattr(workflow, '_execute_verify_review_loop', evrl_mock)
        invocations = 0

        async def resumed_implementer(*_args, **_kwargs) -> AgentResult:
            nonlocal invocations
            invocations += 1
            if invocations == 1:
                assert workflow.artifacts is not None
                workflow.artifacts.write_scope_request(
                    ScopeRequest('new.py', 'plan omitted it'),
                )
            return AgentResult(success=True, output='')

        invoke_mock = AsyncMock(side_effect=resumed_implementer)
        monkeypatch.setattr(workflow, '_invoke', invoke_mock)

        outcome = (await workflow.run()).outcome

        assert outcome == WorkflowOutcome.DONE
        role = invoke_mock.await_args_list[0].args[0]
        assert getattr(role, 'name', '') == 'implementer'
        assert workflow.artifacts is not None
        assert 'new.py' in workflow.artifacts.read_plan()['files']
        assert len(scheduler.acquire_uncontested_calls) == 1
        assert scheduler.acquire_uncontested_calls[0][2] == ScopeDriftReason.IMPLEMENT_SCOPE_EXPANDED
        assert workflow.artifacts.read_scope_requests() == ()

    async def test_a_brief_a_prior_dispatch_left_waiting_reaches_the_resumed_implementer(
        self, config, git_ops, task_assignment, tmp_path, monkeypatch,
    ):
        """A contested scope-drift report no writer received outlives its dispatch (task 3090).

        It waits in the task root, so this dispatch's first writer session is
        briefed with it, and having taken a turn, consumes it.
        """
        wt = await _make_advanced_worktree(git_ops, task_assignment.task_id)
        left_waiting = build_scope_drift_report(
            ['held.py'], [Blocker('held.py', '777', BlockerKind.HELD)],
            lock_depth=config.lock_depth, boundary=ScopeBoundary.EXECUTE,
            role='implementer', iteration=1, task_id=task_assignment.task_id,
        )
        # This harness runs the eval-mode external-worktree path, whose task
        # root is its lane root (workflow.py::TaskWorkflow._artifact_roots).
        lane_root = TaskArtifacts.for_task(wt, task_assignment.task_id).lane_root
        prior_dispatch = TaskArtifacts(wt, meta_root=lane_root, task_root=lane_root)
        lane_root.mkdir(parents=True, exist_ok=True)
        prior_dispatch.write_scope_drift_brief(left_waiting)
        queue = EscalationQueue(tmp_path / 'queue')
        _submit_l0(queue, task_assignment.task_id)
        workflow, _scheduler = _build_workflow(
            config, git_ops, task_assignment, queue, wt,
            steward_factory=_make_resolving_steward(
                queue, task_assignment.task_id,
            ),
        )
        evrl_mock, _state = _make_evrl_returner(
            [WorkflowOutcome.ESCALATED, WorkflowOutcome.DONE],
        )
        monkeypatch.setattr(workflow, '_execute_verify_review_loop', evrl_mock)
        briefed: list[object] = []

        async def build_resume_prompt(
            task, plan, escalation_summary, resolution, worktree=None, scope_drift=None,
        ):
            briefed.append(scope_drift)
            return 'Resume'

        monkeypatch.setattr(workflow.briefing, 'build_resume_prompt', build_resume_prompt)

        async def invoke_taking_a_turn(role, build_prompt, cwd, output_schema=None, **_kwargs):
            await build_prompt()
            return AgentResult(success=True, output='', turns=2)

        monkeypatch.setattr(workflow, '_invoke', invoke_taking_a_turn)

        outcome = (await workflow.run()).outcome

        assert outcome == WorkflowOutcome.DONE
        assert briefed == [left_waiting]
        assert prior_dispatch.read_scope_drift_brief() is None

    async def test_already_on_main_short_circuit_runs_before_status_check(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        """If branch is already on main at resolution time, the existing
        already-on-main short-circuit must run BEFORE Fix 1's status check.

        Otherwise a steward-driven merge (which sets status to 'deferred' as a
        bookkeeping move while the merge lands externally) would be misread as
        'preserve and exit BLOCKED' instead of taking the already-merged path.
        """
        # Use a fresh worktree (HEAD == main) so is_ancestor returns True.
        wt_info = await git_ops.create_worktree(task_assignment.task_id)
        wt = wt_info.path
        queue = EscalationQueue(tmp_path / 'queue')
        _submit_l0(queue, task_assignment.task_id)
        scheduler = FakeScheduler()
        workflow, _ = _build_workflow(
            config, git_ops, task_assignment, queue, wt,
            scheduler=scheduler,
            # Steward sets deferred — Fix 1 would otherwise return BLOCKED here.
            steward_factory=_make_status_setting_steward(
                queue, scheduler, task_assignment.task_id, 'deferred',
            ),
        )
        # This fixture's worktree is fresh/empty (no commits), so it has no
        # real implementation work — in eval mode, _setup_worktree_and_artifacts
        # re-stamps base_commit to the current worktree HEAD (task 2504
        # subtlety B), making the SHA-primary has-work signal unreachable
        # through the natural run() flow. This test's purpose is ORDERING
        # (already-on-main short-circuit runs before the Fix-1 status
        # check), not the has-work predicate itself, so stub has_work=True
        # to keep it decoupled from the (now-fixed) empty-branch semantics
        # while still exercising the real is_ancestor check.
        #
        # Cross-ref: test_scope_violation_resume_clean_tree_reinvokes_implementer
        # (above) is the canonical coverage for the has_work=False resume
        # path — it uses no stub, so a regression there can't be masked by
        # this test's has_work=True stub. Together the two tests cover both
        # the short-circuit ordering (this test) and the has-work predicate
        # itself (that test).
        workflow._has_prior_implementation = MagicMock(  # type: ignore[method-assign]
            return_value=_PriorImplStatus(
                has_work=True,
                entries=[ImplementerIteration(
                    iteration=1, steps_completed=('step-1',), summary='step-1',
                )],
                base_commit='base',
            ),
        )
        evrl_mock, state = _make_evrl_returner(
            [WorkflowOutcome.ESCALATED, WorkflowOutcome.DONE],
        )
        invoke_mock = _stub_resume_loop(workflow, evrl_mock)

        outcome = (await workflow.run()).outcome

        # already-on-main path → break → eval-mode skip MERGE → SUCCESS → DONE.
        # If Fix 1 ran first (regression) the outcome would be BLOCKED.
        assert outcome == WorkflowOutcome.DONE, (
            f'Expected DONE via already-on-main path, got {outcome!r}; '
            'Fix 1 must NOT preempt the already-on-main short-circuit.'
        )
        assert invoke_mock.await_count == 0, (
            'No implementer resume on the already-on-main path.'
        )


# ---------------------------------------------------------------------------
# _set_task_scope — orchestrator-side plan.files widen (task 2505)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestSetTaskScope:
    """Unit tests for ``TaskWorkflow._set_task_scope`` — the single choke
    point that widens plan.json (via ``artifacts.set_plan_files``) and
    reconciles the scheduler's file-locks/metadata.files
    (``_reconcile_scope_locks``) outside the architect/plan-boundary flow.
    Consumed by the resume-path scope-grant logic added later in task 2505.
    """

    async def _build(self, config, git_ops, task_assignment, tmp_path):
        """Shared setup: a workflow with artifacts/plan wired directly
        (no run()), stamped-owned by the workflow's own session_id."""
        wt_info = await git_ops.create_worktree(task_assignment.task_id)
        wt = wt_info.path
        queue = EscalationQueue(tmp_path / 'queue')
        workflow, scheduler = _build_workflow(
            config, git_ops, task_assignment, queue, wt,
        )
        workflow.artifacts = TaskArtifacts(wt)
        workflow.artifacts.init(task_assignment.task_id, 'X', 'Y')
        plan = dict(PLAN)
        plan['files'] = ['lib.py']
        workflow.artifacts.write_plan(plan)
        workflow.artifacts.confirm_injected_plan()
        workflow.artifacts.stamp_plan_provenance(workflow.session_id)
        workflow.plan = workflow.artifacts.read_plan()
        return workflow, scheduler

    async def test_success_widens_plan_and_modules(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        workflow, scheduler = await self._build(
            config, git_ops, task_assignment, tmp_path,
        )
        artifacts = workflow.artifacts
        assert artifacts is not None

        result = await workflow._set_task_scope(['lib.py', 'new.py'])

        assert result.applied is True
        on_disk = artifacts.read_plan()
        assert on_disk['files'] == ['lib.py', 'new.py']
        assert artifacts.validate_plan_owner(workflow.session_id) is True
        assert len(scheduler.blast_radius_calls) == 1, (
            'exactly one handle_blast_radius_expansion call expected'
        )
        _current, _needed, persist_files = scheduler.blast_radius_calls[0]
        assert persist_files == ['lib.py', 'new.py']
        assert workflow.modules == files_to_modules(
            ['lib.py', 'new.py'], config.lock_depth,
        )

    async def test_lock_conflict_leaves_modules_unchanged_but_widens_plan(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        workflow, scheduler = await self._build(
            config, git_ops, task_assignment, tmp_path,
        )
        artifacts = workflow.artifacts
        assert artifacts is not None
        original_modules = list(workflow.modules)
        scheduler.blast_radius_result = BlastRadiusResult(applied=False)

        result = await workflow._set_task_scope(['lib.py', 'new.py'])

        assert result.applied is False
        assert workflow.modules == original_modules, (
            'self.modules must stay unchanged on a lock conflict — the '
            'scheduler already requeued the task holding the ORIGINAL lock.'
        )
        on_disk = artifacts.read_plan()
        assert on_disk['files'] == ['lib.py', 'new.py'], (
            'plan.json must still be widened on conflict — the scheduler '
            'persists metadata.files=new_files on its requeue branch too, '
            'so plan.files must match metadata.files even when the lock '
            'could not be acquired.'
        )

    async def test_same_module_widen_persists_plan_and_metadata_without_blast(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        """A grant whose file maps to a module the task already locks must
        still persist metadata.files DIRECTLY — task 2505 (reviewer regression).

        ``handle_blast_radius_expansion`` persists ``metadata.files`` ONLY on a
        module change; a same-module widen no-ops that call. Without the
        direct persist, plan.files would be widened while metadata.files stayed
        behind — the exact divergence the MERGE-entry ``_check_scope_invariant``
        tripwire is built to catch.
        """
        # Two files co-located in the same package: at config.lock_depth the
        # module set is identical with or without F2 — a genuine same-module
        # widen (self-validating precondition asserted first).
        f1, f2 = same_module_siblings(config.lock_depth)
        assert files_to_modules([f1], config.lock_depth) == files_to_modules(
            [f1, f2], config.lock_depth,
        ), (
            'precondition: F1 and F2 must map to the SAME module set at '
            f'lock_depth={config.lock_depth}; got '
            f'{files_to_modules([f1], config.lock_depth)!r} vs '
            f'{files_to_modules([f1, f2], config.lock_depth)!r}'
        )

        wt_info = await git_ops.create_worktree(task_assignment.task_id)
        wt = wt_info.path
        queue = EscalationQueue(tmp_path / 'queue')
        workflow, scheduler = _build_workflow(
            config, git_ops, task_assignment, queue, wt,
        )
        workflow.artifacts = TaskArtifacts(wt)
        workflow.artifacts.init(task_assignment.task_id, 'X', 'Y')
        plan = dict(PLAN)
        plan['files'] = [f1]
        workflow.artifacts.write_plan(plan)
        workflow.artifacts.confirm_injected_plan()
        workflow.artifacts.stamp_plan_provenance(workflow.session_id)
        workflow.plan = workflow.artifacts.read_plan()
        workflow.modules = files_to_modules([f1], config.lock_depth)
        modules_before = list(workflow.modules)

        result = await workflow._set_task_scope([f1, f2])

        assert result.applied is True
        assert workflow.modules == modules_before, (
            'self.modules must be UNCHANGED on a same-module widen'
        )
        assert scheduler.blast_radius_calls == [], (
            'a same-module widen must NOT call handle_blast_radius_expansion '
            f'(module set unchanged); got {scheduler.blast_radius_calls!r}'
        )
        on_disk = workflow.artifacts.read_plan()
        assert on_disk['files'] == [f1, f2], (
            f'plan.json must be widened to include {f2!r}; got {on_disk["files"]!r}'
        )
        assert workflow.artifacts.validate_plan_owner(workflow.session_id) is True
        persisted_files = [
            md.get('files') for _tid, md in scheduler.update_task_calls
            if isinstance(md, dict)
        ]
        assert any(f2 in (files or []) for files in persisted_files), (
            'metadata.files must be persisted DIRECTLY (via update_task) '
            f'including {f2!r} on a same-module widen, since '
            'handle_blast_radius_expansion no-ops and never persists it; '
            f'update_task_calls={scheduler.update_task_calls!r}'
        )


# ---------------------------------------------------------------------------
# _check_scope_invariant — plan.files vs metadata.files tripwire (task 2505)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestCheckScopeInvariant:
    """Unit tests for ``TaskWorkflow._check_scope_invariant`` — the MERGE-entry
    tripwire that surfaces a plan.files/metadata.files divergence with a
    WARNING + infra_issue escalation, fail-safe when the task can't be read.
    """

    def _build(self, config, git_ops, task_assignment, tmp_path):
        queue = EscalationQueue(tmp_path / 'queue')
        scheduler = FakeScheduler()
        workflow = TaskWorkflow(
            assignment=task_assignment,
            config=config,
            git_ops=git_ops,
            scheduler=scheduler,  # type: ignore[arg-type]
            briefing=FakeBriefing(),  # type: ignore[arg-type]
            mcp=FakeMcp(),  # type: ignore[arg-type]
            escalation_queue=queue,
        )
        return workflow, scheduler, queue

    # Sentinel default for `_arrange`'s `metadata_files` param — distinct from
    # `None`/`[]` (both legitimate file lists) — meaning "leave
    # scheduler.task_data empty", i.e. the get_task()-returns-None shape.
    _NO_TASK_DATA = object()

    def _arrange(
        self, config, git_ops, task_assignment, tmp_path, plan_files,
        metadata_files=_NO_TASK_DATA,
    ):
        """``_build`` plus the ``workflow.plan`` / ``scheduler.task_data``
        wiring every test in this class needs, so the task-dict shape
        (``{'id': ..., 'metadata': {'files': ...}}``) that
        ``_check_scope_invariant`` reads lives in exactly one place. Pass
        ``metadata_files`` to populate ``scheduler.task_data`` normally;
        omit it (the sentinel default) to leave ``scheduler.task_data``
        empty, which is what the ``get_task``-returns-``None`` fail-safe
        test needs.
        """
        workflow, scheduler, queue = self._build(
            config, git_ops, task_assignment, tmp_path,
        )
        workflow.plan = {'files': plan_files}
        if metadata_files is not self._NO_TASK_DATA:
            scheduler.task_data[task_assignment.task_id] = {
                'id': task_assignment.task_id,
                'metadata': {'files': metadata_files},
            }
        return workflow, scheduler, queue

    async def test_divergent_plan_and_metadata_files_escalates(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        # A genuine cross-MODULE divergence must escalate. At lock_depth=2 the
        # top-level files 'a.py' and 'b.py' normalize to DISTINCT modules, so
        # {'a.py','b.py'} != {'a.py'} at module granularity too — the tripwire
        # (now module-granular, task 2505 reviewer amendment) still fires.
        # PLAN-EXTRA / UNSAFE direction (task 3429): plan.files needs a lock
        # module that metadata.files does not cover — this is the direction
        # the narrowed containment check must still catch.
        plan_files = ['a.py', 'b.py']
        metadata_files = ['a.py']
        plan_modules = set(files_to_modules(plan_files, config.lock_depth))
        metadata_modules = set(files_to_modules(metadata_files, config.lock_depth))
        assert plan_modules != metadata_modules, (
            'precondition: this test must exercise a genuine cross-MODULE '
            f'divergence at lock_depth={config.lock_depth}'
        )
        assert plan_modules - metadata_modules, (
            'precondition: this must be a PLAN-EXTRA divergence — plan.files '
            'needs a lock module metadata.files does not cover — at '
            f'lock_depth={config.lock_depth}; plan_modules={plan_modules!r} '
            f'metadata_modules={metadata_modules!r}'
        )
        workflow, scheduler, queue = self._arrange(
            config, git_ops, task_assignment, tmp_path, plan_files, metadata_files,
        )

        await workflow._check_scope_invariant()

        pending = queue.get_by_task(task_assignment.task_id, status='pending')
        infra_issues = [e for e in pending if e.category == 'infra_issue']
        assert infra_issues, (
            'expected an infra_issue escalation for the plan/metadata files '
            f'divergence; pending escalations: {pending!r}'
        )

    async def test_same_module_file_divergence_no_escalation(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        """A same-module file-level difference must NOT escalate — task 2505
        reviewer amendment (false-positive fix).

        ``metadata.files`` is only persisted by ``handle_blast_radius_expansion``,
        which no-ops when the module set is unchanged, so the normal architect
        widen — author declares one file; architect plans that plus a
        same-package sibling — legitimately leaves plan.files and
        metadata.files differing at file level while the LOCK-MODULE sets (and
        thus the locks and the merge) agree. The MERGE-entry tripwire must not
        fire a blocking infra_issue for that benign case. This FAILS under the
        old file-granularity comparison (which would escalate) and passes under
        the module-granularity comparison.
        """
        _f1, _f2 = same_module_siblings(config.lock_depth)
        plan_files = [_f1, _f2]
        metadata_files = [_f1]
        # Self-validating precondition: genuinely same-module but file-divergent.
        assert files_to_modules(plan_files, config.lock_depth) == files_to_modules(
            metadata_files, config.lock_depth,
        ), (
            'precondition: F-set must map to the SAME module set at '
            f'lock_depth={config.lock_depth}'
        )
        assert set(plan_files) != set(metadata_files), (
            'precondition: the file lists must genuinely differ (else this '
            'would collapse into the consistent-files case)'
        )
        workflow, scheduler, queue = self._arrange(
            config, git_ops, task_assignment, tmp_path, plan_files, metadata_files,
        )

        await workflow._check_scope_invariant()

        assert queue.get_by_task(task_assignment.task_id, status='pending') == [], (
            'a benign same-module file addition (locks unaffected) must NOT '
            'fire the blocking infra_issue tripwire — comparison is at '
            'lock-module granularity, not file granularity'
        )

    @pytest.mark.parametrize(('plan_files', 'metadata_files'), [
        pytest.param(['a.py', 'b.py'], ['a.py', 'b.py'], id='equal-lists'),
        pytest.param(['pkg_a/mod/x.py'], 'pkg_a/mod/x.py', id='plain-string-files'),
    ])
    async def test_consistent_plan_and_metadata_files_no_escalation(
        self, config, git_ops, task_assignment, tmp_path, plan_files, metadata_files,
    ):
        workflow, scheduler, queue = self._arrange(
            config, git_ops, task_assignment, tmp_path, plan_files, metadata_files,
        )

        await workflow._check_scope_invariant()

        assert queue.get_by_task(task_assignment.task_id, status='pending') == [], (
            'no escalation should be filed when plan.files and '
            'metadata.files already agree'
        )

    async def test_get_task_none_is_fail_safe_no_escalation_no_raise(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        # metadata_files intentionally omitted -> scheduler.task_data left
        # empty -> get_task() -> None.
        workflow, scheduler, queue = self._arrange(
            config, git_ops, task_assignment, tmp_path, ['a.py', 'b.py'],
        )

        await workflow._check_scope_invariant()  # must not raise

        assert queue.get_by_task(task_assignment.task_id, status='pending') == [], (
            'an unreadable task must be treated as "cannot check", not '
            '"divergent" — no escalation on a transient read failure'
        )

    async def test_metadata_module_superset_of_plan_no_escalation(
        self, config, git_ops, task_assignment, tmp_path, caplog,
    ):
        """SAFE direction (task 3429): metadata.files a strict module
        SUPERSET of plan.files must NOT escalate.

        Mirrors the measured structural false-positive class (7 of the 9
        PLAN-MISSING divergence strands on 2026-08-06): the extra file is the
        task's OWN TEST FILE living in a sibling directory. metadata.files is
        the sole input the scheduler derives this task's file locks from, so
        a module SUPERSET means the held locks are wider than the plan
        needs — that cannot let two tasks collide, it can only
        over-serialise — so this must not fire the blocking L0 that gates
        the merge. The safe direction must still stay observable, so it is
        logged at INFO instead of vanishing silently.
        """
        plan_files = ['scripts/foo.sh']
        metadata_files = ['scripts/foo.sh', 'scripts/tests/test_foo.py']
        plan_modules = set(files_to_modules(plan_files, config.lock_depth))
        metadata_modules = set(
            files_to_modules(metadata_files, config.lock_depth)
        )
        assert plan_modules < metadata_modules, (
            'precondition: metadata_modules must be a STRICT superset of '
            f'plan_modules at lock_depth={config.lock_depth}; '
            f'plan_modules={plan_modules!r} metadata_modules={metadata_modules!r}'
        )
        workflow, scheduler, queue = self._arrange(
            config, git_ops, task_assignment, tmp_path, plan_files, metadata_files,
        )

        with caplog.at_level(logging.INFO, logger='orchestrator.workflow'):
            await workflow._check_scope_invariant()

        assert queue.get_by_task(task_assignment.task_id, status='pending') == [], (
            'a metadata.files module SUPERSET is a wider-than-needed lock '
            'set — it cannot let two tasks collide, only over-serialise — '
            'so it must NOT file the blocking L0 that gates the merge'
        )
        extra_modules = sorted(metadata_modules - plan_modules)
        info_messages = [
            r.getMessage() for r in caplog.records if r.levelno == logging.INFO
        ]
        matching = [
            msg for msg in info_messages
            if task_assignment.task_id in msg
            and all(mod in msg for mod in extra_modules)
        ]
        assert matching, (
            'expected an INFO log naming the task id and the extra metadata '
            f'module(s) {extra_modules!r} so the benign-superset direction '
            f'stays observable; INFO records: {info_messages!r}'
        )

    async def test_both_ways_divergence_escalates_and_detail_names_uncovered_modules(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        """BOTH-WAYS divergence (the measured task-3105 shape): each side has
        a module the other lacks. The narrowed containment predicate must
        still catch this — plan_modules - metadata_modules is non-empty — and
        the escalation detail must name exactly which modules the locks do
        not cover, instead of the old false "these derive DIFFERENT
        lock-module sets ... keep the module sets in lockstep" claim, which
        is false for the benign-superset population this record class now
        also has to describe accurately.
        """
        plan_files = ['scripts/foo.sh', 'pkg/impl.py']
        metadata_files = ['scripts/foo.sh', 'scripts/tests/test_foo.py']
        plan_modules = set(files_to_modules(plan_files, config.lock_depth))
        metadata_modules = set(
            files_to_modules(metadata_files, config.lock_depth)
        )
        uncovered = plan_modules - metadata_modules
        assert uncovered, (
            'precondition: plan.files must need a module metadata.files '
            f'does not cover at lock_depth={config.lock_depth}; '
            f'plan_modules={plan_modules!r} metadata_modules={metadata_modules!r}'
        )
        assert metadata_modules - plan_modules, (
            'precondition: this must be a genuine BOTH-WAYS divergence, not '
            f'a plain PLAN-EXTRA — metadata_modules={metadata_modules!r} '
            f'must also hold a module plan_modules={plan_modules!r} lacks'
        )
        workflow, scheduler, queue = self._arrange(
            config, git_ops, task_assignment, tmp_path, plan_files, metadata_files,
        )

        await workflow._check_scope_invariant()

        pending = queue.get_by_task(task_assignment.task_id, status='pending')
        infra_issues = [e for e in pending if e.category == 'infra_issue']
        assert len(infra_issues) == 1, (
            f'expected exactly one infra_issue escalation; pending={pending!r}'
        )
        esc = infra_issues[0]
        for module in sorted(uncovered):
            assert module in esc.detail, (
                f'expected uncovered module {module!r} to be named in the '
                f'escalation detail so triage knows exactly what is not '
                f'covered; detail={esc.detail!r}'
            )
        assert esc.severity == 'blocking', 'PRD D11 keeps the gate'
        assert esc.category == 'infra_issue', 'PRD D11 keeps the gate'

    async def test_empty_plan_files_with_nonempty_metadata_escalates(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        """Robustness (review amendment, task 3429): an EMPTY plan.files is
        not evidence of a safe metadata.files superset — containment
        (``uncovered = plan_modules - metadata_modules``) is vacuously empty
        for an empty LHS regardless of what metadata_modules holds, so it
        looks identical to a lost/never-populated plan.files. Must escalate
        (loud-over-silent-degradation), not fall into the benign-superset
        INFO path.
        """
        plan_files = []
        metadata_files = ['a.py']
        plan_modules = set(files_to_modules(plan_files, config.lock_depth))
        metadata_modules = set(
            files_to_modules(metadata_files, config.lock_depth)
        )
        assert not plan_modules and metadata_modules, (
            'precondition: plan_modules must be empty and metadata_modules '
            f'non-empty; plan_modules={plan_modules!r} '
            f'metadata_modules={metadata_modules!r}'
        )
        workflow, scheduler, queue = self._arrange(
            config, git_ops, task_assignment, tmp_path, plan_files, metadata_files,
        )

        await workflow._check_scope_invariant()

        pending = queue.get_by_task(task_assignment.task_id, status='pending')
        infra_issues = [e for e in pending if e.category == 'infra_issue']
        assert infra_issues, (
            'an empty plan.files next to non-empty metadata.files must '
            f'escalate, not be treated as a benign superset; pending={pending!r}'
        )
        assert infra_issues[0].severity == 'blocking', 'PRD D11 keeps the gate'

    async def test_all_directory_plan_files_with_nonempty_metadata_escalates(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        """Same robustness gap, reached via the other route: every
        plan.files entry is directory-shaped (no recognised file
        extension), so ``strip_directory_locks`` alpha-strips the list
        to empty before ``_check_scope_invariant`` ever computes
        ``plan_modules`` — structurally identical to a genuinely empty
        plan.files from this method's point of view, and must escalate for
        the same reason.
        """
        from shared.locking import is_file_path, strip_directory_locks

        plan_files = ['pkg']  # directory-shaped: no '.', stripped on sanitize
        metadata_files = ['a.py']
        assert not is_file_path(plan_files[0]), (
            'precondition: the fixture file must be directory-shaped (no '
            f'recognised extension); is_file_path({plan_files[0]!r}) says '
            'otherwise'
        )
        sanitized_plan_files = strip_directory_locks(plan_files)
        plan_modules = set(
            files_to_modules(sanitized_plan_files, config.lock_depth)
        )
        metadata_modules = set(
            files_to_modules(metadata_files, config.lock_depth)
        )
        assert not plan_modules and metadata_modules, (
            'precondition: an all-directory plan_files must derive NO lock '
            f'modules once sanitized (mirroring _check_scope_invariant\'s '
            f'own strip_directory_locks call); '
            f'sanitized={sanitized_plan_files!r} plan_modules={plan_modules!r}'
        )
        workflow, scheduler, queue = self._arrange(
            config, git_ops, task_assignment, tmp_path, plan_files, metadata_files,
        )

        await workflow._check_scope_invariant()

        pending = queue.get_by_task(task_assignment.task_id, status='pending')
        infra_issues = [e for e in pending if e.category == 'infra_issue']
        assert infra_issues, (
            'an all-directory plan.files (alpha-stripped to empty) next to '
            f'non-empty metadata.files must escalate; pending={pending!r}'
        )


# ---------------------------------------------------------------------------
# Regression: workflow passes real prompt (not 'continue') to invoke_with_cap_retry
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestRealPromptPassedToCliInvokeOnResume:
    """Regression for task 1462: workflow must pass the real task prompt to
    invoke_with_cap_retry even when resuming via a recovered sidecar session.

    Before the fix, workflow.py:3753 overwrote invoke_prompt = 'continue' and
    passed that as prompt= to invoke_with_cap_retry.  cli_invoke then captured
    original_prompt = 'continue', so on fresh-fallback the agent started with
    zero context.  After the fix, workflow hands down a builder of the real
    prompt (since task 6657 its only prompt source) and cli_invoke owns the
    substitution.
    """

    async def test_invoke_passes_real_prompt_when_resuming_via_sidecar(
        self, config, git_ops, task_assignment,
    ):
        """_invoke hands invoke_with_cap_retry the real task prompt's builder alongside
        resume_session_id, so a fresh fallback is briefed with the real prompt, not the
        continuation string (task 6657: the builder is the only prompt source)."""
        wt_info = await git_ops.create_worktree(task_assignment.task_id)
        cwd = wt_info.path

        workflow = TaskWorkflow(
            assignment=task_assignment,
            config=config,
            git_ops=git_ops,
            scheduler=FakeScheduler(),  # type: ignore[arg-type]
            briefing=FakeBriefing(),  # type: ignore[arg-type]
            mcp=None,
            resume_session_id={'session_id': 'sid-1', 'role': 'implementer'},
        )
        # Ensure artifacts is None so write_agent_session is skipped.
        workflow.artifacts = None

        with patch(
            'orchestrator.workflow.invoke_with_cap_retry',
            new_callable=AsyncMock,
            return_value=AgentResult(success=True, output=''),
        ) as mock_cap_retry:
            await workflow._invoke(IMPLEMENTER, fixed_prompt('REAL TASK PROMPT'), cwd, trigger=DIRECT_INVOKE_TRIGGER)

        assert mock_cap_retry.await_count == 1, 'invoke_with_cap_retry must be called once'
        assert mock_cap_retry.await_args is not None, 'await_args must not be None'
        call_kwargs = mock_cap_retry.await_args.kwargs
        assert 'prompt' not in call_kwargs
        assert await built_prompt(call_kwargs) == 'REAL TASK PROMPT', (
            'workflow._invoke must hand down a builder of the real task prompt, '
            'not the continuation string.'
        )
        assert call_kwargs.get('resume_session_id') == 'sid-1', (
            f"Expected resume_session_id='sid-1' but got {call_kwargs.get('resume_session_id')!r}."
        )


# ---------------------------------------------------------------------------
# Regression: config.timeouts.startup_grace_secs reaches the watchdog
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestStartupGraceSecsReachesWatchdog:
    """config.timeouts.startup_grace_secs must be forwarded to invoke_with_cap_retry.

    Step-13 RED: _invoke does not yet pass startup_grace_secs, so the config
    field is a dead knob — editing config.yaml has no effect on the watchdog.
    After step-14 it is threaded end-to-end:
    config.yaml → TimeoutsConfig.startup_grace_secs → _invoke →
    invoke_with_cap_retry → invoke_agent → _invoke_claude_with_sandbox →
    {sandbox _run_subprocess | invoke_claude_agent → _invoke_claude → _run_subprocess}
    """

    async def test_config_startup_grace_secs_reaches_invoke_with_cap_retry(
        self, config, git_ops, task_assignment,
    ):
        """_invoke forwards config.timeouts.startup_grace_secs to invoke_with_cap_retry.

        Fails today: _invoke does not pass startup_grace_secs, so the captured
        kwarg is absent/None != 77.0.
        """
        config.timeouts.startup_grace_secs = 77.0

        wt_info = await git_ops.create_worktree(task_assignment.task_id)
        cwd = wt_info.path

        workflow = TaskWorkflow(
            assignment=task_assignment,
            config=config,
            git_ops=git_ops,
            scheduler=FakeScheduler(),  # type: ignore[arg-type]
            briefing=FakeBriefing(),  # type: ignore[arg-type]
            mcp=None,
        )
        workflow.artifacts = None

        with patch(
            'orchestrator.workflow.invoke_with_cap_retry',
            new_callable=AsyncMock,
            return_value=AgentResult(success=True, output=''),
        ) as mock_cap_retry:
            await workflow._invoke(IMPLEMENTER, fixed_prompt('PROMPT'), cwd, trigger=DIRECT_INVOKE_TRIGGER)

        assert mock_cap_retry.await_count == 1, 'invoke_with_cap_retry must be called once'
        assert mock_cap_retry.await_args is not None, 'await_args must be set after one await'
        call_kwargs = mock_cap_retry.await_args.kwargs
        assert call_kwargs.get('startup_grace_secs') == 77.0, (
            f'Expected startup_grace_secs=77.0 forwarded to invoke_with_cap_retry; '
            f'got {call_kwargs.get("startup_grace_secs")!r}. '
            'workflow._invoke must thread config.timeouts.startup_grace_secs end-to-end.'
        )
