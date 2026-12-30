"""The session-trigger scene: one real task worktree whose agent sessions record what caused them.

It drives ``test_workflow_session_triggers.py`` and
``test_steward_session_trigger.py`` (task 12339), modelled on
orchestrator/tests/_task_verify_red_scene.py::TaskVerifyRedScene. The scene
holds what outlives a dispatch: a real repo and task worktree, a real GitOps,
a real OrchestratorConfig, the task's durable roots, a real EscalationQueue and
one runs.db that every dispatch opens under its own run id. Each ``dispatch``
builds a FRESH TaskWorkflow over the plan on disk and awaits the real
``_execute_verify_review_loop``, so EXECUTE, VERIFY and the debugger loop run
for real, as do the replan and the amendment a review sends it to, and the
resumes a ceiling kill, a lost MCP server or a restart leads to. The other
legs start the remaining sessions through their real entry points: a real
TaskSteward handling an escalation, the merge phase's handling of a blocked
outcome (whose L0 a real steward answers) and of a conflict (which runs the
merger), and a dry-run unblock investigation. Four things are faked:

- the task verify, at the ``TaskWorkflow(task_verify=...)`` port, answering
  each call with the next scripted verdict;
- the agent subprocess, at the ``invoke_with_cap_retry`` that
  orchestrator.workflow, orchestrator.steward and orchestrator.dry_run_unblock
  each import: invocation n runs ``actions[n]`` against the scene and reports
  cost, duration and tokens distinct to n (:func:`spend_of`); an action may
  end its session otherwise than in success (:class:`SessionEnd`);
- the reviewers, at ``TaskWorkflow._review``: each review answers with the
  next scripted aggregation, or passes when none is scripted;
- the steward's collaborators, built by the suite's ``make_steward`` fixture
  over the scene's queue and runs.db. Its worktree is a directory of its own,
  because the fixture seeds a ``.task/`` that would overwrite the task's plan;
  the stand-in agent never reads the cwd it is given.

Every reach into workflow internals lives in this module, so the test file
reads as postconditions only. They are recorded as merge-lane ratchet raise
orchestrator/tests/merge_lane_ratchet_raises/12339-732b6bc208ae.json, and the
follow-up filed as ticket tkt_0RYJ9D9AKX2DMTEYR559DCS6XR owns replacing them
with a public TaskWorkflow seam.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import ExitStack, contextmanager, suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, TypeVar
from unittest.mock import AsyncMock, MagicMock, patch

from _git_fixtures import RepoSeed, seed_repo
from _merged_in_branch import git
from _workflow_helpers import FakeBriefing, FakeMcp, _config, _make_git_ops
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.cli_result import AgentResult
from shared.config_dir import TaskConfigDir
from shared.mcp_connect_status import FailedMcpServer
from shared.runs_read.query import Read, RunsQuery, read_runs_db_async
from shared.session_trigger import SessionCause, SessionTrigger

from orchestrator.artifacts import ReviewAggregation, TaskArtifacts
from orchestrator.config import OrchestratorConfig, TranscriptArchiveConfig
from orchestrator.dry_run_unblock import run_dry_run_unblock
from orchestrator.event_store import EventStore, EventType
from orchestrator.invocation_sidecar import InvocationSidecar
from orchestrator.mcp.plan_tools import _add_plan_step, _confirm_plan, _mark_step_done
from orchestrator.merge_lane.types import MergeOutcome
from orchestrator.module_charter import derive_modules
from orchestrator.scheduler import TaskAssignment
from orchestrator.scope_drift import ScopeBoundary, ScopeDriftReason, ScopeDriftReport
from orchestrator.steward import TaskSteward
from orchestrator.verify import VerifyResult
from orchestrator.workflow import TaskWorkflow, WorkflowOutcome

T = TypeVar('T')

TASK_ID = '12339'
TITLE = 'Fix the app'
SOURCE_FILE = 'src/app.py'
TEST_FILE = 'tests/test_app.py'

_SEED = RepoSeed(
    files=(
        ('.gitignore', '.task/\n'),
        (SOURCE_FILE, 'def app():\n    return 0\n'),
        (TEST_FILE, 'def test_app():\n    assert True\n'),
    ),
    message='base',
)

Action = Callable[['SessionTriggerScene'], object]
"""What the stand-in agent does during its turn, against the live scene."""

StewardFactory = Callable[..., TaskSteward]
"""The suite's ``make_steward`` fixture (orchestrator/tests/conftest.py::make_steward)."""

_AGENT_SEAMS = (
    'orchestrator.workflow.invoke_with_cap_retry',
    'orchestrator.steward.invoke_with_cap_retry',
    'orchestrator.dry_run_unblock.invoke_with_cap_retry',
)
"""Where each session emitter imports the agent call the stand-in replaces."""


@dataclass(frozen=True)
class Spend:
    """What the stand-in agent reports for one invocation."""

    cost_usd: float
    duration_ms: int
    input_tokens: int
    output_tokens: int
    cache_read_tokens: int
    cache_create_tokens: int


def spend_of(invocation: int) -> Spend:
    """The spend the stand-in agent reports for its *invocation*-th call (0-based)."""
    n = invocation + 1
    return Spend(
        cost_usd=0.25 * n, duration_ms=1_000 * n, input_tokens=100 * n,
        output_tokens=10 * n, cache_read_tokens=1_000 * n, cache_create_tokens=5 * n,
    )


def implement(step_id: str, files: Mapping[str, str]) -> Action:
    """An implementer turn: commit *files*, then mark *step_id* done through the real plan tool."""
    def act(scene: SessionTriggerScene) -> None:
        sha = scene.commit(files, f'{step_id}: {", ".join(files)}')
        envelope = _mark_step_done(scene.artifacts, step_id, sha)
        assert envelope.get('status') == 'ok', envelope
    return act


def fix(files: Mapping[str, str]) -> Action:
    """A debugger turn that commits *files* on the task branch."""
    return lambda scene: scene.commit(files, f'debug fix: {", ".join(files)}')


def amend(files: Mapping[str, str]) -> Action:
    """An amender turn that commits *files* on the task branch."""
    return lambda scene: scene.commit(files, f'amendment: {", ".join(files)}')


def replan_adding(step_id: str) -> Action:
    """An architect replan turn: add *step_id* as a pending step and confirm, through the real plan tools."""
    def act(scene: SessionTriggerScene) -> None:
        for envelope in (
            _add_plan_step(scene.artifacts, step_id, 'impl', f'{step_id}: answer the review'),
            _confirm_plan(scene.artifacts),
        ):
            assert envelope.get('status') == 'ok', envelope
    return act


class DispatchInterrupted(BaseException):
    """The dispatch was torn down mid-session, as a restart tears one down."""


def interrupt(scene: SessionTriggerScene) -> None:
    """A turn that never ends: the dispatch is torn down before the session reports."""
    raise DispatchInterrupted


def no_change(scene: SessionTriggerScene) -> None:
    """A turn that changes nothing: a merger that writes no disposition, an investigation's read-only look."""


@dataclass(frozen=True)
class SessionEnd:
    """How an action's session ends when it does not simply succeed; an action returns one to say so."""

    killed_at_ceiling_with_progress: bool = False
    lost_mcp_servers: tuple[str, ...] = ()


def killed_at_ceiling(action: Action) -> Action:
    """*action*'s turn, after which its session is killed at the wall-clock ceiling, having made progress."""
    def act(scene: SessionTriggerScene) -> SessionEnd:
        action(scene)
        return SessionEnd(killed_at_ceiling_with_progress=True)
    return act


def losing_mcp_server(server: str, action: Action) -> Action:
    """*action*'s turn in a session whose required MCP server *server* failed to connect."""
    def act(scene: SessionTriggerScene) -> SessionEnd:
        action(scene)
        return SessionEnd(lost_mcp_servers=(server,))
    return act


def resolve_escalations(scene: SessionTriggerScene) -> None:
    """A steward turn that resolves every pending escalation of the task."""
    for escalation in scene.escalation_queue.get_by_task(TASK_ID, status='pending'):
        scene.escalation_queue.resolve(escalation.id, 'fixed on the branch', resolved_by='steward')


def blocked_merge(reason: str) -> MergeOutcome:
    """A generic ``blocked`` outcome: a red post-merge verify the steward is asked to fix."""
    return MergeOutcome(
        'blocked', reason=reason, failure_category='test_failure',
        failure_cause_hint='tests/test_app.py::test_app',
    )


def merge_conflict(path: str) -> MergeOutcome:
    return MergeOutcome('conflict', conflict_details=f'CONFLICT (content): {path}')


def blocking_review() -> ReviewAggregation:
    return _review([{**_issue('blocker'), 'severity': 'blocking'}], [])


def suggesting_review() -> ReviewAggregation:
    """One suggestion on the task's own source file, so inside the task's module locks."""
    return _review([], [_issue('suggestion')])


def passing_review() -> ReviewAggregation:
    return _review([], [])


def _issue(tag: str) -> dict:
    return {
        'reviewer': 'analyst', 'severity': 'suggestion', 'location': f'{SOURCE_FILE}:1',
        'category': tag, 'description': f'the {tag}', 'suggested_fix': f'fix the {tag}',
    }


def _review(blocking_issues: list[dict], suggestions: list[dict]) -> ReviewAggregation:
    return ReviewAggregation(
        has_blocking_issues=bool(blocking_issues), blocking_issues=blocking_issues,
        suggestions=suggestions, reviews={'analyst': {}},
    )


@dataclass(frozen=True)
class Step:
    """A plan step to seed: done when *done*, else pending."""

    id: str
    done: bool = False


@dataclass(frozen=True)
class Verdict:
    passed: bool


def green() -> Verdict:
    return Verdict(passed=True)


def red() -> Verdict:
    return Verdict(passed=False)


@dataclass
class _ScriptedVerifyPort:
    verdicts: list[Verdict]
    calls: int = 0

    async def __call__(self, *_args: Any, **_kwargs: Any) -> VerifyResult:
        assert self.verdicts, f'verify call {self.calls + 1} was not scripted'
        self.calls += 1
        verdict = self.verdicts.pop(0)
        return VerifyResult(
            passed=verdict.passed, test_output='', lint_output='', type_output='',
            summary='ok' if verdict.passed else '1 failed',
            cause_hint='' if verdict.passed else 'tests/test_app.py::test_app',
            category='' if verdict.passed else 'test_failure', duration_secs=1.0,
        )

    def decision_for(self, task_id: str, attempt_id: int) -> None:
        return None


@dataclass(frozen=True)
class RecordedSession:
    """One invocation_end row of the task, as EventStore returns it."""

    row_id: int
    role: str
    session_id: str | None
    cost_usd: float
    trigger: SessionTrigger | None
    data: dict


@dataclass(frozen=True)
class EventRow:
    id: int
    data: dict


@dataclass(frozen=True)
class Restart:
    """A dispatch after a restart: the harness hands on *sidecar*, raw; *transcript* says whether its session's transcript survived."""

    sidecar: dict
    transcript: bool


@dataclass(frozen=True)
class Dispatch:
    outcome: WorkflowOutcome | None
    """None when the dispatch was interrupted."""
    agent_invocations: int
    spends: list[Spend] = field(default_factory=list)


class SessionTriggerScene:
    def __init__(self, tmp_path: Path, make_steward: StewardFactory | None = None) -> None:
        self.repo = seed_repo(tmp_path / 'repo', _SEED)
        self.worktree = tmp_path / 'wt'
        git(self.repo, 'worktree', 'add', '-q', '-b', f'task/{TASK_ID}', str(self.worktree))
        self.fork_point = git(self.worktree, 'rev-parse', 'HEAD')
        """The main commit the task branch forked from, its plan's base commit."""
        self.git_ops = _make_git_ops(self.repo)
        self.artifacts = TaskArtifacts.for_task(self.worktree, TASK_ID)
        """The plan tools' view of the task's artifacts, outside any one dispatch."""
        self.db_path = tmp_path / 'runs.db'
        self.escalation_queue = EscalationQueue(tmp_path / 'escalations')
        self._make_steward = make_steward
        self._steward_worktree = tmp_path / 'steward-wt'
        self._config_root = tmp_path / 'config'
        self._dispatches = 0
        self._invocations = 0

    def config(self) -> OrchestratorConfig:
        return _config(
            self.repo,
            escalate_preexisting_main_break=False,
            rebase_before_verify=False,
            judge_after_each_iteration=False,
            inter_iteration_rebase=False,
            max_execute_iterations=2,
            max_verify_attempts=5,
        )

    def head(self) -> str:
        return git(self.worktree, 'rev-parse', 'HEAD')

    def commit(self, files: Mapping[str, str], message: str) -> str:
        """A real commit on the task branch writing *files*."""
        for rel, text in files.items():
            path = self.worktree / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
        git(self.worktree, 'add', '--', *files)
        git(self.worktree, 'commit', '-q', '-m', message)
        return self.head()

    async def read(self, query: RunsQuery[T]) -> T:
        """*query* answered from the scene's runs.db through the shared read model."""
        result = await read_runs_db_async(None, query, path=self.db_path)
        assert isinstance(result, Read), result
        return result.value

    def rows(self, event_type: EventType) -> list[EventRow]:
        """Every *event_type* row of the task, across every dispatch's run, oldest first."""
        reader = EventStore(self.db_path, run_id='scene-reader')
        return [
            EventRow(row['id'], row['data'])
            for row in reader.fetch_events_by_type_all_runs(event_type, task_id=TASK_ID)
        ]

    def reds(self) -> list[EventRow]:
        return self.rows(EventType.task_verify_red)

    def merge_blocks(self) -> list[EventRow]:
        return self.rows(EventType.merge_blocked)

    def escalations(self) -> list[Escalation]:
        """Every escalation of the task in the scene's queue, whatever its status."""
        return self.escalation_queue.get_by_task(TASK_ID)

    def completed_reviews(self) -> list[EventRow]:
        return self.rows(EventType.review_completed)

    def carry_pass_cause(self, cause: SessionCause) -> None:
        """Make *cause* the task's pass cause, as a rework cause a prior dispatch met leaves it."""
        self.artifacts.write_session_cause(cause)

    def interrupted_session(self, role: str, trigger: SessionTrigger, *, session_id: str) -> dict:
        """The sidecar a restart finds for *role*'s in-flight session *session_id*, raw, as the harness reads it.

        It is written as ``_invoke`` writes it for a started session.
        """
        InvocationSidecar.open(
            self.artifacts, task_id=TASK_ID, role=role, planned_session_id=session_id,
            planned_resume_count=0, resuming=True, trigger=trigger,
        )
        return json.loads(self.artifacts.artifact_path('agent_session.json').read_text())

    def hold_contested_scope_request(self, path: str, holder: str) -> None:
        """A scope request for *path*, contested by *holder*, waiting for a writer in the task root."""
        self.artifacts.write_scope_drift_brief(ScopeDriftReport(
            reason=ScopeDriftReason.IMPLEMENT_BLAST_RADIUS_LOCK_CONFLICT,
            boundary=ScopeBoundary.EXECUTE, role='implementer', iteration=1,
            requested=(path,), acquired=(), contested=((path, holder),),
        ))

    def sessions(self) -> list[RecordedSession]:
        """Every agent session of the task, oldest first, its trigger parsed through SessionTrigger."""
        reader = EventStore(self.db_path, run_id='scene-reader')
        return [
            RecordedSession(
                row_id=row['id'],
                role=row['role'],
                session_id=row['data'].get('session_id'),
                cost_usd=row['cost_usd'],
                trigger=(
                    None if 'trigger' not in row['data']
                    else SessionTrigger.from_event_data(row['data']['trigger'])
                ),
                data=row['data'],
            )
            for row in reader.fetch_events_by_type_all_runs(EventType.invocation_end, task_id=TASK_ID)
        ]

    def seed_plan(self, steps: Sequence[Step]) -> None:
        """Write a plan of *steps*; done steps are done at one real task commit made here."""
        if any(step.done for step in steps):
            self.commit({SOURCE_FILE: 'def app():\n    return 1\n'}, 'task work')
        self.artifacts.init(TASK_ID, TITLE, 'desc', base_commit=self.fork_point)
        self.artifacts.write_plan({
            'task_id': TASK_ID,
            'title': TITLE,
            'files': [SOURCE_FILE, TEST_FILE],
            'analysis': 'analysis',
            'prerequisites': [],
            'steps': [
                {
                    'id': step.id, 'type': 'impl', 'description': f'{step.id}: fix the app',
                    'status': 'done' if step.done else 'pending',
                    **({'commit': self.head()} if step.done else {}),
                }
                for step in steps
            ],
        })
        self.artifacts.confirm_injected_plan()

    async def dispatch(
        self,
        verdicts: Sequence[Verdict],
        actions: Sequence[Action],
        reviews: Sequence[ReviewAggregation] = (),
        restart: Restart | None = None,
    ) -> Dispatch:
        """One fresh dispatch over the plan on disk: EXECUTE, VERIFY and REVIEW.

        Agent turns run *actions*; reviews answer with *reviews*, then pass.
        A *restart* dispatch is handed its sidecar and runs under a config dir
        of its own, holding the session's transcript when it survived.
        """
        store = self._next_store()
        port = _ScriptedVerifyPort(list(verdicts))
        workflow = self._workflow(store, port, restart=restart)
        spends: list[Spend] = []
        scripted_reviews = list(reviews)
        outcome: WorkflowOutcome | None = None
        with (
            self._agent(spends, actions),
            self._reviewers_replaced(workflow, scripted_reviews),
            suppress(DispatchInterrupted),
        ):
            outcome = await workflow._execute_verify_review_loop()
        assert not port.verdicts, f'{len(port.verdicts)} scripted verdict(s) were never asked for'
        assert not scripted_reviews, f'{len(scripted_reviews)} scripted review(s) were never asked for'
        return Dispatch(outcome, len(spends), spends)

    async def steward_handles(self, escalation: Escalation, actions: Sequence[Action]) -> Dispatch:
        """A real steward handles *escalation*, filed in the scene's queue; its turns run *actions*."""
        self.escalation_queue.submit(escalation)
        steward = self._steward(self._next_store())
        spends: list[Spend] = []
        with self._agent(spends, actions):
            await steward._handle_escalation(escalation)
        return Dispatch(None, len(spends), spends)

    async def handle_blocked_merge(
        self, outcome: MergeOutcome, *, request_id: str, actions: Sequence[Action],
    ) -> Dispatch:
        """The merge phase's handling of the blocked *outcome* of *request_id*.

        A fresh workflow over the plan on disk files its L0 in the scene's
        queue, and a real steward answers it; the steward's turns run *actions*.
        """
        store = self._next_store()
        workflow = self._workflow(
            store, _ScriptedVerifyPort([]),
            escalation_queue=self.escalation_queue,
            steward_factory=lambda _worktree, _config_dir: self._steward(store),
        )
        spends: list[Spend] = []
        with self._agent(spends, actions):
            try:
                outcome_of = await workflow._handle_blocked_merge_outcome(
                    outcome, merge_phase=True, request_id=request_id,
                )
            finally:
                await workflow._stop_and_clear_steward()
        return Dispatch(outcome_of, len(spends), spends)

    async def resolve_conflict(
        self, outcome: MergeOutcome, *, request_id: str, actions: Sequence[Action],
    ) -> Dispatch:
        """The merge phase's answer to the conflict *outcome* of *request_id*: the merger, on a fresh workflow.

        The rebase before the merger is never allowed to skip it, and the
        workflow has no escalation queue, so a merger that leaves the conflict
        unresolved blocks the task with no steward.
        """
        assert outcome.status == 'conflict', outcome
        workflow = self._workflow(self._next_store(), _ScriptedVerifyPort([]))
        spends: list[Spend] = []
        with self._agent(spends, actions):
            outcome_of = await workflow._resolve_and_resubmit(
                f'task/{TASK_ID}', outcome.conflict_details,
                merge_phase=True, may_skip_merger=False, request_id=request_id,
            )
        return Dispatch(outcome_of, len(spends), spends)

    async def investigate_block(self, actions: Sequence[Action]) -> Dispatch:
        """One dry-run unblock investigation of the task, through the real ``run_dry_run_unblock``."""
        task = {'id': TASK_ID, 'title': TITLE, 'description': 'desc', 'status': 'blocked', 'metadata': {}}
        scheduler = MagicMock()
        scheduler.get_task = AsyncMock(return_value=task)
        scheduler.update_task = AsyncMock(return_value=True)
        spends: list[Spend] = []
        with self._agent(spends, actions):
            await run_dry_run_unblock(
                task_id=TASK_ID, worktree=str(self.worktree),
                reason='merge blocked: tests/test_app.py::test_app failed', detail='',
                scheduler=scheduler, mcp=None,
                config=self.config().model_copy(
                    update={'transcript_archive': TranscriptArchiveConfig(enabled=False)},
                ),
                event_store=self._next_store(),
            )
        return Dispatch(None, len(spends), spends)

    def _next_store(self) -> EventStore:
        """The runs.db writer of the next leg, under a run id of its own."""
        self._dispatches += 1
        return EventStore(self.db_path, run_id=f'dispatch-{self._dispatches}')

    def _steward(self, store: EventStore) -> TaskSteward:
        assert self._make_steward is not None, 'this scene was built without make_steward'
        return self._make_steward(
            worktree=self._steward_worktree,
            task={'id': TASK_ID, 'title': TITLE, 'description': 'desc'},
            event_store=store,
            escalation_queue=self.escalation_queue,
        )

    @contextmanager
    def _agent(self, spends: list[Spend], actions: Sequence[Action]) -> Iterator[None]:
        """Stand in for the agent subprocess: invocation n runs ``actions[n]``; an unscripted one fails."""
        async def stand_in_agent(*_args: Any, **kwargs: Any) -> AgentResult:
            assert len(spends) < len(actions), (
                f'the stand-in agent was invoked {len(spends) + 1} times; '
                f'{len(actions)} action(s) were scripted'
            )
            action = actions[len(spends)]
            if action is interrupt:
                interrupt(self)
            spend = spend_of(self._invocations)
            self._invocations += 1
            spends.append(spend)
            ended = action(self)
            end = ended if isinstance(ended, SessionEnd) else SessionEnd()
            killed = end.killed_at_ceiling_with_progress
            return AgentResult(
                success=not (killed or end.lost_mcp_servers), output='done',
                cost_usd=spend.cost_usd, duration_ms=spend.duration_ms, turns=3,
                session_id=kwargs.get('resume_session_id') or kwargs.get('session_id') or '',
                input_tokens=spend.input_tokens, output_tokens=spend.output_tokens,
                cache_read_tokens=spend.cache_read_tokens,
                cache_create_tokens=spend.cache_create_tokens,
                timed_out=killed, transcript_turns=5 if killed else None,
                failed_mcp_servers=tuple(FailedMcpServer(name, None) for name in end.lost_mcp_servers),
            )

        with ExitStack() as seams:
            for seam in _AGENT_SEAMS:
                seams.enter_context(patch(seam, side_effect=stand_in_agent))
            yield

    def _workflow(
        self, store: EventStore, port: _ScriptedVerifyPort, *,
        escalation_queue: EscalationQueue | None = None,
        steward_factory: Callable[[Path, object], TaskSteward] | None = None,
        restart: Restart | None = None,
    ) -> TaskWorkflow:
        task = {'id': TASK_ID, 'title': TITLE, 'description': 'desc', 'status': 'in-progress', 'metadata': {}}
        scheduler = MagicMock()
        scheduler.set_task_status = AsyncMock()
        scheduler.get_task = AsyncMock(return_value=task)
        scheduler.get_status = AsyncMock(return_value=task['status'])
        scheduler.update_task = AsyncMock(return_value=True)
        modules = derive_modules([SOURCE_FILE, TEST_FILE], self.config().lock_depth, task_id=TASK_ID)
        workflow = TaskWorkflow(
            assignment=TaskAssignment(task_id=TASK_ID, task=task, modules=modules),
            config=self.config(),
            git_ops=self.git_ops,
            scheduler=scheduler,
            briefing=FakeBriefing(),
            mcp=FakeMcp(),
            event_store=store,
            task_verify=port,
            escalation_queue=escalation_queue,
            steward_factory=steward_factory,
            resume_session_id=restart.sidecar if restart is not None else None,
        )
        workflow.worktree = self.worktree
        self._open_artifacts(workflow)
        if restart is not None:
            workflow._config_dir = self._restarted_config_dir(restart)
        return workflow

    def _restarted_config_dir(self, restart: Restart) -> TaskConfigDir:
        """The restarted dispatch's config dir, holding the sidecar session's transcript when it survived."""
        config_dir = TaskConfigDir(TASK_ID, base_dir=self._config_root)
        if restart.transcript:
            transcript = config_dir.path / 'projects' / 'scene' / f"{restart.sidecar['session_id']}.jsonl"
            transcript.parent.mkdir(parents=True, exist_ok=True)
            transcript.write_text('{}\n')
        return config_dir

    def _open_artifacts(self, workflow: TaskWorkflow) -> None:
        """The artifact half of ``TaskWorkflow._setup_worktree_and_artifacts``, over the plan on disk."""
        artifacts = TaskArtifacts(self.worktree, *workflow._artifact_roots(self.worktree))
        assert (artifacts.lane_root, artifacts.task_root) == (
            self.artifacts.lane_root, self.artifacts.task_root,
        ), 'the plan tools must open the roots the dispatch resolved'
        workflow._scope_drift_waiting = artifacts.read_scope_drift_brief()
        artifacts.init(TASK_ID, TITLE, 'desc', base_commit=self.fork_point)
        artifacts.ensure_lane_symlinks()
        artifacts.stamp_plan_provenance(workflow.session_id)
        workflow.artifacts = artifacts

    @staticmethod
    @contextmanager
    def _reviewers_replaced(
        workflow: TaskWorkflow, scripted: list[ReviewAggregation],
    ) -> Iterator[None]:
        """Each review takes the next of *scripted*, else passes; nothing reaches memory."""
        async def review(**_kwargs: Any) -> ReviewAggregation:
            return scripted.pop(0) if scripted else passing_review()

        with (
            patch.object(workflow, '_review', review),
            patch.object(workflow, '_write_suggestions_to_memory', AsyncMock()),
        ):
            yield
