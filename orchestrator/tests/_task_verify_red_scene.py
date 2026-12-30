"""The red-task-verify scene: one real task worktree whose verify verdicts are scripted.

It drives ``test_workflow_task_verify_reds.py`` (task 12333). The scene holds
what outlives a dispatch: a real repo and task worktree, a real GitOps, a real
OrchestratorConfig and one runs.db that every dispatch opens under its own
run id. Each ``dispatch`` builds a FRESH TaskWorkflow over a done plan and
awaits the real ``_execute_verify_review_loop``, so ``_verify_debugfix_loop``
and the in-process infra retry run for real. Two things are faked:

- the task verify, at the ``TaskWorkflow(task_verify=...)`` port. A scripted
  red with failing ids records them into the real per-test outcome store
  through ``verify_outcome_store.record_leg``, as a real recorded verify does,
  and returns its run key on the verdict;
- the agent subprocess, at ``orchestrator.workflow.invoke_with_cap_retry``:
  each debugger invocation runs the next scripted action against the scene.

The review side is replaced exactly as ``test_verify_green_checkpoint.py``
replaces it. Every reach into workflow internals lives in this module, so the
test file reads as postconditions only.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

from _git_fixtures import RepoSeed, seed_repo
from _merged_in_branch import git
from _workflow_helpers import FakeBriefing, FakeMcp, _config, _make_git_ops
from shared.cli_result import AgentResult
from shared.project_layout import verify_outcomes_db

from orchestrator.artifacts import ReviewAggregation, TaskArtifacts
from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.scheduler import TaskAssignment
from orchestrator.task_verify_dispatch import DispatchDecision
from orchestrator.verify import VerifyResult
from orchestrator.verify_cache.replay import CacheAccess
from orchestrator.verify_cache.units.verify_record import TestUnitsRecord
from orchestrator.verify_outcome_store import (
    LOCAL_RUNNER,
    NodeExecution,
    Outcome,
    RunIdentity,
    Stage,
    new_run_key,
    record_leg,
)
from orchestrator.workflow import TaskWorkflow, WorkflowOutcome

TASK_ID = '12333'
TITLE = 'Fix the app'
SOURCE_FILE = 'src/app.py'
FAILING_TEST_FILE = 'tests/test_app.py'
OTHER_TEST_FILE = 'tests/test_other.py'
FIXTURE_FILE = 'tests/fixtures/data.json'

_SEED = RepoSeed(
    files=(
        ('.gitignore', '.task/\n'),
        (SOURCE_FILE, 'def app():\n    return 0\n'),
        (FAILING_TEST_FILE, 'def test_app():\n    assert True\n'),
        (OTHER_TEST_FILE, 'def test_other():\n    assert True\n'),
        (FIXTURE_FILE, '{}\n'),
    ),
    message='base',
)

Action = Callable[['TaskVerifyRedScene'], object]
"""What the stand-in debugger does during its turn, against the live scene."""


@dataclass(frozen=True)
class Verdict:
    """One scripted task-verify verdict."""

    passed: bool
    category: str = ''
    failing: tuple[str, ...] = ()
    duration_secs: float = 12.345
    test_units: TestUnitsRecord | None = None


def green() -> Verdict:
    return Verdict(passed=True)


def red(
    failing: Sequence[str], *, category: str = 'test_failure', duration_secs: float = 12.345,
    test_units: TestUnitsRecord | None = None,
) -> Verdict:
    return Verdict(
        passed=False, category=category, failing=tuple(failing), duration_secs=duration_secs, test_units=test_units,
    )


def infra_red(category: str = 'semaphore_timeout') -> Verdict:
    return Verdict(passed=False, category=category)


def fix(files: Mapping[str, str]) -> Action:
    """A debugger turn that commits *files* on the task branch."""
    return lambda scene: scene.commit(files, f'debug fix: {", ".join(files)}')


def rebase_then_fix(files: Mapping[str, str]) -> Action:
    """A debugger turn that rebases the task branch onto main, then commits *files*."""
    def act(scene: TaskVerifyRedScene) -> None:
        git(scene.worktree, 'rebase', '-q', 'main')
        scene.commit(files, f'debug fix after rebase: {", ".join(files)}')
    return act


@dataclass(frozen=True)
class VerifyCall:
    attempt_id: int
    sha: str
    run_key: str | None


@dataclass
class ScriptedVerifyPort:
    """The task-verify port: answers each call with the next scripted verdict."""

    scene: TaskVerifyRedScene
    verdicts: list[Verdict]
    remote_runners: Mapping[int, str]
    calls: list[VerifyCall] = field(default_factory=list)

    async def __call__(
        self,
        worktree: Path,
        config: Any,
        module_configs: list[Any],
        task_files: list[str] | None = None,
        *,
        attempt_id: int,
        task_id: str,
        archive_root: Path | None,
        force_workspace: bool = False,
        role: str = 'task',
        event_store: EventStore | None = None,
        retry: bool = False,
    ) -> VerifyResult:
        assert self.verdicts, f'verify call {len(self.calls) + 1} was not scripted'
        verdict = self.verdicts.pop(0)
        sha = self.scene.head()
        run_key = self._record(verdict, task_id=task_id, attempt_id=attempt_id, sha=sha)
        self.calls.append(VerifyCall(attempt_id, sha, run_key))
        return VerifyResult(
            passed=verdict.passed, test_output='', lint_output='', type_output='',
            summary='ok' if verdict.passed else f'{len(verdict.failing)} failed',
            cause_hint=verdict.failing[0] if verdict.failing else '',
            category=verdict.category, duration_secs=verdict.duration_secs, run_key=run_key,
            test_units=verdict.test_units,
        )

    def decision_for(self, task_id: str, attempt_id: int) -> DispatchDecision | None:
        runner = self.remote_runners.get(attempt_id)
        if runner is None:
            return None
        return DispatchDecision(
            runner=runner, reason='remote', tip_sha=None, base_sha=None, remote_wall_secs=None,
            lease_held_secs=None, cross_check=None, red_confirmed_locally=None, remote_wait_secs=None,
            recorded_at=datetime.now(UTC), remote_runner=runner,
        )

    def _record(self, verdict: Verdict, *, task_id: str, attempt_id: int, sha: str) -> str | None:
        if not verdict.failing:
            return None
        run_key = new_run_key()
        identity = RunIdentity(
            run_key=run_key, stage=Stage.TASK, runner=self.remote_runners.get(attempt_id, LOCAL_RUNNER),
            task_id=task_id, attempt=attempt_id, sha=sha, base_sha=self.scene.fork_point(),
            chain_task_ids=None,
        )
        executions = [
            NodeExecution(node_id, Outcome.FAIL, 0.1, 'AssertionError', 'assert 0')
            for node_id in verdict.failing
        ]
        assert record_leg(
            self.scene.outcomes_db, identity, leg='tests', segment=None,
            executions=executions, recorded_at=datetime.now(UTC),
        )
        return run_key


class _EmitRefusingStore(EventStore):
    """An event store whose emit raises for one event type."""

    def __init__(self, db_path: Path, run_id: str, refused: EventType) -> None:
        super().__init__(db_path, run_id=run_id)
        self._refused = refused

    def emit(self, event_type: EventType, **kwargs: Any) -> int | None:
        if event_type is self._refused:
            raise RuntimeError(f'emit of {event_type} refused by the scene')
        return super().emit(event_type, **kwargs)


@dataclass(frozen=True)
class EventRow:
    id: int
    run_id: str
    data: dict


@dataclass(frozen=True)
class Dispatch:
    outcome: WorkflowOutcome
    verify_calls: list[VerifyCall]
    debugger_invocations: int


class TaskVerifyRedScene:
    def __init__(
        self, tmp_path: Path, *, max_verify_attempts: int = 5, verify_cache: CacheAccess | None = None,
    ) -> None:
        self.repo = seed_repo(tmp_path / 'repo', _SEED)
        self.worktree = tmp_path / 'wt'
        git(self.repo, 'worktree', 'add', '-q', '-b', f'task/{TASK_ID}', str(self.worktree))
        self.task_commit = self.commit({SOURCE_FILE: 'def app():\n    return 1\n'}, 'task work')
        self.git_ops = _make_git_ops(self.repo)
        self.max_verify_attempts = max_verify_attempts
        self.verify_cache = verify_cache
        self.db_path = tmp_path / 'runs.db'
        self.outcomes_db = verify_outcomes_db(self.repo)
        self._dispatches = 0

    def config(self, max_verify_attempts: int | None = None) -> OrchestratorConfig:
        return _config(
            self.repo,
            escalate_preexisting_main_break=False,
            rebase_before_verify=False,
            judge_after_each_iteration=False,
            verify_infra_retry_backoff_secs=0.01,
            verify_infra_retry_max_backoff_secs=0.1,
            max_verify_attempts=max_verify_attempts or self.max_verify_attempts,
        )

    def head(self) -> str:
        return git(self.worktree, 'rev-parse', 'HEAD')

    def fork_point(self) -> str:
        return git(self.worktree, 'merge-base', 'main', 'HEAD')

    def advance_main(self, files: Mapping[str, str]) -> str:
        """A real commit on main writing *files*; returns main's new sha."""
        for rel, text in files.items():
            path = self.repo / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
        git(self.repo, 'add', '--', *files)
        git(self.repo, 'commit', '-q', '-m', f'main advances: {", ".join(files)}')
        return git(self.repo, 'rev-parse', 'main')

    def commit(self, files: Mapping[str, str], message: str) -> str:
        """A real commit on the task branch writing *files*."""
        for rel, text in files.items():
            path = self.worktree / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
        git(self.worktree, 'add', '--', *files)
        git(self.worktree, 'commit', '-q', '-m', message)
        return self.head()

    def rows(self, event_type: EventType) -> list[EventRow]:
        """Every *event_type* row of the task, across every dispatch's run, oldest first."""
        reader = EventStore(self.db_path, run_id='scene-reader')
        return [
            EventRow(row['id'], row['run_id'], row['data'])
            for row in reader.fetch_events_by_type_all_runs(event_type, task_id=TASK_ID)
        ]

    def reds(self) -> list[EventRow]:
        return self.rows(EventType.task_verify_red)

    def links(self) -> list[EventRow]:
        return self.rows(EventType.task_verify_green_after_red)

    def greens(self) -> list[EventRow]:
        return [row for row in self.rows(EventType.workflow_verify) if row.data.get('passed') is True]

    async def dispatch(
        self,
        verdicts: Sequence[Verdict],
        debugger: Sequence[Action] = (),
        *,
        remote_runners: Mapping[int, str] | None = None,
        refuse_emit: EventType | None = None,
        max_verify_attempts: int | None = None,
    ) -> Dispatch:
        """One fresh dispatch from VERIFY: the verify loop over *verdicts*, the debugger running *debugger*."""
        self._dispatches += 1
        run_id = f'dispatch-{self._dispatches}'
        store = (
            EventStore(self.db_path, run_id=run_id) if refuse_emit is None
            else _EmitRefusingStore(self.db_path, run_id, refuse_emit)
        )
        port = ScriptedVerifyPort(self, list(verdicts), dict(remote_runners or {}))
        workflow = self._workflow(store, port, self.config(max_verify_attempts))
        invocations: list[None] = []
        with self._agent(invocations, debugger), self._review_side_replaced(workflow):
            outcome = await workflow._execute_verify_review_loop()
        assert not port.verdicts, f'{len(port.verdicts)} scripted verdict(s) were never asked for'
        return Dispatch(outcome, list(port.calls), len(invocations))

    @contextmanager
    def _agent(self, invocations: list[None], actions: Sequence[Action]) -> Iterator[None]:
        """Stand in for the agent subprocess: invocation n runs ``actions[n]``; an unscripted one fails."""
        async def stand_in_agent(**_kwargs: Any) -> AgentResult:
            assert len(invocations) < len(actions), (
                f'the stand-in agent was invoked {len(invocations) + 1} times; '
                f'{len(actions)} action(s) were scripted'
            )
            action = actions[len(invocations)]
            invocations.append(None)
            action(self)
            return AgentResult(success=True, output='done', cost_usd=0.5, duration_ms=1_000, turns=3)

        with patch('orchestrator.workflow.invoke_with_cap_retry', side_effect=stand_in_agent):
            yield

    def _workflow(self, store: EventStore, port: ScriptedVerifyPort, config: OrchestratorConfig) -> TaskWorkflow:
        task = {'id': TASK_ID, 'title': TITLE, 'description': 'desc', 'status': 'in-progress', 'metadata': {}}
        scheduler = MagicMock()
        scheduler.set_task_status = AsyncMock()
        scheduler.get_task = AsyncMock(return_value=task)
        scheduler.update_task = AsyncMock(return_value=True)
        workflow = TaskWorkflow(
            assignment=TaskAssignment(task_id=TASK_ID, task=task, modules=[]),
            config=config,
            git_ops=self.git_ops,
            scheduler=scheduler,
            briefing=FakeBriefing(),
            mcp=FakeMcp(),
            event_store=store,
            task_verify=port,
            verify_cache=self.verify_cache,
        )
        workflow.worktree = self.worktree
        self._open_artifacts(workflow)
        return workflow

    def _open_artifacts(self, workflow: TaskWorkflow) -> None:
        """The artifact half of ``TaskWorkflow._setup_worktree_and_artifacts``, over a done plan."""
        artifacts = TaskArtifacts(self.worktree, *workflow._artifact_roots(self.worktree))
        artifacts.init(TASK_ID, TITLE, 'desc', base_commit=self.fork_point())
        artifacts.ensure_lane_symlinks()
        artifacts.write_plan({
            'task_id': TASK_ID,
            'title': TITLE,
            'files': [SOURCE_FILE, FAILING_TEST_FILE, OTHER_TEST_FILE, FIXTURE_FILE],
            'analysis': 'analysis',
            'prerequisites': [],
            'steps': [{
                'id': 'step-1', 'type': 'impl', 'description': 'fix the app',
                'status': 'done', 'commit': self.task_commit,
            }],
        })
        artifacts.confirm_injected_plan()
        artifacts.stamp_plan_provenance(workflow.session_id)
        workflow.artifacts = artifacts

    @staticmethod
    @contextmanager
    def _review_side_replaced(workflow: TaskWorkflow) -> Iterator[None]:
        """Review is non-blocking with no suggestions, as test_verify_green_checkpoint.py replaces it."""
        review = AsyncMock(return_value=ReviewAggregation(
            has_blocking_issues=False, blocking_issues=[], suggestions=[], reviews={'analyst': {}},
        ))
        with (
            patch.object(workflow, '_review', review),
            patch.object(workflow, '_suggestions_in_scope', lambda _suggestions: []),
            patch.object(workflow, '_write_suggestions_to_memory', AsyncMock()),
        ):
            yield
