"""Tests for Fix 3 — rebase before each verify retry.

Closes the verify-only-retry rebase gap: when main advances mid-task (e.g.
a sibling task fixes the env collision causing verify to fail), the
existing ``_inter_iteration_rebase`` only fires from the EXECUTE loop and
cannot pick up new main commits while the workflow is cycling between
verify and the debugger.

The fix wires ``_inter_iteration_rebase`` (now parametrized with an
``event_label``) into ``_verify_debugfix_loop`` ahead of every
``run_scoped_verification`` call, gated on ``config.rebase_before_verify``.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal
from unittest.mock import AsyncMock, MagicMock

import pytest
from _git_fixtures import LIB_VARIABLE_SEED, seed_repo
from _review_merge_repo import commit_on_main
from _verify_artifact_fixtures import registry_config

from orchestrator.agents.briefing import VerifyAttemptContext
from orchestrator.agents.invoke import AgentResult
from orchestrator.artifacts import InterIterationRebase, StaleBaseReverify, TaskArtifacts
from orchestrator.base_staleness import BaseStaleness
from orchestrator.config import GitConfig, ModuleConfig, OrchestratorConfig
from orchestrator.event_store import EventStore
from orchestrator.git_ops import GitOps, _run
from orchestrator.scheduler import TaskAssignment
from orchestrator.task_verify_dispatch import TaskVerifyPort
from orchestrator.verify import VerifyResult
from orchestrator.workflow import (
    TaskWorkflow,
    WorkflowOutcome,
)


def _disk_lines(artifacts: TaskArtifacts, kind: str) -> list[dict]:
    """The raw iterations.jsonl lines tagged *kind*, as written."""
    path = artifacts.artifact_path('iterations.jsonl')
    lines = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    return [line for line in lines if line.get('kind') == kind]


def _rebase_labels(artifacts: TaskArtifacts) -> list[str]:
    entries, _ = artifacts.read_iteration_entries()
    return [e.event_label for e in entries if isinstance(e, InterIterationRebase)]

pytestmark = pytest.mark.medium

# ---------------------------------------------------------------------------
# Fixtures + helpers
# ---------------------------------------------------------------------------


@pytest.fixture
def git_repo(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'repo', LIB_VARIABLE_SEED)


def _config_fields(git_repo: Path) -> dict[str, Any]:
    return {
        'project_root': git_repo,
        'max_concurrent_tasks': 1,
        'max_verify_attempts': 2,  # tight budget so failure tests don't loop forever
        'git': GitConfig(
            main_branch='main',
            branch_prefix='task/',
            remote='origin',
            worktree_dir='.worktrees',
        ),
    }


@pytest.fixture
def config(git_repo: Path) -> OrchestratorConfig:
    return OrchestratorConfig(**_config_fields(git_repo))


@pytest.fixture
def git_ops(config: OrchestratorConfig) -> GitOps:
    return GitOps(config.git, config.project_root)


@pytest.fixture
def task_assignment() -> TaskAssignment:
    return TaskAssignment(
        task_id='42',
        task={
            'id': '42', 'title': 'X', 'description': '',
            'status': 'pending', 'metadata': {'files': ['lib']},
            'dependencies': [],
        },
        modules=['lib'],
    )


def _make_workflow(
    config: OrchestratorConfig,
    git_ops: GitOps,
    assignment: TaskAssignment,
    worktree: Path,
    task_verify: TaskVerifyPort | None = None,
    invoke: AsyncMock | None = None,
) -> tuple[TaskWorkflow, TaskArtifacts]:
    """Wire a minimal TaskWorkflow with all heavy collaborators mocked.

    Returns ``(workflow, artifacts)`` so callers can read/mutate artifacts
    without re-deriving narrowing for ``workflow.artifacts: TaskArtifacts | None``.

    Mocks ``_invoke`` (debugger) with *invoke*, or a mock reporting success,
    ``_check_escalations`` (none), and ``briefing`` calls so
    ``_verify_debugfix_loop`` can run end-to-end without real agents.
    """
    workflow = TaskWorkflow(
        assignment=assignment,
        config=config,
        git_ops=git_ops,
        scheduler=MagicMock(),  # type: ignore[arg-type]
        briefing=MagicMock(),  # type: ignore[arg-type]
        mcp=MagicMock(),  # type: ignore[arg-type]
        task_verify=task_verify,
    )
    workflow.worktree = worktree
    artifacts = TaskArtifacts(
        worktree, TaskArtifacts.meta_root_for(worktree.parent, worktree.name)
    )
    artifacts.init('42', 'X', 'desc', base_commit='base-sha-old')
    workflow.artifacts = artifacts
    workflow.plan = {'task_id': '42', 'steps': []}
    # No escalations by default; tests that want to assert otherwise can
    # override via monkeypatching.
    workflow._check_escalations = MagicMock(return_value=[])  # type: ignore[method-assign]
    # Briefing's debugger prompt builder must be awaitable.
    workflow.briefing.build_debugger_prompt = AsyncMock(return_value='debug')  # type: ignore[attr-defined]
    # Debugger calls go through _invoke; stub it.
    workflow._invoke = (
        invoke if invoke is not None
        else AsyncMock(return_value=AgentResult(success=True, output=''))
    )
    workflow._get_head_commit = AsyncMock(return_value='head-sha')  # type: ignore[method-assign]
    return workflow, artifacts


# ---------------------------------------------------------------------------
# Direct tests on _inter_iteration_rebase — event_label propagation + clean tree
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestInterIterationRebaseEventLabel:
    async def test_event_label_propagates_to_iteration_log(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        """A successful rebase logs the supplied event_label."""
        wt_info = await git_ops.create_worktree(task_assignment.task_id)
        wt = wt_info.path
        # Advance main: write & commit a file directly on main (in repo).
        repo = config.project_root
        (repo / 'sibling.txt').write_text('sibling fix\n')
        await _run(['git', 'add', 'sibling.txt'], cwd=repo)
        await _run(['git', 'commit', '-m', 'sibling fix'], cwd=repo)

        workflow, artifacts = _make_workflow(config, git_ops, task_assignment, wt)
        # Set base_commit to the original main sha (pre-sibling-fix).
        artifacts.update_base_commit(wt_info.base_commit)

        result = await workflow._inter_iteration_rebase(
            event_label='verify_phase_rebase',
        )

        assert result is not None, 'Rebase should have happened (main advanced).'
        # Exactly one rebase entry, labelled verify_phase_rebase (no
        # "rebase"-labelled one), written as a tagged non-work line.
        assert _rebase_labels(artifacts) == ['verify_phase_rebase']
        [line] = _disk_lines(artifacts, 'inter_iteration_rebase')
        assert line['event_label'] == 'verify_phase_rebase'
        assert line['is_work'] is False
        assert line['source'] == 'orchestrator'

    async def test_default_event_label_is_rebase(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        """Calling without event_label preserves the original 'rebase' label."""
        wt_info = await git_ops.create_worktree(task_assignment.task_id)
        wt = wt_info.path
        repo = config.project_root
        (repo / 'sibling2.txt').write_text('sibling fix 2\n')
        await _run(['git', 'add', 'sibling2.txt'], cwd=repo)
        await _run(['git', 'commit', '-m', 'sibling fix 2'], cwd=repo)

        workflow, artifacts = _make_workflow(config, git_ops, task_assignment, wt)
        artifacts.update_base_commit(wt_info.base_commit)

        result = await workflow._inter_iteration_rebase()  # default

        assert result is not None
        assert _rebase_labels(artifacts) == ['rebase'], 'Default call must use "rebase"'
        [line] = _disk_lines(artifacts, 'inter_iteration_rebase')
        assert line['event_label'] == 'rebase'
        assert line['is_work'] is False

    async def test_rebase_on_clean_tree_does_not_create_empty_commit(
        self, config, git_ops, task_assignment, tmp_path,
    ):
        """Verify-phase callers run on a clean tree.  ``commit()`` must
        no-op so we don't pollute history with empty WIP commits."""
        wt_info = await git_ops.create_worktree(task_assignment.task_id)
        wt = wt_info.path
        # Advance main so the rebase actually runs.
        repo = config.project_root
        (repo / 'sibling3.txt').write_text('clean-tree fix\n')
        await _run(['git', 'add', 'sibling3.txt'], cwd=repo)
        await _run(['git', 'commit', '-m', 'clean-tree fix'], cwd=repo)

        workflow, artifacts = _make_workflow(config, git_ops, task_assignment, wt)
        artifacts.update_base_commit(wt_info.base_commit)

        result = await workflow._inter_iteration_rebase(
            event_label='verify_phase_rebase',
        )
        assert result is not None

        # After: branch should have only fast-forwarded; no WIP commit
        # introduced. The branch's local commits == 0 (it's purely main).
        _, after_shas, _ = await _run(
            ['git', 'log', '--oneline', '--format=%s'], cwd=wt,
        )
        subjects = after_shas.strip().splitlines()
        assert not any(
            'save WIP before inter-iteration rebase' in s for s in subjects
        ), f'Empty WIP commit was created on a clean tree: {subjects}'


# ---------------------------------------------------------------------------
# Tests on _verify_debugfix_loop — config gate + happy path + skip path
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestVerifyPhaseRebaseInLoop:
    async def test_rebase_called_before_verify_when_enabled(
        self, config, git_ops, task_assignment, tmp_path, monkeypatch,
    ):
        wt_info = await git_ops.create_worktree(task_assignment.task_id)
        wt = wt_info.path
        workflow, _artifacts = _make_workflow(config, git_ops, task_assignment, wt)

        rebase_mock = AsyncMock(return_value=None)
        workflow._inter_iteration_rebase = rebase_mock  # type: ignore[method-assign]
        # Verify passes immediately so the loop exits after one iteration.
        monkeypatch.setattr(
            'orchestrator.workflow.run_scoped_verification',
            AsyncMock(return_value=VerifyResult(
                passed=True, test_output='ok', lint_output='', type_output='',
                summary='passed',
            )),
        )

        outcome = await workflow._verify_debugfix_loop()
        assert outcome == WorkflowOutcome.DONE
        assert rebase_mock.await_count == 1
        # Must be called with the correct event label.
        assert rebase_mock.await_args is not None
        _, kwargs = rebase_mock.await_args
        assert kwargs.get('event_label') == 'verify_phase_rebase', (
            f'Verify-phase calls must pass event_label=verify_phase_rebase; '
            f'got kwargs={kwargs}'
        )

    async def test_rebase_skipped_when_config_disabled(
        self, config, git_ops, task_assignment, tmp_path, monkeypatch,
    ):
        config.rebase_before_verify = False
        wt_info = await git_ops.create_worktree(task_assignment.task_id)
        wt = wt_info.path
        workflow, _artifacts = _make_workflow(config, git_ops, task_assignment, wt)

        rebase_mock = AsyncMock(return_value=None)
        workflow._inter_iteration_rebase = rebase_mock  # type: ignore[method-assign]
        monkeypatch.setattr(
            'orchestrator.workflow.run_scoped_verification',
            AsyncMock(return_value=VerifyResult(
                passed=True, test_output='ok', lint_output='', type_output='',
                summary='passed',
            )),
        )

        outcome = await workflow._verify_debugfix_loop()
        assert outcome == WorkflowOutcome.DONE
        assert rebase_mock.await_count == 0, (
            'rebase_before_verify=False must skip the rebase entirely.'
        )

    async def test_rebase_skipped_via_helper_when_main_unchanged(
        self, config, git_ops, task_assignment, tmp_path, monkeypatch,
    ):
        """Fast-path: when main has not advanced past base, the helper
        returns None immediately and verify proceeds.

        Drives the real ``_inter_iteration_rebase`` (no monkeypatch) and
        confirms the no-op fast-path: no log entry written, no WIP commit.
        """
        wt_info = await git_ops.create_worktree(task_assignment.task_id)
        wt = wt_info.path
        workflow, artifacts = _make_workflow(config, git_ops, task_assignment, wt)
        artifacts.update_base_commit(wt_info.base_commit)

        # Verify passes so loop exits after one iteration.
        monkeypatch.setattr(
            'orchestrator.workflow.run_scoped_verification',
            AsyncMock(return_value=VerifyResult(
                passed=True, test_output='ok', lint_output='', type_output='',
                summary='passed',
            )),
        )

        outcome = await workflow._verify_debugfix_loop()
        assert outcome == WorkflowOutcome.DONE
        assert _rebase_labels(artifacts) == [], (
            'No rebase log entry should be written when main is unchanged'
        )

    async def test_rebase_failure_does_not_block_verify_continues(
        self, config, git_ops, task_assignment, tmp_path, monkeypatch,
    ):
        """If the rebase helper fails (returns None silently), the verify
        loop must still proceed — failure is non-blocking."""
        wt_info = await git_ops.create_worktree(task_assignment.task_id)
        wt = wt_info.path
        workflow, _artifacts = _make_workflow(config, git_ops, task_assignment, wt)

        # Helper returns None (simulating "no rebase needed" or "rebase
        # failed silently"); verify proceeds and passes.
        workflow._inter_iteration_rebase = AsyncMock(return_value=None)  # type: ignore[method-assign]
        verify_mock = AsyncMock(return_value=VerifyResult(
            passed=True, test_output='ok', lint_output='', type_output='',
            summary='passed',
        ))
        monkeypatch.setattr(
            'orchestrator.workflow.run_scoped_verification', verify_mock,
        )

        outcome = await workflow._verify_debugfix_loop()
        assert outcome == WorkflowOutcome.DONE
        assert verify_mock.await_count == 1, (
            'Verify must run even when the pre-verify rebase returned None.'
        )

    @pytest.mark.large
    async def test_rebase_fires_on_each_retry(
        self, config, git_ops, task_assignment, tmp_path, monkeypatch,
    ):
        """Rebase fires before EVERY verify call, not just the first.

        With max_verify_attempts=2 and verify failing once then passing,
        we expect 2 calls to _inter_iteration_rebase (one before each
        verify) and one debugger invocation in between.
        """
        wt_info = await git_ops.create_worktree(task_assignment.task_id)
        wt = wt_info.path
        workflow, _artifacts = _make_workflow(config, git_ops, task_assignment, wt)

        rebase_mock = AsyncMock(return_value=None)
        workflow._inter_iteration_rebase = rebase_mock  # type: ignore[method-assign]
        results = [
            VerifyResult(
                passed=False, test_output='boom', lint_output='', type_output='',
                summary='env collision',
            ),
            VerifyResult(
                passed=True, test_output='ok', lint_output='', type_output='',
                summary='passed',
            ),
        ]
        verify_mock = AsyncMock(side_effect=results)
        monkeypatch.setattr(
            'orchestrator.workflow.run_scoped_verification', verify_mock,
        )

        outcome = await workflow._verify_debugfix_loop()
        assert outcome == WorkflowOutcome.DONE
        assert rebase_mock.await_count == 2, (
            f'Expected 2 rebase calls (one per verify retry); '
            f'got {rebase_mock.await_count}'
        )
        assert verify_mock.await_count == 2


# ---------------------------------------------------------------------------
# Stale-base re-verify: main moves while a verify waits and runs
# ---------------------------------------------------------------------------


def _failing() -> VerifyResult:
    return VerifyResult(
        passed=False, test_output='FAILED tests/test_x.py::test_a', lint_output='',
        type_output='', summary='tests failed',
    )


def _passing() -> VerifyResult:
    return VerifyResult(
        passed=True, test_output='ok', lint_output='', type_output='', summary='passed',
    )


@dataclass
class _MainAdvancingVerify:
    """A task verify during which main gains one commit, as it does across an admission wait.

    Call *i* lands ``landings[i]`` on main (``None`` lands nothing) and returns
    ``results[i]``. Each call first records whether the worktree's HEAD carries
    the previous call's landing.
    """

    repo: Path
    landings: tuple[str | None, ...]
    results: tuple[VerifyResult, ...]
    landed: list[str] = field(default_factory=list)
    worktree_carries_last_landing: list[bool] = field(default_factory=list)
    calls: int = 0

    async def __call__(
        self,
        worktree: Path,
        config: OrchestratorConfig,
        module_configs: list[ModuleConfig],
        task_files: list[str] | None = None,
        *,
        attempt_id: int,
        task_id: str,
        archive_root: Path | None,
        force_workspace: bool = False,
        role: Literal['task'] = 'task',
        event_store: EventStore | None = None,
    ) -> VerifyResult:
        if self.landed:
            rc, _, _ = await _run(
                ['git', 'merge-base', '--is-ancestor', self.landed[-1], 'HEAD'], cwd=worktree,
            )
            self.worktree_carries_last_landing.append(rc == 0)
        landing = self.landings[self.calls]
        if landing is not None:
            self.landed.append(commit_on_main(
                self.repo, {landing: f'# landing {self.calls}\n'}, f'land {landing}',
            ))
        result = self.results[self.calls]
        self.calls += 1
        return result


@dataclass(frozen=True)
class _LoopRun:
    outcome: WorkflowOutcome
    original_base: str
    stale_base_entries: list[StaleBaseReverify]
    stale_base_lines: list[dict]
    debugger_contexts: list[VerifyAttemptContext]


@pytest.mark.asyncio
class TestStaleBaseReverify:
    async def _drive(
        self, config, git_ops, task_assignment, monkeypatch, verify: _MainAdvancingVerify,
    ) -> _LoopRun:
        config.escalate_preexisting_main_break = False
        wt_info = await git_ops.create_worktree(task_assignment.task_id)
        invoke = AsyncMock(return_value=AgentResult(success=True, output=''))
        workflow, artifacts = _make_workflow(
            config, git_ops, task_assignment, wt_info.path, task_verify=verify, invoke=invoke,
        )
        artifacts.update_base_commit(wt_info.base_commit)
        debugger_prompt = AsyncMock(return_value='debug')
        monkeypatch.setattr(workflow.briefing, 'build_debugger_prompt', debugger_prompt)

        outcome = await workflow._verify_debugfix_loop()
        for dispatch in invoke.await_args_list:
            _role, build_prompt, *_ = dispatch.args
            await build_prompt()
        entries, _ = artifacts.read_iteration_entries()
        return _LoopRun(
            outcome=outcome,
            original_base=wt_info.base_commit,
            stale_base_entries=[e for e in entries if isinstance(e, StaleBaseReverify)],
            stale_base_lines=_disk_lines(artifacts, 'stale_base_reverify'),
            debugger_contexts=[
                call.kwargs['attempt_context'] for call in debugger_prompt.await_args_list
            ],
        )

    async def test_harness_change_on_main_reverifies_on_a_rebased_base_before_any_debugger(
        self, config, git_ops, task_assignment, monkeypatch,
    ):
        verify = _MainAdvancingVerify(
            repo=config.project_root,
            landings=('pyproject.toml', None),
            results=(_failing(), _passing()),
        )

        run = await self._drive(config, git_ops, task_assignment, monkeypatch, verify)

        assert run.outcome == WorkflowOutcome.DONE
        assert verify.calls == 2
        assert verify.worktree_carries_last_landing == [True]
        assert run.debugger_contexts == []
        assert len(run.stale_base_entries) == 1
        entry = run.stale_base_entries[0]
        assert entry.old_base == run.original_base
        assert entry.main == verify.landed[0]
        assert entry.harness_files == ('pyproject.toml',)
        assert entry.verify_attempt == 0, 'the first verify run is attempt 0'
        [line] = run.stale_base_lines
        assert line['verify_attempt'] == 0
        assert 'iteration' not in line
        assert line['is_work'] is False

    async def test_non_harness_change_on_main_reaches_the_debugger_as_staleness(
        self, config, git_ops, task_assignment, monkeypatch,
    ):
        verify = _MainAdvancingVerify(
            repo=config.project_root,
            landings=('notes.txt', None),
            results=(_failing(), _passing()),
        )

        run = await self._drive(config, git_ops, task_assignment, monkeypatch, verify)

        assert run.outcome == WorkflowOutcome.DONE
        assert run.stale_base_entries == []
        assert [ctx.base_staleness for ctx in run.debugger_contexts] == [
            BaseStaleness(
                base=run.original_base, main=verify.landed[0], distance_commits=1,
                changed_files=('notes.txt',),
            ),
        ]

    async def test_stale_base_reverify_happens_at_most_once_per_loop(
        self, config, git_ops, task_assignment, monkeypatch,
    ):
        config.max_failure_signature_repeat = 5
        verify = _MainAdvancingVerify(
            repo=config.project_root,
            landings=('pyproject.toml',) * 3,
            results=(_failing(),) * 3,
        )

        run = await self._drive(config, git_ops, task_assignment, monkeypatch, verify)

        assert run.outcome == WorkflowOutcome.BLOCKED
        assert verify.calls == 3
        assert len(run.stale_base_entries) == 1
        assert [ctx.base_staleness for ctx in run.debugger_contexts] == [
            BaseStaleness(
                base=verify.landed[0], main=verify.landed[1], distance_commits=1,
                changed_files=('pyproject.toml',),
                harness_files_rebase_delivers=('pyproject.toml',),
            ),
        ]

    async def test_rebase_before_verify_off_neither_reverifies_nor_briefs_staleness(
        self, config, git_ops, task_assignment, monkeypatch,
    ):
        config.rebase_before_verify = False
        verify = _MainAdvancingVerify(
            repo=config.project_root,
            landings=('pyproject.toml', None),
            results=(_failing(), _passing()),
        )

        run = await self._drive(config, git_ops, task_assignment, monkeypatch, verify)

        assert run.outcome == WorkflowOutcome.DONE
        assert run.stale_base_entries == []
        assert [ctx.base_staleness for ctx in run.debugger_contexts] == [None]

    async def test_module_pyproject_change_on_main_reverifies_on_a_rebased_base(
        self, git_repo, task_assignment, monkeypatch,
    ):
        config = registry_config(
            [ModuleConfig(prefix='lib', test_command='pytest')], **_config_fields(git_repo),
        )
        verify = _MainAdvancingVerify(
            repo=git_repo,
            landings=('lib/pyproject.toml', None),
            results=(_failing(), _passing()),
        )

        run = await self._drive(
            config, GitOps(config.git, git_repo), task_assignment, monkeypatch, verify,
        )

        assert run.outcome == WorkflowOutcome.DONE
        assert run.debugger_contexts == []
        assert [entry.harness_files for entry in run.stale_base_entries] == [
            ('lib/pyproject.toml',),
        ]

    async def test_failed_staleness_measurement_still_dispatches_an_unbriefed_debugger(
        self, config, git_ops, task_assignment, monkeypatch, caplog,
    ):
        real_changed_files = git_ops.get_changed_files
        failures = iter([RuntimeError('git diff failed')])

        async def changed_files_failing_once(from_sha: str, to_sha: str) -> list[str]:
            failure = next(failures, None)
            if failure is not None:
                raise failure
            return await real_changed_files(from_sha, to_sha)

        monkeypatch.setattr(git_ops, 'get_changed_files', changed_files_failing_once)
        verify = _MainAdvancingVerify(
            repo=config.project_root,
            landings=('pyproject.toml', None),
            results=(_failing(), _passing()),
        )

        with caplog.at_level(logging.WARNING, logger='orchestrator.workflow'):
            run = await self._drive(config, git_ops, task_assignment, monkeypatch, verify)

        assert run.outcome == WorkflowOutcome.DONE
        assert run.stale_base_entries == []
        assert [ctx.base_staleness for ctx in run.debugger_contexts] == [None]
        assert any(
            record.levelno == logging.WARNING
            and 'base staleness measurement failed' in record.getMessage()
            for record in caplog.records
        )
