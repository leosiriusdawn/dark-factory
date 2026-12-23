"""Tests for the eval architect's confinement: architect_invocation's write set, env layering and isolation, and invoke_architect's sandbox refusal, carve-outs and outbox delivery."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Literal
from unittest.mock import AsyncMock

import pytest
from _codex_login_fixture import exported_codex_home, write_chatgpt_login
from _git_checkouts import main_checkout_with_lane
from _markup_helpers import closer
from _markup_records import residue_record
from _markup_sink_rig import LossRecorder
from escalation.queue import EscalationQueue
from shared.backends import Backend, parse_backend
from shared.cli_result import AgentResult
from shared.project_layout import escalation_queue_dir

from orchestrator.agents.codex_login import CodexAuth
from orchestrator.agents.invoke import WALL_CLOCK_ONLY_BACKENDS
from orchestrator.agents.write_set import compute_write_set, sandbox_tool_env
from orchestrator.artifacts import MARKUP_OUTBOX
from orchestrator.config import OrchestratorConfig, SandboxConfig
from orchestrator.evals.architect_eval import (
    ArchitectAttempt,
    ArchitectEvalDeps,
    architect_eval_isolation,
    architect_invocation,
    invoke_architect,
    open_eval_artifacts,
)
from orchestrator.evals.configs import EvalConfig
from orchestrator.evals.measurement import MeasurementStage, UnmeasuredCause
from orchestrator.evals.metrics import RoleUnderTest
from orchestrator.evals.profile import apply_eval_profile
from orchestrator.evals.results import ResultStore
from orchestrator.mcp import markup_outbox, plan_tools

# ---------------------------------------------------------------------------
# The eval architect runs under the cell's sandbox (task 3262)
#
# ARCHITECT is a sandboxed role, so an eval architect dispatched unconfined is
# what the shadow isolation probe refuses as SANDBOX_OFF. architect_invocation
# derives the cell's sandbox exactly as TaskWorkflow._invoke does for a
# workflow cell: invocation_scope's gate, compute_write_set's full contract
# set, and plan-tools launched with its markup outbox. Its env takes three
# layers in production's order (TaskWorkflow._build_agent_env): the
# sandbox_tool_env redirect, then the candidate's env_overrides, then the
# fixture project's role_env_overrides['architect']. The rows run on the code
# defaults, so the cell's role env is exactly the map each row passes: the
# autouse config deep-merges this repo's own architect entry into it.
# ---------------------------------------------------------------------------


def _sandboxed_orch(
    project_root: Path, *, backend: Literal['auto', 'bwrap', 'landlock', 'none'] = 'landlock',
    role_env_overrides: dict[str, dict[str, str]] | None = None,
) -> OrchestratorConfig:
    return OrchestratorConfig(
        project_root=project_root, sandbox=SandboxConfig(enabled=True, backend=backend),
        role_env_overrides=role_env_overrides or {},
    )


def _unsandboxed_orch(
    project_root: Path, *, role_env_overrides: dict[str, dict[str, str]] | None = None,
) -> OrchestratorConfig:
    return OrchestratorConfig(
        project_root=project_root, sandbox=SandboxConfig(enabled=False),
        role_env_overrides=role_env_overrides or {},
    )


def _sandbox_task(project_root: Path) -> dict:
    return {
        'id': 'df_task_3262',
        'project_root': str(project_root),
        'pre_task_commit': 'HEAD',
        'task_definition': {'title': 'Widget', 'description': 'implement the widget'},
    }


def _plan_tools_args(kwargs: dict) -> list[str]:
    return kwargs['mcp_config']['mcpServers']['plan-tools']['args']


_CEILING_SECS = 3600.0


@pytest.fixture
def codex_layout(tmp_path: Path, monkeypatch) -> Path:
    """A hermetic codex home in the symlinked ChatGPT layout, exported as CODEX_HOME (task 7003)."""
    return exported_codex_home(tmp_path, monkeypatch)


@pytest.mark.usefixtures('code_default_config')
class TestArchitectInvocationSandbox:
    @pytest.mark.medium
    def test_a_sandboxed_cell_carries_the_full_contract_write_set(self, tmp_path: Path):
        checkout, worktree = main_checkout_with_lane(tmp_path)
        task = _sandbox_task(checkout)
        candidate = EvalConfig('probe', 'claude', 'sonnet', 'high')

        dispatch = architect_invocation(
            task, candidate, 'P', worktree, _sandboxed_orch(checkout), ceiling_secs=_CEILING_SECS,
        )

        write_set = compute_write_set(
            worktree, task_id=task['id'], task_root=open_eval_artifacts(worktree).task_root,
        )
        kwargs = dispatch.kwargs
        assert dispatch.write_set == write_set
        assert kwargs['sandbox_modules'] == []
        assert kwargs['sandbox_extras'] == [str(p) for p in write_set.writable_paths()]
        assert sandbox_tool_env(write_set).items() <= kwargs['env_overrides'].items()
        assert _plan_tools_args(kwargs).count('--markup-outbox') == 1

    @pytest.mark.medium
    @pytest.mark.parametrize('backend', sorted(WALL_CLOCK_ONLY_BACKENDS))
    def test_a_wall_clock_only_architect_is_confined_scoped_and_bounded(
        self, tmp_path: Path, backend: str, codex_layout: Path,
    ):
        """The vendor architect's wiring under a sandboxed orchestrator: sandbox, plan-tools alone, a wall clock."""
        checkout, worktree = main_checkout_with_lane(tmp_path)
        task = _sandbox_task(checkout)
        candidate = EvalConfig('probe', backend, 'm', 'high', role=RoleUnderTest.ARCHITECT)

        dispatch = architect_invocation(
            task, candidate, 'P', worktree, _sandboxed_orch(checkout), ceiling_secs=_CEILING_SECS,
        )

        write_set = compute_write_set(
            worktree, task_id=task['id'], task_root=open_eval_artifacts(worktree).task_root,
            backend=parse_backend(backend),
        )
        kwargs = dispatch.kwargs
        assert dispatch.write_set == write_set
        assert kwargs['sandbox_modules'] == []
        assert kwargs['sandbox_extras'] == [str(p) for p in write_set.writable_paths()]
        assert set(kwargs['mcp_config']['mcpServers']) == {'plan-tools'}
        assert kwargs['strict_mcp_config'] is True
        assert kwargs['timeout_seconds'] == _CEILING_SECS

    @pytest.mark.medium
    def test_a_codex_architect_is_granted_its_codex_home_rows(
        self, tmp_path: Path, codex_layout: Path,
    ):
        checkout, worktree = main_checkout_with_lane(tmp_path)
        task = _sandbox_task(checkout)
        candidate = EvalConfig('probe', 'codex', 'm', 'high', role=RoleUnderTest.ARCHITECT)

        dispatch = architect_invocation(
            task, candidate, 'P', worktree, _sandboxed_orch(checkout), ceiling_secs=_CEILING_SECS,
        )

        root = codex_layout.resolve()
        assert dispatch.write_set == compute_write_set(
            worktree, task_id=task['id'], task_root=open_eval_artifacts(worktree).task_root,
            backend=Backend.CODEX,
        )
        assert str(root / 'auth.lock') in dispatch.kwargs['sandbox_extras']
        assert str(root / 'tmp') in dispatch.kwargs['sandbox_extras']

    @pytest.mark.medium
    def test_a_claude_architect_is_granted_no_codex_home_row(
        self, tmp_path: Path, codex_layout: Path,
    ):
        checkout, worktree = main_checkout_with_lane(tmp_path)

        dispatch = architect_invocation(
            _sandbox_task(checkout), EvalConfig('probe', 'claude', 'sonnet', 'high'),
            'P', worktree, _sandboxed_orch(checkout), ceiling_secs=_CEILING_SECS,
        )

        assert dispatch.write_set is not None
        assert dispatch.write_set.codex_home is None

    @pytest.mark.medium
    def test_the_candidates_env_wins_over_the_tool_cache_redirect(self, tmp_path: Path):
        checkout, worktree = main_checkout_with_lane(tmp_path)
        candidate = EvalConfig(
            'probe', 'claude', 'sonnet', 'high',
            env_overrides={'npm_config_cache': '/candidate/npm', 'EXTRA': '1'},
        )

        kwargs = architect_invocation(
            _sandbox_task(checkout), candidate, 'P', worktree, _sandboxed_orch(checkout),
            ceiling_secs=_CEILING_SECS,
        ).kwargs

        assert kwargs['env_overrides']['npm_config_cache'] == '/candidate/npm'
        assert kwargs['env_overrides']['EXTRA'] == '1'

    def test_a_sandbox_disabled_cell_is_unconfined_and_files_directly(self, tmp_path: Path):
        candidate = EvalConfig('probe', 'claude', 'sonnet', 'high')

        dispatch = architect_invocation(
            _sandbox_task(tmp_path), candidate, 'P', Path('/fake/wt'), _unsandboxed_orch(tmp_path),
            ceiling_secs=_CEILING_SECS,
        )

        kwargs = dispatch.kwargs
        assert dispatch.write_set is None
        assert kwargs.get('sandbox_modules') is None
        assert kwargs.get('sandbox_extras') is None
        assert kwargs['env_overrides'] is None
        assert '--markup-outbox' not in _plan_tools_args(kwargs)

    @pytest.mark.medium
    def test_the_fixture_projects_architect_env_wins_over_the_tool_cache_redirect(
        self, tmp_path: Path,
    ):
        checkout, worktree = main_checkout_with_lane(tmp_path)
        orch = _sandboxed_orch(checkout, role_env_overrides={
            'architect': {'CARGO_HOME': '/tmp/fixture-cargo', 'npm_config_cache': '/tmp/fixture-npm'},
            'implementer': {'IMPLEMENTER_ONLY': '1'},
        })

        kwargs = architect_invocation(
            _sandbox_task(checkout), EvalConfig('probe', 'claude', 'sonnet', 'high'),
            'P', worktree, orch, ceiling_secs=_CEILING_SECS,
        ).kwargs

        env = kwargs['env_overrides']
        assert env['CARGO_HOME'] == '/tmp/fixture-cargo'
        assert env['npm_config_cache'] == '/tmp/fixture-npm'
        assert 'IMPLEMENTER_ONLY' not in env

    @pytest.mark.medium
    def test_the_fixture_projects_architect_env_is_the_last_layer(self, tmp_path: Path):
        checkout, worktree = main_checkout_with_lane(tmp_path)
        candidate = EvalConfig(
            'probe', 'claude', 'sonnet', 'high',
            env_overrides={'EXTRA': '1', 'SHARED': 'candidate'},
        )
        orch = _sandboxed_orch(checkout, role_env_overrides={'architect': {'SHARED': 'project'}})

        kwargs = architect_invocation(
            _sandbox_task(checkout), candidate, 'P', worktree, orch, ceiling_secs=_CEILING_SECS,
        ).kwargs

        assert kwargs['env_overrides']['EXTRA'] == '1'
        assert kwargs['env_overrides']['SHARED'] == 'project'

    def test_the_fixture_projects_architect_env_applies_without_a_sandbox(self, tmp_path: Path):
        orch = _unsandboxed_orch(
            tmp_path, role_env_overrides={'architect': {'CARGO_HOME': '/tmp/fixture-cargo'}},
        )

        kwargs = architect_invocation(
            _sandbox_task(tmp_path), EvalConfig('probe', 'claude', 'sonnet', 'high'),
            'P', Path('/fake/wt'), orch, ceiling_secs=_CEILING_SECS,
        ).kwargs

        assert kwargs['env_overrides'] == {'CARGO_HOME': '/tmp/fixture-cargo'}

    # The shadow isolation probe builds its architect leg from
    # architect_eval_isolation (shadow_isolation.py::architect_eval_leg), so the
    # dispatch must carry those values unchanged or the probe gates on a leg
    # the cell never runs.
    @pytest.mark.medium
    def test_a_sandboxed_dispatch_carries_the_isolation_the_probe_reads(self, tmp_path: Path):
        checkout, worktree = main_checkout_with_lane(tmp_path)
        orch = _sandboxed_orch(checkout)

        kwargs = architect_invocation(
            _sandbox_task(checkout), EvalConfig('probe', 'claude', 'sonnet', 'high'),
            'P', worktree, orch, ceiling_secs=_CEILING_SECS,
        ).kwargs

        assert architect_eval_isolation(orch, worktree).items() <= kwargs.items()

    def test_an_unconfined_dispatch_carries_the_isolation_the_probe_reads(self, tmp_path: Path):
        orch = _unsandboxed_orch(tmp_path)

        kwargs = architect_invocation(
            _sandbox_task(tmp_path), EvalConfig('probe', 'claude', 'sonnet', 'high'),
            'P', Path('/fake/wt'), orch, ceiling_secs=_CEILING_SECS,
        ).kwargs

        assert architect_eval_isolation(orch, Path('/fake/wt')).items() <= kwargs.items()

    def test_an_eval_profiled_dispatch_runs_codex_on_the_chatgpt_login(self, tmp_path: Path):
        orch = apply_eval_profile(_unsandboxed_orch(tmp_path))

        kwargs = architect_invocation(
            _sandbox_task(tmp_path), EvalConfig('probe', 'codex', 'gpt-6.2-sol', 'xhigh'),
            'P', Path('/fake/wt'), orch, ceiling_secs=_CEILING_SECS,
        ).kwargs

        assert architect_eval_isolation(orch, Path('/fake/wt'))['codex_auth'] is CodexAuth.CHATGPT_LOGIN
        assert kwargs['codex_auth'] is CodexAuth.CHATGPT_LOGIN


def _sandbox_cell_deps(tmp_path: Path, worktree: Path, invoke: AsyncMock) -> ArchitectEvalDeps:
    return ArchitectEvalDeps(
        store=ResultStore(tmp_path / 'results'),
        create_worktree=AsyncMock(return_value=(worktree, 'run-abc')),
        cleanup_worktree=AsyncMock(),
        build_prompt=AsyncMock(return_value='ARCH PROMPT'),
        invoke=invoke,
    )


async def _run_sandbox_cell(
    tmp_path: Path, task: dict, worktree: Path, orch: OrchestratorConfig, invoke: AsyncMock,
    *, candidate: EvalConfig | None = None,
) -> ArchitectAttempt:
    return await invoke_architect(
        task, candidate or EvalConfig('probe', 'claude', 'sonnet', 'high'),
        _sandbox_cell_deps(tmp_path, worktree, invoke),
        build_orch_config=lambda: orch,
        usage_gate=None,
        timeout_minutes=60,
    )


@pytest.mark.asyncio
class TestArchitectCellRunsUnderItsSandbox:
    async def test_an_unavailable_backend_refuses_the_cell_before_any_invoke(
        self, tmp_path: Path, monkeypatch,
    ):
        monkeypatch.setattr('shared.sandbox.landlock.is_landlock_available', lambda: False)
        invoke = AsyncMock(return_value=AgentResult(success=True, output=''))

        attempt = await _run_sandbox_cell(
            tmp_path, _sandbox_task(tmp_path), tmp_path / 'wt',
            _sandboxed_orch(tmp_path, backend='landlock'), invoke,
        )

        invoke.assert_not_called()
        assert attempt.outcome == 'blocked'
        assert attempt.unmeasured is not None
        assert attempt.unmeasured.stage is MeasurementStage.ARCHITECT
        assert attempt.unmeasured.cause is UnmeasuredCause.HARNESS_ERROR
        assert 'SandboxUnavailable' in attempt.unmeasured.reason
        assert attempt.sandbox_backend == 'refused'

    @pytest.mark.medium
    async def test_a_confined_cell_records_the_backend_it_ran_under(
        self, tmp_path: Path, monkeypatch,
    ):
        monkeypatch.setattr('shared.sandbox.landlock.is_landlock_available', lambda: True)
        monkeypatch.setenv('HOME', str(tmp_path / 'home'))
        checkout, worktree = main_checkout_with_lane(tmp_path)

        attempt = await _run_sandbox_cell(
            tmp_path, _sandbox_task(checkout), worktree,
            _sandboxed_orch(checkout, backend='landlock'),
            AsyncMock(return_value=AgentResult(success=True, output='')),
        )

        assert attempt.sandbox_backend == 'landlock'

    async def test_an_unconfined_cell_records_that_it_ran_unconfined(self, tmp_path: Path):
        attempt = await _run_sandbox_cell(
            tmp_path, _sandbox_task(tmp_path), tmp_path / 'wt', _unsandboxed_orch(tmp_path),
            AsyncMock(return_value=AgentResult(success=True, output='')),
        )

        assert attempt.sandbox_backend == 'none'

    @pytest.mark.medium
    async def test_a_carve_out_that_cannot_be_created_is_logged_with_the_cell(
        self, tmp_path: Path, monkeypatch, caplog,
    ):
        checkout, worktree = main_checkout_with_lane(tmp_path)
        home = tmp_path / 'home-is-a-file'
        home.write_text('')
        monkeypatch.setenv('HOME', str(home))

        with caplog.at_level(logging.WARNING, logger='orchestrator.evals.architect_eval'):
            await _run_sandbox_cell(
                tmp_path, _sandbox_task(checkout), worktree,
                _sandboxed_orch(checkout, backend='none'),
                AsyncMock(return_value=AgentResult(success=True, output='')),
            )

        fleet = str((home / '.claude' / 'fleet').resolve())
        (warning,) = [
            r.getMessage() for r in caplog.records
            if r.levelno == logging.WARNING and fleet in r.getMessage()
        ]
        assert 'df_task_3262 × probe' in warning

    @pytest.mark.medium
    async def test_a_sandboxed_cell_derives_its_write_set_once(
        self, tmp_path: Path, monkeypatch,
    ):
        monkeypatch.setenv('HOME', str(tmp_path / 'home'))
        checkout, worktree = main_checkout_with_lane(tmp_path)
        derivations: list[Path] = []

        def counting(cwd: Path, **kwargs):
            derivations.append(cwd)
            return compute_write_set(cwd, **kwargs)

        monkeypatch.setattr('orchestrator.evals.architect_eval.compute_write_set', counting)
        await _run_sandbox_cell(
            tmp_path, _sandbox_task(checkout), worktree,
            _sandboxed_orch(checkout, backend='none'),
            AsyncMock(return_value=AgentResult(success=True, output='')),
        )

        assert derivations == [worktree]

    @pytest.mark.medium
    async def test_a_sandboxed_cell_delivers_the_plan_tools_outbox(
        self, tmp_path: Path, monkeypatch,
    ):
        monkeypatch.setenv('HOME', str(tmp_path / 'home'))
        checkout, worktree = main_checkout_with_lane(tmp_path)
        outbox = markup_outbox.MarkupOutbox(
            open_eval_artifacts(worktree).artifact_path(MARKUP_OUTBOX),
            plan_tools.MARKUP_SINK_SPEC,
        )

        async def spool_then_answer(**_kwargs) -> AgentResult:
            sink = markup_outbox.outbox_escalation_sink(
                outbox, worktree=worktree, subject_task_id=lambda: '3262',
                loss_sink=LossRecorder(),
            )
            assert await sink(residue_record('leaked ' + closer('decision'))) is not None
            return AgentResult(success=True, output='')

        await _run_sandbox_cell(
            tmp_path, _sandbox_task(checkout), worktree,
            _sandboxed_orch(checkout, backend='none'), AsyncMock(side_effect=spool_then_answer),
        )

        queue = EscalationQueue(escalation_queue_dir(checkout.resolve()))
        residue = queue.get_by_task(
            plan_tools.MARKUP_SINK_SPEC.residue_anchor_task_id, status='pending',
        )
        assert len(residue) == 1
        assert sorted(outbox.records_dir.glob('*.json')) == []

    @pytest.mark.medium
    async def test_a_codex_cell_pre_creates_its_codex_home_rows(
        self, tmp_path: Path, monkeypatch, codex_layout: Path,
    ):
        monkeypatch.setenv('HOME', str(tmp_path / 'home'))
        checkout, worktree = main_checkout_with_lane(tmp_path)
        invoke = AsyncMock(return_value=AgentResult(success=True, output=''))

        await _run_sandbox_cell(
            tmp_path, _sandbox_task(checkout), worktree,
            _sandboxed_orch(checkout, backend='none'), invoke,
            candidate=EvalConfig('probe', 'codex', 'm', 'high', role=RoleUnderTest.ARCHITECT),
        )

        assert (codex_layout / 'thread-writer-locks').is_dir()
        assert (codex_layout / 'auth.lock').is_file()
        assert invoke.await_args is not None
        extras = invoke.await_args.kwargs['sandbox_extras']
        root = codex_layout.resolve()
        for row in ('sessions', 'tmp', 'thread-writer-locks', 'shell_snapshots', 'auth', 'auth.lock'):
            assert str(root / row) in extras

    @pytest.mark.medium
    async def test_a_codex_cell_with_a_regular_file_chatgpt_login_never_invokes(
        self, tmp_path: Path, monkeypatch,
    ):
        """The eval seam of the refresh-burn guard: the cell ends as a harness error before any spawn."""
        monkeypatch.setenv('HOME', str(tmp_path / 'home'))
        write_chatgpt_login(tmp_path / 'codex-home')
        monkeypatch.setenv('CODEX_HOME', str(tmp_path / 'codex-home'))
        checkout, worktree = main_checkout_with_lane(tmp_path)
        invoke = AsyncMock(return_value=AgentResult(success=True, output=''))

        attempt = await _run_sandbox_cell(
            tmp_path, _sandbox_task(checkout), worktree,
            _sandboxed_orch(checkout, backend='none'), invoke,
            candidate=EvalConfig('probe', 'codex', 'm', 'high', role=RoleUnderTest.ARCHITECT),
        )

        invoke.assert_not_called()
        assert attempt.outcome == 'blocked'
        assert attempt.unmeasured is not None
        assert attempt.unmeasured.cause is UnmeasuredCause.HARNESS_ERROR
        assert attempt.unmeasured.reason.startswith('ValueError: compute_write_set: the codex ChatGPT login')
