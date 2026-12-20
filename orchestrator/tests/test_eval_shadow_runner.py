"""The workflow-cell shadow runners, each cell in its own detached worktree.

The implementer runner (task 5388) reads no plan: it freezes the one the
request carries, production's plan as the coordinator read it at the PLAN ->
EXECUTE edge (task 13285). Consequence leg 2 (task 5390) runs the candidate
architect's plan with the incumbent implementer. The end-to-end runner
(task 5391) has the candidate plan live and execute its own plan.
"""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import json
import logging
import subprocess
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from _briefing_helpers import MEMORY_TRANSPORT
from _codex_dispatch_probe import CodexDispatchAnswers, CodexDispatchProbe
from _codex_login_fixture import (
    CODEX_CREDENTIAL_NAMES,
    CountingLoginProbe,
    codex_sol_candidate,
    write_chatgpt_login,
)
from _git_fixtures import seed_repo
from _steward_shadow_doubles import l0_of_cell
from _workflow_helpers import PLAN, AgentStub
from shared.cli_result import AgentResult, CliSubtype
from shared.usage_gate import UsageGate

from orchestrator.agents.token_pricing import TokenUsage
from orchestrator.config import OrchestratorConfig, SandboxConfig, load_config
from orchestrator.evals import runner
from orchestrator.evals.configs import (
    EvalConfig,
    IncumbentImplementerUnresolved,
    get_config_by_name,
)
from orchestrator.evals.metrics import RoleUnderTest
from orchestrator.evals.outcome import EXCLUDED_OUTCOMES, EvalOutcome
from orchestrator.evals.results import EvalResult, ResultStore
from orchestrator.evals.shadow_cell import (
    ShapeNotWired,
    cell_diff_path,
    cell_kept_fixture_path,
    keep_cell_tip,
)
from orchestrator.evals.shadow_runner import (
    ConsequenceShadowRunner,
    EndToEndShadowRunner,
    ImplementerShadowRunner,
    ProductionPlanMissing,
    fresh_plan,
)
from orchestrator.evals.snapshots import create_eval_worktree, eval_worktree_root
from orchestrator.run_store import ShadowCell
from orchestrator.shadow_run_contract import CellRequest, RunEnd, ShadowRunner
from orchestrator.shadow_types import CostBasis, ShadowCellState, ShadowShape, ShadowSubject

pytestmark = pytest.mark.medium

_GATES = {'test': 'true', 'lint': 'true', 'typecheck': 'true'}
_CANDIDATE = EvalConfig('probe', 'claude', 'sonnet', 'high')
_OTHER_CANDIDATE = EvalConfig('other-probe', 'claude', 'haiku', 'high')
_MIMO = EvalConfig('mimo-arm', 'claude', 'mimo-v2.6-pro', 'high')
_GLM = EvalConfig('glm-arm', 'claude', 'glm-5.4', 'high')
_TASK = {'id': '4242', 'title': PLAN['title'], 'description': PLAN['analysis'], 'metadata': {}}
_OPENED_AT = datetime(2026, 12, 8, tzinfo=UTC)


def _git(repo: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(['git', *args], cwd=repo, check=check, capture_output=True, text=True)


def _production_plan() -> dict:
    return copy.deepcopy({**PLAN, 'task_id': '4242'})


def _cell(
    base_sha: str, *, shape: ShadowShape = ShadowShape.IMPLEMENTER, candidate: EvalConfig = _CANDIDATE,
    cost_basis: CostBasis = CostBasis.METERED,
) -> ShadowCell:
    return ShadowCell(
        cell_id=uuid4().hex,
        project_id='dark_factory',
        task_id='4242',
        shape=shape,
        candidate=candidate.name,
        incumbent='incumbent',
        stratum=('df', 'small', 'feature'),
        base_sha=base_sha,
        state=ShadowCellState.OPENED,
        cost_basis=cost_basis,
        configured_model=candidate.model,
        opened_at=_OPENED_AT,
        settle_deadline=_OPENED_AT + timedelta(hours=48),
        escalation_id='esc-4242-1' if shape.subject is ShadowSubject.L0 else None,
    )


class _Rig:
    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.repo = seed_repo(tmp_path / 'repo')
        self.base_sha = _git(self.repo, 'rev-parse', 'HEAD').stdout.strip()
        config_path = tmp_path / 'orch.yaml'
        config_path.write_text(
            f'project_root: {self.repo}\n'
            'test_command: "true"\nlint_command: "true"\ntype_check_command: "true"\n'
        )
        monkeypatch.setenv('ORCH_CONFIG_PATH', str(config_path))
        monkeypatch.setenv('ORCH_PROJECT_ROOT', str(self.repo))
        self.base: OrchestratorConfig = load_config(config_path)
        self.results = ResultStore(tmp_path / 'results')
        self.gate: UsageGate | None = None

    def runner(
        self, *, clock: Callable[[], datetime] | None = None, verify_commands: dict[str, str] | None = None,
        chatgpt_login: Callable[[], bool] | None = None,
    ) -> ImplementerShadowRunner:
        gates = verify_commands or _GATES
        return ImplementerShadowRunner(
            self.base,
            usage_gate=self.gate,
            results=self.results,
            verify_commands=lambda _project: dict(gates),
            clock=clock,
            chatgpt_login=chatgpt_login,
        )

    def end_to_end_runner(
        self, *, clock: Callable[[], datetime] | None = None, verify_commands: dict[str, str] | None = None,
        chatgpt_login: Callable[[], bool] | None = None,
    ) -> EndToEndShadowRunner:
        gates = verify_commands or _GATES
        return EndToEndShadowRunner(
            self.base,
            usage_gate=self.gate,
            results=self.results,
            verify_commands=lambda _project: dict(gates),
            clock=clock,
            chatgpt_login=chatgpt_login,
        )

    def end_to_end_request(
        self, *, candidate: EvalConfig = _CANDIDATE, cost_basis: CostBasis = CostBasis.METERED,
    ) -> CellRequest:
        return CellRequest(
            cell=_cell(self.base_sha, shape=ShadowShape.END_TO_END, candidate=candidate, cost_basis=cost_basis),
            task=dict(_TASK),
            candidate=candidate,
            plan=None,
        )

    def consequence_runner(self, base: OrchestratorConfig | None = None) -> ConsequenceShadowRunner:
        return ConsequenceShadowRunner(
            base or self.base,
            usage_gate=self.gate,
            results=self.results,
            verify_commands=lambda _project: dict(_GATES),
        )

    def request(
        self,
        *,
        shape: ShadowShape = ShadowShape.IMPLEMENTER,
        candidate: EvalConfig = _CANDIDATE,
        cost_basis: CostBasis = CostBasis.METERED,
        plan: dict | None = None,
    ) -> CellRequest:
        cell = _cell(self.base_sha, shape=shape, candidate=candidate, cost_basis=cost_basis)
        return CellRequest(
            cell=cell,
            task=dict(_TASK),
            candidate=candidate,
            plan=plan if plan is not None else _production_plan(),
            steward=l0_of_cell(cell, worktree=self.repo),
        )

    def worktrees(self) -> str:
        return _git(self.repo, 'worktree', 'list', '--porcelain').stdout


@pytest.fixture
def rig(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Rig:
    return _Rig(tmp_path, monkeypatch)


def _fixture_of(worktree: Path) -> Path:
    return worktree.parent / 'fixture.json'


@pytest.mark.asyncio
async def test_prepare_cuts_a_detached_worktree_at_the_base_with_the_production_plan(rig: _Rig) -> None:
    request = rig.request()
    cell_id = request.cell.cell_id

    worktree = await rig.runner().prepare(request)

    assert worktree.parent == eval_worktree_root(rig.repo) / f'shadow_4242_{cell_id}'
    assert worktree.name.startswith('run-')
    assert _git(worktree, 'rev-parse', 'HEAD').stdout.strip() == rig.base_sha
    assert _git(worktree, 'symbolic-ref', '-q', 'HEAD', check=False).returncode != 0
    assert cell_id not in _git(rig.repo, 'for-each-ref').stdout
    fixture = runner.load_task(_fixture_of(worktree))
    assert fixture['id'] == f'shadow_4242_{cell_id}'
    assert request.plan is not None
    assert fixture['plan'] == {**fresh_plan(request.plan), 'task_id': fixture['id']}


@pytest.mark.asyncio
async def test_prepare_freezes_the_plan_the_request_carries(rig: _Rig) -> None:
    carried = _production_plan()
    carried['steps'][0] = {
        **carried['steps'][0], 'status': 'done', 'commit': 'a' * 40,
        'deviations': [{'kind': 'other', 'observed': 'production saw this'}],
    }
    carried['steps'].append({'id': 'step-3', 'type': 'impl', 'description': 'only in the carried plan'})
    carried['prerequisites'] = [{'id': 'pre-1', 'status': 'done', 'commit': 'b' * 40}]
    request = rig.request(plan=carried)

    worktree = await rig.runner().prepare(request)

    fixture = runner.load_task(_fixture_of(worktree))
    assert fixture['plan'] == {**fresh_plan(carried), 'task_id': fixture['id']}


def test_a_fresh_plan_reopens_every_item_without_touching_its_input() -> None:
    production = _production_plan()
    production['steps'][0] = {**production['steps'][0], 'status': 'done', 'commit': 'a' * 40}
    production['prerequisites'] = [{'id': 'pre-1', 'status': 'done', 'commit': 'b' * 40}]
    before = copy.deepcopy(production)

    fresh = fresh_plan(production)

    assert production == before
    items = [*fresh['prerequisites'], *fresh['steps']]
    assert [(item['status'], item['commit']) for item in items] == [('pending', None)] * 3
    assert [item['id'] for item in items] == ['pre-1', 'step-1', 'step-2']


def test_a_fresh_plan_carries_none_of_productions_deviation_records() -> None:
    production = _production_plan()
    deviation = {'kind': 'wrong_inference', 'observed': 'production saw this', 'action_taken': 'and did this'}
    production['steps'][0] = {**production['steps'][0], 'status': 'done', 'deviations': [deviation]}
    production['prerequisites'] = [{'id': 'pre-1', 'status': 'done', 'deviations': [deviation]}]
    before = copy.deepcopy(production)

    fresh = fresh_plan(production)

    assert production == before
    assert [item for item in [*fresh['prerequisites'], *fresh['steps']] if 'deviations' in item] == []


@pytest.mark.asyncio
async def test_a_missing_production_plan_is_refused_before_any_worktree_exists(rig: _Rig) -> None:
    with pytest.raises(ProductionPlanMissing, match='4242'):
        await rig.runner().prepare(dataclasses.replace(rig.request(), plan=None))

    assert not eval_worktree_root(rig.repo).exists()


@pytest.mark.asyncio
async def test_an_architect_shape_is_not_wired(rig: _Rig) -> None:
    with pytest.raises(ShapeNotWired, match='architect'):
        await rig.runner().prepare(rig.request(shape=ShadowShape.ARCHITECT))

    assert not eval_worktree_root(rig.repo).exists()


@pytest.mark.asyncio
@pytest.mark.defect('followup:5388:esc-5388-2-shadow-runner')
async def test_release_removes_the_worktree_the_fixture_and_the_cell_directory(rig: _Rig) -> None:
    request = rig.request()
    shadow = rig.runner()
    worktree = await shadow.prepare(request)

    await shadow.release(request, worktree)

    assert str(worktree) not in rig.worktrees()
    assert not worktree.exists()
    assert not _fixture_of(worktree).exists()
    assert worktree.parent == eval_worktree_root(rig.repo) / f'shadow_4242_{request.cell.cell_id}'
    assert not worktree.parent.exists()


@pytest.mark.asyncio
async def test_a_worktree_git_refuses_to_remove_keeps_its_cell_directory(rig: _Rig) -> None:
    request = rig.request()
    shadow = rig.runner()
    worktree = await shadow.prepare(request)
    _git(rig.repo, 'worktree', 'lock', str(worktree))

    try:
        await shadow.release(request, worktree)

        assert str(worktree) in rig.worktrees()
        assert worktree.is_dir()
        assert worktree.parent.is_dir()
    finally:
        _git(rig.repo, 'worktree', 'unlock', str(worktree))


@pytest.mark.asyncio
@pytest.mark.defect('followup:5388:esc-5388-2-shadow-runner')
async def test_a_prepare_that_cannot_write_its_fixture_leaves_no_cell_directory(rig: _Rig) -> None:
    request = rig.request()
    cell_directory = eval_worktree_root(rig.repo) / f'shadow_4242_{request.cell.cell_id}'
    (cell_directory / 'fixture.json').mkdir(parents=True)

    with pytest.raises(IsADirectoryError):
        await rig.runner().prepare(request)

    assert str(cell_directory) not in rig.worktrees()
    assert not cell_directory.exists()


@pytest.mark.asyncio
@pytest.mark.defect('followup:5388:esc-5388-2-shadow-runner')
async def test_a_prepare_whose_base_git_cannot_check_out_leaves_no_cell_directory(rig: _Rig) -> None:
    request = rig.request()
    request = dataclasses.replace(request, cell=dataclasses.replace(request.cell, base_sha='0' * 40))
    cell_directory = eval_worktree_root(rig.repo) / f'shadow_4242_{request.cell.cell_id}'

    with pytest.raises(RuntimeError, match='git worktree add'):
        await rig.runner().prepare(request)

    assert not cell_directory.exists()


async def _cut_then_refuse(project_root: Path, fixture_id: str, base_sha: str) -> tuple[Path, str]:
    """create_eval_worktree that registers the worktree, then raises as its HEAD check does."""
    await create_eval_worktree(project_root, fixture_id, base_sha)
    raise RuntimeError(f'create_eval_worktree: HEAD mismatch for {fixture_id}')


@pytest.mark.asyncio
@pytest.mark.defect('followup:5388:esc-5388-2-shadow-runner')
async def test_a_prepare_refused_after_its_worktree_was_cut_leaves_no_cell_directory(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr('orchestrator.evals.shadow_cell.create_eval_worktree', _cut_then_refuse)
    request = rig.request()
    cell_directory = eval_worktree_root(rig.repo) / f'shadow_4242_{request.cell.cell_id}'

    with pytest.raises(RuntimeError, match='HEAD mismatch'):
        await rig.runner().prepare(request)

    assert str(cell_directory) not in rig.worktrees()
    assert not cell_directory.exists()


@pytest.mark.asyncio
@pytest.mark.defect('followup:5388:esc-5388-2-shadow-runner')
async def test_two_cells_of_one_task_are_prepared_and_released_apart(rig: _Rig) -> None:
    shadow = rig.runner()
    first, second = rig.request(), rig.request(candidate=_OTHER_CANDIDATE)

    first_wt, second_wt = await asyncio.gather(shadow.prepare(first), shadow.prepare(second))

    assert first_wt.parent != second_wt.parent
    assert _fixture_of(first_wt) != _fixture_of(second_wt)
    await shadow.release(first, first_wt)
    assert not first_wt.parent.exists()
    assert second_wt.parent.is_dir()
    assert second_wt.is_dir()
    assert _fixture_of(second_wt).is_file()
    assert str(second_wt) in rig.worktrees()


def _cell_result(
    task_path: Path, config_name: str, outcome: str, metrics: dict[str, Any], worktree: Path,
) -> EvalResult:
    """The result a cell run of the fixture at *task_path* in *worktree* persists."""
    fixture = json.loads(task_path.read_text())
    return EvalResult(
        task_id=fixture['id'], config_name=config_name, outcome=outcome,
        metrics=metrics, worktree_path=str(worktree), run_id=worktree.name,
    )


class _RecordingEval:
    """Stands in for run_shadow_eval: records its call and answers *outcome*."""

    def __init__(self, outcome: str, metrics: dict[str, Any] | None = None) -> None:
        self.outcome = outcome
        self.metrics = metrics or {}
        self.calls: list[dict[str, Any]] = []

    async def __call__(self, task_path: Path, config: EvalConfig, base_config: OrchestratorConfig,
                       **kwargs: Any) -> EvalResult:
        self.calls.append({'task_path': task_path, 'config': config, 'base_config': base_config, **kwargs})
        return _cell_result(task_path, config.name, self.outcome, self.metrics, kwargs['worktree_path'])


@pytest.mark.asyncio
@pytest.mark.parametrize('gated', [True, False], ids=['borrowed-gate', 'ungated'])
async def test_run_forwards_the_borrowed_gate_and_no_wall_ceiling(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch, gated: bool,
) -> None:
    rig.gate = MagicMock(spec=UsageGate) if gated else None
    fake = _RecordingEval('done')
    monkeypatch.setattr('orchestrator.evals.shadow_runner.run_shadow_eval', fake)
    request = rig.request()
    shadow = rig.runner()
    worktree = await shadow.prepare(request)

    await shadow.run(request, worktree)

    [call] = fake.calls
    assert call['usage_gate'] is rig.gate
    assert 'timeout_override' not in call
    assert call['task_path'] == _fixture_of(worktree)
    assert call['worktree_path'] == worktree
    assert call['config'] is request.candidate
    assert call['base_config'] is rig.base
    assert call['store'] is rig.results


@pytest.mark.asyncio
@pytest.mark.parametrize(('outcome', 'end'), [
    (EvalOutcome.CAP_PATIENCE_SPENT, RunEnd.USAGE_CAP),
    (EvalOutcome.PROVIDER_LIMIT, RunEnd.PROVIDER_LIMIT),
    (EvalOutcome.STUCK, RunEnd.STUCK),
    (EvalOutcome.DONE, RunEnd.COMPLETED),
    (EvalOutcome.BLOCKED, RunEnd.COMPLETED),
    (EvalOutcome.TIMEOUT, RunEnd.COMPLETED),
    ('provider_limit', RunEnd.PROVIDER_LIMIT),
    ('stuck', RunEnd.STUCK),
])
async def test_the_eval_outcome_maps_to_the_run_end(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch, outcome: str, end: RunEnd,
) -> None:
    metrics = {
        'cost_usd': 1.25,
        'tests_pass': True,
        'dispatched_models': {'implementer': [{
            'model': 'sonnet', 'served_model_id': 'claude-sonnet-served', 'source_layer': 'role',
            'rule_id': None, 'configured_model': 'sonnet', 'rejected': [],
        }]},
    }
    monkeypatch.setattr(
        'orchestrator.evals.shadow_runner.run_shadow_eval', _RecordingEval(outcome, metrics),
    )
    request = rig.request()
    shadow = rig.runner()
    worktree = await shadow.prepare(request)

    run = await shadow.run(request, worktree)

    assert run.end is end
    assert run.metrics is not None
    assert run.metrics.cost_usd == 1.25
    assert run.metrics.tests_pass is True
    assert run.result_path is not None
    assert run.result_path.parent == rig.results.directory
    assert run.cost_usd == 1.25
    assert run.served_model == 'claude-sonnet-served'


@pytest.mark.asyncio
@pytest.mark.parametrize('outcome', sorted(EXCLUDED_OUTCOMES))
async def test_no_excluded_outcome_ends_as_a_completed_run(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch, outcome: EvalOutcome,
) -> None:
    monkeypatch.setattr('orchestrator.evals.shadow_runner.run_shadow_eval', _RecordingEval(outcome))

    run = await _run(rig.runner(), rig.request())

    assert run.end is not RunEnd.COMPLETED


_SOL = codex_sol_candidate()

# (candidate, eval outcome, login present, run end, login reads): only a codex
# run that did not reach done reads the login, and only its absence excludes it.
_LOGIN_RUN_ENDS = pytest.mark.parametrize(('candidate', 'outcome', 'present', 'end', 'reads'), [
    (_SOL, EvalOutcome.BLOCKED, False, RunEnd.CHATGPT_LOGIN_ABSENT, 1),
    (_SOL, EvalOutcome.BLOCKED, True, RunEnd.COMPLETED, 1),
    (_CANDIDATE, EvalOutcome.BLOCKED, False, RunEnd.COMPLETED, 0),
    (_SOL, EvalOutcome.DONE, False, RunEnd.COMPLETED, 0),
], ids=['codex-failed-no-login', 'codex-failed-with-login', 'claude-failed-no-login', 'codex-done-no-login'])


@pytest.mark.asyncio
@_LOGIN_RUN_ENDS
async def test_a_codex_cell_that_failed_without_its_login_ends_chatgpt_login_absent(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
    candidate: EvalConfig, outcome: str, present: bool, end: RunEnd, reads: int,
) -> None:
    monkeypatch.setattr('orchestrator.evals.shadow_runner.run_shadow_eval', _RecordingEval(outcome))
    login = CountingLoginProbe(present=present)
    request = rig.request(candidate=candidate)

    with caplog.at_level(logging.WARNING, logger=_LOGIN_LOGGER):
        run = await _run(rig.runner(chatgpt_login=login), request)

    assert run.end is end
    assert login.reads == reads
    warnings = [record.getMessage() for record in caplog.records if record.name == _LOGIN_LOGGER]
    if end is RunEnd.CHATGPT_LOGIN_ABSENT:
        [warning] = warnings
        assert request.cell.cell_id in warning
        assert candidate.name in warning
        assert 'auth.json' in warning


@pytest.mark.asyncio
@_LOGIN_RUN_ENDS
async def test_an_end_to_end_codex_cell_that_failed_without_its_login_ends_chatgpt_login_absent(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch,
    candidate: EvalConfig, outcome: str, present: bool, end: RunEnd, reads: int,
) -> None:
    _end_to_end_double(monkeypatch, outcome)
    login = CountingLoginProbe(present=present)

    run = await _run(rig.end_to_end_runner(chatgpt_login=login), rig.end_to_end_request(candidate=candidate))

    assert run.end is end
    assert login.reads == reads


def _refuse_memory(monkeypatch: pytest.MonkeyPatch) -> None:
    """A real cell's briefing recalls memory at the null sentinel; refuse it as an unreachable server would."""
    monkeypatch.setattr(
        MEMORY_TRANSPORT, AsyncMock(side_effect=ConnectionRefusedError(111, 'Connection refused')),
    )


@pytest.mark.asyncio
async def test_a_real_cell_runs_the_frozen_production_plan_to_completion(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch,
) -> None:
    agents = AgentStub()
    monkeypatch.setattr('orchestrator.workflow.invoke_agent', agents.invoke_agent)
    _refuse_memory(monkeypatch)
    request = rig.request()
    shadow = rig.runner()
    worktree = await shadow.prepare(request)

    run = await shadow.run(request, worktree)

    assert run.end is RunEnd.COMPLETED
    assert 'architect' not in agents.calls
    assert 'implementer' in agents.calls
    assert run.result_path is not None
    assert json.loads(run.result_path.read_text())['outcome'] == 'done'
    await shadow.release(request, worktree)
    assert str(worktree) not in rig.worktrees()


@pytest.mark.asyncio
async def test_a_codex_shadow_cells_children_keep_no_codex_api_key(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    """Acceptance (a), shadow: the shadow profile holds every codex child of the cell to the ChatGPT login."""
    # Unsandboxed, so the real codex dispatch the probe renders wraps nothing.
    rig.base = rig.base.model_copy(update={'sandbox': SandboxConfig(enabled=False)})
    for name in CODEX_CREDENTIAL_NAMES:
        monkeypatch.setenv(name, f'parent-{name.lower()}-value')
    write_chatgpt_login(tmp_path / 'codex-home')
    monkeypatch.setenv('CODEX_HOME', str(tmp_path / 'codex-home'))
    probe = CodexDispatchProbe(AgentStub().invoke_agent)
    monkeypatch.setattr('orchestrator.workflow.invoke_agent', probe.invoke_agent)
    _refuse_memory(monkeypatch)

    await _run(rig.runner(), rig.request(candidate=_SOL))

    assert probe.envs, 'the cell dispatched no codex child'
    assert [sorted(set(env) & set(CODEX_CREDENTIAL_NAMES)) for env in probe.envs] == [[] for _ in probe.envs]
    assert [result.success for result in probe.results] == [True for _ in probe.envs]


@pytest.mark.asyncio
async def test_a_real_codex_cell_refused_its_login_at_dispatch_ends_chatgpt_login_absent(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    """The dispatch's own refusal, through a real cell's workflow, to the run end the runner's default probe reads."""
    rig.base = rig.base.model_copy(update={'sandbox': SandboxConfig(enabled=False)})
    for name in CODEX_CREDENTIAL_NAMES:
        monkeypatch.setenv(name, f'parent-{name.lower()}-value')
    (tmp_path / 'empty-codex-home').mkdir()
    monkeypatch.setenv('CODEX_HOME', str(tmp_path / 'empty-codex-home'))
    dispatch = CodexDispatchAnswers(AgentStub().invoke_agent)
    monkeypatch.setattr('orchestrator.workflow.invoke_agent', dispatch.invoke_agent)
    _refuse_memory(monkeypatch)

    run = await _run(rig.runner(), rig.request(candidate=_SOL))

    assert run.end is RunEnd.CHATGPT_LOGIN_ABSENT
    assert dispatch.results, 'the cell dispatched no codex call'
    assert {result.subtype for result in dispatch.results} == {CliSubtype.ERROR_CHATGPT_LOGIN_ABSENT}
    assert dispatch.envs == [], 'a codex child was spawned without the login'


_SHADOW_RUNNER_LOGGER ='orchestrator.evals.shadow_runner'
_LOGIN_LOGGER = 'orchestrator.evals.shadow_chatgpt_login'
_SHADOW_CELL_LOGGER = 'orchestrator.evals.shadow_cell'
_IMPLEMENTER_TOKENS = {'input_tokens': 1_000, 'cache_create_tokens': 200, 'cache_read_tokens': 5_000, 'output_tokens': 300}
_IMPLEMENTER_CREDITS = 552_500
_DEBUGGER_TOKENS = {'input_tokens': 100, 'cache_create_tokens': 0, 'cache_read_tokens': 1_000, 'output_tokens': 50}
_DEBUGGER_CREDITS = 62_500
_NON_CANDIDATE_TOKENS = {'input_tokens': 1_000_000, 'cache_create_tokens': 0, 'cache_read_tokens': 0, 'output_tokens': 1_000_000}
_ROLE_TOKENS = {'implementer': _IMPLEMENTER_TOKENS, 'debugger': _DEBUGGER_TOKENS}


def _candidate_usage(usage: TokenUsage) -> dict[str, Any]:
    return {
        'invocations': 1, 'turns': 1, 'cost_usd': 0.0, 'cost_source': 'price_table',
        **dataclasses.asdict(usage),
    }


def _refusal(status: int, later: int = 0) -> dict[str, Any]:
    return {
        'role': 'implementer', 'status': status,
        'message': f'API Error: {status} {{"error":{{"message":"uncaptured"}}}}',
        'later_candidate_invocations': later,
    }


def _clock(*instants: datetime) -> Callable[[], datetime]:
    return iter(instants).__next__


def _subscription(rig: _Rig, candidate: EvalConfig) -> CellRequest:
    return rig.request(candidate=candidate, cost_basis=CostBasis.SUBSCRIPTION)


async def _run(shadow: ShadowRunner, request: CellRequest):
    worktree = await shadow.prepare(request)
    return await shadow.run(request, worktree)


def _fail_once(tmp_path: Path) -> dict[str, str]:
    """Gates whose test fails on the first verify and passes after, so the run dispatches a debugger."""
    marker = tmp_path / 'failed-once'
    return {**_GATES, 'test': f'test -e {marker} || {{ touch {marker}; exit 1; }}'}


@pytest.mark.asyncio
async def test_a_real_mimo_cell_is_charged_for_its_implementer_and_debugger_tokens_only(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    agents = AgentStub()

    async def with_tokens(*args: Any, **kwargs: Any):
        this_call = len(agents.calls)
        result = await agents.invoke_agent(*args, **kwargs)
        return dataclasses.replace(result, **_ROLE_TOKENS.get(agents.calls[this_call], _NON_CANDIDATE_TOKENS))

    monkeypatch.setattr('orchestrator.workflow.invoke_agent', with_tokens)
    _refuse_memory(monkeypatch)

    run = await _run(rig.runner(verify_commands=_fail_once(tmp_path)), _subscription(rig, _MIMO))

    assert {'debugger', 'judge'} <= set(agents.calls)
    assert any(role.startswith('reviewer') for role in agents.calls)
    n_impl, n_dbg = agents.calls.count('implementer'), agents.calls.count('debugger')
    assert run.cost_credits == n_impl * _IMPLEMENTER_CREDITS + n_dbg * _DEBUGGER_CREDITS


@pytest.mark.asyncio
async def test_a_mimo_refusal_the_run_recovered_from_is_scored_not_braked(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch,
) -> None:
    agents = AgentStub()
    refused = AgentResult(success=False, output='API Error: 503 upstream', api_error_status=503)

    async def first_implementer_refused(*args: Any, **kwargs: Any):
        this_call = len(agents.calls)
        result = await agents.invoke_agent(*args, **kwargs)
        first_implementer = (
            agents.calls[this_call] == 'implementer' and 'implementer' not in agents.calls[:this_call]
        )
        return refused if first_implementer else result

    monkeypatch.setattr('orchestrator.workflow.invoke_agent', first_implementer_refused)
    _refuse_memory(monkeypatch)

    run = await _run(rig.runner(verify_commands={**_GATES, 'test': 'false'}), _subscription(rig, _MIMO))

    assert 'debugger' in agents.calls
    assert run.result_path is not None
    persisted = json.loads(run.result_path.read_text())
    assert persisted['outcome'] != 'done'
    assert run.end is RunEnd.COMPLETED
    [record] = persisted['metrics']['candidate_refusals']
    assert (record['role'], record['status']) == ('implementer', 503)
    assert record['later_candidate_invocations'] >= 1


@pytest.mark.asyncio
async def test_a_metered_cell_is_charged_no_credits(rig: _Rig, monkeypatch: pytest.MonkeyPatch) -> None:
    metrics = {'candidate_usage': _candidate_usage(TokenUsage(**_IMPLEMENTER_TOKENS))}
    monkeypatch.setattr('orchestrator.evals.shadow_runner.run_shadow_eval', _RecordingEval('done', metrics))

    run = await _run(rig.runner(), rig.request())

    assert run.cost_credits == 0.0


_ABSENT = object()


@pytest.mark.asyncio
@pytest.mark.parametrize(('candidate', 'cost_basis', 'outcome', 'refusals', 'end'), [
    (_MIMO, CostBasis.SUBSCRIPTION, EvalOutcome.BLOCKED, [_refusal(403)], RunEnd.CREDITS_EXHAUSTED),
    (_MIMO, CostBasis.SUBSCRIPTION, EvalOutcome.PROVIDER_LIMIT, [_refusal(429)], RunEnd.CREDITS_EXHAUSTED),
    (_MIMO, CostBasis.SUBSCRIPTION, EvalOutcome.TIMEOUT, [_refusal(503)], RunEnd.CREDITS_EXHAUSTED),
    (_MIMO, CostBasis.SUBSCRIPTION, EvalOutcome.DONE, [_refusal(429)], RunEnd.COMPLETED),
    (_MIMO, CostBasis.SUBSCRIPTION, EvalOutcome.CAP_PATIENCE_SPENT, [_refusal(429)], RunEnd.USAGE_CAP),
    (_MIMO, CostBasis.SUBSCRIPTION, EvalOutcome.BLOCKED, [], RunEnd.COMPLETED),
    (_MIMO, CostBasis.SUBSCRIPTION, EvalOutcome.PROVIDER_LIMIT, _ABSENT, RunEnd.PROVIDER_LIMIT),
    (_MIMO, CostBasis.SUBSCRIPTION, EvalOutcome.BLOCKED, [_refusal(503, later=2)], RunEnd.COMPLETED),
    (_MIMO, CostBasis.SUBSCRIPTION, EvalOutcome.PROVIDER_LIMIT, [_refusal(429, later=1)], RunEnd.PROVIDER_LIMIT),
    (_GLM, CostBasis.SUBSCRIPTION, EvalOutcome.PROVIDER_LIMIT, [_refusal(429)], RunEnd.PROVIDER_LIMIT),
    (_CANDIDATE, CostBasis.METERED, EvalOutcome.PROVIDER_LIMIT, [_refusal(429)], RunEnd.PROVIDER_LIMIT),
])
async def test_a_refused_subscription_run_ends_by_its_plans_classifier(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch,
    candidate: EvalConfig, cost_basis: CostBasis, outcome: str, refusals: object, end: RunEnd,
) -> None:
    metrics: dict[str, Any] = {'candidate_usage': _candidate_usage(TokenUsage())}
    if refusals is not _ABSENT:
        metrics['candidate_refusals'] = refusals
    monkeypatch.setattr('orchestrator.evals.shadow_runner.run_shadow_eval', _RecordingEval(outcome, metrics))

    run = await _run(rig.runner(), rig.request(candidate=candidate, cost_basis=cost_basis))

    assert run.end is end


def _records(caplog: pytest.LogCaptureFixture, logger: str, level: int) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.name == logger and r.levelno == level]


@pytest.mark.asyncio
async def test_a_credits_exhausted_end_logs_the_captured_refusal(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger=_SHADOW_RUNNER_LOGGER)
    refusal = _refusal(403)
    metrics = {'candidate_usage': _candidate_usage(TokenUsage()), 'candidate_refusals': [refusal]}
    monkeypatch.setattr('orchestrator.evals.shadow_runner.run_shadow_eval', _RecordingEval('blocked', metrics))
    request = _subscription(rig, _MIMO)

    run = await _run(rig.runner(), request)

    [warning] = _records(caplog, _SHADOW_RUNNER_LOGGER, logging.WARNING)
    assert request.cell.cell_id in warning
    assert '403' in warning
    assert refusal['message'] in warning
    assert str(run.result_path) in warning


@pytest.mark.asyncio
async def test_a_subscription_cell_without_candidate_usage_is_unmeasured(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger=_SHADOW_CELL_LOGGER)
    monkeypatch.setattr('orchestrator.evals.shadow_runner.run_shadow_eval', _RecordingEval('done', {}))
    request = _subscription(rig, _MIMO)

    run = await _run(rig.runner(), request)

    assert run.cost_credits == 0.0
    [warning] = _records(caplog, _SHADOW_CELL_LOGGER, logging.WARNING)
    assert request.cell.cell_id in warning
    assert 'unmeasured' in warning


_GLM_USAGE = TokenUsage(input_tokens=1_000, cache_create_tokens=200, cache_read_tokens=5_000, output_tokens=300)


@pytest.mark.asyncio
@pytest.mark.parametrize(('started_at', 'ended_at', 'credits', 'coefficient'), [
    (datetime(2026, 12, 7, 12, 0, tzinfo=UTC), datetime(2026, 12, 7, 12, 30, tzinfo=UTC), 0.791, '0.5'),
    (datetime(2026, 12, 7, 7, 0, tzinfo=UTC), datetime(2026, 12, 7, 7, 30, tzinfo=UTC), 1.582, '1.0'),
])
async def test_the_runner_charges_at_its_own_clock(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
    started_at: datetime, ended_at: datetime, credits: float, coefficient: str,
) -> None:
    caplog.set_level(logging.INFO, logger=_SHADOW_CELL_LOGGER)
    metrics = {'candidate_usage': _candidate_usage(_GLM_USAGE)}
    monkeypatch.setattr('orchestrator.evals.shadow_runner.run_shadow_eval', _RecordingEval('done', metrics))

    run = await _run(rig.runner(clock=_clock(started_at, ended_at)), _subscription(rig, _GLM))

    assert run.cost_credits == pytest.approx(credits)
    [info] = _records(caplog, _SHADOW_CELL_LOGGER, logging.INFO)
    assert f'coefficient {coefficient}' in info


_ARCHITECT_CANDIDATE = EvalConfig('architect-opus-max', 'claude', 'opus', 'max', role=RoleUnderTest.ARCHITECT)


def _candidate_plan() -> dict:
    plan = _production_plan()
    plan['steps'][0] = {
        **plan['steps'][0], 'status': 'done', 'commit': 'c' * 40,
        'deviations': [{'kind': 'other', 'observed': 'the candidate architect saw this'}],
    }
    plan['steps'].append({'id': 'step-3', 'type': 'impl', 'description': 'only the candidate planned this'})
    return plan


def _consequence(rig: _Rig, plan: dict | None = None) -> CellRequest:
    return rig.request(
        shape=ShadowShape.ARCHITECT_CONSEQUENCE, candidate=_ARCHITECT_CANDIDATE,
        plan=plan if plan is not None else _candidate_plan(),
    )


def _incumbent(rig: _Rig) -> EvalConfig:
    config = get_config_by_name(rig.base.shadow_eval.consequence_implementer)
    assert config is not None
    return config


def _naming_incumbent(rig: _Rig, name: str) -> OrchestratorConfig:
    return rig.base.model_copy(update={
        'shadow_eval': rig.base.shadow_eval.model_copy(update={'consequence_implementer': name}),
    })


@pytest.mark.asyncio
async def test_a_consequence_cell_is_prepared_with_the_candidates_plan_reopened(rig: _Rig) -> None:
    request = _consequence(rig)

    worktree = await rig.consequence_runner().prepare(request)

    assert _git(worktree, 'rev-parse', 'HEAD').stdout.strip() == rig.base_sha
    assert _git(worktree, 'symbolic-ref', '-q', 'HEAD', check=False).returncode != 0
    fixture = runner.load_task(_fixture_of(worktree))
    assert fixture['id'] == f'shadow_4242_{request.cell.cell_id}'
    assert fixture['plan'] == {**fresh_plan(_candidate_plan()), 'task_id': fixture['id']}
    assert 'max_architect_turns' not in fixture


@pytest.mark.asyncio
async def test_a_consequence_cell_runs_the_incumbent_implementer_never_the_candidate(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _RecordingEval('done')
    monkeypatch.setattr('orchestrator.evals.shadow_runner.run_shadow_eval', fake)
    request = _consequence(rig)
    shadow = rig.consequence_runner()
    worktree = await shadow.prepare(request)

    await shadow.run(request, worktree)

    [call] = fake.calls
    assert call['config'] == _incumbent(rig)
    assert call['config'].role is RoleUnderTest.IMPLEMENTER
    assert call['config'] != request.candidate
    assert call['worktree_path'] == worktree
    assert call['task_path'] == _fixture_of(worktree)
    assert 'timeout_override' not in call
    assert call['store'] is rig.results


@pytest.mark.asyncio
@pytest.mark.parametrize('name', ['no-such-config', 'architect-opus-max'], ids=['unknown', 'architect-role'])
async def test_an_incumbent_that_is_no_implementer_is_refused_before_any_worktree(rig: _Rig, name: str) -> None:
    shadow = rig.consequence_runner(_naming_incumbent(rig, name))

    with pytest.raises(IncumbentImplementerUnresolved, match=f'consequence_implementer.*{name}'):
        await shadow.prepare(_consequence(rig))

    assert not eval_worktree_root(rig.repo).exists()


@pytest.mark.asyncio
@pytest.mark.parametrize(('outcome', 'end'), [
    (EvalOutcome.CAP_PATIENCE_SPENT, RunEnd.USAGE_CAP),
    (EvalOutcome.PROVIDER_LIMIT, RunEnd.PROVIDER_LIMIT),
    (EvalOutcome.DONE, RunEnd.COMPLETED),
])
async def test_a_consequence_run_observes_no_served_model_of_the_candidate(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch, outcome: str, end: RunEnd,
) -> None:
    metrics = {
        'cost_usd': 2.5,
        'dispatched_models': {'implementer': [{
            'model': 'opus', 'served_model_id': 'claude-opus-served', 'source_layer': 'role',
            'rule_id': None, 'configured_model': 'opus', 'rejected': [],
        }]},
    }
    monkeypatch.setattr('orchestrator.evals.shadow_runner.run_shadow_eval', _RecordingEval(outcome, metrics))

    run = await _run(rig.consequence_runner(), _consequence(rig))

    assert run.end is end
    assert run.served_model is None
    assert run.cost_usd == 2.5
    assert run.cost_credits == 0.0


@pytest.mark.asyncio
async def test_a_consequence_cell_without_a_plan_is_refused_before_any_worktree(rig: _Rig) -> None:
    with pytest.raises(ValueError, match='plan'):
        await rig.consequence_runner().prepare(dataclasses.replace(_consequence(rig), plan=None))

    assert not eval_worktree_root(rig.repo).exists()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'shape', [s for s in ShadowShape if s is not ShadowShape.ARCHITECT_CONSEQUENCE], ids=lambda s: s.value,
)
async def test_the_consequence_runner_runs_no_other_shape(rig: _Rig, shape: ShadowShape) -> None:
    request = rig.request(shape=shape, candidate=_ARCHITECT_CANDIDATE, plan=_candidate_plan())

    with pytest.raises(ShapeNotWired, match='ConsequenceShadowRunner'):
        await rig.consequence_runner().prepare(request)

    assert not eval_worktree_root(rig.repo).exists()


@pytest.mark.asyncio
async def test_an_end_to_end_cell_is_prepared_at_the_base_with_no_plan(rig: _Rig) -> None:
    request = rig.end_to_end_request()
    cell_id = request.cell.cell_id

    worktree = await rig.end_to_end_runner().prepare(request)

    assert worktree.parent == eval_worktree_root(rig.repo) / f'shadow_4242_{cell_id}'
    assert _git(worktree, 'rev-parse', 'HEAD').stdout.strip() == rig.base_sha
    assert _git(worktree, 'symbolic-ref', '-q', 'HEAD', check=False).returncode != 0
    fixture = runner.load_task(_fixture_of(worktree))
    assert fixture['id'] == f'shadow_4242_{cell_id}'
    assert fixture['plan'] is None
    assert fixture['verify_commands'] == _GATES


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'shape', [s for s in ShadowShape if s is not ShadowShape.END_TO_END], ids=lambda s: s.value,
)
async def test_the_end_to_end_runner_runs_no_other_shape(rig: _Rig, shape: ShadowShape) -> None:
    request = rig.request(shape=shape)

    with pytest.raises(ShapeNotWired, match='EndToEndShadowRunner'):
        await rig.end_to_end_runner().prepare(request)

    assert not eval_worktree_root(rig.repo).exists()


class _RecordingEndToEnd:
    """Stands in for run_shadow_end_to_end: records its call and answers *outcome*."""

    def __init__(self, outcome: str, metrics: dict[str, Any] | None = None) -> None:
        self.outcome = outcome
        self.metrics = metrics or {}
        self.calls: list[dict[str, Any]] = []

    async def __call__(
        self, task_path: Path, arch_config: EvalConfig, impl_config: EvalConfig,
        base_config: OrchestratorConfig, **kwargs: Any,
    ) -> EvalResult:
        self.calls.append({
            'task_path': task_path, 'arch_config': arch_config, 'impl_config': impl_config,
            'base_config': base_config, **kwargs,
        })
        return _cell_result(
            task_path, f'{arch_config.name}+{impl_config.name}', self.outcome, self.metrics,
            kwargs['worktree_path'],
        )


def _end_to_end_double(
    monkeypatch: pytest.MonkeyPatch, outcome: str, metrics: dict[str, Any] | None = None,
) -> _RecordingEndToEnd:
    fake = _RecordingEndToEnd(outcome, metrics)
    monkeypatch.setattr('orchestrator.evals.shadow_runner.run_shadow_end_to_end', fake)
    return fake


@pytest.mark.asyncio
@pytest.mark.parametrize('gated', [True, False], ids=['borrowed-gate', 'ungated'])
async def test_an_end_to_end_run_drives_both_roles_with_the_candidate_in_its_worktree(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch, gated: bool,
) -> None:
    rig.gate = MagicMock(spec=UsageGate) if gated else None
    fake = _end_to_end_double(monkeypatch, 'done')
    request = rig.end_to_end_request()
    shadow = rig.end_to_end_runner()
    worktree = await shadow.prepare(request)

    await shadow.run(request, worktree)

    [call] = fake.calls
    assert call['task_path'] == _fixture_of(worktree)
    assert call['arch_config'] is request.candidate
    assert call['impl_config'] is request.candidate
    assert call['base_config'] is rig.base
    assert call['worktree_path'] == worktree
    assert call['usage_gate'] is rig.gate
    assert call['store'] is rig.results
    assert 'timeout_override' not in call


@pytest.mark.asyncio
@pytest.mark.parametrize(('outcome', 'end'), [
    (EvalOutcome.CAP_PATIENCE_SPENT, RunEnd.USAGE_CAP),
    (EvalOutcome.PROVIDER_LIMIT, RunEnd.PROVIDER_LIMIT),
    (EvalOutcome.DONE, RunEnd.COMPLETED),
    (EvalOutcome.BLOCKED, RunEnd.COMPLETED),
    (EvalOutcome.TIMEOUT, RunEnd.COMPLETED),
])
async def test_an_end_to_end_outcome_maps_to_the_run_end(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch, outcome: str, end: RunEnd,
) -> None:
    metrics = {
        'cost_usd': 3.5,
        'dispatched_models': {
            'architect': [{
                'model': 'sonnet', 'served_model_id': 'claude-sonnet-architect', 'source_layer': 'role',
                'rule_id': None, 'configured_model': 'sonnet', 'rejected': [],
            }],
            'implementer': [{
                'model': 'sonnet', 'served_model_id': 'claude-sonnet-served', 'source_layer': 'role',
                'rule_id': None, 'configured_model': 'sonnet', 'rejected': [],
            }],
        },
    }
    _end_to_end_double(monkeypatch, outcome, metrics)

    run = await _run(rig.end_to_end_runner(), rig.end_to_end_request())

    assert run.end is end
    assert run.cost_usd == 3.5
    assert run.served_model == 'claude-sonnet-served'
    assert run.result_path is not None
    assert run.result_path.parent == rig.results.directory


@pytest.mark.asyncio
async def test_a_subscription_end_to_end_cell_is_charged_for_its_candidate_usage(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _end_to_end_double(monkeypatch, 'done', {'candidate_usage': _candidate_usage(_GLM_USAGE)})
    off_peak = _clock(datetime(2026, 12, 7, 12, 0, tzinfo=UTC), datetime(2026, 12, 7, 12, 30, tzinfo=UTC))
    request = rig.end_to_end_request(candidate=_GLM, cost_basis=CostBasis.SUBSCRIPTION)

    run = await _run(rig.end_to_end_runner(clock=off_peak), request)

    assert run.cost_credits == pytest.approx(0.791)


@pytest.mark.asyncio
async def test_a_metered_end_to_end_cell_is_charged_no_credits(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _end_to_end_double(monkeypatch, 'done', {'candidate_usage': _candidate_usage(_GLM_USAGE)})

    run = await _run(rig.end_to_end_runner(), rig.end_to_end_request())

    assert run.cost_credits == 0.0


class _DispatchRecorder:
    """Wraps an AgentStub, recording each dispatch's role, cwd, model and effort."""

    def __init__(self, agents: AgentStub, tokens: dict[str, dict[str, int]] | None = None) -> None:
        self.agents = agents
        self.tokens = tokens
        self.dispatches: list[tuple[str, Path, str, str | None]] = []

    async def __call__(self, *args: Any, **kwargs: Any) -> AgentResult:
        this_call = len(self.agents.calls)
        result = await self.agents.invoke_agent(*args, **kwargs)
        role = self.agents.calls[this_call]
        self.dispatches.append((role, Path(kwargs['cwd']), kwargs['model'], kwargs.get('effort')))
        if self.tokens is None:
            return result
        return dataclasses.replace(result, **self.tokens.get(role, _NON_CANDIDATE_TOKENS))

    def of(self, role: str) -> list[tuple[Path, str, str | None]]:
        return [(cwd, model, effort) for r, cwd, model, effort in self.dispatches if r == role]


@pytest.mark.asyncio
async def test_a_real_end_to_end_cell_plans_and_executes_with_the_candidate_in_its_worktree(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorder = _DispatchRecorder(AgentStub())
    monkeypatch.setattr('orchestrator.workflow.invoke_agent', recorder)
    _refuse_memory(monkeypatch)
    request = rig.end_to_end_request()
    shadow = rig.end_to_end_runner()
    worktree = await shadow.prepare(request)

    run = await shadow.run(request, worktree)

    roles = recorder.agents.calls
    assert 'architect' in roles and 'implementer' in roles
    assert roles.index('architect') < roles.index('implementer')
    candidate_dispatch = (worktree, _CANDIDATE.model, _CANDIDATE.effort)
    assert set(recorder.of('architect')) == {candidate_dispatch}
    assert set(recorder.of('implementer')) == {candidate_dispatch}
    assert run.end is RunEnd.COMPLETED
    assert run.result_path is not None
    assert json.loads(run.result_path.read_text())['outcome'] == 'done'
    await shadow.release(request, worktree)
    assert str(worktree) not in rig.worktrees()


@pytest.mark.asyncio
async def test_a_real_mimo_end_to_end_cell_is_charged_for_its_architect_implementer_and_debugger_tokens(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    tokens = {'architect': _IMPLEMENTER_TOKENS, **_ROLE_TOKENS}
    recorder = _DispatchRecorder(AgentStub(), tokens)
    monkeypatch.setattr('orchestrator.workflow.invoke_agent', recorder)
    _refuse_memory(monkeypatch)

    run = await _run(
        rig.end_to_end_runner(verify_commands=_fail_once(tmp_path)),
        rig.end_to_end_request(candidate=_MIMO, cost_basis=CostBasis.SUBSCRIPTION),
    )

    roles = recorder.agents.calls
    assert {'architect', 'debugger'} <= set(roles)
    n_arch, n_impl, n_dbg = (roles.count(role) for role in ('architect', 'implementer', 'debugger'))
    assert run.cost_credits == (n_arch + n_impl) * _IMPLEMENTER_CREDITS + n_dbg * _DEBUGGER_CREDITS


_ENDPOINT_ENV = {'ANTHROPIC_BASE_URL': 'http://127.0.0.1:9/glm', 'ANTHROPIC_AUTH_TOKEN': 'glm-token'}
_ENDPOINT_GLM = dataclasses.replace(_GLM, name='glm-endpoint-arm', env_overrides=_ENDPOINT_ENV)


@pytest.mark.asyncio
async def test_a_real_endpoint_end_to_end_cell_dispatches_its_architect_and_implementer_at_the_endpoint(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorder = _DispatchRecorder(AgentStub())
    monkeypatch.setattr('orchestrator.workflow.invoke_agent', recorder)
    _refuse_memory(monkeypatch)

    await _run(rig.end_to_end_runner(), rig.end_to_end_request(candidate=_ENDPOINT_GLM))

    env_by_role = recorder.agents.env_overrides_by_role
    for role in ('architect', 'implementer'):
        assert _ENDPOINT_ENV.items() <= (env_by_role[role] or {}).items(), role


_CANDIDATE_CHANGE = 'shadow_change.txt'


def _committing(double: Callable[..., Awaitable[EvalResult]]) -> Callable[..., Awaitable[EvalResult]]:
    """*double*, after committing a change in the cell's worktree as a real run would."""
    async def run(*args: Any, **kwargs: Any) -> EvalResult:
        worktree: Path = kwargs['worktree_path']
        (worktree / _CANDIDATE_CHANGE).write_text('what the candidate wrote\n')
        _git(worktree, 'add', _CANDIDATE_CHANGE)
        _git(worktree, 'commit', '-q', '-m', 'the candidate change')
        return await double(*args, **kwargs)
    return run


_WORKFLOW_ARMS: dict[str, tuple[str, Callable[[_Rig], ShadowRunner], Callable[[_Rig], CellRequest]]] = {
    'implementer': ('run_shadow_eval', lambda rig: rig.runner(), lambda rig: rig.request()),
    'consequence': ('run_shadow_eval', lambda rig: rig.consequence_runner(), _consequence),
    'end_to_end': (
        'run_shadow_end_to_end', lambda rig: rig.end_to_end_runner(), lambda rig: rig.end_to_end_request(),
    ),
}


def _arm_double(seam: str, outcome: str) -> Callable[..., Awaitable[EvalResult]]:
    return _RecordingEndToEnd(outcome) if seam == 'run_shadow_end_to_end' else _RecordingEval(outcome)


@pytest.mark.asyncio
@pytest.mark.parametrize('outcome', [EvalOutcome.DONE, EvalOutcome.STUCK])
@pytest.mark.parametrize('arm', sorted(_WORKFLOW_ARMS))
async def test_a_workflow_cell_keeps_its_final_tip_and_diff_past_its_release(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch, arm: str, outcome: str,
) -> None:
    seam, make_runner, make_request = _WORKFLOW_ARMS[arm]
    monkeypatch.setattr(f'orchestrator.evals.shadow_runner.{seam}', _committing(_arm_double(seam, outcome)))
    request = make_request(rig)
    shadow = make_runner(rig)
    worktree = await shadow.prepare(request)

    run = await shadow.run(request, worktree)
    tip = _git(worktree, 'rev-parse', 'HEAD').stdout.strip()
    await shadow.release(request, worktree)

    cell_id = request.cell.cell_id
    assert tip != rig.base_sha
    assert not worktree.exists()
    assert _git(rig.repo, 'rev-parse', f'refs/dark-factory/shadow-cell-tips/{cell_id}').stdout.strip() == tip
    assert cell_id not in _git(rig.repo, 'branch', '--list').stdout
    assert cell_id not in _git(rig.repo, 'for-each-ref', 'refs/heads').stdout
    assert run.tip_sha == tip
    assert run.result_path is not None
    diff = cell_diff_path(run.result_path)
    assert diff.parent == run.result_path.parent
    assert diff.read_text() == _git(rig.repo, 'diff', rig.base_sha, tip).stdout
    assert _CANDIDATE_CHANGE in diff.read_text()
    kept = cell_kept_fixture_path(run.result_path)
    assert kept.parent == run.result_path.parent
    fixture = json.loads(kept.read_text())
    assert fixture['task_definition'] == {
        'title': str(request.task.get('title') or ''),
        'description': str(request.task.get('description') or ''),
        'details': str(request.task.get('details') or ''),
    }
    if arm == 'implementer':
        assert request.plan is not None
        assert [step['id'] for step in fixture['plan']['steps']] == [step['id'] for step in request.plan['steps']]
        assert [step['description'] for step in fixture['plan']['steps']] == [
            step['description'] for step in request.plan['steps']
        ]


async def _refuse_to_keep(*_args: Any, **_kwargs: Any) -> str:
    raise OSError(28, 'No space left on device')


@pytest.mark.asyncio
async def test_a_tip_that_cannot_be_kept_is_logged_and_never_fails_the_cell(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger=_SHADOW_RUNNER_LOGGER)
    monkeypatch.setattr('orchestrator.evals.shadow_runner.run_shadow_eval', _RecordingEval('done'))
    monkeypatch.setattr('orchestrator.evals.shadow_runner.keep_cell_tip', _refuse_to_keep)
    request = rig.request()

    run = await _run(rig.runner(), request)

    assert (run.end, run.tip_sha) == (RunEnd.COMPLETED, None)
    [error] = _records(caplog, _SHADOW_RUNNER_LOGGER, logging.ERROR)
    assert request.cell.cell_id in error
    assert 'No space left on device' in error


@pytest.mark.asyncio
async def test_a_diff_that_cannot_be_written_leaves_no_tip_ref(rig: _Rig, tmp_path: Path) -> None:
    unknown_base = '0' * 40

    with pytest.raises(RuntimeError, match=unknown_base):
        await keep_cell_tip(rig.repo, rig.repo, 'cell-x', unknown_base, tmp_path / 'result.json')

    ref = _git(rig.repo, 'rev-parse', '--verify', '--quiet', 'refs/dark-factory/shadow-cell-tips/cell-x', check=False)
    assert (ref.returncode, ref.stdout) == (1, '')
    assert not cell_kept_fixture_path(tmp_path / 'result.json').exists()
