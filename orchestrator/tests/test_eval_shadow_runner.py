"""The implementer shadow runner: production's plan run as a frozen-plan cell in its own detached worktree (task 5388).

The runner reads no plan: it freezes the one the request carries, production's
plan as the coordinator read it at the PLAN -> EXECUTE edge (task 13285).
"""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import json
import math
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from _briefing_helpers import MEMORY_TRANSPORT
from _git_fixtures import seed_repo
from _workflow_helpers import PLAN, AgentStub
from shared.cli_invoke import DEFAULT_CAP_WAIT_SANITY_SECS
from shared.usage_gate import UsageGate

from orchestrator.config import OrchestratorConfig, load_config
from orchestrator.evals import runner
from orchestrator.evals.configs import EvalConfig
from orchestrator.evals.results import EvalResult, ResultStore
from orchestrator.evals.shadow_runner import (
    ImplementerShadowRunner,
    ProductionPlanMissing,
    ShapeNotWired,
    fresh_plan,
)
from orchestrator.evals.snapshots import create_eval_worktree, eval_worktree_root
from orchestrator.run_store import ShadowCell
from orchestrator.shadow_eval import CellRequest, RunEnd
from orchestrator.shadow_types import CostBasis, ShadowCellState, ShadowShape

pytestmark = pytest.mark.medium

_GATES = {'test': 'true', 'lint': 'true', 'typecheck': 'true'}
_CANDIDATE = EvalConfig('probe', 'claude', 'sonnet', 'high')
_OTHER_CANDIDATE = EvalConfig('other-probe', 'claude', 'haiku', 'high')
_TASK = {'id': '4242', 'title': PLAN['title'], 'description': PLAN['analysis'], 'metadata': {}}
_OPENED_AT = datetime(2026, 12, 8, tzinfo=UTC)


def _git(repo: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(['git', *args], cwd=repo, check=check, capture_output=True, text=True)


def _production_plan() -> dict:
    return copy.deepcopy({**PLAN, 'task_id': '4242'})


def _cell(
    base_sha: str, *, shape: ShadowShape = ShadowShape.IMPLEMENTER, candidate: EvalConfig = _CANDIDATE,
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
        cost_basis=CostBasis.METERED,
        configured_model=candidate.model,
        opened_at=_OPENED_AT,
        settle_deadline=_OPENED_AT + timedelta(hours=48),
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

    def runner(self) -> ImplementerShadowRunner:
        return ImplementerShadowRunner(
            self.base,
            usage_gate=self.gate,
            results=self.results,
            verify_commands=lambda _project: dict(_GATES),
        )

    def request(
        self,
        *,
        shape: ShadowShape = ShadowShape.IMPLEMENTER,
        candidate: EvalConfig = _CANDIDATE,
        plan: dict | None = None,
    ) -> CellRequest:
        return CellRequest(
            cell=_cell(self.base_sha, shape=shape, candidate=candidate),
            task=dict(_TASK),
            candidate=candidate,
            plan=plan if plan is not None else _production_plan(),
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
    monkeypatch.setattr('orchestrator.evals.shadow_runner.create_eval_worktree', _cut_then_refuse)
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


class _RecordingEval:
    """Stands in for run_shadow_eval: records its call and answers *outcome*."""

    def __init__(self, outcome: str, metrics: dict[str, Any] | None = None) -> None:
        self.outcome = outcome
        self.metrics = metrics or {}
        self.calls: list[dict[str, Any]] = []

    async def __call__(self, task_path: Path, config: EvalConfig, base_config: OrchestratorConfig,
                       **kwargs: Any) -> EvalResult:
        self.calls.append({'task_path': task_path, 'config': config, 'base_config': base_config, **kwargs})
        fixture = json.loads(task_path.read_text())
        worktree = kwargs['worktree_path']
        return EvalResult(
            task_id=fixture['id'], config_name=config.name, outcome=self.outcome,
            metrics=self.metrics, worktree_path=str(worktree), run_id=worktree.name,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize('gated', [True, False], ids=['borrowed-gate', 'ungated'])
async def test_run_forwards_the_borrowed_gate_and_the_cap_wait_ceiling(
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
    assert call['timeout_override'] == math.ceil(DEFAULT_CAP_WAIT_SANITY_SECS / 60)
    assert call['task_path'] == _fixture_of(worktree)
    assert call['worktree_path'] == worktree
    assert call['config'] is request.candidate
    assert call['base_config'] is rig.base
    assert call['store'] is rig.results


@pytest.mark.asyncio
@pytest.mark.parametrize(('outcome', 'end'), [
    (runner.CAP_PATIENCE_SPENT_OUTCOME, RunEnd.USAGE_CAP),
    (runner.PROVIDER_LIMIT_OUTCOME, RunEnd.PROVIDER_LIMIT),
    ('done', RunEnd.COMPLETED),
    ('blocked', RunEnd.COMPLETED),
    ('timeout', RunEnd.COMPLETED),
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
async def test_a_real_cell_runs_the_frozen_production_plan_to_completion(
    rig: _Rig, monkeypatch: pytest.MonkeyPatch,
) -> None:
    agents = AgentStub()
    monkeypatch.setattr('orchestrator.workflow.invoke_agent', agents.invoke_agent)
    monkeypatch.setattr(
        MEMORY_TRANSPORT, AsyncMock(side_effect=ConnectionRefusedError(111, 'Connection refused')),
    )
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
