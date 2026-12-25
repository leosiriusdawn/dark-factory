"""The shadow invocation profile a live shadow cell runs under (tasks 5386, 11768).

``build_shadow_orch_config`` is the corpus eval config plus its two
refusals (a memory endpoint and a non-shadow fixture id) and production's
conditions: the reviewer seat, the debugger's budget and effort, and the
review and execute loop limits, each read from the base config. Everything
else is the corpus config's: the sandbox is the base's, inherited through
``build_eval_orch_config`` as a corpus cell's is (task 9849), and strict MCP
and the null memory sentinel are inherited from ``EVAL_PROFILE``, never re-set.
"""

from __future__ import annotations

import asyncio
import json
import subprocess
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import replace
from pathlib import Path
from types import MappingProxyType
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
import yaml
from _campaign_gate_helpers import eval_base_config
from _codex_login_fixture import codex_sol_candidate
from _eval_diff_repo import repo_with_commit
from _eval_workflow_cell import executor_task, stub_workflow_cell
from _terminal_report_doubles import ended
from shared import project_layout
from shared.project_layout import verify_logs_dir
from shared.testing_virtual_clock import virtual_clock_test
from shared.wait_ledger import SpanKind, waiting

from orchestrator import verify as verify_module
from orchestrator.agents.codex_login import CodexAuth
from orchestrator.agents.invocation_scope import invocation_scope
from orchestrator.agents.review_briefing import ReviewBriefing
from orchestrator.agents.roles import IMPLEMENTER
from orchestrator.agents.token_pricing import TokenUsage, price_tokens
from orchestrator.config import (
    OrchestratorConfig,
    RoutingRule,
    RuleMatch,
    RuleSet,
    SandboxConfig,
    diff_config,
    load_config,
)
from orchestrator.evals import runner, shadow_invocation
from orchestrator.evals.architect_eval import ArchitectEvalDeps, open_eval_artifacts
from orchestrator.evals.cell_run_limit import WallClockLimit
from orchestrator.evals.configs import EVAL_CONFIGS, EvalConfig
from orchestrator.evals.fixture_gate import fixture_final_gate, fixture_task_gate
from orchestrator.evals.live_fixture import build_live_fixture
from orchestrator.evals.metrics import DECLINE_READERS, EndpointKind, RoleUnderTest
from orchestrator.evals.results import EvalResult, ResultStore
from orchestrator.evals.runner import (
    CellProfile,
    build_eval_orch_config,
    run_end_to_end,
    run_eval,
)
from orchestrator.evals.shadow_invocation import (
    SHADOW_PROFILE,
    ScopedFinalGate,
    build_shadow_orch_config,
    run_shadow_architect_eval,
    run_shadow_end_to_end,
    run_shadow_eval,
)
from orchestrator.fm_retry import FM_NULL_SENTINEL_URL
from orchestrator.routing import (
    DispatchedRoute,
    PlanShape,
    RoleDefaults,
    RouteInputs,
    RoutingDecision,
    resolve_route,
)
from orchestrator.routing_dispatch import ceiling_spend_by_model
from orchestrator.verify import VerifyInfraError, VerifyResult, run_scoped_verification
from orchestrator.workflow import InvocationUsage, WorkflowMetrics, WorkflowOutcome

pytestmark = pytest.mark.medium

_REAL_COLLECT_METRICS = runner.collect_metrics

_IMPL =EvalConfig('probe', 'claude', 'sonnet', 'high')
_SANDBOXED = SandboxConfig(enabled=True, backend='landlock')


def _shadow_fixture(project_root: Path) -> dict:
    return build_live_fixture(
        {'id': '4242', 'title': 'T', 'metadata': {}},
        base_sha='a' * 40,
        project_root=project_root,
        plan={'steps': [{'id': 'step-1', 'type': 'test', 'description': 'd', 'status': 'pending'}]},
        verify_commands={'test': 'true', 'lint': 'true', 'typecheck': 'true'},
        shape='implementer',
        cell_id=uuid4().hex,
    )


def _changed_leaf_paths(a: OrchestratorConfig, b: OrchestratorConfig) -> set[str]:
    diff = diff_config(a, b)
    return set(diff.applied_candidates) | set(diff.restart_required)


def test_strict_mcp_and_null_memory_are_inherited_from_the_eval_profile(tmp_path: Path) -> None:
    result = build_shadow_orch_config(
        _IMPL, _shadow_fixture(tmp_path), OrchestratorConfig(project_root=tmp_path),
    )

    assert result.strict_mcp_config is True
    assert result.fused_memory.url == FM_NULL_SENTINEL_URL


def _production_shaped_base(tmp_path: Path) -> OrchestratorConfig:
    """A base whose reviewer, debugger and loop limits all differ from the corpus eval literals."""
    base = OrchestratorConfig(project_root=tmp_path, sandbox=_SANDBOXED)
    return base.model_copy(update={
        'models': base.models.model_copy(update={'reviewer': 'opus'}),
        'effort': base.effort.model_copy(update={'reviewer': 'xhigh', 'debugger': 'max'}),
        'budgets': base.budgets.model_copy(update={'reviewer': 12.0, 'debugger': 7.5}),
        'backends': base.backends.model_copy(update={'reviewer': 'claude'}),
        'max_turns': base.max_turns.model_copy(update={'reviewer': 90}),
        'review': base.review.model_copy(update={'reviewer_briefing': ReviewBriefing.CONTEXT_COMPLETE}),
        'max_review_cycles': 2,
        'max_execute_iterations': 10,
        'max_verify_attempts': 5,
        'max_amendment_rounds': 1,
    })


@pytest.mark.usefixtures('code_default_config')
def test_shadow_config_differs_from_the_corpus_config_only_in_productions_conditions(
    tmp_path: Path,
) -> None:
    base = _production_shaped_base(tmp_path)
    fixture = _shadow_fixture(tmp_path)

    shadow = build_shadow_orch_config(_IMPL, fixture, base)
    corpus = build_eval_orch_config(_IMPL, fixture, base)

    assert _changed_leaf_paths(shadow, corpus) == {
        'effort.reviewer', 'budgets.reviewer', 'budgets.debugger', 'effort.debugger',
        'max_review_cycles', 'max_execute_iterations',
    }


@pytest.mark.usefixtures('code_default_config')
def test_shadow_config_carries_productions_reviewer_seat(tmp_path: Path) -> None:
    base = _production_shaped_base(tmp_path)

    shadow = build_shadow_orch_config(_IMPL, _shadow_fixture(tmp_path), base)

    assert shadow.models.reviewer == base.models.reviewer
    assert shadow.effort.reviewer == base.effort.reviewer
    assert shadow.budgets.reviewer == base.budgets.reviewer
    assert shadow.backends.reviewer == base.backends.reviewer
    assert shadow.max_turns.reviewer == base.max_turns.reviewer
    assert shadow.review.reviewer_briefing == base.review.reviewer_briefing


@pytest.mark.usefixtures('code_default_config')
def test_shadow_config_carries_productions_loop_limits(tmp_path: Path) -> None:
    shadow = build_shadow_orch_config(
        _IMPL, _shadow_fixture(tmp_path), _production_shaped_base(tmp_path),
    )

    assert shadow.max_review_cycles == 2
    assert shadow.max_execute_iterations == 10
    assert shadow.max_verify_attempts == 5
    assert shadow.max_amendment_rounds == 1


@pytest.mark.usefixtures('code_default_config')
def test_shadow_debugger_runs_the_candidates_model_at_productions_budget_and_effort(
    tmp_path: Path,
) -> None:
    base = _production_shaped_base(tmp_path)

    shadow = build_shadow_orch_config(_IMPL, _shadow_fixture(tmp_path), base)

    assert shadow.models.debugger == _IMPL.model
    assert shadow.backends.debugger == _IMPL.backend
    assert shadow.budgets.debugger == base.budgets.debugger
    assert shadow.effort.debugger == base.effort.debugger


@pytest.mark.usefixtures('code_default_config')
def test_shadow_implementer_is_the_candidate(tmp_path: Path) -> None:
    shadow = build_shadow_orch_config(
        _IMPL, _shadow_fixture(tmp_path), _production_shaped_base(tmp_path),
    )

    assert shadow.models.implementer == _IMPL.model
    assert shadow.effort.implementer == _IMPL.effort
    assert shadow.budgets.implementer == _IMPL.max_budget_usd


@pytest.mark.usefixtures('code_default_config')
def test_shadow_config_keeps_the_eval_profiles_deliberate_divergences(tmp_path: Path) -> None:
    shadow = build_shadow_orch_config(
        _IMPL, _shadow_fixture(tmp_path), _production_shaped_base(tmp_path),
    )

    assert shadow.judge_after_each_iteration is True
    assert shadow.strict_mcp_config is True
    assert shadow.fused_memory.url == FM_NULL_SENTINEL_URL


@pytest.mark.usefixtures('code_default_config')
def test_a_shadow_codex_cell_runs_on_the_chatgpt_login_where_production_runs_on_any(tmp_path: Path) -> None:
    base = _production_shaped_base(tmp_path)

    shadow = build_shadow_orch_config(codex_sol_candidate(), _shadow_fixture(tmp_path), base)

    assert invocation_scope(shadow, IMPLEMENTER).codex_auth is CodexAuth.CHATGPT_LOGIN
    assert invocation_scope(base, IMPLEMENTER).codex_auth is CodexAuth.ANY


@pytest.mark.usefixtures('code_default_config')
def test_a_shadow_cell_from_the_code_defaults_reviews_and_loops_as_production_does(
    tmp_path: Path,
) -> None:
    shadow = build_shadow_orch_config(
        _IMPL, _shadow_fixture(tmp_path), OrchestratorConfig(project_root=tmp_path),
    )

    assert (
        shadow.models.reviewer, shadow.effort.reviewer, shadow.budgets.reviewer,
        shadow.max_turns.reviewer, shadow.review.reviewer_briefing,
    ) == ('opus', 'xhigh', 12.0, 90, ReviewBriefing.CONTEXT_COMPLETE)
    assert shadow.max_review_cycles == 2
    assert shadow.max_execute_iterations == 10


_LARGE_PLAN = PlanShape(12, ('a/x.py', 'b/y.py', 'c/z.py'))
_REVIEWER_ROLE = 'reviewer_comprehensive'


def _rule(rule_id: str, roles: list[str], **set_fields: Any) -> RoutingRule:
    return RoutingRule(id=rule_id, match=RuleMatch(role=roles), set=RuleSet(**set_fields))


def _base_with_effort_experiment(tmp_path: Path) -> OrchestratorConfig:
    """A base whose rules set the implementer's effort, ahead of the large-plan rules."""
    base = OrchestratorConfig(project_root=tmp_path)
    large_plan_rules = [
        RoutingRule(
            id='large-plan-steps',
            match=RuleMatch(role=['implementer', 'debugger'], plan_min_steps=12),
            set=RuleSet(model='opus', max_turns=120),
        ),
        RoutingRule(
            id='large-plan-modules',
            match=RuleMatch(role=['implementer', 'debugger'], plan_min_modules=3),
            set=RuleSet(model='opus', max_turns=120),
        ),
    ]
    return base.model_copy(update={'routing': base.routing.model_copy(update={'rules': [
        _rule('reviewer-headroom', [_REVIEWER_ROLE], effort='max', budget_usd=15.0),
        _rule('effort-experiment', ['implementer', 'debugger'], model='opus', effort='high', max_turns=120),
        *large_plan_rules,
    ]})})


_NO_SPEND: Mapping[str, float | None] = MappingProxyType({})


def _resolve(
    config: OrchestratorConfig,
    role_name: str,
    *,
    spend_by_model: Mapping[str, float | None] = _NO_SPEND,
) -> RoutingDecision:
    return resolve_route(
        RouteInputs(
            role_name=role_name,
            task_id='shadow_1_a',
            task_metadata={},
            plan_shape=_LARGE_PLAN,
            routing_tier=0,
            dispatch_count=0,
            role_defaults=RoleDefaults('sonnet', 'high', 5.0, 50),
            spend_by_model=spend_by_model,
        ),
        config,
    )


def _endpoint_candidate() -> EvalConfig:
    return next(c for c in EVAL_CONFIGS if c.endpoint_kind is EndpointKind.SELF_HOSTED_VLLM)


_ROUTED_CANDIDATES = pytest.mark.parametrize(
    'candidate',
    [EvalConfig('c', 'claude', 'sonnet', 'medium'), _endpoint_candidate()],
    ids=['claude-backend', 'endpoint'],
)


@_ROUTED_CANDIDATES
@pytest.mark.usefixtures('code_default_config')
def test_no_policy_rule_sets_the_implementers_model_or_effort(
    tmp_path: Path, candidate: EvalConfig,
) -> None:
    shadow = build_shadow_orch_config(
        candidate, _shadow_fixture(tmp_path), _base_with_effort_experiment(tmp_path),
    )

    decision = _resolve(shadow, 'implementer')

    assert decision.model == candidate.model
    assert decision.effort == candidate.effort
    assert decision.max_turns == 120


@_ROUTED_CANDIDATES
@pytest.mark.usefixtures('code_default_config')
def test_the_debugger_runs_the_candidates_model_on_productions_resolved_route(
    tmp_path: Path, candidate: EvalConfig,
) -> None:
    base = _base_with_effort_experiment(tmp_path)
    shadow = build_shadow_orch_config(candidate, _shadow_fixture(tmp_path), base)

    decision = _resolve(shadow, 'debugger')
    production = _resolve(base, 'debugger')

    assert decision.model == candidate.model
    assert (decision.effort, decision.budget_usd, decision.max_turns) == (
        production.effort, production.budget_usd, production.max_turns,
    )


@_ROUTED_CANDIDATES
@pytest.mark.usefixtures('code_default_config')
def test_the_reviewer_runs_productions_resolved_route(
    tmp_path: Path, candidate: EvalConfig,
) -> None:
    base = _base_with_effort_experiment(tmp_path)
    shadow = build_shadow_orch_config(candidate, _shadow_fixture(tmp_path), base)

    decision = _resolve(shadow, _REVIEWER_ROLE)
    production = _resolve(base, _REVIEWER_ROLE)

    assert (decision.model, decision.effort, decision.budget_usd) == (
        production.model, production.effort, production.budget_usd,
    )


def _production_base_with_ceilinged_reviewer(tmp_path: Path) -> OrchestratorConfig:
    base = _production_shaped_base(tmp_path)
    return base.model_copy(update={
        'models': base.models.model_copy(update={'reviewer': 'claude-fable-5-2'}),
        'routing': base.routing.model_copy(update={
            'allowed_models': [*base.routing.allowed_models, 'claude-fable-5-2'],
            'per_model_daily_ceiling_usd': {'claude-fable-5-2': 150.0},
        }),
    })


@pytest.mark.asyncio
@pytest.mark.usefixtures('code_default_config')
async def test_a_shadow_cell_on_a_ceilinged_production_reviewer_seat_is_not_refused(
    tmp_path: Path,
) -> None:
    base = _production_base_with_ceilinged_reviewer(tmp_path)
    shadow = build_shadow_orch_config(_IMPL, _shadow_fixture(tmp_path), base)
    spend = await ceiling_spend_by_model(shadow, None)

    decision = _resolve(shadow, _REVIEWER_ROLE, spend_by_model=spend)

    assert decision.model == 'claude-fable-5-2'
    assert decision.rejected == ()


@pytest.mark.usefixtures('code_default_config')
def test_an_end_to_end_cell_pins_the_architects_effort_too(tmp_path: Path) -> None:
    base = OrchestratorConfig(project_root=tmp_path)
    base = base.model_copy(update={'routing': base.routing.model_copy(update={'rules': [
        _rule('architect-effort', ['architect', 'implementer'], effort='max', max_turns=150),
    ]})})
    architect = EvalConfig('arch', 'claude', 'opus', 'low')

    shadow = build_shadow_orch_config(
        _IMPL, _shadow_fixture(tmp_path), base, architect_config=architect,
    )

    decision = _resolve(shadow, 'architect')
    assert (decision.effort, decision.max_turns, decision.rule_id) == ('low', 150, 'architect-effort')


def test_architect_config_passes_through(tmp_path: Path) -> None:
    architect = EvalConfig('arch', 'claude', 'haiku', 'low')

    result = build_shadow_orch_config(
        _IMPL, _shadow_fixture(tmp_path), OrchestratorConfig(project_root=tmp_path),
        architect_config=architect,
    )

    assert result.models.architect == 'haiku'


@pytest.mark.parametrize('fixture_id', ['df_task_12', '4242'], ids=['corpus-id', 'production-id'])
def test_a_non_shadow_fixture_id_is_refused(tmp_path: Path, fixture_id: str) -> None:
    fixture = {**_shadow_fixture(tmp_path), 'id': fixture_id}

    with pytest.raises(ValueError, match=fixture_id):
        build_shadow_orch_config(_IMPL, fixture, OrchestratorConfig(project_root=tmp_path))


def test_a_memory_endpoint_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match='http://127.0.0.1:5'):
        build_shadow_orch_config(
            _IMPL, _shadow_fixture(tmp_path), OrchestratorConfig(project_root=tmp_path),
            memory_endpoint='http://127.0.0.1:5',
        )


def test_a_missing_base_config_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match='base_config'):
        build_shadow_orch_config(_IMPL, _shadow_fixture(tmp_path), None)


class _Sentinel(Exception):
    """Stops a runner at the seam under test, before any workflow runs."""


class _RecordingBuilder:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def __call__(
        self,
        config: EvalConfig,
        task: dict,
        base_config: OrchestratorConfig | None = None,
        memory_endpoint: str | None = None,
        architect_config: EvalConfig | None = None,
        judge_config: EvalConfig | None = None,
    ) -> OrchestratorConfig:
        self.calls.append({
            'config': config, 'task': task, 'base_config': base_config,
            'memory_endpoint': memory_endpoint, 'architect_config': architect_config,
            'judge_config': judge_config,
        })
        raise _Sentinel


@pytest.mark.asyncio
async def test_run_eval_builds_the_cell_config_with_the_injected_builder(
    tmp_path: Path, monkeypatch,
) -> None:
    fixture = _shadow_fixture(tmp_path)
    monkeypatch.setattr(runner, 'load_task', lambda _path: fixture)
    base = OrchestratorConfig(project_root=tmp_path)
    judge = EvalConfig('judge', 'claude', 'haiku', 'low')
    recorder = _RecordingBuilder()

    with pytest.raises(_Sentinel):
        await run_eval(
            tmp_path / 'task.json', _IMPL, base,
            worktree_path=tmp_path, memory_endpoint='http://127.0.0.1:54321',
            judge_config=judge, profile=CellProfile(recorder, fixture_task_gate, fixture_final_gate, WallClockLimit()),
        )

    assert recorder.calls == [{
        'config': _IMPL, 'task': fixture, 'base_config': base,
        'memory_endpoint': 'http://127.0.0.1:54321', 'architect_config': None,
        'judge_config': judge,
    }]


@pytest.mark.asyncio
async def test_run_end_to_end_builds_the_cell_config_with_the_injected_builder(
    tmp_path: Path, monkeypatch,
) -> None:
    fixture = _shadow_fixture(tmp_path)
    monkeypatch.setattr(runner, 'load_task', lambda _path: fixture)
    monkeypatch.setattr(
        runner, 'create_eval_worktree', AsyncMock(return_value=(tmp_path / 'wt', 'run-e2e')),
    )
    base = OrchestratorConfig(project_root=tmp_path)
    architect = EvalConfig('arch', 'claude', 'opus', 'high')
    recorder = _RecordingBuilder()

    with pytest.raises(_Sentinel):
        await run_end_to_end(
            tmp_path / 'task.json', architect, _IMPL, base,
            memory_endpoint='http://127.0.0.1:54321',
            profile=CellProfile(recorder, fixture_task_gate, fixture_final_gate, WallClockLimit()),
        )

    assert recorder.calls == [{
        'config': _IMPL, 'task': fixture, 'base_config': base,
        'memory_endpoint': 'http://127.0.0.1:54321', 'architect_config': architect,
        'judge_config': None,
    }]


async def _build_workflow_kwargs_from(
    tmp_path: Path, monkeypatch, run: Callable[[OrchestratorConfig], Awaitable[object]],
) -> dict[str, Any]:
    """The kwargs *run* hands ``build_workflow`` for a shadow fixture."""
    captured: dict[str, Any] = {}

    def stop_at_build_workflow(**kwargs: Any):
        captured.update(kwargs)
        raise _Sentinel

    monkeypatch.setattr(runner, 'load_task', lambda _path: _shadow_fixture(tmp_path))
    monkeypatch.setattr(
        runner, 'create_eval_worktree', AsyncMock(return_value=(tmp_path / 'wt', 'run-shadow')),
    )
    monkeypatch.setattr(runner, 'build_workflow', stop_at_build_workflow)

    with pytest.raises(_Sentinel):
        await run(OrchestratorConfig(project_root=tmp_path, sandbox=_SANDBOXED))

    return captured


@pytest.mark.asyncio
async def test_run_eval_under_the_shadow_profile_gates_its_cell_with_productions_scoped_verify(
    tmp_path: Path, monkeypatch,
) -> None:
    kwargs = await _build_workflow_kwargs_from(
        tmp_path, monkeypatch,
        lambda base: run_eval(
            tmp_path / 'task.json', _IMPL, base, worktree_path=tmp_path, usage_gate=None,
            profile=SHADOW_PROFILE,
        ),
    )

    assert kwargs['task_verify'].gate is run_scoped_verification


@pytest.mark.asyncio
async def test_run_eval_by_default_runs_its_cell_under_the_base_sandbox(
    tmp_path: Path, monkeypatch,
) -> None:
    config = (await _build_workflow_kwargs_from(
        tmp_path, monkeypatch,
        lambda base: run_eval(
            tmp_path / 'task.json', _IMPL, base, worktree_path=tmp_path, usage_gate=None,
        ),
    ))['config']

    assert config.sandbox == _SANDBOXED


@pytest.mark.asyncio
async def test_run_shadow_end_to_end_runs_its_cell_under_the_architect_config(
    tmp_path: Path, monkeypatch,
) -> None:
    architect = EvalConfig('arch', 'claude', 'opus', 'high')

    config = (await _build_workflow_kwargs_from(
        tmp_path, monkeypatch,
        lambda base: run_shadow_end_to_end(
            tmp_path / 'task.json', architect, _IMPL, base, usage_gate=None,
        ),
    ))['config']

    assert config.models.architect == 'opus'


@pytest.mark.asyncio
async def test_run_shadow_end_to_end_adopts_its_worktree_and_hands_the_workflow_no_plan(
    tmp_path: Path, monkeypatch,
) -> None:
    wt = tmp_path / 'shadow_4242_cell'
    architect = EvalConfig('arch', 'claude', 'opus', 'high')

    kwargs = await _build_workflow_kwargs_from(
        tmp_path, monkeypatch,
        lambda base: run_shadow_end_to_end(
            tmp_path / 'task.json', architect, _IMPL, base, worktree_path=wt, usage_gate=None,
        ),
    )

    create_eval_worktree = runner.create_eval_worktree
    assert isinstance(create_eval_worktree, AsyncMock)
    create_eval_worktree.assert_not_awaited()
    assert kwargs['initial_plan'] is None


@pytest.mark.asyncio
async def test_run_shadow_end_to_end_refuses_a_worktree_whose_plan_its_workflow_would_resume(
    tmp_path: Path, monkeypatch,
) -> None:
    wt = tmp_path / 'shadow_4242_cell'
    stale_plan = open_eval_artifacts(wt).artifact_path('plan.json')
    stale_plan.parent.mkdir(parents=True)
    stale_plan.write_text(json.dumps(_shadow_fixture(tmp_path)['plan']))
    monkeypatch.setattr(runner, 'load_task', lambda _path: _shadow_fixture(tmp_path))
    build_workflow = MagicMock(side_effect=_Sentinel)
    monkeypatch.setattr(runner, 'build_workflow', build_workflow)

    with pytest.raises(ValueError, match='adopts no planned worktree'):
        await run_shadow_end_to_end(
            tmp_path / 'task.json', _IMPL, _IMPL, OrchestratorConfig(project_root=tmp_path),
            worktree_path=wt, usage_gate=None,
        )

    build_workflow.assert_not_called()


@pytest.mark.asyncio
async def test_run_eval_by_default_gates_its_cell_on_the_fixture_gate(
    tmp_path: Path, monkeypatch,
) -> None:
    kwargs = await _build_workflow_kwargs_from(
        tmp_path, monkeypatch,
        lambda base: run_eval(
            tmp_path / 'task.json', _IMPL, base, worktree_path=tmp_path, usage_gate=None,
        ),
    )

    assert kwargs['task_verify'].gate is fixture_task_gate


@pytest.mark.asyncio
async def test_run_shadow_eval_gates_its_cell_with_productions_scoped_verify(
    tmp_path: Path, monkeypatch,
) -> None:
    kwargs = await _build_workflow_kwargs_from(
        tmp_path, monkeypatch,
        lambda base: run_shadow_eval(
            tmp_path / 'task.json', _IMPL, base, worktree_path=tmp_path, usage_gate=None,
        ),
    )

    assert kwargs['task_verify'].gate is run_scoped_verification


@pytest.mark.asyncio
async def test_run_shadow_end_to_end_gates_its_cell_with_productions_scoped_verify(
    tmp_path: Path, monkeypatch,
) -> None:
    architect = EvalConfig('arch', 'claude', 'opus', 'high')

    kwargs = await _build_workflow_kwargs_from(
        tmp_path, monkeypatch,
        lambda base: run_shadow_end_to_end(
            tmp_path / 'task.json', architect, _IMPL, base, usage_gate=None,
        ),
    )

    assert kwargs['task_verify'].gate is run_scoped_verification


_ARCHITECT = EvalConfig('arch', 'claude', 'opus', 'high', role=RoleUnderTest.ARCHITECT)


class _ArchitectAsked(Exception):
    """The architect double was invoked."""


def _architect_deps(tmp_path: Path) -> tuple[ArchitectEvalDeps, AsyncMock, AsyncMock]:
    """Deps that cut a fake worktree and record the architect invoke, which raises."""
    artifacts = MagicMock()
    artifacts.read_plan.return_value = {}
    for reader in DECLINE_READERS.values():
        getattr(artifacts, reader).return_value = None
    create_worktree = AsyncMock(return_value=(tmp_path / 'wt', 'run-arch'))
    invoke = AsyncMock(side_effect=_ArchitectAsked)

    async def no_cap_retry(_gate, _label, *, invoke_fn, backend, work_class, **kwargs):
        return await invoke_fn(**kwargs)

    deps = ArchitectEvalDeps(
        store=MagicMock(spec=ResultStore),
        create_worktree=create_worktree,
        cleanup_worktree=AsyncMock(),
        open_artifacts=MagicMock(return_value=artifacts),
        build_prompt=AsyncMock(return_value='ARCH PROMPT'),
        invoke=invoke,
        judge=AsyncMock(),
        read_reference_diff=AsyncMock(return_value=''),
        cap_retry=no_cap_retry,
    )
    return deps, create_worktree, invoke


@pytest.mark.asyncio
@pytest.mark.parametrize('fixture_id', ['df_task_12', '4242'], ids=['corpus-id', 'production-id'])
async def test_run_shadow_architect_eval_refuses_a_non_shadow_fixture_before_any_worktree(
    tmp_path: Path, monkeypatch, fixture_id: str,
) -> None:
    fixture = {**_shadow_fixture(tmp_path), 'id': fixture_id}
    monkeypatch.setattr(runner, 'load_task', lambda _path: fixture)
    deps, create_worktree, invoke = _architect_deps(tmp_path)

    with pytest.raises(ValueError, match=fixture_id):
        await run_shadow_architect_eval(
            tmp_path / 'task.json', _ARCHITECT, OrchestratorConfig(project_root=tmp_path),
            usage_gate=None, deps=deps,
        )

    create_worktree.assert_not_awaited()
    invoke.assert_not_awaited()


@pytest.mark.asyncio
async def test_run_shadow_architect_eval_asks_the_architect_for_a_shadow_fixture(
    tmp_path: Path, monkeypatch,
) -> None:
    monkeypatch.setattr(runner, 'load_task', lambda _path: _shadow_fixture(tmp_path))
    deps, create_worktree, invoke = _architect_deps(tmp_path)
    unconfined_for_the_fake_worktree = OrchestratorConfig(
        project_root=tmp_path, sandbox=SandboxConfig(enabled=False),
    )

    await run_shadow_architect_eval(
        tmp_path / 'task.json', _ARCHITECT, unconfined_for_the_fake_worktree,
        usage_gate=None, deps=deps,
    )

    create_worktree.assert_awaited_once()
    invoke.assert_awaited_once()
    assert invoke.await_args is not None
    assert invoke.await_args.kwargs['model'] == 'opus'



_SHARED_FILE = 'shared/src/shared/x.py'
_SHARED_SIBLING = 'shared/src/shared/z.py'
_ORCH_FILE = 'orchestrator/src/orchestrator/y.py'


class _RecordingVerify:
    """A TaskVerifyPort that records each call and passes."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    async def __call__(self, worktree, config, module_configs, task_files=None, **kwargs) -> VerifyResult:
        self.calls.append({
            'worktree': worktree, 'config': config, 'module_configs': module_configs,
            'task_files': task_files, **kwargs,
        })
        return _PASSED


_PASSED = VerifyResult(passed=True, test_output='', lint_output='', type_output='', summary='')


def _config_with_modules(monkeypatch, project_root: Path, *prefixes: str) -> OrchestratorConfig:
    """A loaded config over *project_root* whose module registry holds *prefixes*.

    ``ORCH_PROJECT_ROOT`` outranks the yaml, and conftest pins it to ``tmp_path``.
    """
    for prefix in prefixes:
        (project_root / prefix).mkdir(parents=True, exist_ok=True)
        (project_root / prefix / 'orchestrator.yaml').write_text(f'test_command: test-{prefix}\n')
    monkeypatch.setenv('ORCH_PROJECT_ROOT', str(project_root))
    path = project_root / 'dark-factory-orchestrator.yaml'
    path.write_text(yaml.safe_dump({'project_root': str(project_root)}))
    return load_config(path)


def _head_tree(repo: Path) -> str:
    return subprocess.run(
        ['git', 'rev-parse', 'HEAD^{tree}'], cwd=repo, check=True, capture_output=True, text=True,
    ).stdout.strip()


@pytest.mark.asyncio
async def test_the_scoped_final_gate_verifies_the_modules_the_diff_touches(
    tmp_path: Path, monkeypatch,
) -> None:
    changed = [_ORCH_FILE, _SHARED_FILE, _SHARED_SIBLING]
    repo, base = repo_with_commit(tmp_path / 'repo', dict.fromkeys(changed, 'x = 1\n'))
    config = _config_with_modules(monkeypatch, tmp_path / 'proj', 'shared', 'orchestrator')
    verify = _RecordingVerify()

    result = await ScopedFinalGate(verify=verify)(
        repo, config, base_commit=base, task_id='shadow_1_a', attempt_id=3,
    )

    [call] = verify.calls
    resolved = {mc.prefix for f in changed if (mc := config.for_module(f)) is not None}
    assert sorted(mc.prefix for mc in call['module_configs']) == sorted(resolved) == [
        'orchestrator', 'shared',
    ]
    assert sorted(call['task_files']) == sorted(changed)
    assert (call['worktree'], call['config'], call['role']) == (repo, config, 'task')
    assert (call['task_id'], call['attempt_id']) == ('shadow_1_a', 3)
    assert result is _PASSED


@pytest.mark.asyncio
async def test_the_scoped_final_gate_archives_under_the_layout_verify_logs_dir(
    tmp_path: Path, monkeypatch,
) -> None:
    monkeypatch.setattr(project_layout, 'VERIFY_LOGS_RELPATH', 'data/relocated-verify-logs')
    repo, base = repo_with_commit(tmp_path / 'repo', {_ORCH_FILE: 'x = 1\n'})
    config = _config_with_modules(monkeypatch, tmp_path / 'proj', 'orchestrator')
    verify = _RecordingVerify()

    await ScopedFinalGate(verify=verify)(repo, config, base_commit=base, task_id='shadow_1_a', attempt_id=1)

    [call] = verify.calls
    assert call['archive_root'] == verify_logs_dir(config.project_root)


@pytest.mark.asyncio
@pytest.mark.parametrize('changed', [{}, {'docs/notes.md': 'n\n'}], ids=['no_diff', 'unregistered_only'])
async def test_a_diff_no_registered_module_covers_is_verified_globally(
    tmp_path: Path, monkeypatch, changed: dict[str, str],
) -> None:
    repo, base = repo_with_commit(tmp_path / 'repo', changed)
    config = _config_with_modules(monkeypatch, tmp_path / 'proj', 'shared', 'orchestrator')
    verify = _RecordingVerify()

    await ScopedFinalGate(verify=verify)(repo, config, base_commit=base, task_id='shadow_1_a', attempt_id=1)

    [call] = verify.calls
    assert call['module_configs'] == []
    assert call['task_files'] == list(changed)


class _ScriptedVerify:
    """A TaskVerifyPort that answers each call with the next of *answers*: a result, or an exception to raise."""

    def __init__(self, *answers: VerifyResult | Exception) -> None:
        self._answers = list(answers)
        self.calls = 0

    async def __call__(self, worktree, config, module_configs, task_files=None, **kwargs) -> VerifyResult:
        answer = self._answers[self.calls]
        self.calls += 1
        if isinstance(answer, Exception):
            raise answer
        return answer


_INFRA_TRANSIENT = VerifyResult(
    passed=False, test_output='', lint_output='', type_output='', summary='disk full', category='disk_full',
)
_RED = VerifyResult(passed=False, test_output='1 failed', lint_output='', type_output='', summary='red')


def _quick_infra_retry(config: OrchestratorConfig, attempts: int) -> OrchestratorConfig:
    return config.model_copy(update={
        'verify_infra_retry_max_attempts': attempts,
        'verify_infra_retry_backoff_secs': 0.001,
        'verify_infra_retry_max_backoff_secs': 0.001,
    })


@pytest.mark.asyncio
@pytest.mark.parametrize('first', [VerifyInfraError('pytest', 28), _INFRA_TRANSIENT], ids=['raised', 'returned'])
async def test_the_final_gate_retries_an_infra_failure_as_productions_verify_does(
    tmp_path: Path, first: VerifyResult | Exception,
) -> None:
    repo, base = repo_with_commit(tmp_path / 'repo', {_SHARED_FILE: 'x = 1\n'})
    verify = _ScriptedVerify(first, _RED)

    result = await ScopedFinalGate(verify=verify)(
        repo, _quick_infra_retry(OrchestratorConfig(project_root=tmp_path), 3),
        base_commit=base, task_id='shadow_1_a', attempt_id=1,
    )

    assert (result, verify.calls) == (_RED, 2)


@pytest.mark.asyncio
async def test_the_final_gate_gives_up_after_productions_infra_retry_window(tmp_path: Path) -> None:
    repo, base = repo_with_commit(tmp_path / 'repo', {_SHARED_FILE: 'x = 1\n'})
    verify = _ScriptedVerify(_INFRA_TRANSIENT, VerifyInfraError('pytest', 28), VerifyInfraError('pytest', 5))
    config = _quick_infra_retry(OrchestratorConfig(project_root=tmp_path), 3)

    with pytest.raises(VerifyInfraError) as raised:
        await ScopedFinalGate(verify=verify)(repo, config, base_commit=base, task_id='shadow_1_a', attempt_id=1)

    assert (raised.value.errno, verify.calls) == (5, 3)


def test_the_shadow_profile_final_gate_is_productions_scoped_verify() -> None:
    gate = SHADOW_PROFILE.final_gate

    assert isinstance(gate, ScopedFinalGate)
    assert gate.verify is run_scoped_verification


class _RecordingFinalGate:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    async def __call__(self, worktree, config, *, base_commit, task_id, attempt_id) -> VerifyResult:
        self.calls.append({
            'worktree': worktree, 'base_commit': base_commit, 'task_id': task_id,
            'attempt_id': attempt_id,
        })
        return _PASSED


def _finished_workflow() -> MagicMock:
    workflow = MagicMock()

    async def run():
        return ended(WorkflowOutcome.DONE)

    workflow.run = run
    workflow.metrics = WorkflowMetrics()
    workflow.artifacts.read_plan.return_value = {'steps': []}
    workflow.artifacts.aggregate_reviews.return_value = None
    return workflow


async def _run_collected_cell(
    tmp_path: Path, monkeypatch, *, profile: CellProfile | None,
) -> tuple[EvalResult, Path, str, dict]:
    """A corpus cell over a real repo whose metrics the real collect_metrics gathers."""
    repo, base = repo_with_commit(tmp_path / 'repo', {_SHARED_FILE: 'x = 1\n'})
    task = executor_task(
        tmp_path, pre_task_commit=base, project_root=str(repo),
        verify_commands={'test': 'fixture-test', 'lint': 'fixture-lint', 'typecheck': 'fixture-tc'},
    )
    workflow = _finished_workflow()
    stub_workflow_cell(monkeypatch, task, workflow, collect=_REAL_COLLECT_METRICS)

    def build_workflow(**kwargs: Any) -> MagicMock:
        workflow.config = kwargs['config']
        workflow.git_ops = kwargs['git_ops']
        return workflow

    monkeypatch.setattr(runner, 'build_workflow', build_workflow)
    monkeypatch.setattr(runner, 'create_eval_worktree', AsyncMock(return_value=(repo, 'run-final')))
    store = ResultStore(tmp_path / 'results')
    result = await run_eval(
        tmp_path / 'task.json', _IMPL, eval_base_config(tmp_path), usage_gate=None, store=store,
        profile=profile,
    )
    return result, repo, base, task


@pytest.mark.asyncio
async def test_a_cell_is_finally_gated_by_its_profiles_final_gate_at_the_final_tree(
    tmp_path: Path, monkeypatch,
) -> None:
    final_gate = _RecordingFinalGate()
    fixture_verify = AsyncMock(return_value=_PASSED)
    monkeypatch.setattr(verify_module, 'run_verification', fixture_verify)

    result, repo, base, task = await _run_collected_cell(
        tmp_path, monkeypatch,
        profile=CellProfile(
            build_eval_orch_config, fixture_task_gate, final_gate=final_gate, run_limit=WallClockLimit(),
        ),
    )

    assert final_gate.calls == [{
        'worktree': repo, 'base_commit': base, 'task_id': task['id'], 'attempt_id': 1,
    }]
    fixture_verify.assert_not_awaited()
    assert result.metrics['tests_pass'] is True
    assert result.metrics['final_tree'] == _head_tree(repo)


@pytest.mark.asyncio
async def test_a_corpus_cell_is_finally_gated_by_its_fixtures_verify_commands(
    tmp_path: Path, monkeypatch,
) -> None:
    fixture_verify = AsyncMock(return_value=_PASSED)
    monkeypatch.setattr(verify_module, 'run_verification', fixture_verify)

    _, repo, _, _ = await _run_collected_cell(tmp_path, monkeypatch, profile=None)

    fixture_verify.assert_awaited_once()
    assert fixture_verify.await_args is not None
    worktree, config = fixture_verify.await_args.args
    assert worktree == repo
    assert (config.test_command, config.lint_command, config.type_check_command) == (
        'fixture-test', 'fixture-lint', 'fixture-tc',
    )


_HOUR = 3600.0


@pytest.mark.timing(reason='a cell run limit is the deadline under test; these sleeps are loop time on the virtual_clock_test that runs them')
class _SlowTaskGate:
    """A task gate that takes *secs* of loop time, then passes."""

    def __init__(self, secs: float) -> None:
        self.secs = secs

    async def __call__(self, worktree, config, module_configs, task_files=None, **kwargs) -> VerifyResult:
        await asyncio.sleep(self.secs)
        return _PASSED


_HELD_CELL_TOKENS = TokenUsage(input_tokens=1_000_000)
_HELD_CELL_MODELS = {'implementer': 'gpt-5.4', 'reviewer': 'o4-mini', 'judge': 'gpt-6.2-sol'}


def _priced_usage(role: str, model: str) -> InvocationUsage:
    """One invocation of *role* on *model*, _HELD_CELL_TOKENS, no CLI cost."""
    decision = RoutingDecision(
        model=model, effort='high', budget_usd=5.0, max_turns=90,
        source_layer='config', rule_id=None,
    )
    return InvocationUsage(DispatchedRoute(role, decision, model), _HELD_CELL_TOKENS, 1, 0.0)


@pytest.mark.timing(reason='a cell run limit is the deadline under test; these sleeps are loop time on the virtual_clock_test that runs them')
def _held_cell_workflow(*, waited_hours: float, active_hours: float) -> MagicMock:
    """Waits *waited_hours* for a verify slot, runs its task gate once, works *active_hours*, ends DONE."""
    workflow = _finished_workflow()
    workflow.metrics.invocation_usages = tuple(
        _priced_usage(role, model) for role, model in _HELD_CELL_MODELS.items()
    )

    async def run():
        with waiting(SpanKind.VERIFY_SLOT_WAIT):
            await asyncio.sleep(waited_hours * _HOUR)
        await workflow.task_verify(
            workflow.worktree, workflow.config, [], attempt_id=1, task_id='t', archive_root=None,
        )
        await asyncio.sleep(active_hours * _HOUR)
        return ended(WorkflowOutcome.DONE)

    workflow.run = run
    return workflow


def _capture_built_workflow(monkeypatch, workflow: MagicMock) -> None:
    def build_workflow(**kwargs: Any) -> MagicMock:
        workflow.config = kwargs['config']
        workflow.git_ops = kwargs['git_ops']
        workflow.task_verify = kwargs['task_verify']
        return workflow

    monkeypatch.setattr(runner, 'build_workflow', build_workflow)


async def _run_held_shadow_cell(
    tmp_path: Path, monkeypatch, workflow: MagicMock, *, gate_hours: float = 2,
    collect: Callable[..., Awaitable[Any]] = _REAL_COLLECT_METRICS,
) -> tuple[EvalResult, ResultStore]:
    """*workflow* run through run_shadow_eval over a real repo, its task gate taking *gate_hours*, scored by *collect*."""
    repo, base = repo_with_commit(tmp_path / 'repo', {_SHARED_FILE: 'x = 1\n'})
    fixture = {**_shadow_fixture(repo), 'pre_task_commit': base}
    monkeypatch.setattr(shadow_invocation, 'SHADOW_PROFILE', replace(
        SHADOW_PROFILE, task_gate=_SlowTaskGate(gate_hours * _HOUR), final_gate=_RecordingFinalGate(),
    ))
    stub_workflow_cell(monkeypatch, fixture, workflow, collect=collect)
    _capture_built_workflow(monkeypatch, workflow)
    monkeypatch.setattr(runner, 'create_eval_worktree', AsyncMock(return_value=(repo, 'run-held')))
    store = ResultStore(tmp_path / 'results')
    result = await run_shadow_eval(
        tmp_path / 'task.json', _IMPL, eval_base_config(tmp_path), usage_gate=None, store=store,
    )
    return result, store


@virtual_clock_test
async def test_a_shadow_cell_held_in_verify_admission_is_not_ended_by_the_clock(
    tmp_path: Path, monkeypatch,
) -> None:
    workflow = _held_cell_workflow(waited_hours=30, active_hours=1)

    result, store = await _run_held_shadow_cell(tmp_path, monkeypatch, workflow)

    assert result.outcome == 'done'
    assert result.timeout_minutes == 24 * 60
    [persisted] = store.load_all()
    metrics = persisted.metrics
    assert metrics['waited_secs'] == pytest.approx(30 * _HOUR)
    assert metrics['verify_wall_secs'] == pytest.approx(2 * _HOUR)
    assert metrics['active_secs'] == pytest.approx(3 * _HOUR)
    prices = workflow.config.prices
    assert {role: usage['cost_usd'] for role, usage in metrics['role_usage'].items()} == pytest.approx({
        role: price_tokens(prices[model], _HELD_CELL_TOKENS).cost_usd
        for role, model in _HELD_CELL_MODELS.items()
    })


async def _collection_raises(*_args: Any, **_kwargs: Any) -> Any:
    raise RuntimeError('metric collection failed')


@virtual_clock_test
async def test_a_shadow_cell_whose_metric_collection_raised_still_records_its_time_split(
    tmp_path: Path, monkeypatch,
) -> None:
    workflow = _held_cell_workflow(waited_hours=30, active_hours=1)

    _, store = await _run_held_shadow_cell(tmp_path, monkeypatch, workflow, collect=_collection_raises)

    [persisted] = store.load_all()
    metrics = persisted.metrics
    assert (metrics['waited_secs'], metrics['verify_wall_secs'], metrics['active_secs']) == pytest.approx(
        (30 * _HOUR, 2 * _HOUR, 3 * _HOUR),
    )
    assert metrics.get('final_tree') is None


@virtual_clock_test
async def test_a_shadow_cell_active_past_its_stuck_limit_ends_stuck(
    tmp_path: Path, monkeypatch,
) -> None:
    workflow = _held_cell_workflow(waited_hours=0, active_hours=25)

    result, _ = await _run_held_shadow_cell(tmp_path, monkeypatch, workflow)

    assert result.outcome == 'stuck'


@virtual_clock_test
async def test_a_corpus_cell_held_past_its_wall_ceiling_still_times_out(
    tmp_path: Path, monkeypatch,
) -> None:
    workflow = _held_cell_workflow(waited_hours=30, active_hours=1)
    stub_workflow_cell(monkeypatch, executor_task(tmp_path, timeout_minutes=45), workflow)
    _capture_built_workflow(monkeypatch, workflow)

    result = await run_eval(
        tmp_path / 'task.json', _IMPL, eval_base_config(tmp_path), usage_gate=None,
        store=ResultStore(tmp_path / 'results'),
    )

    assert result.outcome == 'timeout'
    assert result.timeout_minutes == 45
