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

import json
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from orchestrator.agents.review_briefing import ReviewBriefing
from orchestrator.config import (
    OrchestratorConfig,
    RoutingRule,
    RuleMatch,
    RuleSet,
    SandboxConfig,
    diff_config,
)
from orchestrator.evals import runner
from orchestrator.evals.architect_eval import ArchitectEvalDeps, open_eval_artifacts
from orchestrator.evals.configs import EVAL_CONFIGS, EvalConfig
from orchestrator.evals.fixture_gate import fixture_task_gate
from orchestrator.evals.live_fixture import build_live_fixture
from orchestrator.evals.metrics import DECLINE_READERS, EndpointKind, RoleUnderTest
from orchestrator.evals.results import ResultStore
from orchestrator.evals.runner import (
    CellProfile,
    build_eval_orch_config,
    run_end_to_end,
    run_eval,
)
from orchestrator.evals.shadow_invocation import (
    SHADOW_PROFILE,
    build_shadow_orch_config,
    run_shadow_architect_eval,
    run_shadow_end_to_end,
    run_shadow_eval,
)
from orchestrator.fm_retry import FM_NULL_SENTINEL_URL
from orchestrator.routing import (
    PlanShape,
    RoleDefaults,
    RouteInputs,
    RoutingDecision,
    resolve_route,
)
from orchestrator.verify import run_scoped_verification

_IMPL = EvalConfig('probe', 'claude', 'sonnet', 'high')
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


def _resolve(config: OrchestratorConfig, role_name: str) -> RoutingDecision:
    return resolve_route(
        RouteInputs(
            role_name=role_name,
            task_id='shadow_1_a',
            task_metadata={},
            plan_shape=_LARGE_PLAN,
            routing_tier=0,
            dispatch_count=0,
            role_defaults=RoleDefaults('sonnet', 'high', 5.0, 50),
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
            judge_config=judge, profile=CellProfile(recorder, fixture_task_gate),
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
            profile=CellProfile(recorder, fixture_task_gate),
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

    assert kwargs['task_verify'] is run_scoped_verification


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

    assert kwargs['task_verify'] is fixture_task_gate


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

    assert kwargs['task_verify'] is run_scoped_verification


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

    assert kwargs['task_verify'] is run_scoped_verification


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

