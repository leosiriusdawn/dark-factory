"""The effort experiment's rows in dark-factory-orchestrator.yaml (task 10581).

Leo's ruling of 2026-11-16/17: implementer and debugger run at effort xhigh in
the control arm and high in the treated arm of salt routing-exp-effort-impl-1;
the architect is not in the experiment. A decision differs from what the table
without the experiment rows gives in its effort and rule id alone.

Two consumers read these rows outside the resolver, and their contracts are
pinned here too: the weekly look (scripts/effort_experiment_look.py
--rule-prefix effort-impl-high) counts treated dispatches by rule id prefix,
and arming (scripts/routing_experiment_arm.sh::first_missing_experiment_line)
greps the raw file for end-of-line ``id:`` and ``salt:`` lines.
"""

from __future__ import annotations

import dataclasses
import re
from pathlib import Path

import pytest
from shared.roles import Effort
from shared.routing_split import split_bucket

from orchestrator.config import OrchestratorConfig
from orchestrator.routing import PlanShape, RoleDefaults, RouteInputs, resolve_route

DARK_FACTORY_CONFIG = Path(__file__).resolve().parents[2] / 'dark-factory-orchestrator.yaml'

SALT = 'routing-exp-effort-impl-1'
TREATED_RULE_PREFIX = 'effort-impl-high'
TREATED_BUCKET = 1
CONTROL_EFFORT = Effort.XHIGH
TREATED_EFFORT = Effort.HIGH

EXPERIMENT_ROLES = ('implementer', 'debugger')
TASK_IDS = tuple(str(i) for i in range(1, 41)) + ('42',)
PLAN_SHAPES = (
    None,
    PlanShape(5, ('a', 'b')),
    PlanShape(5, ('a', 'b', 'c')),
    PlanShape(12, ('a',)),
)
ROUTING_TIERS = (0, 1)

_SENTINEL_ROLE_DEFAULTS = RoleDefaults(
    model='role-default-sentinel', effort='role-default-sentinel',
    budget_usd=-1.0, max_turns=-1,
)


@pytest.fixture
def dark_factory_config(monkeypatch: pytest.MonkeyPatch) -> OrchestratorConfig:
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(DARK_FACTORY_CONFIG))
    return OrchestratorConfig()


def _is_experiment_rule(rule) -> bool:
    return rule.match.split is not None and rule.match.split.salt == SALT


def _without_experiment_rows(cfg: OrchestratorConfig) -> OrchestratorConfig:
    stock_rules = [r for r in cfg.routing.rules if not _is_experiment_rule(r)]
    return cfg.model_copy(
        update={'routing': cfg.routing.model_copy(update={'rules': stock_rules})}
    )


def _bucket(task_id: str) -> int:
    return split_bucket(SALT, task_id, 2)


def _resolve(cfg, role_name, task_id, plan_shape, routing_tier):
    return resolve_route(
        RouteInputs(
            role_name=role_name,
            task_id=task_id,
            task_metadata={},
            plan_shape=plan_shape,
            routing_tier=routing_tier,
            dispatch_count=0,
            role_defaults=_SENTINEL_ROLE_DEFAULTS,
        ),
        cfg,
    )


def _case(task_id: str) -> str:
    return f'task {task_id!r} (bucket {_bucket(task_id)})'


def test_task_ids_cover_both_arms():
    assert {_bucket(tid) for tid in TASK_IDS} == {0, 1}


def _shape_id(shape: PlanShape | None) -> str:
    return 'no-plan' if shape is None else f'{shape.step_count}steps-{len(shape.module_paths)}modules'


experiment_cases = pytest.mark.parametrize(
    ('role_name', 'plan_shape', 'routing_tier'),
    [
        pytest.param(role, shape, tier, id=f'{role}-{_shape_id(shape)}-tier{tier}')
        for role in EXPERIMENT_ROLES
        for shape in PLAN_SHAPES
        for tier in ROUTING_TIERS
    ],
)


@experiment_cases
def test_treated_arm_runs_at_high_effort_and_control_at_xhigh(
    dark_factory_config, role_name, plan_shape, routing_tier,
):
    for tid in TASK_IDS:
        decision = _resolve(dark_factory_config, role_name, tid, plan_shape, routing_tier)
        expected = TREATED_EFFORT if _bucket(tid) == TREATED_BUCKET else CONTROL_EFFORT

        assert decision.effort == expected, _case(tid)


@experiment_cases
def test_experiment_rows_change_nothing_but_effort_and_rule_id(
    dark_factory_config, role_name, plan_shape, routing_tier,
):
    stock_config = _without_experiment_rows(dark_factory_config)
    for tid in TASK_IDS:
        decision = _resolve(dark_factory_config, role_name, tid, plan_shape, routing_tier)
        stock = _resolve(stock_config, role_name, tid, plan_shape, routing_tier)

        unchanged = dataclasses.replace(decision, effort=stock.effort, rule_id=stock.rule_id)

        assert unchanged == stock, _case(tid)


@experiment_cases
def test_only_treated_decisions_carry_the_treated_rule_prefix(
    dark_factory_config, role_name, plan_shape, routing_tier,
):
    for tid in TASK_IDS:
        rule_id = _resolve(dark_factory_config, role_name, tid, plan_shape, routing_tier).rule_id
        treated_prefix = rule_id is not None and rule_id.startswith(TREATED_RULE_PREFIX)

        assert treated_prefix == (_bucket(tid) == TREATED_BUCKET), f'{_case(tid)}: {rule_id!r}'


@pytest.mark.parametrize('routing_tier', ROUTING_TIERS)
@pytest.mark.parametrize('plan_shape', PLAN_SHAPES, ids=_shape_id)
def test_architect_decision_is_the_same_in_both_arms(
    dark_factory_config, plan_shape, routing_tier,
):
    decisions = {
        _resolve(dark_factory_config, 'architect', tid, plan_shape, routing_tier)
        for tid in TASK_IDS
    }

    assert len(decisions) == 1, decisions


def test_every_rule_effort_is_a_known_level(dark_factory_config):
    efforts = [r.set.effort for r in dark_factory_config.routing.rules if r.set.effort is not None]
    known = {e.value for e in Effort}

    assert efforts, 'no routing rule sets effort'
    assert [e for e in efforts if e not in known] == []


def test_yaml_has_the_lines_the_arming_script_greps(dark_factory_config):
    text = DARK_FACTORY_CONFIG.read_text()
    experiment_ids = [r.id for r in dark_factory_config.routing.rules if _is_experiment_rule(r)]

    assert len(experiment_ids) == 4, experiment_ids
    assert [
        rid for rid in experiment_ids if not re.search(rf'id: {re.escape(rid)}$', text, re.M)
    ] == []
    assert re.search(rf'salt: {re.escape(SALT)}$', text, re.M)
