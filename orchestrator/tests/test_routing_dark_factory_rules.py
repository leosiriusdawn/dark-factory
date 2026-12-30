"""dark-factory-orchestrator.yaml's `rules:` list replaces the fleet default
list in defaults.yaml, so it must restate the fleet's rules itself; a fleet
rule it does not restate is silently dropped for dark-factory.

Assertions are on rule ids and their order, not on rule contents, so
dark-factory may retune a rule and may insert experiment rows of its own. The
file is loaded explicitly through ORCH_CONFIG_PATH, not through the autouse
binding.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _packaged_defaults import load_packaged_defaults

from orchestrator.config import OrchestratorConfig
from orchestrator.routing import PlanShape, RoleDefaults, RouteInputs, resolve_route

DARK_FACTORY_CONFIG = Path(__file__).resolve().parents[2] / 'dark-factory-orchestrator.yaml'

_SENTINEL_ROLE_DEFAULTS = RoleDefaults(
    model='role-default-sentinel', effort='role-default-sentinel',
    budget_usd=-1.0, max_turns=-1,
)


@pytest.fixture
def dark_factory_config(monkeypatch: pytest.MonkeyPatch) -> OrchestratorConfig:
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(DARK_FACTORY_CONFIG))
    return OrchestratorConfig()


def _is_ordered_subsequence(wanted: list[str], ids: list[str]) -> bool:
    remaining = iter(ids)
    return all(rule_id in remaining for rule_id in wanted)


def test_restates_the_fleet_default_rules_in_order(dark_factory_config):
    fleet_ids = [rule['id'] for rule in load_packaged_defaults()['routing']['rules']]
    ids = [r.id for r in dark_factory_config.routing.rules]

    assert _is_ordered_subsequence(fleet_ids, ids), (fleet_ids, ids)


@pytest.mark.parametrize('role_name', ['implementer', 'debugger'])
def test_every_task_id_gets_one_policy_rule_decision(dark_factory_config, role_name):
    outcomes = {
        (d.source_layer, d.model, d.max_turns)
        for d in (
            resolve_route(
                RouteInputs(
                    role_name=role_name,
                    task_id=str(i),
                    task_metadata={},
                    plan_shape=PlanShape(5, ('a', 'b', 'c')),
                    routing_tier=0,
                    dispatch_count=0,
                    role_defaults=_SENTINEL_ROLE_DEFAULTS,
                ),
                dark_factory_config,
            )
            for i in range(1, 201)
        )
    }

    assert len(outcomes) == 1, outcomes
    assert {source_layer for source_layer, _, _ in outcomes} == {'policy_rule'}
