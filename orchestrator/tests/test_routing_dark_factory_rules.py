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

DARK_FACTORY_CONFIG = Path(__file__).resolve().parents[2] / 'dark-factory-orchestrator.yaml'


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
