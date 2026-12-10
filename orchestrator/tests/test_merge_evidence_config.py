"""The ``merge_evidence`` config file: its defaults, bounds, project-YAML path and hot reload (task 11051)."""
from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from orchestrator.config import (
    RELOADABLE_FIELDS,
    OrchestratorConfig,
    apply_reload,
    census_config_keys,
    load_config,
)
from orchestrator.merge_evidence_config import MergeEvidenceConfig

_DEFAULTS = {
    'scan': 'off',
    'scan_max_tree_cost': 0.4,
    'scan_concurrency': 4,
    'scan_queue_max': 4,
    'scan_tree_budget_secs': 600,
    'max_fresh': 12,
    'max_total': 24,
    'checkpoint_every': 50,
    'fit_rates': True,
    'rate_prior_weight': 20,
    'start_defect_rate': 0.14,
    'start_cleared_defect_rate': 0.01,
    'start_unscannable_share': 0.15,
    'start_scan_tree_cost': 0.05,
}


def _project_yaml(tmp_path: Path, merge_evidence: dict[str, object]) -> Path:
    path = tmp_path / 'orchestrator.yaml'
    path.write_text(yaml.dump({'merge_evidence': merge_evidence}))
    return path


class TestBounds:

    def test_defaults_are_the_prd_values(self) -> None:
        assert MergeEvidenceConfig().model_dump() == _DEFAULTS

    @pytest.mark.parametrize('mode', ['on', 'auto'])
    def test_scan_accepts_on_and_auto(self, mode: str) -> None:
        assert MergeEvidenceConfig.model_validate({'scan': mode}).scan == mode

    def test_scan_rejects_an_unknown_mode(self) -> None:
        with pytest.raises(ValidationError):
            MergeEvidenceConfig.model_validate({'scan': 'sometimes'})

    @pytest.mark.parametrize(('leaf', 'value'), [
        ('scan_max_tree_cost', 0.0),
        ('scan_max_tree_cost', -0.1),
        ('scan_concurrency', 0),
        ('scan_queue_max', -1),
        ('scan_tree_budget_secs', 0),
        ('scan_tree_budget_secs', -5),
        ('max_fresh', 0),
        ('max_total', 0),
        ('checkpoint_every', 0),
        ('checkpoint_every', 1001),
        ('rate_prior_weight', 0),
        ('start_defect_rate', -0.01),
        ('start_defect_rate', 1.5),
        ('start_cleared_defect_rate', 1.5),
        ('start_unscannable_share', 1.5),
        ('start_unscannable_share', -0.5),
        ('start_scan_tree_cost', 0.0),
    ])
    def test_a_leaf_outside_its_range_is_refused(self, leaf: str, value: object) -> None:
        with pytest.raises(ValidationError):
            MergeEvidenceConfig.model_validate({leaf: value})

    def test_checkpoint_every_accepts_its_bounds(self) -> None:
        assert MergeEvidenceConfig(checkpoint_every=1).checkpoint_every == 1
        assert MergeEvidenceConfig(checkpoint_every=1000).checkpoint_every == 1000

    def test_an_empty_scan_queue_is_allowed(self) -> None:
        assert MergeEvidenceConfig(scan_queue_max=0).scan_queue_max == 0


class TestInProjectYaml:

    def test_project_yaml_loads_through(self, tmp_path: Path) -> None:
        path = _project_yaml(tmp_path, {'scan': 'auto', 'checkpoint_every': 7, 'max_fresh': 5})

        evidence = load_config(path).merge_evidence

        assert (evidence.scan, evidence.checkpoint_every, evidence.max_fresh) == ('auto', 7, 5)

    def test_every_leaf_is_a_known_census_key(self, tmp_path: Path) -> None:
        path = _project_yaml(tmp_path, dict(_DEFAULTS))

        assert census_config_keys(path).unknown == []

    def test_a_typo_under_merge_evidence_still_censuses(self, tmp_path: Path) -> None:
        path = _project_yaml(tmp_path, {'checkpoint_evry': 5})

        assert 'merge_evidence.checkpoint_evry' in [uk.path for uk in census_config_keys(path).unknown]


class TestHotReload:

    def test_every_leaf_is_hot(self) -> None:
        assert {f'merge_evidence.{leaf}' for leaf in _DEFAULTS} <= RELOADABLE_FIELDS

    @pytest.mark.usefixtures('code_default_config')
    def test_a_reload_retunes_the_held_submodel_in_place(self) -> None:
        live = OrchestratorConfig()
        fresh = OrchestratorConfig(merge_evidence=MergeEvidenceConfig(checkpoint_every=9))
        held = live.merge_evidence

        report = apply_reload(live, fresh)

        assert 'merge_evidence.checkpoint_every' in report['applied']
        assert 'merge_evidence.checkpoint_every' not in report['restart_required']
        assert live.merge_evidence is held
        assert held.checkpoint_every == 9
