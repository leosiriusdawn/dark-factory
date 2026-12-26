"""The ``task_test_selector`` config section: the task-role selector's mode, windows and governor (task 8396).

Fixtures are module-local, as in test_config_verify_cache.py: a conftest.py edit widens the merge verify.
"""
from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError
from shared.config_key_lookup import ConfigKey, ReloadTier, describe_config_key

from orchestrator.config import RELOADABLE_FIELDS, OrchestratorConfig, apply_reload, load_config
from orchestrator.task_selector_config import (
    BlanketScope,
    BlanketTrigger,
    TaskSelectorGovernorConfig,
    TaskTestSelectorConfig,
)
from orchestrator.verify_selection import SelectorMode


def _project(tmp_path: Path, top_level: dict) -> Path:
    config_path = tmp_path / 'dark-factory-orchestrator.yaml'
    config_path.write_text(yaml.safe_dump({'project_root': str(tmp_path), **top_level}))
    return config_path


@pytest.mark.usefixtures('code_default_config')
class TestDefaults:
    def test_the_selector_is_off_with_the_task_windows(self):
        selector = OrchestratorConfig().task_test_selector

        assert isinstance(selector, TaskTestSelectorConfig)
        assert selector.mode is SelectorMode.OFF
        assert selector.window_days == 28
        assert selector.staleness_hours == 24
        assert selector.index_refresh_secs == 1800
        assert selector.blanket_triggers == ()

    def test_the_governor_carries_the_stop_rule_thresholds(self):
        governor = OrchestratorConfig().task_test_selector.governor

        assert governor == TaskSelectorGovernorConfig(
            escapes_per_100_max=10.0,
            escape_weeks=2,
            recall_floor=0.99,
            recall_weeks=2,
            drift_files_per_week_max=1,
            drift_weeks=3,
            resume_after_days=3,
        )


class TestValidation:
    def test_an_unknown_key_is_rejected(self, tmp_path):
        with pytest.raises(ValidationError, match='window_day'):
            load_config(_project(tmp_path, {'task_test_selector': {'window_day': 14}}))

    def test_an_unknown_governor_key_is_rejected(self):
        with pytest.raises(ValidationError, match='recall_flor'):
            TaskSelectorGovernorConfig(recall_flor=0.9)  # type: ignore[call-arg]

    @pytest.mark.parametrize('mode_text', ['off', 'log', 'on'])
    def test_every_selector_mode_loads(self, tmp_path, mode_text):
        config = load_config(_project(tmp_path, {'task_test_selector': {'mode': mode_text}}))

        assert config.task_test_selector.mode is SelectorMode(mode_text)

    def test_blanket_triggers_load_from_yaml(self, tmp_path):
        triggers = [{'glob': '*/uv.lock', 'scope': 'all'}, {'glob': '*prompts/*', 'scope': 'owner'}]

        config = load_config(_project(tmp_path, {'task_test_selector': {'blanket_triggers': triggers}}))

        assert config.task_test_selector.blanket_triggers == (
            BlanketTrigger(glob='*/uv.lock', scope=BlanketScope.ALL),
            BlanketTrigger(glob='*prompts/*', scope=BlanketScope.OWNER),
        )

    @pytest.mark.parametrize('scope', ['all', 'owner'])
    def test_a_trigger_scope_is_all_or_owner(self, scope):
        assert BlanketTrigger(glob='x', scope=scope).scope is BlanketScope(scope)

    def test_any_other_trigger_scope_is_rejected(self):
        with pytest.raises(ValidationError, match='scope'):
            BlanketTrigger(glob='x', scope='module')  # type: ignore[arg-type]

    @pytest.mark.parametrize(('leaf', 'value'), [
        ('window_days', 0),
        ('staleness_hours', 0),
        ('index_refresh_secs', 0),
    ])
    def test_a_window_below_one_is_rejected(self, leaf, value):
        with pytest.raises(ValidationError, match=leaf):
            TaskTestSelectorConfig(**{leaf: value})

    @pytest.mark.parametrize(('leaf', 'value'), [
        ('recall_floor', 0.0),
        ('recall_floor', 1.01),
        ('escape_weeks', 0),
        ('recall_weeks', 0),
        ('drift_weeks', 0),
        ('escapes_per_100_max', -1.0),
        ('drift_files_per_week_max', -1),
        ('resume_after_days', -1),
    ])
    def test_a_governor_threshold_out_of_range_is_rejected(self, leaf, value):
        with pytest.raises(ValidationError, match=leaf):
            TaskSelectorGovernorConfig(**{leaf: value})

    def test_a_recall_floor_of_one_is_allowed(self):
        assert TaskSelectorGovernorConfig(recall_floor=1.0).recall_floor == 1.0


class TestReload:
    def test_every_leaf_is_hot(self):
        assert {f'task_test_selector.{leaf}' for leaf in TaskTestSelectorConfig.model_fields} <= RELOADABLE_FIELDS

    def test_describe_config_key_reports_the_modes_and_the_green_tier(self):
        key = describe_config_key('task_test_selector.mode', OrchestratorConfig, RELOADABLE_FIELDS)

        assert isinstance(key, ConfigKey)
        assert key.accepted_values == ('off', 'log', 'on')
        assert key.reload_tier is ReloadTier.GREEN

    @pytest.mark.usefixtures('code_default_config')
    def test_a_mode_edit_applies_live_in_place(self):
        live = OrchestratorConfig()
        held = live.task_test_selector

        report = apply_reload(
            live, OrchestratorConfig(task_test_selector=TaskTestSelectorConfig(mode=SelectorMode.LOG)),
        )

        assert 'task_test_selector.mode' in report['applied']
        assert 'task_test_selector.mode' not in report['restart_required']
        assert live.task_test_selector is held
        assert held.mode is SelectorMode.LOG
