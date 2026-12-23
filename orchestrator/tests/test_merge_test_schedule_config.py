"""The ``merge_test_schedule`` config section (plans/rotating-merge-test-schedule-prd.md §6.11, §13 item 1).

Fixtures are module-local, as in test_config_verify_cache.py: a conftest.py edit widens the merge verify.
"""
from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from click.testing import CliRunner
from pydantic import ValidationError
from shared.config_key_lookup import ConfigKey, ReloadTier, describe_config_key

from orchestrator.cli import main
from orchestrator.config import RELOADABLE_FIELDS, OrchestratorConfig, apply_reload, load_config
from orchestrator.merge_test_schedule.model import Mode, Prices, ScheduleParams, StartHazards
from orchestrator.merge_test_schedule_config import (
    MergeTestScheduleConfig,
    StartHazardConfig,
    StopRuleConfig,
)

_LEAVES = {
    'mode',
    'bound_main_moves',
    'leak_price_full_runs',
    'delay_price_full_runs_per_request',
    'false_red_price_full_runs',
    'recent_red_days',
    'older_red_days',
    'start_hazard',
    'fit_hazards',
    'hazard_prior_catches',
    'seconds_window_days',
    'hazard_window_days',
    'history_cap_commits',
    'gate_only_modules',
    'root_inputs',
    'replay_runs_per_day',
    'stop',
}


def _project(tmp_path: Path, top_level: dict) -> Path:
    config_path = tmp_path / 'dark-factory-orchestrator.yaml'
    config_path.write_text(yaml.safe_dump({'project_root': str(tmp_path), **top_level}))
    return config_path


def _raw_project(tmp_path: Path, mode_text: str) -> Path:
    config_path = tmp_path / 'dark-factory-orchestrator.yaml'
    config_path.write_text(f'project_root: {tmp_path}\nmerge_test_schedule:\n  mode: {mode_text}\n')
    return config_path


@pytest.mark.usefixtures('code_default_config')
def test_defaults_are_the_contract_block():
    schedule = OrchestratorConfig().merge_test_schedule

    assert schedule.mode is Mode.OFF
    assert schedule.bound_main_moves == 8
    assert schedule.leak_price_full_runs == 25
    assert schedule.delay_price_full_runs_per_request == 0.05
    assert schedule.false_red_price_full_runs == 0.05
    assert (schedule.recent_red_days, schedule.older_red_days) == (7, 28)
    assert schedule.start_hazard == StartHazardConfig(recent_red=1.9e-3, older_red=1.0e-4, guard=6.5e-6, rest=1.1e-6)
    assert schedule.fit_hazards is True
    assert schedule.hazard_prior_catches == 15
    assert (schedule.seconds_window_days, schedule.hazard_window_days) == (14, 90)
    assert schedule.history_cap_commits == 2000
    assert schedule.gate_only_modules == ['tests/repo_guards']
    assert schedule.root_inputs == ['uv.lock', 'pyproject.toml', 'conftest.py', 'df_pytest_isolation.py']
    assert schedule.replay_runs_per_day == 2
    assert schedule.stop == StopRuleConfig(leaks_per_100_landings=1.0, window_landings=300, false_trip=0.012)


def test_the_leaves_are_exactly_the_contract_keys_with_no_host_name():
    assert set(MergeTestScheduleConfig.model_fields) == _LEAVES


class TestModeInYaml:
    def test_bare_off_loads_as_off(self, tmp_path):
        assert load_config(_raw_project(tmp_path, 'off')).merge_test_schedule.mode is Mode.OFF

    def test_log_loads_as_log(self, tmp_path):
        assert load_config(_raw_project(tmp_path, 'log')).merge_test_schedule.mode is Mode.LOG

    @pytest.mark.parametrize('mode_text', ['on', "'on'"])
    def test_on_is_rejected_naming_leaf_c1(self, tmp_path, mode_text):
        with pytest.raises(ValidationError) as err:
            load_config(_raw_project(tmp_path, mode_text))
        assert 'C1' in str(err.value)
        assert 'plans/rotating-merge-test-schedule-prd.md' in str(err.value)

    def test_an_unknown_key_is_rejected(self, tmp_path):
        with pytest.raises(ValidationError, match='bound_main_move'):
            load_config(_project(tmp_path, {'merge_test_schedule': {'bound_main_move': 4}}))

    def test_a_bound_below_one_is_rejected(self):
        with pytest.raises(ValidationError, match='bound_main_moves'):
            MergeTestScheduleConfig(bound_main_moves=0)


class TestReload:
    def test_every_leaf_is_hot(self):
        assert {f'merge_test_schedule.{leaf}' for leaf in MergeTestScheduleConfig.model_fields} <= RELOADABLE_FIELDS

    def test_describe_config_key_reports_the_enum_and_the_green_tier(self):
        key = describe_config_key('merge_test_schedule.mode', OrchestratorConfig, RELOADABLE_FIELDS)

        assert isinstance(key, ConfigKey)
        assert key.accepted_values == ('off', 'log')
        assert key.reload_tier is ReloadTier.GREEN

    def test_the_cli_describes_the_mode(self):
        result = CliRunner().invoke(main, ['describe-config-key', 'merge_test_schedule.mode'])

        assert result.exit_code == 0, result.output

    @pytest.mark.usefixtures('code_default_config')
    def test_a_mode_edit_applies_live_in_place(self):
        live = OrchestratorConfig()
        held = live.merge_test_schedule

        report = apply_reload(live, OrchestratorConfig(merge_test_schedule=MergeTestScheduleConfig(mode=Mode.LOG)))

        assert 'merge_test_schedule.mode' in report['applied']
        assert 'merge_test_schedule.mode' not in report['restart_required']
        assert live.merge_test_schedule is held
        assert held.mode is Mode.LOG


class TestConversions:
    def test_schedule_params(self):
        schedule = MergeTestScheduleConfig(
            bound_main_moves=5,
            leak_price_full_runs=30,
            delay_price_full_runs_per_request=0.1,
            false_red_price_full_runs=0.2,
            recent_red_days=3,
            older_red_days=10,
        )

        assert schedule.schedule_params() == ScheduleParams(
            Prices(leak_full_runs=30, delay_full_runs_per_request=0.1, false_red_full_runs=0.2),
            bound_main_moves=5,
            recent_red_days=3,
            older_red_days=10,
        )

    def test_start_hazards(self):
        schedule = MergeTestScheduleConfig(
            start_hazard=StartHazardConfig(recent_red=1e-2, older_red=1e-3, guard=1e-4, rest=1e-5),
        )

        assert schedule.start_hazards() == StartHazards(recent_red=1e-2, older_red=1e-3, guard=1e-4, rest=1e-5)
