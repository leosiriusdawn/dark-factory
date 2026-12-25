"""The ``merge_known_red`` config section (plans/rotating-merge-test-schedule-prd.md §6.11, §13 item 1).

Fixtures are module-local, as in test_merge_test_schedule_config.py: a conftest.py edit widens the merge verify.
"""
from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from click.testing import CliRunner
from pydantic import ValidationError

from orchestrator.cli import main
from orchestrator.config import RELOADABLE_FIELDS, OrchestratorConfig, load_config
from orchestrator.merge_known_red_config import KnownRedMode, MergeKnownRedConfig


def _raw_project(tmp_path: Path, mode_text: str) -> Path:
    config_path = tmp_path / 'dark-factory-orchestrator.yaml'
    config_path.write_text(f'project_root: {tmp_path}\nmerge_known_red:\n  mode: {mode_text}\n')
    return config_path


def _project(tmp_path: Path, section: dict) -> Path:
    config_path = tmp_path / 'dark-factory-orchestrator.yaml'
    config_path.write_text(yaml.safe_dump({'project_root': str(tmp_path), 'merge_known_red': section}))
    return config_path


def test_defaults_are_the_contract_block():
    config = MergeKnownRedConfig()

    assert config.mode is KnownRedMode.OFF
    assert config.root_control_budget_secs == 600
    assert config.release_cap == 2
    assert config.max_red_hours == 24
    assert config.arm_storm_files == 10
    assert config.search is True
    assert config.search_tree_budget_secs == 600
    assert config.fix_filing_wait_secs == 900


class TestMode:
    @pytest.mark.parametrize('text', ['off', 'log', 'on'])
    def test_each_named_mode_is_accepted(self, text):
        assert MergeKnownRedConfig(mode=text).mode == KnownRedMode(text)

    @pytest.mark.parametrize(('mode_text', 'expected'), [('off', KnownRedMode.OFF), ('on', KnownRedMode.ON),
                                                         ('log', KnownRedMode.LOG)])
    def test_yaml_bare_words_load_as_their_mode(self, tmp_path, mode_text, expected):
        assert load_config(_raw_project(tmp_path, mode_text)).merge_known_red.mode is expected

    @pytest.mark.parametrize('raw', [False, True])
    def test_yaml_booleans_map_to_off_and_on(self, raw):
        assert MergeKnownRedConfig(mode=raw).mode is (KnownRedMode.ON if raw else KnownRedMode.OFF)

    @pytest.mark.parametrize('raw', ['shadow', '', 1, None])
    def test_any_other_mode_is_rejected(self, raw):
        with pytest.raises(ValidationError):
            MergeKnownRedConfig(mode=raw)


class TestRanges:
    @pytest.mark.parametrize('field', ['root_control_budget_secs', 'max_red_hours', 'search_tree_budget_secs'])
    @pytest.mark.parametrize('value', [0, -1])
    def test_positive_fields_refuse_zero_and_below(self, field, value):
        with pytest.raises(ValidationError, match=field):
            MergeKnownRedConfig.model_validate({field: value})

    @pytest.mark.parametrize('field', ['release_cap', 'arm_storm_files'])
    def test_counts_refuse_below_one(self, field):
        with pytest.raises(ValidationError, match=field):
            MergeKnownRedConfig.model_validate({field: 0})

    def test_fix_filing_wait_refuses_negative_and_accepts_zero(self):
        assert MergeKnownRedConfig(fix_filing_wait_secs=0).fix_filing_wait_secs == 0
        with pytest.raises(ValidationError, match='fix_filing_wait_secs'):
            MergeKnownRedConfig(fix_filing_wait_secs=-1)

    def test_an_unknown_key_is_rejected(self, tmp_path):
        with pytest.raises(ValidationError, match='release_caps'):
            load_config(_project(tmp_path, {'release_caps': 3}))


def test_the_orchestrator_config_mounts_the_section(tmp_path):
    assert isinstance(OrchestratorConfig(project_root=tmp_path).merge_known_red, MergeKnownRedConfig)


def test_every_leaf_is_hot():
    assert {f'merge_known_red.{leaf}' for leaf in MergeKnownRedConfig.model_fields} <= RELOADABLE_FIELDS


def test_the_cli_describes_the_mode():
    result = CliRunner().invoke(main, ['describe-config-key', 'merge_known_red.mode'])

    assert result.exit_code == 0, result.output
