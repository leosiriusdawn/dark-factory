"""Per-role verify-cache modes and the per-module never-cache opt-out (task 5652).

Fixtures are kept MODULE-LOCAL (not conftest.py) for the reason stated in
test_config_verify_admission_reload.py: a conftest.py edit trips verify.py's
has_conftest and forces the merge-time verify to run the full owning-package
suite instead of a scoped subset.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from orchestrator.config import (
    RELOADABLE_FIELDS,
    ModuleConfig,
    OrchestratorConfig,
    VerifyCacheConfig,
    apply_reload,
    load_config,
)
from orchestrator.verify_cache import keys, policy, registry
from orchestrator.verify_cache import modes as unit_modes
from orchestrator.verify_cache.modes import VERIFY_CACHE_ENV, CacheMode
from orchestrator.verify_cache.units import documents as unit_documents
from orchestrator.verify_evidence import Leg, UnitTier


def _project(tmp_path: Path, top_level: dict) -> Path:
    config_path = tmp_path / 'dark-factory-orchestrator.yaml'
    config_path.write_text(yaml.safe_dump({'project_root': str(tmp_path), **top_level}))
    return config_path


@pytest.mark.usefixtures('code_default_config')
def test_both_roles_default_to_off():
    modes = OrchestratorConfig().verify_cache

    assert modes.task_mode is CacheMode.OFF
    assert modes.merge_mode is CacheMode.OFF


class TestModeFor:
    def test_task_on_leaves_merge_off(self):
        modes = VerifyCacheConfig(task_mode=CacheMode.ON)

        assert modes.mode_for('task') is CacheMode.ON
        assert modes.mode_for('merge') is CacheMode.OFF

    def test_merge_log_leaves_task_off(self):
        modes = VerifyCacheConfig(merge_mode=CacheMode.LOG)

        assert modes.mode_for('merge') is CacheMode.LOG
        assert modes.mode_for('task') is CacheMode.OFF

    def test_background_is_always_off(self):
        modes = VerifyCacheConfig(task_mode=CacheMode.ON, merge_mode=CacheMode.ON)

        assert modes.mode_for('background') is CacheMode.OFF

    def test_a_mode_outside_the_vocabulary_is_rejected(self):
        with pytest.raises(ValidationError):
            VerifyCacheConfig.model_validate({'task_mode': 'maybe'})


_BOTH_ON = VerifyCacheConfig(task_mode=CacheMode.ON, merge_mode=CacheMode.ON)


class TestEnvForcesOff:
    @pytest.mark.parametrize('value', ['off', 'OFF', ' off '])
    def test_off_forces_both_roles_off(self, monkeypatch, value):
        monkeypatch.setenv(VERIFY_CACHE_ENV, value)

        assert _BOTH_ON.mode_for('task') is CacheMode.OFF
        assert _BOTH_ON.mode_for('merge') is CacheMode.OFF

    def test_unset_keeps_the_configured_modes(self):
        assert _BOTH_ON.mode_for('task') is CacheMode.ON
        assert _BOTH_ON.mode_for('merge') is CacheMode.ON

    @pytest.mark.parametrize('value', ['', 'on', 'log', 'bogus'])
    def test_any_other_value_can_never_turn_the_cache_on(self, monkeypatch, value):
        monkeypatch.setenv(VERIFY_CACHE_ENV, value)

        assert _BOTH_ON.mode_for('task') is CacheMode.ON
        assert _BOTH_ON.mode_for('merge') is CacheMode.ON
        assert VerifyCacheConfig().mode_for('merge') is CacheMode.OFF

    def test_the_decision_point_neither_replays_nor_records(self, monkeypatch):
        now = datetime(2026, 11, 14, 12, 0, tzinfo=UTC)
        key = keys.UnitKey.of('module:alpha:test', UnitTier.MODULE, 's', (('spec', 's'),))
        entry = registry.Entry(
            entry_id=1, unit_id=key.unit_id, key=key.key, tier=key.tier, spec_hash=key.spec_hash,
            inputs=key.inputs, evidence_event_id=7, run_id='r1', sha='abc', recorded_at=now,
        )
        view = registry.RegistryView({(key.unit_id, key.key): entry}, registry.PolicyState())
        clean_green = policy.LegResult(
            leg=Leg.TEST, rc=0, timed_out=False, trivial=False, flake_suppressed=False,
            reported_tests=3, selected_tests=3, never_cache=False,
        )
        assert policy.decide(_BOTH_ON, 'merge', key, view, never_cache=False, now=now).decision is policy.Decision.HIT

        monkeypatch.setenv(VERIFY_CACHE_ENV, 'off')

        decision = policy.decide(_BOTH_ON, 'merge', key, view, never_cache=False, now=now)
        assert decision.decision is policy.Decision.MISS
        assert policy.admissible(_BOTH_ON, 'merge', clean_green).admitted is False


def test_each_role_mode_is_its_own_reload_leaf():
    assert {'verify_cache.task_mode', 'verify_cache.merge_mode'} <= RELOADABLE_FIELDS


class TestRemoteModes:
    @pytest.mark.usefixtures('code_default_config')
    def test_remote_replay_defaults_to_off_with_a_cap_of_sixteen(self):
        modes = OrchestratorConfig().verify_cache

        assert modes.remote_task_mode is CacheMode.OFF
        assert modes.remote_merge_mode is CacheMode.OFF
        assert modes.remote_candidates_per_unit == 16

    @pytest.mark.parametrize('cap', [0, -1])
    def test_a_non_positive_candidate_cap_is_rejected(self, cap):
        with pytest.raises(ValidationError, match='remote_candidates_per_unit'):
            VerifyCacheConfig(remote_candidates_per_unit=cap)

    def test_each_remote_leaf_is_its_own_reload_leaf(self):
        assert {
            'verify_cache.remote_task_mode',
            'verify_cache.remote_merge_mode',
            'verify_cache.remote_candidates_per_unit',
        } <= RELOADABLE_FIELDS

    @pytest.mark.parametrize(
        ('role_mode', 'remote_mode', 'expected'),
        [
            (CacheMode.ON, CacheMode.LOG, CacheMode.LOG),
            (CacheMode.LOG, CacheMode.ON, CacheMode.LOG),
            (CacheMode.OFF, CacheMode.ON, CacheMode.OFF),
            (CacheMode.ON, CacheMode.ON, CacheMode.ON),
        ],
    )
    @pytest.mark.parametrize('role', ['task', 'merge'])
    def test_the_remote_mode_is_the_more_conservative_of_the_two(self, role, role_mode, remote_mode, expected):
        modes = VerifyCacheConfig(**{f'{role}_mode': role_mode, f'remote_{role}_mode': remote_mode})

        assert modes.remote_mode_for(role) is expected

    def test_background_has_no_remote_mode(self):
        modes = VerifyCacheConfig(
            task_mode=CacheMode.ON, merge_mode=CacheMode.ON,
            remote_task_mode=CacheMode.ON, remote_merge_mode=CacheMode.ON,
        )

        assert modes.remote_mode_for('background') is CacheMode.OFF

    def test_the_env_kill_forces_the_remote_mode_off(self, monkeypatch):
        modes = VerifyCacheConfig(merge_mode=CacheMode.ON, remote_merge_mode=CacheMode.ON)
        monkeypatch.setenv(VERIFY_CACHE_ENV, 'off')

        assert modes.remote_mode_for('merge') is CacheMode.OFF


class TestWithMode:
    def test_it_replaces_only_the_roles_mode_in_a_new_object(self):
        original = VerifyCacheConfig(
            task_mode=CacheMode.ON, merge_mode=CacheMode.OFF,
            remote_task_mode=CacheMode.LOG, remote_merge_mode=CacheMode.ON,
            remote_candidates_per_unit=3,
        )

        pinned = original.with_mode('merge', CacheMode.LOG)

        assert pinned is not original
        assert pinned.mode_for('merge') is CacheMode.LOG
        assert (pinned.task_mode, pinned.remote_task_mode, pinned.remote_merge_mode, pinned.remote_candidates_per_unit) == (
            CacheMode.ON, CacheMode.LOG, CacheMode.ON, 3,
        )
        assert original.merge_mode is CacheMode.OFF

    def test_the_task_role_is_pinned_the_same_way(self):
        assert VerifyCacheConfig().with_mode('task', CacheMode.ON).mode_for('task') is CacheMode.ON

    def test_background_has_no_mode_to_pin(self):
        with pytest.raises(ValueError, match='background'):
            VerifyCacheConfig().with_mode('background', CacheMode.ON)


@pytest.mark.usefixtures('code_default_config')
class TestReloadIndependence:
    def test_a_task_mode_edit_applies_alone(self):
        live = OrchestratorConfig()

        report = apply_reload(
            live, OrchestratorConfig(verify_cache=VerifyCacheConfig(task_mode=CacheMode.LOG)),
        )

        assert report['reloaded'] is True
        assert report['applied'] == {
            'verify_cache.task_mode': {'old': CacheMode.OFF, 'new': CacheMode.LOG},
        }
        assert not any(key.startswith('verify_cache') for key in report['restart_required'])
        assert live.verify_cache.task_mode is CacheMode.LOG
        assert live.verify_cache.merge_mode is CacheMode.OFF

    def test_a_merge_mode_edit_leaves_the_live_task_mode(self):
        live = OrchestratorConfig(verify_cache=VerifyCacheConfig(task_mode=CacheMode.LOG))

        report = apply_reload(
            live,
            OrchestratorConfig(
                verify_cache=VerifyCacheConfig(task_mode=CacheMode.LOG, merge_mode=CacheMode.ON),
            ),
        )

        assert set(report['applied']) == {'verify_cache.merge_mode'}
        assert live.verify_cache.merge_mode is CacheMode.ON
        assert live.verify_cache.task_mode is CacheMode.LOG


def test_the_project_yaml_sets_one_role(tmp_path):
    config = load_config(_project(tmp_path, {'verify_cache': {'task_mode': 'log'}}))

    assert config.verify_cache.task_mode is CacheMode.LOG
    assert config.verify_cache.merge_mode is CacheMode.OFF


_MODE_FIELDS = ('task_mode', 'merge_mode', 'remote_task_mode', 'remote_merge_mode')
_UNIT_SWITCH_FIELDS = ('units_rust', 'units_infra', 'units_gui')


def _raw_project(tmp_path: Path, key: str, written: str) -> Path:
    """A project whose yaml says *written* for verify_cache's *key*, exactly as an operator types it."""
    config_path = tmp_path / 'dark-factory-orchestrator.yaml'
    config_path.write_text(f'project_root: {tmp_path}\nverify_cache:\n  {key}: {written}\n')
    return config_path


class TestUnquotedYamlWords:
    """YAML 1.1 reads a bare off or on as a boolean."""

    @pytest.mark.parametrize('field', _MODE_FIELDS)
    @pytest.mark.parametrize('mode', CacheMode)
    def test_each_mode_loads_as_it_is_written(self, tmp_path, field, mode):
        config = load_config(_raw_project(tmp_path, field, mode.value))

        assert getattr(config.verify_cache, field) is mode

    @pytest.mark.parametrize('field', _UNIT_SWITCH_FIELDS)
    @pytest.mark.parametrize('switch', unit_modes.TestUnitSwitch)
    def test_each_class_switch_loads_as_it_is_written(self, tmp_path, field, switch):
        config = load_config(_raw_project(tmp_path, field, switch.value))

        assert getattr(config.verify_cache, field) is switch

    @pytest.mark.parametrize('field', _UNIT_SWITCH_FIELDS)
    def test_a_class_switch_written_on_is_refused_by_the_word_written(self, tmp_path, field):
        with pytest.raises(ValidationError, match=rf"{field}\n.*'off' or 'auto'.*input_value='on'"):
            load_config(_raw_project(tmp_path, field, 'on'))

    @pytest.mark.parametrize('field', [*_MODE_FIELDS, *_UNIT_SWITCH_FIELDS])
    @pytest.mark.parametrize('number', [0, 1])
    def test_a_number_is_no_switch(self, field, number):
        with pytest.raises(ValidationError, match=field):
            VerifyCacheConfig.model_validate({field: number})


class TestModuleNeverCache:
    def test_a_module_is_cacheable_by_default(self):
        assert ModuleConfig(prefix='x').verify_cache == 'default'

    def test_a_module_can_opt_out(self):
        assert ModuleConfig(prefix='x', verify_cache='never').verify_cache == 'never'

    def test_a_misspelt_opt_out_is_an_error_naming_the_module(self):
        as_loaded_from_yaml = yaml.safe_load('verify_cache: nevr')

        with pytest.raises(ValueError, match=r"'x'.*'nevr'.*default.*never"):
            ModuleConfig(prefix='x', **as_loaded_from_yaml)

    def test_a_module_yaml_declares_the_opt_out(self, tmp_path):
        guards = tmp_path / 'guards'
        guards.mkdir()
        (guards / 'orchestrator.yaml').write_text(
            yaml.safe_dump({'test_command': 'pytest guards', 'verify_cache': 'never'}),
        )

        config = load_config(_project(tmp_path, {}))

        assert config.module_configs_or_empty['guards'].verify_cache == 'never'

    def test_a_misspelt_module_yaml_value_loads_as_never_and_logs_the_module(self, tmp_path, caplog):
        guards = tmp_path / 'guards'
        guards.mkdir()
        (guards / 'orchestrator.yaml').write_text(
            yaml.safe_dump({'test_command': 'pytest guards', 'verify_cache': 'nevr'}),
        )

        with caplog.at_level(logging.ERROR, logger='orchestrator.config'):
            config = load_config(_project(tmp_path, {}))

        module = config.module_configs_or_empty['guards']
        assert (module.verify_cache, module.test_command) == ('never', 'pytest guards')
        assert any("'guards'" in record.getMessage() and "'nevr'" in record.getMessage() for record in caplog.records)


class TestTestUnitKeys:
    """A8's per-class switches, the spot-check share and the offline-recording classes."""

    @pytest.mark.usefixtures('code_default_config')
    def test_every_class_switch_defaults_to_off(self):
        modes = OrchestratorConfig().verify_cache

        assert [getattr(modes, name) for name in _UNIT_SWITCH_FIELDS] == [unit_modes.TestUnitSwitch.OFF] * 3
        assert modes.units_spot_check_share == 0.02
        assert modes.units_offline_recording == ()

    @pytest.mark.parametrize('field', _UNIT_SWITCH_FIELDS)
    @pytest.mark.parametrize('value', ['auto', 'off'])
    def test_auto_and_off_are_accepted(self, field, value):
        modes = VerifyCacheConfig.model_validate({field: value})

        assert getattr(modes, field) is unit_modes.TestUnitSwitch(value)

    @pytest.mark.parametrize('field', _UNIT_SWITCH_FIELDS)
    @pytest.mark.parametrize('value', ['on', 'log', 'maybe'])
    def test_any_other_switch_value_is_refused_naming_the_field(self, field, value):
        with pytest.raises(ValidationError, match=field):
            VerifyCacheConfig.model_validate({field: value})

    @pytest.mark.parametrize('share', [-0.01, 1.01])
    def test_a_share_outside_zero_to_one_is_refused(self, share):
        with pytest.raises(ValidationError, match='units_spot_check_share'):
            VerifyCacheConfig(units_spot_check_share=share)

    @pytest.mark.parametrize('share', [0.0, 1.0])
    def test_the_share_bounds_are_inclusive(self, share):
        assert VerifyCacheConfig(units_spot_check_share=share).units_spot_check_share == share

    def test_offline_recording_takes_class_names(self):
        modes = VerifyCacheConfig.model_validate({'units_offline_recording': ['rust', 'infra', 'gui']})

        assert modes.units_offline_recording == (
            unit_modes.TestUnitClass.RUST, unit_modes.TestUnitClass.INFRA, unit_modes.TestUnitClass.GUI,
        )
        assert all(isinstance(name, unit_modes.TestUnitClass) for name in modes.units_offline_recording)

    def test_offline_recording_refuses_an_unknown_class(self):
        with pytest.raises(ValidationError, match='units_offline_recording'):
            VerifyCacheConfig.model_validate({'units_offline_recording': ['python']})

    def test_the_class_is_the_one_the_documents_use(self):
        assert unit_modes.TestUnitClass is unit_documents.TestUnitClass

    def test_each_units_key_is_its_own_reload_leaf(self):
        assert {
            'verify_cache.units_rust',
            'verify_cache.units_infra',
            'verify_cache.units_gui',
            'verify_cache.units_spot_check_share',
            'verify_cache.units_offline_recording',
        } <= RELOADABLE_FIELDS

    def test_no_class_is_allowed_by_default(self):
        assert VerifyCacheConfig().allowed_test_unit_classes() == frozenset()

    @pytest.mark.parametrize(
        ('switches', 'allowed'),
        [
            ({'units_rust': 'auto'}, {'rust'}),
            ({'units_infra': 'auto', 'units_gui': 'auto'}, {'infra', 'gui'}),
            ({'units_rust': 'auto', 'units_infra': 'auto', 'units_gui': 'auto'}, {'rust', 'infra', 'gui'}),
            ({'units_rust': 'off', 'units_gui': 'auto'}, {'gui'}),
        ],
    )
    def test_the_allowed_classes_are_exactly_those_switched_auto(self, switches, allowed):
        modes = VerifyCacheConfig.model_validate(switches)

        assert modes.allowed_test_unit_classes() == frozenset(unit_modes.TestUnitClass(name) for name in allowed)

    def test_with_mode_keeps_the_units_keys(self):
        original = VerifyCacheConfig.model_validate({
            'units_rust': 'auto', 'units_gui': 'auto',
            'units_spot_check_share': 0.5, 'units_offline_recording': ['infra'],
        })

        pinned = original.with_mode('task', CacheMode.ON)

        assert (
            pinned.units_rust, pinned.units_infra, pinned.units_gui,
            pinned.units_spot_check_share, pinned.units_offline_recording,
        ) == (
            unit_modes.TestUnitSwitch.AUTO, unit_modes.TestUnitSwitch.OFF, unit_modes.TestUnitSwitch.AUTO,
            0.5, (unit_modes.TestUnitClass.INFRA,),
        )
        assert pinned.allowed_test_unit_classes() == original.allowed_test_unit_classes()

    def test_the_project_yaml_switches_one_class(self, tmp_path):
        config = load_config(_project(tmp_path, {'verify_cache': {'units_rust': 'auto'}}))

        assert config.verify_cache.allowed_test_unit_classes() == frozenset({unit_modes.TestUnitClass.RUST})
