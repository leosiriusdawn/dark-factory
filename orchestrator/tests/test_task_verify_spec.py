"""Tests for the remote task-verify spec (``orchestrator.task_verify_spec``):
its shape and invariants, its strict wire codec, the workstation-side build
and the laptop-side apply.

PRD: plans/remote-task-leg-verify-prd.md §4.1, §5.1, §6 row 1.
"""

import dataclasses
import json
import operator
from pathlib import Path

import pytest

from orchestrator.config import MergeScreenConfig, ModuleConfig, OrchestratorConfig
from orchestrator.task_selector import TaskSelectorInput
from orchestrator.task_verify_spec import (
    CollapsedOverride,
    TaskVerifySpec,
    apply_task_verify_spec,
    build_task_verify_spec,
    collapsed_module_overrides,
    spec_from_dict,
    spec_to_dict,
    task_spec_from_json,
    task_spec_to_json,
)
from orchestrator.verify_selection import SelectorMode
from orchestrator.verify_spec_shared import VerifyCommand

_TIP = 'a' * 40
_SELECTOR_INPUT = TaskSelectorInput(
    mode=SelectorMode.LOG, graph_sha='g' * 40, registry_sha='r' * 64, wf_days=28,
    new_files=frozenset({'m/new.py'}), hot=frozenset({'m/tests/test_hot.py'}), fresh_modules=None,
    reachable=frozenset({'m/tests/test_reached.py'}), blanket={'n': 'uv.lock'},
)


def _spec(**overrides) -> TaskVerifySpec:
    fields = {
        'verify_commands': (
            VerifyCommand(prefix='m', test_command='t-m', lint_command='l-m', type_check_command='y-m'),
            VerifyCommand(prefix='n', test_command='t-n'),
        ),
        'global_verify_command': None,
        'task_files': (),
        'force_workspace': False,
        'verify_env': {'A': '1', 'B': '2'},
        'scope_cargo': False,
        'verify_cold_preprovision_command': '',
        'attempt_id': 3,
        'task_id': '6667',
        'tip_sha': _TIP,
    }
    return TaskVerifySpec(**{**fields, **overrides})


def _host_config(tmp_path: Path, **overrides) -> OrchestratorConfig:
    fields = {
        'project_root': tmp_path,
        'verify_env': {'HOST_ONLY': 'h', 'A': 'host'},
        'verify_cold_preprovision_command': 'host-prep',
        'scope_cargo': True,
        'test_command': 'host-test',
        'lint_command': 'host-lint',
        'type_check_command': 'host-type',
    }
    return OrchestratorConfig(**{**fields, **overrides})


class TestShape:
    def test_wire_keys_are_exactly_the_contract(self):
        assert set(spec_to_dict(_spec())) == {
            'verify_commands',
            'global_verify_command',
            'task_files',
            'force_workspace',
            'verify_env',
            'scope_cargo',
            'verify_cold_preprovision_command',
            'attempt_id',
            'task_id',
            'tip_sha',
            'verify_cache',
            'tests_only_selection',
            'merge_screen_manifest',
            'task_selector',
        }

    def test_tests_only_selection_defaults_to_off(self):
        assert _spec().tests_only_selection is SelectorMode.OFF

    def test_merge_screen_manifest_defaults_to_the_kill_switch(self):
        assert _spec().merge_screen_manifest is None

    def test_task_selector_defaults_to_none(self):
        assert _spec().task_selector is None

    def test_is_frozen(self):
        spec = _spec()

        pytest.raises(dataclasses.FrozenInstanceError, setattr, spec, 'attempt_id', 4)

    def test_verify_env_is_immutable(self):
        spec = _spec()

        pytest.raises(TypeError, operator.setitem, spec.verify_env, 'A', 'changed')

    def test_verify_env_is_a_copy(self):
        env = {'A': '1'}

        spec = _spec(verify_env=env)
        env['A'] = 'changed'

        assert dict(spec.verify_env) == {'A': '1'}


class TestInvariants:
    def test_task_files_none_is_rejected(self):
        with pytest.raises(TypeError, match='task_files'):
            _spec(task_files=None)

    def test_task_files_list_is_rejected(self):
        with pytest.raises(TypeError, match='task_files'):
            _spec(task_files=['a'])

    @pytest.mark.parametrize('tip_sha', ['abc', 'A' * 40, 'g' * 40])
    def test_tip_sha_must_be_full_lowercase_hex(self, tip_sha: str):
        with pytest.raises(ValueError, match=tip_sha):
            _spec(tip_sha=tip_sha)

    def test_full_hex_tip_sha_is_accepted(self):
        assert _spec(tip_sha='0123456789abcdef' * 2 + '01234567').tip_sha.startswith('0123')

    @pytest.mark.parametrize('value', [_SELECTOR_INPUT.to_dict(), 'log', SelectorMode.LOG])
    def test_a_task_selector_that_is_not_an_input_is_rejected_naming_it(self, value: object):
        with pytest.raises(TypeError, match='TaskVerifySpec.task_selector must be'):
            _spec(task_selector=value)

    @pytest.mark.parametrize('manifest', ['', '/etc/merge_screen.yaml', '../merge_screen.yaml'])
    def test_merge_screen_manifest_must_be_a_repo_relative_path(self, manifest: str):
        with pytest.raises(ValueError, match='TaskVerifySpec.merge_screen_manifest'):
            _spec(merge_screen_manifest=manifest)


class TestCodec:
    def test_round_trip_two_modules_with_env(self):
        spec = _spec()

        assert task_spec_from_json(task_spec_to_json(spec)) == spec

    def test_round_trip_global_command_and_task_files(self):
        spec = _spec(
            verify_commands=(),
            global_verify_command=VerifyCommand(prefix='', test_command='pytest'),
            task_files=('x.py',),
        )

        assert task_spec_from_json(task_spec_to_json(spec)) == spec

    def test_encoding_is_canonical(self):
        encoded = task_spec_to_json(_spec())

        assert task_spec_to_json(task_spec_from_json(encoded)) == encoded

    def test_extra_top_level_key_is_rejected(self):
        document = {**spec_to_dict(_spec()), 'role': 'task'}

        with pytest.raises(TypeError, match='role'):
            spec_from_dict(document)

    def test_missing_key_is_rejected(self):
        document = spec_to_dict(_spec())
        del document['scope_cargo']

        with pytest.raises(TypeError, match='scope_cargo'):
            spec_from_dict(document)

    def test_round_trip_preserves_the_tests_only_selection_mode(self):
        spec = _spec(tests_only_selection=SelectorMode.LOG)

        assert spec_to_dict(spec)['tests_only_selection'] == 'log'
        assert task_spec_from_json(task_spec_to_json(spec)) == spec

    def test_a_document_missing_tests_only_selection_is_rejected(self):
        document = spec_to_dict(_spec())
        del document['tests_only_selection']

        with pytest.raises(TypeError, match='tests_only_selection'):
            spec_from_dict(document)

    @pytest.mark.parametrize('manifest', ['scripts/merge_screen.yaml', None])
    def test_round_trip_preserves_the_merge_screen_manifest(self, manifest: str | None):
        spec = _spec(merge_screen_manifest=manifest)

        assert spec_to_dict(spec)['merge_screen_manifest'] == manifest
        assert task_spec_from_json(task_spec_to_json(spec)) == spec

    def test_a_document_missing_merge_screen_manifest_is_rejected(self):
        document = spec_to_dict(_spec())
        del document['merge_screen_manifest']

        with pytest.raises(TypeError, match='merge_screen_manifest'):
            spec_from_dict(document)

    def test_round_trip_preserves_the_task_selector_input(self):
        spec = _spec(task_selector=_SELECTOR_INPUT)

        assert spec_to_dict(spec)['task_selector'] == _SELECTOR_INPUT.to_dict()
        assert task_spec_from_json(task_spec_to_json(spec)) == spec

    def test_no_task_selector_is_carried_as_null(self):
        spec = _spec()

        assert spec_to_dict(spec)['task_selector'] is None
        assert task_spec_from_json(task_spec_to_json(spec)) == spec

    def test_a_document_missing_task_selector_is_rejected(self):
        document = spec_to_dict(_spec())
        del document['task_selector']

        with pytest.raises(TypeError, match='task_selector'):
            spec_from_dict(document)

    def test_an_extra_key_in_the_task_selector_is_rejected(self):
        document = spec_to_dict(_spec(task_selector=_SELECTOR_INPUT))
        document['task_selector'] = {**document['task_selector'], 'would_skip': []}

        with pytest.raises(TypeError, match='TaskSelectorInput.*would_skip'):
            spec_from_dict(document)

    def test_extra_key_in_a_verify_command_is_rejected(self):
        document = spec_to_dict(_spec())
        document['verify_commands'][0]['timeout_secs'] = 5

        with pytest.raises(TypeError, match='timeout_secs'):
            spec_from_dict(document)

    def test_json_list_document_is_a_type_error(self):
        with pytest.raises(TypeError):
            task_spec_from_json(json.dumps([1, 2]))

    @pytest.mark.parametrize(('field', 'wire_value'), [
        ('force_workspace', 1),
        ('scope_cargo', 'false'),
        ('verify_env', {'A': 1}),
        ('verify_env', None),
        ('verify_cold_preprovision_command', None),
        ('attempt_id', '3'),
        ('task_id', 6667),
        ('tip_sha', None),
        ('tests_only_selection', 'maybe'),
        ('tests_only_selection', True),
        ('tests_only_selection', None),
        ('merge_screen_manifest', 5),
        ('merge_screen_manifest', ['scripts/merge_screen.yaml']),
        ('task_selector', 'log'),
        ('task_selector', ['log']),
    ])
    def test_mistyped_field_is_rejected_naming_it(self, field: str, wire_value: object):
        document = {**spec_to_dict(_spec()), field: wire_value}

        with pytest.raises(TypeError, match=f'TaskVerifySpec.{field} must be'):
            spec_from_dict(document)


class TestBuild:
    def _modules(self) -> list[ModuleConfig]:
        return [
            ModuleConfig(prefix='m', test_command='t-m', lint_command='l-m', type_check_command='y-m'),
            ModuleConfig(prefix='n', test_command='t-n', lock_depth=2),
        ]

    def test_projects_config_and_modules(self, tmp_path: Path):
        config = _host_config(tmp_path, scope_cargo=False, verify_cold_preprovision_command='prep')

        spec = build_task_verify_spec(
            config, self._modules(), ['f.py'],
            force_workspace=False, attempt_id=3, task_id='6667', tip_sha='b' * 40,
        )

        assert spec.verify_commands == (
            VerifyCommand(prefix='m', test_command='t-m', lint_command='l-m', type_check_command='y-m'),
            VerifyCommand(prefix='n', test_command='t-n'),
        )
        assert spec.task_files == ('f.py',)
        assert dict(spec.verify_env) == config.effective_verify_env
        assert spec.scope_cargo is False
        assert spec.verify_cold_preprovision_command == 'prep'
        assert (spec.force_workspace, spec.attempt_id, spec.task_id, spec.tip_sha) == (
            False, 3, '6667', 'b' * 40,
        )

    def test_copies_the_tests_only_selection_mode(self, tmp_path: Path):
        config = _host_config(tmp_path, verify_task_tests_only_selection='log')

        spec = build_task_verify_spec(
            config, self._modules(), ['f.py'],
            force_workspace=False, attempt_id=3, task_id='6667', tip_sha='b' * 40,
        )

        assert spec.tests_only_selection is SelectorMode.LOG

    @pytest.mark.parametrize('manifest', ['scripts/merge_screen.yaml', None])
    def test_copies_the_merge_screen_manifest(self, tmp_path: Path, manifest: str | None):
        config = _host_config(tmp_path, merge_screen=MergeScreenConfig(manifest=manifest))

        spec = build_task_verify_spec(
            config, self._modules(), ['f.py'],
            force_workspace=False, attempt_id=3, task_id='6667', tip_sha='b' * 40,
        )

        assert spec.merge_screen_manifest == manifest

    def test_carries_the_task_selector_input_it_is_given(self, tmp_path: Path):
        spec = build_task_verify_spec(
            _host_config(tmp_path), self._modules(), ['f.py'],
            force_workspace=False, attempt_id=3, task_id='6667', tip_sha='b' * 40, task_selector=_SELECTOR_INPUT,
        )

        assert spec.task_selector == _SELECTOR_INPUT

    def test_carries_no_task_selector_by_default(self, tmp_path: Path):
        spec = build_task_verify_spec(
            _host_config(tmp_path), self._modules(), ['f.py'],
            force_workspace=False, attempt_id=3, task_id='6667', tip_sha='b' * 40,
        )

        assert spec.task_selector is None

    def test_zero_modules_ship_the_global_command(self, tmp_path: Path):
        spec = build_task_verify_spec(
            _host_config(tmp_path), [], [],
            force_workspace=True, attempt_id=1, task_id='6667', tip_sha=_TIP,
        )

        assert spec.global_verify_command == VerifyCommand(
            prefix='', test_command='host-test', lint_command='host-lint',
            type_check_command='host-type',
        )

    def test_modules_ship_no_global_command(self, tmp_path: Path):
        spec = build_task_verify_spec(
            _host_config(tmp_path), self._modules(), [],
            force_workspace=False, attempt_id=1, task_id='6667', tip_sha=_TIP,
        )

        assert spec.global_verify_command is None

    def test_collapsed_module_overrides_names_each_one(self):
        modules = [
            ModuleConfig(prefix='m', verify_env={'X': '1'}),
            ModuleConfig(prefix='n', scope_cargo=False),
            ModuleConfig(prefix='o'),
        ]

        assert collapsed_module_overrides(modules) == (
            CollapsedOverride('m', 'verify_env'),
            CollapsedOverride('n', 'scope_cargo'),
        )

    def test_build_refuses_a_collapsed_override(self, tmp_path: Path):
        modules = [ModuleConfig(prefix='odd/module', verify_env={'X': '1'})]

        with pytest.raises(ValueError, match='odd/module') as excinfo:
            build_task_verify_spec(
                _host_config(tmp_path), modules, [],
                force_workspace=False, attempt_id=1, task_id='6667', tip_sha=_TIP,
            )

        assert 'verify_env' in str(excinfo.value)


class TestApply:
    def test_spec_env_wins_and_host_only_keys_survive(self, tmp_path: Path):
        config = _host_config(tmp_path)

        applied, _ = apply_task_verify_spec(config, _spec())

        assert applied.verify_env == {**config.effective_verify_env, 'A': '1', 'B': '2'}
        assert applied.verify_env['HOST_ONLY'] == 'h'

    def test_non_empty_spec_preprovision_replaces_the_hosts(self, tmp_path: Path):
        applied, _ = apply_task_verify_spec(
            _host_config(tmp_path), _spec(verify_cold_preprovision_command='spec-prep'),
        )

        assert applied.verify_cold_preprovision_command == 'spec-prep'

    def test_empty_spec_preprovision_keeps_the_hosts(self, tmp_path: Path):
        applied, _ = apply_task_verify_spec(
            _host_config(tmp_path), _spec(verify_cold_preprovision_command=''),
        )

        assert applied.verify_cold_preprovision_command == 'host-prep'

    def test_scope_cargo_comes_from_the_spec(self, tmp_path: Path):
        applied, _ = apply_task_verify_spec(_host_config(tmp_path, scope_cargo=True), _spec(scope_cargo=False))

        assert applied.scope_cargo is False

    def test_tests_only_selection_comes_from_the_spec(self, tmp_path: Path):
        applied, _ = apply_task_verify_spec(
            _host_config(tmp_path, verify_task_tests_only_selection='on'),
            _spec(tests_only_selection=SelectorMode.OFF),
        )

        assert applied.verify_task_tests_only_selection is SelectorMode.OFF

    def test_the_dispatchers_manifest_replaces_a_host_without_one(self, tmp_path: Path):
        applied, _ = apply_task_verify_spec(
            _host_config(tmp_path, merge_screen=MergeScreenConfig()),
            _spec(merge_screen_manifest='scripts/merge_screen.yaml'),
        )

        assert applied.merge_screen.manifest == 'scripts/merge_screen.yaml'

    def test_the_dispatchers_kill_switch_replaces_a_hosts_manifest(self, tmp_path: Path):
        applied, _ = apply_task_verify_spec(
            _host_config(tmp_path, merge_screen=MergeScreenConfig(manifest='scripts/merge_screen.yaml')),
            _spec(merge_screen_manifest=None),
        )

        assert applied.merge_screen.manifest is None

    def test_the_hosts_merge_lane_screen_leaves_survive(self, tmp_path: Path):
        host_screen = MergeScreenConfig(timeout_secs=42.0, chain_timeout_secs=7.0, error_streak_alarm=9)
        host_leaves = host_screen.model_dump(exclude={'manifest'})
        default_leaves = MergeScreenConfig().model_dump(exclude={'manifest'})
        assert all(host_leaves[leaf] != default_leaves[leaf] for leaf in default_leaves), host_leaves

        applied, _ = apply_task_verify_spec(
            _host_config(tmp_path, merge_screen=host_screen),
            _spec(merge_screen_manifest='scripts/merge_screen.yaml'),
        )

        assert applied.merge_screen.model_dump(exclude={'manifest'}) == host_leaves

    def test_global_command_is_applied_when_set(self, tmp_path: Path):
        spec = _spec(
            verify_commands=(),
            global_verify_command=VerifyCommand(
                prefix='', test_command='spec-test', lint_command='spec-lint',
                type_check_command='spec-type',
            ),
        )

        applied, _ = apply_task_verify_spec(_host_config(tmp_path), spec)

        assert (applied.test_command, applied.lint_command, applied.type_check_command) == (
            'spec-test', 'spec-lint', 'spec-type',
        )

    def test_host_commands_kept_without_a_global_command(self, tmp_path: Path):
        applied, _ = apply_task_verify_spec(_host_config(tmp_path), _spec())

        assert (applied.test_command, applied.lint_command, applied.type_check_command) == (
            'host-test', 'host-lint', 'host-type',
        )

    def test_modules_are_rebuilt_host_shaped_and_installed(self, tmp_path: Path):
        config = _host_config(tmp_path)
        config._module_configs = {'host/only': ModuleConfig(prefix='host/only')}

        applied, modules = apply_task_verify_spec(config, _spec())

        assert [
            (mc.prefix, mc.test_command, mc.lint_command, mc.type_check_command)
            for mc in modules
        ] == [('m', 't-m', 'l-m', 'y-m'), ('n', 't-n', None, None)]
        assert all(mc.verify_env is None for mc in modules)
        assert all(mc.verify_cold_command_timeout_secs is None for mc in modules)
        assert applied.module_configs_or_empty == {mc.prefix: mc for mc in modules}

    def test_zero_modules_install_an_empty_registry(self, tmp_path: Path):
        config = _host_config(tmp_path)
        config._module_configs = {'host/only': ModuleConfig(prefix='host/only')}

        applied, modules = apply_task_verify_spec(config, _spec(verify_commands=()))

        assert modules == []
        assert applied.module_configs_or_empty == {}

    def test_caller_config_is_not_mutated(self, tmp_path: Path):
        config = _host_config(tmp_path)
        config._module_configs = {'host/only': ModuleConfig(prefix='host/only')}
        original_env = dict(config.verify_env)
        original_registry = config.module_configs_or_empty

        apply_task_verify_spec(config, _spec())

        assert config.verify_env == original_env
        assert config.module_configs_or_empty is original_registry
        assert original_registry == {'host/only': ModuleConfig(prefix='host/only')}
        assert config.verify_cold_preprovision_command == 'host-prep'

    def test_caller_merge_screen_is_not_mutated(self, tmp_path: Path):
        config = _host_config(tmp_path, merge_screen=MergeScreenConfig())

        apply_task_verify_spec(config, _spec(merge_screen_manifest='scripts/merge_screen.yaml'))

        assert config.merge_screen.manifest is None


class TestTheNeverCacheFlagRidesTheSpec:
    _NEVER = ModuleConfig(prefix='m', test_command='t', verify_cache='never')

    def _spec(self, tmp_path: Path) -> TaskVerifySpec:
        return build_task_verify_spec(
            _host_config(tmp_path), [self._NEVER], [],
            force_workspace=False, attempt_id=1, task_id='9123', tip_sha=_TIP,
        )

    def test_it_is_carried_not_collapsed(self):
        assert collapsed_module_overrides([self._NEVER]) == ()

    def test_the_built_spec_carries_it_and_round_trips(self, tmp_path: Path):
        spec = self._spec(tmp_path)

        assert [vc.verify_cache for vc in spec.verify_commands] == ['never']
        assert task_spec_from_json(task_spec_to_json(spec)) == spec

    def test_the_applied_modules_carry_it(self, tmp_path: Path):
        _, modules = apply_task_verify_spec(_host_config(tmp_path), self._spec(tmp_path))

        assert [mc.verify_cache for mc in modules] == ['never']

    def test_a_command_without_it_is_rejected_naming_the_key(self, tmp_path: Path):
        document = spec_to_dict(self._spec(tmp_path))
        del document['verify_commands'][0]['verify_cache']

        with pytest.raises(TypeError, match='verify_cache'):
            spec_from_dict(document)
