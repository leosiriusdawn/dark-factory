"""The ``narrow_merge_gate`` config section: its defaults, project-YAML path, strictness and hot reload (task 5411)."""
from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from orchestrator.config import (
    RELOADABLE_FIELDS,
    OrchestratorConfig,
    apply_reload,
    load_config,
)
from orchestrator.narrow_gate_config import (
    NarrowCommandSet,
    NarrowGlobalCommands,
    NarrowMergeGateConfig,
)


def _project_yaml(tmp_path: Path, narrow_merge_gate: dict[str, object]) -> Path:
    path = tmp_path / 'dark-factory-orchestrator.yaml'
    path.write_text(yaml.safe_dump({'project_root': str(tmp_path), 'narrow_merge_gate': narrow_merge_gate}))
    return path


class TestDefaults:

    def test_the_gate_is_off_with_no_docs_paths(self) -> None:
        gate = NarrowMergeGateConfig()

        assert (gate.enabled, gate.docs_paths) == (False, [])

    @pytest.mark.usefixtures('code_default_config')
    def test_a_bare_orchestrator_config_carries_the_gate_off(self, tmp_path: Path) -> None:
        config = OrchestratorConfig(project_root=tmp_path)

        assert config.narrow_merge_gate.enabled is False
        assert config.narrow_merge_gate.docs_paths == []

    def test_the_docs_class_reverify_is_off(self) -> None:
        assert NarrowMergeGateConfig().reverify_docs_delta is False

    @pytest.mark.usefixtures('code_default_config')
    def test_a_bare_orchestrator_config_carries_the_docs_class_reverify_off(self, tmp_path: Path) -> None:
        assert OrchestratorConfig(project_root=tmp_path).narrow_merge_gate.reverify_docs_delta is False

    def test_the_global_commands_are_empty(self) -> None:
        commands = NarrowMergeGateConfig().global_commands

        for command_set in (commands.docs, commands.comments):
            assert (command_set.test_command, command_set.lint_command, command_set.type_check_command) == (
                None, None, None,
            )


class TestInProjectYaml:

    def test_project_yaml_loads_through(self, tmp_path: Path) -> None:
        path = _project_yaml(tmp_path, {'enabled': True, 'docs_paths': ['*.md', 'docs/**']})

        gate = load_config(path).narrow_merge_gate

        assert (gate.enabled, gate.docs_paths) == (True, ['*.md', 'docs/**'])

    def test_the_docs_class_reverify_loads_through(self, tmp_path: Path) -> None:
        path = _project_yaml(tmp_path, {'enabled': True, 'reverify_docs_delta': True, 'docs_paths': ['docs/**']})

        gate = load_config(path).narrow_merge_gate

        assert (gate.enabled, gate.reverify_docs_delta, gate.docs_paths) == (True, True, ['docs/**'])

    def test_the_global_commands_load_through(self, tmp_path: Path) -> None:
        path = _project_yaml(tmp_path, {'global_commands': {
            'docs': {'test_command': 'a'},
            'comments': {'lint_command': 'cargo clippy --workspace'},
        }})

        commands = load_config(path).narrow_merge_gate.global_commands

        assert commands.docs == NarrowCommandSet(test_command='a')
        assert commands.comments == NarrowCommandSet(lint_command='cargo clippy --workspace')

    @pytest.mark.parametrize(('global_commands', 'unknown'), [
        ({'doc': {}}, 'doc'),
        ({'comments': {'clippy_command': 'cargo clippy'}}, 'clippy_command'),
    ])
    def test_an_unknown_key_in_the_global_commands_is_rejected(
        self, global_commands: dict[str, object], unknown: str,
    ) -> None:
        with pytest.raises(ValidationError, match=unknown):
            NarrowMergeGateConfig.model_validate({'global_commands': global_commands})

    def test_an_unknown_key_is_rejected(self) -> None:
        with pytest.raises(ValidationError, match='docs_path'):
            NarrowMergeGateConfig.model_validate({'enabled': True, 'docs_path': ['*.md']})

    def test_an_unknown_key_in_the_project_yaml_is_rejected(self, tmp_path: Path) -> None:
        path = _project_yaml(tmp_path, {'enabeld': True})

        with pytest.raises(ValidationError, match='enabeld'):
            load_config(path)


class TestHotReload:

    def test_every_leaf_is_hot(self) -> None:
        assert {'narrow_merge_gate.enabled', 'narrow_merge_gate.docs_paths'} <= RELOADABLE_FIELDS

    @pytest.mark.usefixtures('code_default_config')
    def test_a_reload_turns_the_held_gate_on_in_place(self) -> None:
        live = OrchestratorConfig()
        fresh = OrchestratorConfig(narrow_merge_gate=NarrowMergeGateConfig(enabled=True))
        held = live.narrow_merge_gate

        report = apply_reload(live, fresh)

        assert 'narrow_merge_gate.enabled' in report['applied']
        assert 'narrow_merge_gate.enabled' not in report['restart_required']
        assert live.narrow_merge_gate is held
        assert held.enabled is True

    @pytest.mark.usefixtures('code_default_config')
    def test_a_reload_turns_the_held_docs_class_reverify_on_in_place(self) -> None:
        live = OrchestratorConfig()
        fresh = OrchestratorConfig(narrow_merge_gate=NarrowMergeGateConfig(reverify_docs_delta=True))
        held = live.narrow_merge_gate

        report = apply_reload(live, fresh)

        assert 'narrow_merge_gate.reverify_docs_delta' in RELOADABLE_FIELDS
        assert 'narrow_merge_gate.reverify_docs_delta' in report['applied']
        assert 'narrow_merge_gate.reverify_docs_delta' not in report['restart_required']
        assert live.narrow_merge_gate is held
        assert held.reverify_docs_delta is True

    @pytest.mark.usefixtures('code_default_config')
    def test_a_reload_sets_the_held_global_commands_in_place(self) -> None:
        live = OrchestratorConfig()
        commands = NarrowGlobalCommands(docs=NarrowCommandSet(test_command='./scripts/check-docs.sh'))
        fresh = OrchestratorConfig(narrow_merge_gate=NarrowMergeGateConfig(global_commands=commands))
        held = live.narrow_merge_gate

        report = apply_reload(live, fresh)

        assert 'narrow_merge_gate.global_commands' in RELOADABLE_FIELDS
        assert 'narrow_merge_gate.global_commands' in report['applied']
        assert 'narrow_merge_gate.global_commands' not in report['restart_required']
        assert live.narrow_merge_gate is held
        assert held.global_commands == commands
