"""The ``build_canon:`` config group (plans/canonical-build-path-shared-cache-prd.md C8).

Fixtures stay module-local, following test_config_defect_tests.py: a conftest.py
edit would widen the merge-time verify to the whole owning package.
"""

from __future__ import annotations

import pytest
import yaml
from pydantic import ValidationError

from orchestrator.build_canon_config import BuildCanonConfig
from orchestrator.config import (
    RELOADABLE_FIELDS,
    OrchestratorConfig,
    apply_reload,
    load_config,
)


@pytest.mark.usefixtures('code_default_config')
class TestDefaults:
    def test_bare_config_leaves_the_canonical_path_unset(self):
        group = OrchestratorConfig().build_canon
        assert group.root == ''
        assert group.shim_dir == ''
        assert group.expect_canon is False


class TestLoad:
    def test_project_yaml_stanza_loads_through(self, tmp_path):
        project_cfg = tmp_path / 'orchestrator.yaml'
        project_cfg.write_text(
            yaml.dump(
                {
                    'build_canon': {
                        'root': '/opt/reify-canon/ws',
                        'shim_dir': '/home/u/.local/share/reify-canon/bin',
                        'expect_canon': True,
                    }
                }
            )
        )
        group = load_config(project_cfg).build_canon
        assert group.root == '/opt/reify-canon/ws'
        assert group.shim_dir == '/home/u/.local/share/reify-canon/bin'
        assert group.expect_canon is True


class TestValidation:
    @pytest.mark.parametrize('field', ['root', 'shim_dir'])
    @pytest.mark.parametrize('value', ['opt/canon', 'ws'])
    def test_relative_path_is_refused_naming_field_and_value(self, field, value):
        with pytest.raises(ValidationError) as excinfo:
            BuildCanonConfig(**{field: value})
        message = str(excinfo.value)
        assert field in message
        assert value in message

    @pytest.mark.parametrize('field', ['root', 'shim_dir'])
    @pytest.mark.parametrize('value', ['', '/opt/reify-canon/ws'])
    def test_empty_or_absolute_is_accepted(self, field, value):
        assert getattr(BuildCanonConfig(**{field: value}), field) == value


class TestReloadTier:
    @pytest.mark.parametrize('leaf', list(BuildCanonConfig.model_fields))
    def test_every_leaf_is_green_tier(self, leaf):
        assert f'build_canon.{leaf}' in RELOADABLE_FIELDS

    @pytest.mark.usefixtures('code_default_config')
    def test_root_change_applies_live(self):
        live = OrchestratorConfig()
        fresh = OrchestratorConfig(build_canon=BuildCanonConfig(root='/opt/reify-canon/ws'))
        report = apply_reload(live, fresh)
        assert report['reloaded'] is True
        assert 'build_canon.root' in report['applied']
        assert 'build_canon.root' not in report['restart_required']
        assert live.build_canon.root == '/opt/reify-canon/ws'


@pytest.mark.usefixtures('code_default_config')
class TestHostLocal:
    def test_section_is_not_carried_in_verify_env(self):
        config = OrchestratorConfig(build_canon=BuildCanonConfig(root='/x'))
        assert '/x' not in config.verify_env.values()
