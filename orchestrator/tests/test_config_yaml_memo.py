"""OrchestratorConfig's YAML layers come from shared.yaml_memo and stay exact across rewrites."""

from __future__ import annotations

import os
from pathlib import Path

import pytest
from shared.yaml_memo import parsed_yaml_cache_info

from orchestrator.config import OrchestratorConfig


@pytest.fixture
def project_yaml(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / 'project.yaml'
    path.write_text('max_per_module: 1\nmodule_overrides:\n  orchestrator: 2\n')
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(path))
    monkeypatch.delenv('ORCH_MAX_PER_MODULE', raising=False)
    monkeypatch.delenv('ORCH_MODULE_OVERRIDES', raising=False)
    return path


def test_a_second_construction_serves_both_yaml_layers_from_the_memo(project_yaml):
    OrchestratorConfig()
    hits_before = parsed_yaml_cache_info().hits

    OrchestratorConfig()

    assert parsed_yaml_cache_info().hits == hits_before + 2


def test_a_same_length_rewrite_with_the_old_timestamps_reaches_the_next_construction(
    project_yaml,
):
    assert OrchestratorConfig().max_per_module == 1
    stamp = os.stat(project_yaml)

    project_yaml.write_text(project_yaml.read_text().replace('max_per_module: 1', 'max_per_module: 2'))
    os.utime(project_yaml, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))

    assert os.stat(project_yaml).st_size == stamp.st_size
    assert OrchestratorConfig().max_per_module == 2


def test_mutating_one_config_does_not_leak_into_the_next(project_yaml):
    first = OrchestratorConfig()
    first.module_overrides['orchestrator'] = 9
    first.module_overrides['shared'] = 4

    assert OrchestratorConfig().module_overrides == {'orchestrator': 2}
