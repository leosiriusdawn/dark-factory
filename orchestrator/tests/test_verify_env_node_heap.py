"""Verify's Node processes get a V8 heap ceiling above the default (esc-11756-1).

Every pyright type-check leg runs on node, and the orchestrator leg peaks at
node's ~4 GB default heap limit; on remote hosts it died of 'JavaScript heap
out of memory', which verify reported as a type error. The lever is
``NODE_OPTIONS`` in the top-level ``verify_env`` of
``dark-factory-orchestrator.yaml``. These tests load the committed config
through the real model, spawn a real ``node`` under the resolved verify env
for every role, and check that no module config shadows the key and that both
remote verify specs carry it. Operator detail: OPERATIONS.md §10
Troubleshooting, the node-heap row.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path
from typing import Literal

import pytest
from _dark_factory_routing import load_dark_factory_config

from orchestrator.config import OrchestratorConfig, _discover_module_configs
from orchestrator.task_verify_spec import build_task_verify_spec
from orchestrator.verify import _resolve_verify_env
from orchestrator.verify_runner import build_merge_verify_spec

pytestmark = pytest.mark.medium

REPO_ROOT = Path(__file__).resolve().parents[2]

NODE_OPTIONS_VAR = 'NODE_OPTIONS'

#: The leg died at last GC 3967 MB of a 4144 MB default limit; this is 1.5x that default.
MIN_VERIFY_NODE_HEAP_MB = 6144

_ROLES: tuple[Literal['merge', 'task', 'background'], ...] = (
    'merge', 'task', 'background',
)

_HEAP_LIMIT_SCRIPT = (
    "process.stdout.write(String(require('v8').getHeapStatistics().heap_size_limit))"
)


@pytest.fixture
def committed_config(monkeypatch: pytest.MonkeyPatch) -> OrchestratorConfig:
    return load_dark_factory_config(monkeypatch)


def _node_heap_limit_bytes(env: dict[str, str]) -> int:
    node = shutil.which('node')
    assert node is not None, (
        'node is not on PATH. It is a required verify-toolchain binary: every '
        'pyright type-check leg runs on it.'
    )
    proc = subprocess.run(
        [node, '-e', _HEAP_LIMIT_SCRIPT],
        env=env, capture_output=True, text=True,
    )
    assert proc.returncode == 0, (
        f'node exited {proc.returncode} under the resolved verify env '
        f'(NODE_OPTIONS={env.get(NODE_OPTIONS_VAR)!r}); a malformed NODE_OPTIONS '
        f'stops every node process verify spawns. stderr: {proc.stderr}'
    )
    return int(proc.stdout)


def _resolved_with_node_options(
    config: OrchestratorConfig, role: Literal['merge', 'task', 'background'],
) -> dict[str, str]:
    resolved = _resolve_verify_env(config, None, role=role)
    assert NODE_OPTIONS_VAR in resolved, (
        f'role={role!r}: {NODE_OPTIONS_VAR} is absent from the resolved verify '
        f'env; add it to the top-level verify_env of dark-factory-orchestrator.yaml.'
    )
    return resolved


@pytest.mark.parametrize('role', _ROLES)
def test_resolved_verify_env_carries_node_options_for_every_role(
    committed_config: OrchestratorConfig, role,
):
    _resolved_with_node_options(committed_config, role)


# Spawning node is the large cost class (docs/test-cost-classes.md), so this
# runs on the cost-class-off-gate-orchestrator offline-lane entry; the presence
# checks above and below stay on the gate.
@pytest.mark.large
@pytest.mark.parametrize('role', _ROLES)
def test_resolved_verify_env_raises_node_heap_for_every_role(
    committed_config: OrchestratorConfig, role,
):
    resolved = _resolved_with_node_options(committed_config, role)
    # Drop any inherited value: verify runs this test with verify_env applied,
    # so an ambient NODE_OPTIONS would let a deleted yaml key pass vacuously.
    env = {k: v for k, v in os.environ.items() if k != NODE_OPTIONS_VAR} | resolved
    limit = _node_heap_limit_bytes(env)
    assert limit >= MIN_VERIFY_NODE_HEAP_MB * 2**20, (
        f'role={role!r}: node reports heap_size_limit {limit // 2**20} MB, below '
        f'the {MIN_VERIFY_NODE_HEAP_MB} MB floor. Raise --max-old-space-size in '
        f'the {NODE_OPTIONS_VAR} entry of dark-factory-orchestrator.yaml verify_env.'
    )


def test_no_module_config_shadows_node_options(committed_config: OrchestratorConfig):
    modules = _discover_module_configs(REPO_ROOT)
    assert modules, f'No module configs discovered under {REPO_ROOT}.'
    expected = (committed_config.verify_env or {}).get(NODE_OPTIONS_VAR)
    assert expected is not None, (
        f'{NODE_OPTIONS_VAR} is absent from the top-level verify_env of '
        f'dark-factory-orchestrator.yaml.'
    )
    shadowed = {
        prefix: resolved
        for prefix, mc in modules.items()
        if (resolved := _resolve_verify_env(committed_config, mc).get(NODE_OPTIONS_VAR))
        != expected
    }
    assert not shadowed, (
        f'These module configs resolve {NODE_OPTIONS_VAR} away from the top-level '
        f'{expected!r}: {shadowed}.'
    )


def test_remote_verify_specs_carry_node_options(committed_config: OrchestratorConfig):
    modules = list(_discover_module_configs(REPO_ROOT).values())
    expected = (committed_config.verify_env or {}).get(NODE_OPTIONS_VAR)
    assert expected is not None, (
        f'{NODE_OPTIONS_VAR} is absent from the top-level verify_env of '
        f'dark-factory-orchestrator.yaml.'
    )
    task_spec = build_task_verify_spec(
        committed_config, modules, (),
        force_workspace=False, attempt_id=1, task_id='14111', tip_sha='0' * 40,
    )
    merge_spec = build_merge_verify_spec(committed_config, modules, None)
    assert task_spec.verify_env.get(NODE_OPTIONS_VAR) == expected, (
        f'The remote task verify spec carries '
        f'{NODE_OPTIONS_VAR}={task_spec.verify_env.get(NODE_OPTIONS_VAR)!r}, '
        f'expected {expected!r}.'
    )
    assert merge_spec.verify_env.get(NODE_OPTIONS_VAR) == expected, (
        f'The remote merge verify spec carries '
        f'{NODE_OPTIONS_VAR}={merge_spec.verify_env.get(NODE_OPTIONS_VAR)!r}, '
        f'expected {expected!r}.'
    )
