"""Verify's Node processes get a V8 heap ceiling above the default (esc-11756-1).

Every pyright type-check leg runs on node, and the orchestrator leg peaks at
node's ~4 GB default heap limit; on remote hosts it died of 'JavaScript heap
out of memory', which verify reported as a type error. The lever is
``NODE_OPTIONS`` in the top-level ``verify_env`` of
``dark-factory-orchestrator.yaml``. These tests load the committed config
through the real model.

On the gate (medium): the key reaches every role, every module and both
remote verify specs, and its value parses as a ``--max-old-space-size`` at or
above the floor. Off the gate (large, the cost-class-off-gate-orchestrator
offline-lane entry): a real ``node`` spawned under each role's resolved env
starts and reports a heap limit above the floor. Only that spawn proves node
accepts the whole value, so a NODE_OPTIONS that parses here but stops node
is caught after it lands, not before. Operator detail: OPERATIONS.md §10
Troubleshooting, the node-heap row.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess

import pytest
from _committed_verify_env import (
    VERIFY_ROLES,
    assert_top_level_verify_env_key_reaches_every_leg,
    load_committed_config,
    resolved_verify_env,
)

from orchestrator.config import OrchestratorConfig

pytestmark = pytest.mark.medium

NODE_OPTIONS_VAR = 'NODE_OPTIONS'

#: 1.5x node's 4096 MB old-space default (heap_size_limit 4144 MB), the limit
#: the leg died at.
MIN_VERIFY_NODE_HEAP_MB = 6144

#: Node accepts dashes or underscores in V8 flag names.
_MAX_OLD_SPACE_RE = re.compile(r'(?:^|\s)--max[-_]old[-_]space[-_]size=(\d+)(?=\s|$)')

_HEAP_LIMIT_SCRIPT = (
    "process.stdout.write(String(require('v8').getHeapStatistics().heap_size_limit))"
)


@pytest.fixture
def committed_config(monkeypatch: pytest.MonkeyPatch) -> OrchestratorConfig:
    return load_committed_config(monkeypatch)


@pytest.fixture
def node_options(committed_config: OrchestratorConfig) -> str:
    value = committed_config.verify_env.get(NODE_OPTIONS_VAR)
    assert value is not None, (
        f'{NODE_OPTIONS_VAR} is absent from the top-level verify_env of '
        f'dark-factory-orchestrator.yaml.'
    )
    return value


def test_node_options_reaches_every_verify_leg(
    committed_config: OrchestratorConfig, node_options: str,
):
    assert_top_level_verify_env_key_reaches_every_leg(
        committed_config, NODE_OPTIONS_VAR, node_options,
    )


def test_node_options_sets_max_old_space_at_or_above_floor(node_options: str):
    sizes = [int(m) for m in _MAX_OLD_SPACE_RE.findall(node_options)]
    assert sizes, (
        f'{NODE_OPTIONS_VAR}={node_options!r} carries no well-formed '
        f'--max-old-space-size=<MB>.'
    )
    # Node honours the last occurrence of a repeated V8 flag.
    assert sizes[-1] >= MIN_VERIFY_NODE_HEAP_MB, (
        f'{NODE_OPTIONS_VAR}={node_options!r} sets --max-old-space-size to '
        f'{sizes[-1]} MB, below the {MIN_VERIFY_NODE_HEAP_MB} MB floor.'
    )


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


# Spawning node is the large cost class (docs/test-cost-classes.md), so this
# runs on the cost-class-off-gate-orchestrator offline-lane entry; the checks
# above stay on the gate.
@pytest.mark.large
@pytest.mark.parametrize('role', VERIFY_ROLES)
def test_resolved_verify_env_raises_node_heap_for_every_role(
    committed_config: OrchestratorConfig, role,
):
    resolved = resolved_verify_env(committed_config, role)
    assert NODE_OPTIONS_VAR in resolved, (
        f'role={role!r}: {NODE_OPTIONS_VAR} is absent from the resolved verify env.'
    )
    # Drop any inherited value: verify runs this test with verify_env applied,
    # so an ambient NODE_OPTIONS would let a deleted yaml key pass vacuously.
    env = {k: v for k, v in os.environ.items() if k != NODE_OPTIONS_VAR} | resolved
    limit = _node_heap_limit_bytes(env)
    assert limit >= MIN_VERIFY_NODE_HEAP_MB * 2**20, (
        f'role={role!r}: node reports heap_size_limit {limit // 2**20} MB, below '
        f'the {MIN_VERIFY_NODE_HEAP_MB} MB floor. Raise --max-old-space-size in '
        f'the {NODE_OPTIONS_VAR} entry of dark-factory-orchestrator.yaml verify_env.'
    )
