"""This repo's committed ``dark-factory-orchestrator.yaml`` and the verify env it resolves.

One home for the policy "a top-level ``verify_env`` key reaches every verify
leg": every role's resolved env, every discovered module config without being
shadowed, and both remote verify specs (task and merge). Tests that pin a
top-level ``verify_env`` key call
``assert_top_level_verify_env_key_reaches_every_leg`` rather than restating
those checks, and this is the one place they touch the private resolver and
the module discovery.
"""

from __future__ import annotations

from pathlib import Path
from typing import Literal

import pytest

from orchestrator.config import OrchestratorConfig, discover_module_configs
from orchestrator.task_verify_spec import build_task_verify_spec
from orchestrator.verify import _resolve_verify_env
from orchestrator.verify_runner import build_merge_verify_spec

REPO_ROOT = Path(__file__).resolve().parents[2]
COMMITTED_CONFIG_PATH = REPO_ROOT / 'dark-factory-orchestrator.yaml'

VerifyRole = Literal['merge', 'task', 'background']

#: Every role ``_resolve_verify_env`` can be asked for.
VERIFY_ROLES: tuple[VerifyRole, ...] = ('merge', 'task', 'background')


def load_committed_config(monkeypatch: pytest.MonkeyPatch) -> OrchestratorConfig:
    """Load the committed yaml the way a running orchestrator does.

    The yaml settings source reads ``ORCH_CONFIG_PATH`` at construction, and
    monkeypatch restores the ambient binding afterwards.
    """
    assert COMMITTED_CONFIG_PATH.is_file(), f'{COMMITTED_CONFIG_PATH} is missing.'
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(COMMITTED_CONFIG_PATH))
    return OrchestratorConfig()


def resolved_verify_env(config: OrchestratorConfig, role: VerifyRole) -> dict[str, str]:
    """The env a local verify leg of ``role`` receives, with no module override."""
    return _resolve_verify_env(config, None, role=role)


def assert_top_level_verify_env_key_reaches_every_leg(
    config: OrchestratorConfig, var: str, expected: str,
) -> None:
    """Fail unless ``var=expected`` reaches every local role, module and remote spec."""
    assert config.verify_env.get(var) == expected, (
        f'The top-level verify_env carries {var}={config.verify_env.get(var)!r}, '
        f'expected {expected!r}.'
    )
    wrong_roles = {
        role: got for role in VERIFY_ROLES
        if (got := resolved_verify_env(config, role).get(var)) != expected
    }
    assert not wrong_roles, (
        f'These verify roles resolve {var} away from {expected!r}: {wrong_roles}.'
    )

    modules = discover_module_configs(REPO_ROOT)
    assert modules, f'No module configs discovered under {REPO_ROOT}.'
    shadowed = {
        prefix: got for prefix, mc in modules.items()
        if (got := _resolve_verify_env(config, mc).get(var)) != expected
    }
    assert not shadowed, (
        f'These module configs resolve {var} away from the top-level '
        f'{expected!r}: {shadowed}. A module-level verify_env replaces the '
        f'top-level keys it redeclares.'
    )

    task_spec = build_task_verify_spec(
        config, list(modules.values()), (),
        force_workspace=False, attempt_id=1, task_id='0', tip_sha='0' * 40,
    )
    merge_spec = build_merge_verify_spec(config, list(modules.values()), None)
    for name, spec in (('task', task_spec), ('merge', merge_spec)):
        assert spec.verify_env.get(var) == expected, (
            f'The remote {name} verify spec carries '
            f'{var}={spec.verify_env.get(var)!r}, expected {expected!r}.'
        )
