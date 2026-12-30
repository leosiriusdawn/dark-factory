"""How ``OrchestratorConfig`` resolves each role's MCP connect limit.

``OrchestratorConfig.mcp_connect_limit_ms(role)`` mirrors the dispatch env's
layering: a ``role_env_overrides`` entry, else ``env_overrides`` for the
``ENV_OVERRIDE_ROLES`` roles, else the code default.  A cross-check reads the
real ``TaskWorkflow._build_agent_env`` output so the two cannot drift.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from _workflow_helpers import AgentStub, _build_workflow
from shared.task_metadata import KNOWN_ROLE_NAMES

from orchestrator.agents.roles import ARCHITECT, DEBUGGER, IMPLEMENTER, MERGER
from orchestrator.config import (
    ENV_OVERRIDE_ROLES,
    CpuGovernConfig,
    CpuPriorityConfig,
    OrchestratorConfig,
    SandboxConfig,
    TimeoutsConfig,
    apply_reload,
    load_config,
)
from orchestrator.git_ops import GitOps
from orchestrator.mcp_connect_limit import (
    DEFAULT_MCP_CONNECT_LIMIT_MS,
    apply_mcp_startup_env,
)
from orchestrator.scheduler import TaskAssignment

pytestmark = pytest.mark.usefixtures('code_default_config')


def test_every_known_role_resolves_to_the_default_with_no_mcp_timeout():
    config = OrchestratorConfig(env_overrides={}, role_env_overrides={})
    for role in KNOWN_ROLE_NAMES:
        assert config.mcp_connect_limit_ms(role) == DEFAULT_MCP_CONNECT_LIMIT_MS, role


def test_a_role_env_overrides_entry_reaches_only_its_role():
    config = OrchestratorConfig(
        env_overrides={},
        role_env_overrides={'architect': {'MCP_TIMEOUT': '80000'}},
    )
    assert config.mcp_connect_limit_ms('architect') == 80000
    for role in KNOWN_ROLE_NAMES - {'architect'}:
        assert config.mcp_connect_limit_ms(role) == DEFAULT_MCP_CONNECT_LIMIT_MS, role


def test_env_overrides_reaches_only_the_env_override_roles():
    config = OrchestratorConfig(
        env_overrides={'MCP_TIMEOUT': '45000'}, role_env_overrides={},
    )
    assert {'implementer', 'debugger'} == ENV_OVERRIDE_ROLES
    assert config.mcp_connect_limit_ms('implementer') == 45000
    assert config.mcp_connect_limit_ms('debugger') == 45000
    for role in ('architect', 'merger', 'judge'):
        assert config.mcp_connect_limit_ms(role) == DEFAULT_MCP_CONNECT_LIMIT_MS, role


def test_role_env_overrides_wins_over_env_overrides():
    config = OrchestratorConfig(
        env_overrides={'MCP_TIMEOUT': '45000'},
        role_env_overrides={'implementer': {'MCP_TIMEOUT': '70000'}},
    )
    assert config.mcp_connect_limit_ms('implementer') == 70000
    assert config.mcp_connect_limit_ms('debugger') == 45000


@pytest.mark.asyncio
async def test_resolution_matches_the_real_dispatch_env(tmp_path: Path):
    config = OrchestratorConfig(
        project_root=tmp_path,
        sandbox=SandboxConfig(enabled=False),
        cpu_governance=CpuGovernConfig(enabled=False),
        cpu_priority=CpuPriorityConfig(enabled=False),
        env_overrides={'MCP_TIMEOUT': '45000'},
        role_env_overrides={
            'architect': {'MCP_TIMEOUT': '80000'},
            'debugger': {'MCP_TIMEOUT': '70000'},
        },
    )
    workflow, _ = _build_workflow(
        config,
        GitOps(config.git, tmp_path),
        TaskAssignment(task_id='42', task={'id': '42'}, modules=[]),
        AgentStub(),
    )
    for role in (ARCHITECT, IMPLEMENTER, DEBUGGER, MERGER):
        env = apply_mcp_startup_env(workflow._build_agent_env(role))
        assert env['MCP_TIMEOUT'] == str(config.mcp_connect_limit_ms(role.name)), role.name


# ---------------------------------------------------------------------------
# The load-time invariant: limit + margin <= timeouts.startup_grace_secs
# ---------------------------------------------------------------------------

_INVARIANT = 'mcp-connect-limit-below-startup-grace'


def _refusal(**fields) -> str:
    with pytest.raises(ValueError) as excinfo:
        OrchestratorConfig(**fields)
    return str(excinfo.value)


def test_code_defaults_are_accepted():
    OrchestratorConfig()


def test_hosted_sixty_second_architect_limit_at_the_default_grace_is_accepted():
    OrchestratorConfig(role_env_overrides={'architect': {'MCP_TIMEOUT': '60000'}})


def test_hosted_ninety_second_architect_limit_at_grace_450_is_accepted():
    OrchestratorConfig(
        role_env_overrides={'architect': {'MCP_TIMEOUT': '90000'}},
        timeouts=TimeoutsConfig(startup_grace_secs=450.0),
    )


def test_a_role_override_past_the_grace_is_refused():
    message = _refusal(role_env_overrides={'architect': {'MCP_TIMEOUT': '100000'}})
    for fragment in ('architect', '100000', '120', _INVARIANT):
        assert fragment in message, (fragment, message)


def test_the_default_limit_past_a_lowered_grace_is_refused_once_as_the_code_default():
    message = _refusal(timeouts=TimeoutsConfig(startup_grace_secs=80.0))
    fragment = f'code default: MCP_TIMEOUT={DEFAULT_MCP_CONNECT_LIMIT_MS} ms'
    assert fragment in message, (fragment, message)
    assert message.count('MCP_TIMEOUT=') == 1, message
    assert 'startup_grace_secs=80 s' in message
    for role in KNOWN_ROLE_NAMES:
        assert f'{role}:' not in message, (role, message)


def test_lowering_every_role_override_does_not_hide_the_code_default():
    # The steward and deep reviewer read no override map, so per-role entries
    # cannot bring them under a grace the code default breaks.
    message = _refusal(
        timeouts=TimeoutsConfig(startup_grace_secs=80.0),
        role_env_overrides={
            role: {'MCP_TIMEOUT': '30000'} for role in KNOWN_ROLE_NAMES
        },
    )
    assert f'code default: MCP_TIMEOUT={DEFAULT_MCP_CONNECT_LIMIT_MS} ms' in message
    assert "role_env_overrides['" not in message, message


def test_an_env_overrides_limit_past_the_grace_is_named_by_its_route():
    message = _refusal(env_overrides={'MCP_TIMEOUT': '100000'}, role_env_overrides={})
    fragment = 'env_overrides (read by debugger, implementer): MCP_TIMEOUT=100000 ms'
    assert fragment in message, (fragment, message)
    assert 'code default: MCP_TIMEOUT' not in message, message
    assert "role_env_overrides['" not in message, message


def test_an_env_overrides_limit_shadowed_for_both_its_roles_is_not_checked():
    OrchestratorConfig(
        env_overrides={'MCP_TIMEOUT': '100000'},
        role_env_overrides={
            'implementer': {'MCP_TIMEOUT': '60000'},
            'debugger': {'MCP_TIMEOUT': '60000'},
        },
    )


def test_an_env_overrides_limit_names_only_the_role_still_reading_it():
    message = _refusal(
        env_overrides={'MCP_TIMEOUT': '100000'},
        role_env_overrides={'implementer': {'MCP_TIMEOUT': '60000'}},
    )
    fragment = 'env_overrides (read by debugger): MCP_TIMEOUT=100000 ms'
    assert fragment in message, (fragment, message)


def test_a_retired_role_entry_is_not_checked():
    OrchestratorConfig(
        role_env_overrides={'module_tagger': {'MCP_TIMEOUT': '100000'}},
    )


def test_a_malformed_limit_is_refused_naming_its_route_and_value():
    message = _refusal(role_env_overrides={'judge': {'MCP_TIMEOUT': 'abc'}})
    assert "role_env_overrides['judge']" in message
    assert 'abc' in message


def test_load_config_refuses_a_yaml_limit_past_the_grace(tmp_path: Path):
    cfg = tmp_path / 'config.yaml'
    cfg.write_text(yaml.dump(
        {'role_env_overrides': {'architect': {'MCP_TIMEOUT': '100000'}}},
    ))
    with pytest.raises(ValueError) as excinfo:
        load_config(cfg)
    message = str(excinfo.value)
    for fragment in ('architect', '100000', '120'):
        assert fragment in message, (fragment, message)


def test_a_reload_lowering_the_grace_under_a_live_limit_is_refused():
    live = OrchestratorConfig(
        role_env_overrides={'architect': {'MCP_TIMEOUT': '90000'}},
        timeouts=TimeoutsConfig(startup_grace_secs=450.0),
    )
    fresh = OrchestratorConfig(timeouts=TimeoutsConfig(startup_grace_secs=100.0))

    report = apply_reload(live, fresh)

    assert report['reloaded'] is False
    assert 'architect' in report['error']
    assert '90000' in report['error']
    assert live.timeouts.startup_grace_secs == 450.0
