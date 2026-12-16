"""How ``OrchestratorConfig`` resolves each role's MCP connect limit.

``OrchestratorConfig.mcp_connect_limit_ms(role)`` mirrors the dispatch env's
layering: a ``role_env_overrides`` entry, else ``env_overrides`` for the
``ENV_OVERRIDE_ROLES`` roles, else the code default.  A cross-check reads the
real ``TaskWorkflow._build_agent_env`` output so the two cannot drift.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _workflow_helpers import AgentStub, _build_workflow
from shared.task_metadata import KNOWN_ROLE_NAMES

from orchestrator.agents.roles import ARCHITECT, DEBUGGER, IMPLEMENTER, MERGER
from orchestrator.config import (
    ENV_OVERRIDE_ROLES,
    CpuGovernConfig,
    CpuPriorityConfig,
    OrchestratorConfig,
    SandboxConfig,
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
