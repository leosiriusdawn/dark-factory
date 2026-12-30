"""Which agent sessions get the lane's reify-debug port.

Reify templates the reify-debug URL in a lane's .mcp.json on
``${REIFY_DEBUG_PORT:-3939}`` (reify task 12230), so any session that loads
that file and lacks the variable reaches the shared :3939 instead of its own
lane's port. A TaskWorkflow therefore exports the lane's port to every role.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _workflow_helpers import AgentStub, _build_workflow

from orchestrator.agents.roles import (
    ARCHITECT,
    DEBUGGER,
    IMPLEMENTER,
    JUDGE,
    MERGER,
    REVIEWER_COMPREHENSIVE,
    SIMPLE_TASK,
    AgentRole,
)
from orchestrator.config import (
    CpuGovernConfig,
    CpuPriorityConfig,
    OrchestratorConfig,
    SandboxConfig,
)
from orchestrator.git_ops import GitOps
from orchestrator.scheduler import TaskAssignment
from orchestrator.workflow import TaskWorkflow

_LANE_PORT = 39411

_ROLES = [ARCHITECT, IMPLEMENTER, DEBUGGER, MERGER, JUDGE, REVIEWER_COMPREHENSIVE, SIMPLE_TASK]
_ROLE_IDS = [role.name for role in _ROLES]


async def _workflow(tmp_path: Path, **overrides) -> TaskWorkflow:
    config = OrchestratorConfig(
        project_root=tmp_path,
        sandbox=SandboxConfig(enabled=False),
        cpu_governance=CpuGovernConfig(enabled=False),
        cpu_priority=CpuPriorityConfig(enabled=False),
        role_env_overrides={},
        **overrides,
    )
    workflow, _ = _build_workflow(
        config,
        GitOps(config.git, tmp_path),
        TaskAssignment(task_id='42', task={'id': '42'}, modules=[]),
        AgentStub(),
    )
    return workflow


def _env_with_lane_port(
    workflow: TaskWorkflow, role: AgentRole, lane_port: int | None = None,
) -> dict[str, str]:
    """Set *workflow*'s lane port to *lane_port* (unless None), then return *role*'s env.

    The one place this file touches the workflow's internals: TaskWorkflow has
    no public name for either the lane port or a role's session env.
    """
    if lane_port is not None:
        workflow._reify_debug_port = lane_port
    return workflow._build_agent_env(role) or {}


@pytest.mark.usefixtures('code_default_config')
class TestLaneDebugPortExport:
    @pytest.mark.parametrize('role', _ROLES, ids=_ROLE_IDS)
    @pytest.mark.asyncio
    async def test_every_role_receives_the_lane_port(self, tmp_path, role: AgentRole):
        workflow = await _workflow(tmp_path)

        env = _env_with_lane_port(workflow, role, _LANE_PORT)

        assert env.get('REIFY_DEBUG_PORT') == str(_LANE_PORT)

    @pytest.mark.parametrize('role', _ROLES, ids=_ROLE_IDS)
    @pytest.mark.asyncio
    async def test_no_role_receives_a_port_without_a_lane_port(self, tmp_path, role: AgentRole):
        # Absent, never '' or 'None': the CLI's :-3939 default applies only
        # to an unset variable.
        workflow = await _workflow(tmp_path)

        env = _env_with_lane_port(workflow, role)

        assert 'REIFY_DEBUG_PORT' not in env

    @pytest.mark.asyncio
    async def test_lane_port_outranks_env_overrides(self, tmp_path):
        workflow = await _workflow(tmp_path, env_overrides={'REIFY_DEBUG_PORT': '1'})

        env = _env_with_lane_port(workflow, IMPLEMENTER, _LANE_PORT)

        assert env.get('REIFY_DEBUG_PORT') == str(_LANE_PORT)
