"""Agent sessions under the canonical build path (plans/canonical-build-path-shared-cache-prd.md C8).

A TaskWorkflow over a real OrchestratorConfig: ``build_canon.shim_dir`` heads
every role's PATH, and ``build_canon.root`` reaches invoke_agent as
``canon_root``.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest
from _session_trigger_doubles import DIRECT_INVOKE_TRIGGER
from _workflow_helpers import AgentStub, _build_workflow, fixed_prompt
from shared.python_env import without_python_env_selection

from orchestrator.agents.roles import ARCHITECT, MERGER, AgentRole
from orchestrator.build_canon_config import BuildCanonConfig
from orchestrator.config import (
    CpuGovernConfig,
    CpuPriorityConfig,
    OrchestratorConfig,
    SandboxConfig,
)
from orchestrator.git_ops import GitOps
from orchestrator.scheduler import TaskAssignment
from orchestrator.workflow import TaskWorkflow

_SHIM = '/opt/shim'
_CANON = '/opt/reify-canon/ws'


@pytest.fixture
def home(tmp_path: Path, monkeypatch) -> Path:
    home = tmp_path / 'home'
    home.mkdir()
    monkeypatch.setenv('HOME', str(home))
    return home


async def _workflow(
    tmp_path: Path, *, agent_stub: AgentStub | None = None, **overrides,
) -> TaskWorkflow:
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
        agent_stub if agent_stub is not None else AgentStub(),
    )
    return workflow


def _agent_env(workflow: TaskWorkflow, role: AgentRole = ARCHITECT) -> dict[str, str] | None:
    return workflow._build_agent_env(role)


def _path_of(workflow: TaskWorkflow) -> str:
    env = _agent_env(workflow)
    assert env is not None
    return env['PATH']


def _canon_head(home: Path) -> str:
    return f'{_SHIM}:{home}/.cargo/bin:'


@pytest.mark.usefixtures('code_default_config')
class TestAgentPath:
    @pytest.mark.asyncio
    async def test_architect_path_starts_with_the_shim_then_cargo_bin(self, tmp_path, home):
        workflow = await _workflow(tmp_path, build_canon=BuildCanonConfig(shim_dir=_SHIM))

        path = _path_of(workflow)

        assert path == _canon_head(home) + without_python_env_selection(os.environ)['PATH']

    @pytest.mark.asyncio
    async def test_a_role_with_no_other_env_gets_the_canon_path(self, tmp_path, home):
        workflow = await _workflow(tmp_path, build_canon=BuildCanonConfig(shim_dir=_SHIM))

        env = _agent_env(workflow, MERGER)

        assert env == {
            'PATH': _canon_head(home) + without_python_env_selection(os.environ)['PATH'],
        }

    @pytest.mark.asyncio
    async def test_the_governance_path_is_the_remainder(self, tmp_path, home):
        governor = tmp_path / 'scripts' / 'cpu-governed-exec.sh'
        governor.parent.mkdir()
        governor.write_text('#!/bin/sh\nexec "$@"\n')
        governor.chmod(0o755)
        (tmp_path / 'scripts' / 'agent-bin').mkdir()
        workflow = await _workflow(tmp_path, build_canon=BuildCanonConfig(shim_dir=_SHIM))
        workflow.worktree = tmp_path
        workflow.config.cpu_governance = CpuGovernConfig(
            enabled=True, exec_path='scripts/cpu-governed-exec.sh', shim_dir='scripts/agent-bin',
        )
        governed = workflow.config.cpu_governance.agent_env(tmp_path, os.environ.get('PATH', ''))

        path = _path_of(workflow)

        assert path == _canon_head(home) + governed['PATH']

    @pytest.mark.asyncio
    async def test_a_role_override_path_is_the_remainder_not_the_winner(self, tmp_path, home):
        workflow = await _workflow(
            tmp_path,
            build_canon=BuildCanonConfig(shim_dir=_SHIM),
        )
        workflow.config.role_env_overrides = {'architect': {'PATH': '/role/bin'}}

        path = _path_of(workflow)

        assert path == _canon_head(home) + '/role/bin'

    @pytest.mark.asyncio
    async def test_an_unset_shim_dir_leaves_the_env_as_today(self, tmp_path, home):
        workflow = await _workflow(tmp_path)

        assert _agent_env(workflow, MERGER) is None
        assert 'PATH' not in (_agent_env(workflow) or {})


@pytest.mark.usefixtures('code_default_config')
class TestCanonRootWiring:
    @pytest.mark.asyncio
    async def test_invoke_passes_the_canon_root_to_the_agent(self, tmp_path, home, monkeypatch):
        stub = AgentStub()
        monkeypatch.setattr('orchestrator.workflow.invoke_agent', stub.invoke_agent)
        workflow = await _workflow(
            tmp_path, agent_stub=stub, build_canon=BuildCanonConfig(root=_CANON),
        )

        await workflow._invoke(ARCHITECT, fixed_prompt('plan the task'), tmp_path, trigger=DIRECT_INVOKE_TRIGGER)

        assert stub.canon_root_by_role['architect'] == _CANON
