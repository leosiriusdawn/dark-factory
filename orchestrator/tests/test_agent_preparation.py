"""What one agent launch is given on the machine that runs it (plans/remote-agent-workers-prd.md §3).

Every preparation here runs in a real linked worktree with HOME under tmp_path,
so the carve-outs it creates and the grants it names are the test's own.
"""

from __future__ import annotations

import logging
import os
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from _git_fixtures import seed_repo

from orchestrator.agent_preparation import PreparedLaunch, prepare_launch
from orchestrator.agents import sandbox_dispatch
from orchestrator.agents.codex_login import CodexAuth
from orchestrator.agents.invocation_scope import InvocationScope
from orchestrator.agents.roles import IMPLEMENTER, REVIEWER_COMPREHENSIVE, AgentRole
from orchestrator.agents.sandbox_dispatch import SandboxUnavailable
from orchestrator.artifacts import TaskArtifacts

pytestmark = pytest.mark.medium

_TASK_ID = '15636'


def _scope(*, sandboxed: bool = True, strict: bool = False) -> InvocationScope:
    return InvocationScope(
        strict_mcp_config=strict, sandboxed=sandboxed, claude_md_in_system_prompt=False,
        codex_auth=CodexAuth.ANY,
    )


@dataclass(frozen=True)
class _Lane:
    """A linked worktree of a throwaway project, with the task root its dispatch uses."""

    project: Path
    worktree: Path
    task_root: Path
    home: Path

    async def prepare(
        self, role: AgentRole, scope: InvocationScope | None = None, **overrides: Any,
    ) -> PreparedLaunch:
        arguments: dict[str, Any] = {
            'worktree': self.worktree,
            'task_id': _TASK_ID,
            'task_root': self.task_root,
            'cli_backend': 'claude',
            'declared_files': None,
            'mcp': None,
            'escalation_url': None,
            'resolve_backend': lambda: 'landlock',
        }
        return await prepare_launch(role, scope or _scope(), **{**arguments, **overrides})


@pytest.fixture
def lane(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Lane:
    home = tmp_path / 'home'
    home.mkdir()
    monkeypatch.setenv('HOME', str(home))
    project = seed_repo(tmp_path / 'project')
    worktree = project / '.worktrees' / _TASK_ID
    subprocess.run(
        ['git', '-C', str(project), 'worktree', 'add', '-q', '-b', f'task/{_TASK_ID}', str(worktree)],
        check=True,
    )
    return _Lane(
        project=project, worktree=worktree, home=home,
        task_root=TaskArtifacts.task_root_for(worktree.parent, _TASK_ID),
    )


@pytest.mark.asyncio
class TestTheServersALaunchGets:
    async def test_the_reviewer_gets_only_its_verdict_server_bound_to_this_lane(self, lane: _Lane) -> None:
        launch = await lane.prepare(REVIEWER_COMPREHENSIVE, _scope(strict=True))

        assert launch.mcp_config is not None
        servers = launch.mcp_config['mcpServers']
        assert set(servers) == {'verdict-tools'}
        args = servers['verdict-tools']['args']
        assert args[args.index('--worktree') + 1] == str(lane.worktree)
        assert args[args.index('--task-root') + 1] == str(lane.task_root)

    @pytest.mark.parametrize('sandboxed', [True, False])
    async def test_only_a_sandboxed_launch_spools_its_markup_records(self, lane: _Lane, sandboxed: bool) -> None:
        launch = await lane.prepare(REVIEWER_COMPREHENSIVE, _scope(sandboxed=sandboxed))

        assert launch.mcp_config is not None
        args = launch.mcp_config['mcpServers']['verdict-tools']['args']
        assert ('--markup-outbox' in args) is sandboxed

    async def test_the_shared_servers_carry_the_callers_identity(self, lane: _Lane) -> None:
        asked: list[tuple[str | None, str | None]] = []

        class _SharedServers:
            def mcp_config_json(
                self, escalation_url: str | None = None, *, escalation_identity: str | None = None,
            ) -> dict:
                asked.append((escalation_url, escalation_identity))
                return {'mcpServers': {'fused-memory': {'type': 'http', 'url': 'http://x/mcp'}}}

        launch = await lane.prepare(IMPLEMENTER, mcp=_SharedServers(), escalation_url='http://e/mcp')

        assert launch.mcp_config is not None
        assert set(launch.mcp_config['mcpServers']) == {'fused-memory', 'plan-tools'}
        assert asked == [('http://e/mcp', f'claude-task-{_TASK_ID}-implementer')]


@pytest.mark.asyncio
class TestTheSandboxALaunchGets:
    async def test_a_sandboxed_launch_may_write_its_lane_and_task_root(self, lane: _Lane) -> None:
        launch = await lane.prepare(IMPLEMENTER)

        assert launch.sandbox is not None
        assert launch.sandbox.backend == 'landlock'
        assert launch.sandbox_extras is not None
        assert str(lane.worktree) in launch.sandbox_extras
        assert str(lane.task_root) in launch.sandbox_extras
        assert str(lane.project) not in launch.sandbox_extras
        assert launch.tool_env['npm_config_cache'].startswith(str(lane.task_root))

    async def test_the_carve_outs_exist_before_the_agent_starts(self, lane: _Lane) -> None:
        await lane.prepare(IMPLEMENTER)

        assert (lane.home / '.claude' / 'fleet').is_dir()
        assert (lane.home / '.cache' / 'tree-sitter').is_dir()

    async def test_a_carve_out_that_cannot_be_made_is_named_and_does_not_stop_the_launch(
        self, lane: _Lane, caplog: pytest.LogCaptureFixture,
    ) -> None:
        (lane.home / '.claude').write_text('a file where a directory is needed')

        with caplog.at_level(logging.WARNING):
            launch = await lane.prepare(IMPLEMENTER)

        assert launch.sandbox is not None
        fleet = str(lane.home / '.claude' / 'fleet')
        warnings = [r.getMessage() for r in caplog.records if fleet in r.getMessage()]
        assert len(warnings) == 1
        assert _TASK_ID in warnings[0]

    async def test_an_unsandboxed_launch_is_granted_nothing(self, lane: _Lane) -> None:
        def never() -> Any:
            raise AssertionError('an unsandboxed launch must not resolve a sandbox backend')

        launch = await lane.prepare(IMPLEMENTER, _scope(sandboxed=False), resolve_backend=never)

        assert launch.sandbox is None
        assert launch.sandbox_extras is None
        assert launch.tool_env == {}
        assert not (lane.home / '.claude').exists()

    async def test_a_machine_without_the_required_sandbox_refuses(
        self, lane: _Lane, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        sandbox_dispatch.set_backend('landlock')
        monkeypatch.setattr('shared.sandbox.landlock.is_landlock_available', lambda: False)

        with pytest.raises(SandboxUnavailable):
            await lane.prepare(IMPLEMENTER, resolve_backend=sandbox_dispatch.resolve_backend_or_refuse)

    @pytest.mark.parametrize(('role', 'granted'), [(IMPLEMENTER, True), (REVIEWER_COMPREHENSIVE, False)])
    async def test_only_a_role_that_edits_gets_a_docs_only_tasks_main_grant(
        self, lane: _Lane, role: AgentRole, granted: bool,
    ) -> None:
        docs = lane.project / 'docs'
        docs.mkdir()
        (docs / 'a.md').write_text('a')

        launch = await lane.prepare(role, declared_files=['docs/a.md'])

        assert launch.sandbox_extras is not None
        assert (str(docs / 'a.md') in launch.sandbox_extras) is granted

    async def test_a_concluded_picks_leftover_marker_is_gone_before_the_agent_starts(self, lane: _Lane) -> None:
        head = subprocess.run(
            ['git', '-C', str(lane.worktree), 'rev-parse', 'HEAD'], check=True, capture_output=True, text=True,
        ).stdout
        marker = lane.project / '.git' / 'worktrees' / _TASK_ID / 'CHERRY_PICK_HEAD'
        marker.write_text(head)

        await lane.prepare(IMPLEMENTER)

        assert not marker.exists()


def test_a_worker_can_prepare_without_the_workflow() -> None:
    """PRD §1: the worker must have no dependency on the workflow composition root."""
    probe = (
        'import sys, orchestrator.agent_preparation; '
        "sys.exit(1 if 'orchestrator.workflow' in sys.modules else 0)"
    )
    done = subprocess.run([sys.executable, '-c', probe], env=dict(os.environ), capture_output=True, text=True)

    assert done.returncode == 0, done.stderr
