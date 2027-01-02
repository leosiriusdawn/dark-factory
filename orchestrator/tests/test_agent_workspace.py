"""The checkout a worker gives one attempt (plans/remote-agent-workers-prd.md §3, §5.1, §5.2)."""

from __future__ import annotations

import json
import os
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import pytest
from _agent_worker_peer import PLAN_TEXT, RELAYING_REVIEWER, WorkerHost, worker_host
from _git_fixtures import seed_repo
from _scene_git import git
from shared.testing_sandbox import fake_sandbox_probes

from orchestrator.agent_execution import AttemptContext
from orchestrator.agent_protocol import pins_of
from orchestrator.agent_tool_relay import RelayedServers
from orchestrator.agent_workspace import AgentWorkspace, WorkspaceRefused
from orchestrator.agents import sandbox_dispatch

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]

_CREDENTIAL = 'sk-ant-oat01-the-selected-credential'


host = worker_host


class TestACheckoutOfItsOwn:
    async def test_it_holds_the_dispatched_commit_and_the_tasks_files(self, host: WorkerHost) -> None:
        checkouts = host.checkouts
        before = git(checkouts.controller, 'for-each-ref'), sorted(checkouts.controller.rglob('*'))
        spec = checkouts.spec(task_id='42')
        workspace = host.workspace(spec)

        await workspace.create(host.inputs())

        assert workspace.worktree.name == '42'
        assert host.in_lane(workspace, 'rev-parse', 'HEAD') == checkouts.tip
        assert (workspace.worktree / 'lib.py').read_text() == 'x = 2\n'
        [branch] = host.task_branches()
        assert host.in_lane(workspace, 'symbolic-ref', '--short', 'HEAD') == branch
        lane = workspace.worktree / '.task'
        for name, text in (('plan.json', PLAN_TEXT), ('iterations.jsonl', '')):
            assert (lane / name).is_symlink()
            assert (lane / name).resolve() == workspace.artifacts.artifact_path(name).resolve()
            assert (lane / name).read_text() == text
        metadata = json.loads(workspace.artifacts.artifact_path('metadata.json').read_text())
        assert (metadata['task_id'], metadata['base_commit']) == ('42', checkouts.base)
        assert (git(checkouts.controller, 'for-each-ref'), sorted(checkouts.controller.rglob('*'))) == before

    async def test_two_attempts_of_one_task_share_nothing(self, host: WorkerHost) -> None:
        one, other = await host.created(), await host.created()

        assert one.worktree != other.worktree
        assert one.artifacts.task_root != other.artifacts.task_root
        assert one.artifacts.lane_root != other.artifacts.lane_root
        assert len(host.task_branches()) == 2
        assert {str(one.worktree), str(other.worktree)} <= set(host.worktrees())

    @pytest.mark.parametrize(('changed', 'named'), [
        ({'tip_sha': 'c' * 40}, 'c' * 40), ({'base_sha': 'b' * 40}, 'b' * 40),
    ], ids=['tip', 'base'])
    async def test_a_commit_this_checkout_lacks_is_refused_by_name(
        self, host: WorkerHost, changed: dict[str, str], named: str,
    ) -> None:
        with pytest.raises(WorkspaceRefused, match=named):
            await host.created(**changed)

        assert host.worktrees() == [str(host.checkouts.worker)]
        assert host.task_branches() == []

    async def test_a_base_the_tip_does_not_descend_from_is_refused(self, host: WorkerHost) -> None:
        checkouts = host.checkouts

        with pytest.raises(WorkspaceRefused, match=f'{checkouts.tip}.*ancestor'):
            await host.created(base_sha=checkouts.tip, tip_sha=checkouts.base)

        assert host.worktrees() == [str(checkouts.worker)]

    async def test_a_path_that_is_no_repository_is_refused_by_name(self, host: WorkerHost) -> None:
        nowhere = host.root / 'not-a-repository'
        nowhere.mkdir()

        with pytest.raises(WorkspaceRefused, match='not-a-repository'):
            await host.workspace(host.checkouts.spec(), repository=nowhere).create(host.inputs())

    @pytest.mark.parametrize('task_id', ['..', '.', '.task-meta', '../42', 'a/b', 'a b'])
    async def test_a_task_id_that_is_not_one_plain_name_has_no_workspace(self, host: WorkerHost, task_id: str) -> None:
        with pytest.raises(WorkspaceRefused, match='task id'):
            host.workspace(host.checkouts.spec(task_id=task_id))


class TestWhatALaunchIsGiven:
    async def test_everything_it_may_write_or_call_is_its_own(self, host: WorkerHost) -> None:
        workspace = await host.created()

        context = await workspace.prepare_launch(_CREDENTIAL)

        assert isinstance(context, AttemptContext)
        assert context.cwd == workspace.worktree
        assert context.oauth_token == _CREDENTIAL
        assert context.config_dir == workspace.config_dir
        assert workspace.config_dir.is_dir() and workspace.config_dir.is_relative_to(workspace.worktree)
        assert context.pytest_record_dir is not None and context.pytest_record_dir.is_dir()
        assert context.pytest_record_dir.is_relative_to(workspace.worktree)
        assert context.sandbox_modules == []
        granted = [Path(path) for path in context.sandbox_extras or ()]
        assert workspace.artifacts.task_root.resolve() in granted
        assert not any(path.is_relative_to(host.checkouts.controller.resolve()) for path in granted)
        assert host.checkouts.worker.resolve() not in granted
        assert (context.canon_root, context.prices) == ('', None)
        assert context.mcp_config is not None
        [(name, server)] = context.mcp_config['mcpServers'].items()
        assert name == 'verdict-tools'
        assert server['args'][server['args'].index('--worktree') + 1] == str(workspace.worktree)
        assert '--markup-outbox' in server['args']

    async def test_its_central_servers_are_relays_over_its_own_directory(self, host: WorkerHost) -> None:
        spec = host.checkouts.spec(role_policy=RELAYING_REVIEWER.role)
        directory = host.root / 'attempts' / 'one'
        workspace = AgentWorkspace(directory, host.checkouts.worker, spec, RELAYING_REVIEWER)
        await workspace.create(host.inputs())

        context = await workspace.prepare_launch(_CREDENTIAL)

        assert context.mcp_config is not None
        servers = context.mcp_config['mcpServers']
        relays = RelayedServers(('fused-memory', 'escalation'), directory).mcp_config_json()['mcpServers']
        assert workspace.tool_link_dir == directory
        assert {name: servers[name] for name in relays} == relays
        assert set(servers) - set(relays) == {'verdict-tools'}
        assert str(workspace.worktree) in json.dumps(servers['verdict-tools'])

    async def test_a_later_process_finds_the_workspace_an_earlier_one_made(self, host: WorkerHost) -> None:
        spec = host.checkouts.spec()
        await host.workspace(spec).create(host.inputs())

        context = await host.workspace(spec).prepare_launch()

        assert context.cwd == host.workspace(spec).worktree
        assert context.oauth_token is None

    @pytest.mark.parametrize(('disturb', 'named'), [
        (lambda host, ws, patch: fake_sandbox_probes(patch, landlock_ok=False, bwrap_ok=False), 'andbox'),
        (lambda host, ws, patch: sandbox_dispatch.set_backend('none'), 'andbox'),
        (lambda host, ws, patch: host.in_lane(ws, 'reset', '-q', '--hard', pins_of(ws.spec).base_sha), 'HEAD'),
        (lambda host, ws, patch: (ws.worktree / 'lib.py').write_text('x = 3\n'), 'lib.py'),
        (lambda host, ws, patch: host.in_lane(ws, 'rm', '-q', '--cached', 'lib.py'), 'lib.py'),
    ], ids=['no-sandbox', 'sandbox-switched-off', 'head-moved', 'file-changed', 'file-unstaged'])
    async def test_a_launch_that_would_not_be_the_dispatched_one_is_refused(
        self, host: WorkerHost, monkeypatch: pytest.MonkeyPatch,
        disturb: Callable[[WorkerHost, AgentWorkspace, pytest.MonkeyPatch], object], named: str,
    ) -> None:
        workspace = await host.created()
        disturb(host, workspace, monkeypatch)

        with pytest.raises(WorkspaceRefused, match=named) as refused:
            await workspace.prepare_launch(_CREDENTIAL)

        assert _CREDENTIAL not in str(refused.value)

    async def test_a_file_nobody_tracks_does_not_stop_a_launch(self, host: WorkerHost) -> None:
        workspace = await host.created()
        (workspace.worktree / 'build.log').write_text('left over')

        assert workspace.source_changes() == ()
        await workspace.prepare_launch(_CREDENTIAL)


class TestHowFarTheAgentGot:
    async def test_nothing_is_known_before_a_transcript_exists(self, host: WorkerHost) -> None:
        assert (await host.created()).transcript_progress() == (None, None)

    async def test_it_counts_the_turns_and_dates_the_last_write(self, host: WorkerHost) -> None:
        workspace = await host.created()
        transcript = workspace.config_dir / 'projects' / '-the-lane' / f'{workspace.spec.launch.session_id}.jsonl'
        transcript.parent.mkdir(parents=True)
        transcript.write_text('{"type": "system"}\n{"type": "assistant"}\n{"type": "assistant"}\n')
        os.utime(transcript, (1_800_000_000, 1_800_000_000))

        assert workspace.transcript_progress() == (2, datetime.fromtimestamp(1_800_000_000, UTC))


class TestAWorkspaceIsRemovedWhole:
    async def test_nothing_of_it_is_left_in_the_repository_or_on_disk(self, host: WorkerHost) -> None:
        doomed, kept = await host.created(), await host.created()
        await doomed.prepare_launch(_CREDENTIAL)
        (doomed.worktree / 'lib.py').write_text('dirty\n')

        await doomed.remove()
        await doomed.remove()

        assert not doomed.worktree.exists() and not doomed.artifacts.lane_root.parent.exists()
        assert host.worktrees() == [str(host.checkouts.worker), str(kept.worktree)]
        assert len(host.task_branches()) == 1
        assert host.in_lane(kept, 'rev-parse', 'HEAD') == host.checkouts.tip

    async def test_it_can_be_made_again_after_a_worker_died_making_it(self, host: WorkerHost) -> None:
        workspace = await host.created()
        (workspace.worktree / '.git').unlink()

        await workspace.remove()
        await workspace.create(host.inputs())

        assert host.in_lane(workspace, 'rev-parse', 'HEAD') == host.checkouts.tip

    async def test_a_repository_that_is_gone_is_reported_not_ignored(self, host: WorkerHost) -> None:
        workspace = host.workspace(host.checkouts.spec(), repository=host.root / 'gone')

        with pytest.raises(WorkspaceRefused, match='gone'):
            await workspace.remove()


async def test_a_seeded_repository_is_enough_to_review_its_first_commit(host: WorkerHost) -> None:
    """The base may be the tip: a review of a repository with one commit."""
    alone = seed_repo(host.root / 'alone')
    only = git(alone, 'rev-parse', 'HEAD')
    workspace = host.workspace(host.checkouts.spec(base_sha=only, tip_sha=only), repository=alone)

    await workspace.create({})

    assert not (workspace.worktree / '.task' / 'plan.json').exists()
    assert (workspace.worktree / 'README.md').exists()
