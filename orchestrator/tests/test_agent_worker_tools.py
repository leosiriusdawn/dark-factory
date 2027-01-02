"""A worker whose agent uses central tools, from the sandboxed CLI to the seal (remote-agent-workers-prd.md §6).

The worker serves in this process, over a real spool, checkout and landlock
sandbox. Its controller is a real conversation with the production broker. The
claude CLI and the two central servers are stand-ins.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import sys
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

import _fake_review_cli
import pytest
import pytest_asyncio
from _agent_tool_bridge import ROOT, ToolScene, tool_scene
from _agent_worker_peer import (
    RELAYING_REVIEWER,
    InProcessWorker,
    WorkerHost,
    input_objects,
    relaying_profile_for,
    worker_host,
)
from _central_server_fake import listed_tool, tool_result
from _fake_review_cli import FakeReview
from _landlock_required import LANDLOCK_SKIP_REASON, skip_without_landlock

from orchestrator.agent_attempt_state import EffectOutcome
from orchestrator.agent_channel import AgentChannel, conversation
from orchestrator.agent_execution import AgentAttemptSpec
from orchestrator.agent_inputs import AttemptInputs
from orchestrator.agent_protocol import (
    Completed,
    ExitEvidence,
    NotLaunched,
    OutputKind,
    Phase,
    Ready,
    Seal,
    SealedManifest,
    TransportPolicy,
)
from orchestrator.agent_supervision import HostProcesses
from orchestrator.agent_tool_link import SOCKET_NAME
from orchestrator.agent_worker_profiles import profile_for

pytestmark = [
    pytest.mark.medium, pytest.mark.asyncio, pytest.mark.real_mcp_session, pytest.mark.spawns_agent_cli,
    pytest.mark.skipif(skip_without_landlock(), reason=LANDLOCK_SKIP_REASON),
]

host = worker_host

_FILES: Final = AttemptInputs(*input_objects())
_STATE: Final = Path('.task/fake-cli')
#: No test here is about how fast this host is.
_PATIENT: Final = TransportPolicy(heartbeat_secs=1.0, lease_secs=3600.0, probe_secs=600.0)


@dataclass
class _Scene:
    """One reviewer's attempt on a worker, and the central servers it reaches through this workstation."""

    worker: InProcessWorker
    tools: ToolScene
    cli: Path

    @property
    def spec(self) -> AgentAttemptSpec:
        return self.tools.spec

    @property
    def workspace_dir(self) -> Path:
        attempt = self.worker.attempt(self.spec)
        assert attempt is not None
        return attempt.workspace_dir

    @property
    def _state(self) -> Path:
        return self.workspace_dir / self.spec.identity.task_id / _STATE

    def install_cli(self, *tool_calls: tuple[str, str, dict[str, Any]]) -> None:
        _fake_review_cli.install(self.cli, FakeReview(state=_STATE, tool_calls=tool_calls))

    def mcp_servers(self) -> dict[str, dict[str, Any]]:
        """The servers of the configuration the CLI was started with."""
        [run] = _fake_review_cli.cli_runs(self._state)
        return json.loads(run['mcp_config'])['mcpServers']

    def tool_log(self) -> list[dict[str, Any]]:
        return _fake_review_cli.tool_log(self._state)

    @contextlib.asynccontextmanager
    async def ready(self) -> AsyncIterator[AgentChannel]:
        """A conversation whose attempt waits for its start."""
        async with (
            self.worker.stream(_PATIENT) as ours,
            conversation(ours, await self.tools.record(), tools=self.tools.broker()) as channel,
        ):
            assert isinstance(await channel.prepare(self.spec, _FILES), Ready)
            yield channel

    async def run(self) -> SealedManifest:
        async with self.ready() as channel:
            await channel.start('a-credential')
            while not isinstance(event := await channel.next(), Seal):
                pass
            return event.manifest


@contextlib.asynccontextmanager
async def _scene(
    host: WorkerHost, monkeypatch: pytest.MonkeyPatch, *, relays: bool,
) -> AsyncIterator[_Scene]:
    worker = InProcessWorker(host)
    # A real one would end what else this test process has started.
    worker.processes = HostProcesses(adopt=lambda: None, end_adopted=lambda: ())
    worker.find_profile = relaying_profile_for if relays else profile_for
    profile = RELAYING_REVIEWER if relays else profile_for(host.checkouts.spec())
    spec = host.checkouts.spec(role_policy=profile.role, inputs=_FILES.manifest)
    cli = host.root / 'bin' / 'claude'
    monkeypatch.setenv('CLAUDE_BINARY', str(cli))
    async with tool_scene(host.root / 'attempts.db', spec=spec, relayed=RELAYING_REVIEWER.relayed) as tools:
        scene = _Scene(worker, tools, cli)
        scene.install_cli()
        yield scene


@pytest_asyncio.fixture
async def scene(host: WorkerHost, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_Scene]:
    async with _scene(host, monkeypatch, relays=True) as opened:
        yield opened


async def test_a_sandboxed_agent_uses_the_central_tools_and_submits_its_verdict(scene: _Scene) -> None:
    memory, escalation = scene.tools.memory, scene.tools.escalation
    memory.listed = [listed_tool('search', 'query'), listed_tool('delete_memory', 'memory_id')]
    memory.tool('search').answer = lambda arguments: tool_result({'found': arguments['query']})
    scene.install_cli(
        ('fused-memory', 'search', {'query': 'q'}), ('fused-memory', 'update_task', {'details': 'seen'}),
        ('escalation', 'escalate_info', {'summary': 's', 'task_id': '43'}))

    sealed = await scene.run()

    lists, calls = scene.tool_log()[:2], scene.tool_log()[2:]
    assert lists == [{'server': 'fused-memory', 'listed': ['search']}, {'server': 'escalation', 'listed': []}]
    found, updated, refused = (call['answer']['result'] for call in calls)
    assert found['structuredContent'] == {'found': 'q'}
    assert not updated['isError']
    assert refused['isError'] and 'task_id must be 42' in refused['content'][0]['text']
    assert [(tool, arguments['project_root']) for tool, arguments in memory.applied if tool == 'update_task'] == [
        ('update_task', ROOT)]
    assert escalation.calls() == []
    assert [effect.outcome for effect in (await scene.tools.record()).effects] == [EffectOutcome.APPLIED]
    assert isinstance(sealed.outcome, Completed)
    assert OutputKind.VERDICT in {entry.kind for entry in sealed.outputs}


async def test_its_configuration_names_only_processes(scene: _Scene) -> None:
    await scene.run()

    servers = scene.mcp_servers()

    assert set(servers) == {'fused-memory', 'escalation', 'verdict-tools'}
    assert {server['command'] for server in servers.values()} == {sys.executable}
    assert not any('url' in server or 'headers' in server for server in servers.values())


async def test_a_call_that_waits_when_the_controller_goes_away_ends_and_so_does_the_attempt(scene: _Scene) -> None:
    scene.tools.memory.tool('search').hold()
    scene.install_cli(('fused-memory', 'search', {'query': 'q'}))

    async with scene.ready() as channel:
        await channel.start('a-credential')
        reading = asyncio.create_task(_read_on(channel))
        await scene.tools.memory.has_applied('search')
        reading.cancel()
        await asyncio.wait([reading])

    [_, call] = scene.tool_log()
    assert call['answer']['result']['isError']
    assert 'unknown' in call['answer']['result']['content'][0]['text']
    assert scene.worker.held(scene.spec) is Phase.SEALED


async def _read_on(channel: AgentChannel) -> None:
    while True:
        await channel.next()


async def test_an_attempt_whose_link_cannot_be_opened_is_never_launched(scene: _Scene) -> None:
    async with scene.ready() as channel:
        (scene.workspace_dir / SOCKET_NAME).mkdir()
        await channel.start('a-credential')
        event = await channel.next()

    assert isinstance(event, Seal)
    assert isinstance(event.manifest.outcome, NotLaunched)
    assert event.manifest.exit_proof.evidence is ExitEvidence.NEVER_STARTED


async def test_a_plain_review_is_given_no_central_server(host: WorkerHost, monkeypatch: pytest.MonkeyPatch) -> None:
    async with _scene(host, monkeypatch, relays=False) as scene:
        sealed = await scene.run()

        assert isinstance(sealed.outcome, Completed)
        assert set(scene.mcp_servers()) == {'verdict-tools'}
        assert scene.tools.asked == 0
