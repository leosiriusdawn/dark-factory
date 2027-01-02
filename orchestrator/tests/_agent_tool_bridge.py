"""An implementer's tool calls from one end to the other, for the tests of the worker tool bridge.

A ``ToolScene`` has a running attempt in a real journal and two recording
central servers, and makes the production broker between them. ``tool_bridge``
adds the rest of the way: a real conversation, the worker's forwarder and its
link, and ``relay`` starts the process the agent's CLI would start.
"""

from __future__ import annotations

import asyncio
import os
import sqlite3
import sys
from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Iterator, Mapping
from contextlib import asynccontextmanager, closing, contextmanager, suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Final

from _agent_attempt_fakes import (
    NOW,
    PROJECT,
    TASK,
    WORKER,
    WallClock,
    attempt_spec,
    binding,
    workspace_ready,
)
from _agent_worker_peer import connected_streams
from _central_server_fake import CentralServerFake
from mcp import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client
from shared.mcp_tool_catalogue import McpServer

from orchestrator.agent_attempt_state import (
    AttemptEvent,
    AttemptRecord,
    LeasePolicy,
    Owner,
    StartConfirmed,
    StartIntended,
)
from orchestrator.agent_broker import AgentToolBroker
from orchestrator.agent_channel import ToolAnswer, conversation
from orchestrator.agent_execution import AgentAttemptSpec
from orchestrator.agent_frame_stream import FrameStream
from orchestrator.agent_ledger import AgentLedger
from orchestrator.agent_protocol import (
    Frame,
    Prepare,
    Ready,
    RequestRef,
    Start,
    Started,
    ToolCall,
    ToolMethod,
    ToolReply,
    TransportPolicy,
    pins_of,
)
from orchestrator.agent_tool_forwarding import ToolForwarder
from orchestrator.agent_tool_policies import Caller, ToolPolicy, relayed_tools
from orchestrator.agent_tool_relay import RelayedServers
from orchestrator.agent_tool_upstream import CentralServer
from orchestrator.agents.roles import IMPLEMENTER

__all__ = [
    'CALLER', 'IDENTITY_HEADER', 'ROOT', 'ToolBridge', 'ToolScene', 'relay', 'relay_environment', 'text_of', 'tool_bridge',
    'tool_scene',
]

ROOT: Final = '/srv/dark-factory'
CALLER: Final = Caller(project_id=PROJECT, project_root=ROOT, task_id=TASK, role='implementer')
"""The agent of a scene that was given no other spec."""
IDENTITY_HEADER: Final = 'X-Escalation-Identity'


@dataclass
class ToolScene:
    """One running attempt and the central servers its agent may reach."""

    journal: Path
    memory: CentralServerFake
    escalation: CentralServerFake
    clock: WallClock = field(default_factory=WallClock)
    policy: LeasePolicy = LeasePolicy()
    revoked: set[str] = field(default_factory=set)
    """The hosts the operator no longer trusts."""
    spec: AgentAttemptSpec = field(default_factory=attempt_spec)
    relayed: Mapping[McpServer, Mapping[str, ToolPolicy]] = field(default_factory=lambda: relayed_tools(IMPLEMENTER))
    """The tools the attempt's role is granted."""

    def ledger(self, **overrides: Any) -> AgentLedger:
        """The journal as a controller that has just started opens it."""
        return AgentLedger(self.journal, **{'policy': self.policy, 'wall_time_source': self.clock, **overrides})

    @contextmanager
    def unwritable(self) -> Iterator[None]:
        """Another program keeps the journal from being written; it can still be read."""
        with closing(sqlite3.connect(self.journal, isolation_level=None, check_same_thread=False)) as other:
            other.execute('BEGIN IMMEDIATE')
            yield

    async def start(self) -> None:
        ledger = self.ledger()
        record = await ledger.acquire(self.spec, binding(), slots=1)
        await self.happened(
            workspace_ready(record, input_digest=record.pins.input_digest), StartIntended(), StartConfirmed())

    @property
    def attempt(self) -> RequestRef:
        return RequestRef.of(self.spec)

    @property
    def caller(self) -> Caller:
        identity = self.spec.identity
        return Caller(
            project_id=identity.project_id, project_root=ROOT, task_id=identity.task_id, role=identity.role)

    async def happened(self, *events: AttemptEvent, by: Owner = Owner.WORKFLOW) -> None:
        await self.ledger().apply_all(self.attempt, [(event, by) for event in events])

    async def record(self) -> AttemptRecord:
        return await self.ledger().attempt(self.attempt)

    def broker(
        self, *, ref: RequestRef | None = None, servers: Collection[McpServer] = tuple(McpServer),
        ledger: AgentLedger | None = None,
    ) -> AgentToolBroker:
        """The production broker of the attempt, for the *servers* its role is granted."""
        entries = {
            McpServer.FUSED_MEMORY: self.memory.entry(),
            McpServer.ESCALATION: self.escalation.entry(**{IDENTITY_HEADER: self.caller.agent_id}),
        }
        return AgentToolBroker(
            ledger=ledger or self.ledger(), ref=ref or self.attempt, caller=self.caller,
            relayed={server: self.relayed[server] for server in servers},
            servers={
                server: CentralServer.from_entry(entries[server], caller=self.caller, retry_backoffs=(0.0, 0.0))
                for server in servers},
            revoked_hosts=lambda: frozenset(self.revoked))

    def call(
        self, tool: str | None, arguments: Mapping[str, Any] | None = None, *,
        server: str = McpServer.FUSED_MEMORY, call_id: str = 'call-1',
    ) -> ToolCall:
        """A call of the agent, or the question for *server*'s tools when *tool* is None."""
        return ToolCall(
            request=self.attempt, sequence=1, call_id=call_id, server=server,
            method=ToolMethod.LIST if tool is None else ToolMethod.CALL, tool=tool, arguments=dict(arguments or {}))

    @property
    def asked(self) -> int:
        """How many requests, of any kind, either central server has got."""
        return len(self.memory.requests) + len(self.escalation.requests)


@asynccontextmanager
async def tool_scene(journal: Path, **overrides: Any) -> AsyncIterator[ToolScene]:
    with CentralServerFake() as memory, CentralServerFake() as escalation:
        scene = ToolScene(journal=journal, memory=memory, escalation=escalation, **overrides)
        await scene.start()
        yield scene


def text_of(answer: ToolAnswer) -> str:
    """What an error answer says."""
    assert answer.is_error and isinstance(answer.result, str), f'{answer.result} is no error text'
    return answer.result


# --- The worker's end --------------------------------------------------------


@dataclass
class ToolBridge:
    """The whole way of a call, from the attempt's directory to the broker, over one conversation."""

    directory: Path
    controller: FrameStream

    def entry(self, server: McpServer) -> dict[str, Any]:
        """The stdio server the agent's CLI starts for *server*."""
        return RelayedServers((server,), self.directory).mcp_config_json()['mcpServers'][server]

    async def hang_up(self) -> None:
        """End the conversation from the workstation."""
        await self.controller.close()


@asynccontextmanager
async def tool_bridge(scene: ToolScene, directory: Path) -> AsyncIterator[ToolBridge]:
    directory.mkdir()
    # Nobody here plays the worker's heartbeat, so silence has to be allowed for longer than a test takes.
    async with connected_streams(TransportPolicy(heartbeat_secs=1.0, lease_secs=600.0)) as (ours, theirs):
        await _bring_to_running(scene, ours, theirs)
        forwarder = ToolForwarder(theirs)
        async with (
            conversation(ours, await scene.record(), tools=scene.broker()) as channel, forwarder.serving(directory),
        ):
            talking = [
                asyncio.create_task(_read_on(channel.next)), asyncio.create_task(_take_replies(theirs, forwarder))]
            try:
                yield ToolBridge(directory, ours)
            finally:
                for end in talking:
                    end.cancel()
                await asyncio.gather(*talking, return_exceptions=True)


async def _bring_to_running(scene: ToolScene, controller: FrameStream, worker: FrameStream) -> None:
    spec = scene.spec

    async def say(sender: FrameStream, receiver: FrameStream, kind: type[Frame], **fields: Any) -> None:
        await sender.send(kind, request=scene.attempt, **fields)
        await receiver.receive()

    await say(controller, worker, Prepare, spec=spec)
    await say(
        worker, controller, Ready, worker=WORKER, spec_digest=spec.content_digest(),
        input_digest=pins_of(spec).input_digest)
    await say(controller, worker, Start, spec_digest=spec.content_digest(), credential='a-credential')
    await say(worker, controller, Started, started_at=NOW)


async def _read_on(read: Callable[[], Awaitable[object]]) -> None:
    with suppress(ConnectionError):
        while True:
            await read()


async def _take_replies(stream: FrameStream, forwarder: ToolForwarder) -> None:
    with suppress(ConnectionError):
        while (received := await stream.receive()) is not None:
            if isinstance(received.frame, ToolReply):
                forwarder.take(received.frame)
    forwarder.hang_up('the controller hung up')


@asynccontextmanager
async def relay(bridge: ToolBridge, server: McpServer = McpServer.FUSED_MEMORY) -> AsyncIterator[ClientSession]:
    """An MCP client of the process that the agent's CLI would start for *server*."""
    entry = bridge.entry(server)
    parameters = StdioServerParameters(command=entry['command'], args=entry['args'], env=relay_environment())
    async with stdio_client(parameters) as (read, write), ClientSession(read, write) as client:
        await client.initialize()
        yield client


def relay_environment() -> dict[str, str]:
    """This process's environment, in which a child imports the code under test."""
    return {**os.environ, 'PYTHONPATH': os.pathsep.join(sys.path)}
