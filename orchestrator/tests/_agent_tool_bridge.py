"""The workstation's end of an implementer's tool calls, for the tests of the worker tool bridge.

A ``ToolScene`` has a running attempt in a real journal and two recording
central servers, and makes the production broker between them.
"""

from __future__ import annotations

import sqlite3
from collections.abc import AsyncIterator, Collection, Iterator, Mapping
from contextlib import asynccontextmanager, closing, contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Final

from _agent_attempt_fakes import PROJECT, TASK, WallClock, attempt_spec, binding, workspace_ready
from _central_server_fake import CentralServerFake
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
from orchestrator.agent_channel import ToolAnswer
from orchestrator.agent_ledger import AgentLedger
from orchestrator.agent_protocol import RequestRef, ToolCall, ToolMethod
from orchestrator.agent_tool_policies import Caller, ToolPolicy, relayed_tools
from orchestrator.agent_tool_upstream import CentralServer
from orchestrator.agents.roles import IMPLEMENTER

__all__ = ['CALLER', 'IDENTITY_HEADER', 'ROOT', 'ToolScene', 'text_of', 'tool_scene']

ROOT: Final = '/srv/dark-factory'
CALLER: Final = Caller(project_id=PROJECT, project_root=ROOT, task_id=TASK, role='implementer')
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
    ref: RequestRef | None = None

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
        record = await ledger.acquire(attempt_spec(), binding(), slots=1)
        self.ref = record.ref
        await self.happened(workspace_ready(record), StartIntended(), StartConfirmed())

    @property
    def attempt(self) -> RequestRef:
        assert self.ref is not None, 'the scene was not started'
        return self.ref

    async def happened(self, *events: AttemptEvent, by: Owner = Owner.WORKFLOW) -> None:
        await self.ledger().apply_all(self.attempt, [(event, by) for event in events])

    async def record(self) -> AttemptRecord:
        return await self.ledger().attempt(self.attempt)

    def broker(
        self, *, ref: RequestRef | None = None, servers: Collection[McpServer] = tuple(McpServer),
        policies: Mapping[McpServer, Mapping[str, ToolPolicy]] | None = None, ledger: AgentLedger | None = None,
    ) -> AgentToolBroker:
        """The production broker of the attempt, for the *servers* its role is granted."""
        relayed = relayed_tools(IMPLEMENTER) if policies is None else policies
        entries = {
            McpServer.FUSED_MEMORY: self.memory.entry(),
            McpServer.ESCALATION: self.escalation.entry(**{IDENTITY_HEADER: CALLER.agent_id}),
        }
        return AgentToolBroker(
            ledger=ledger or self.ledger(), ref=ref or self.attempt, caller=CALLER,
            relayed={server: relayed[server] for server in servers},
            servers={
                server: CentralServer.from_entry(entries[server], caller=CALLER, retry_backoffs=(0.0, 0.0))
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
