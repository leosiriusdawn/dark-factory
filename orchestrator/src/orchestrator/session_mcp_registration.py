"""Which per-invocation MCP servers an agent session required, whether it lost
one, and how the workflow recovers it.

The transcript is the only witness: the CLI runs ``--output-format json`` and
reports no MCP status, and it silently drops a server that misses MCP_TIMEOUT.
A loss is caught either during the session, by the watchdog's startup MCP
watch (``AgentResult.failed_mcp_servers``), or after it, from the transcript.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from pathlib import Path

from escalation.models import Escalation
from shared.cli_invoke import read_transcript_records, transcript_evidence
from shared.cli_result import AgentResult
from shared.mcp_connect_status import FailedMcpServer, delta_attachment, latest_failed_servers

from orchestrator.agents.roles import AgentRole

PLAN_TOOLS_MCP_SERVER = 'plan-tools'
VERDICT_TOOLS_MCP_SERVER = 'verdict-tools'
_FAMILY_SERVERS = {'plan_tools': PLAN_TOOLS_MCP_SERVER, 'verdict_tools': VERDICT_TOOLS_MCP_SERVER}
#: The servers spawned for one invocation and bound to its worktree; neither reaches a shared service.
PER_INVOCATION_MCP_SERVERS = frozenset(_FAMILY_SERVERS.values())

_MCP_TOOL_PREFIX = 'mcp__'
_DELTA_NAME_FIELDS = ('addedNames', 'readdedNames')


def _server_of(tool_name: object) -> str | None:
    """``mcp__<server>__<tool>`` -> ``<server>``; anything else -> None."""
    if not isinstance(tool_name, str) or not tool_name.startswith(_MCP_TOOL_PREFIX):
        return None
    server, sep, _tool = tool_name.removeprefix(_MCP_TOOL_PREFIX).partition('__')
    return server if sep and server else None


def _delta_tool_names(record: object) -> list[object]:
    attachment = delta_attachment(record)
    if attachment is None:
        return []
    names: list[object] = []
    for field in _DELTA_NAME_FIELDS:
        value = attachment.get(field)
        if isinstance(value, list):
            names.extend(value)
    return names


def _servers_named(tool_names: Iterable[object]) -> set[str]:
    return {server for name in tool_names if (server := _server_of(name)) is not None}


def registered_mcp_servers(records: Iterable[object]) -> frozenset[str] | None:
    """Every MCP server a deferred_tools_delta offered to the agent or the agent called.

    None means unknown: no delta named a single MCP tool, so the transcript
    proves nothing about how MCP tools are listed, whatever the agent called.
    Removals are not folded in, because the question is whether the server
    was ever offered.
    """
    dict_records = [record for record in records if isinstance(record, dict)]
    offered = _servers_named(name for record in dict_records for name in _delta_tool_names(record))
    if not offered:
        return None
    called = _servers_named(transcript_evidence(dict_records).other_tool_uses)
    return frozenset(offered | called)


def required_session_servers(role: AgentRole) -> frozenset[str]:
    """The per-invocation servers *role*'s transcript must show registered.

    plan-tools counts only when the role holds a plan-tools grant: the server
    registers just the granted tools, so a zero-grant role's transcript never
    lists it. verdict-tools always registers exactly one tool for its role.
    """
    return frozenset(
        server
        for family, server in _FAMILY_SERVERS.items()
        if family in role.mcp_families
        and (server != PLAN_TOOLS_MCP_SERVER or role.plan_tools_grants)
    )


async def unregistered_session_servers(
    role: AgentRole, config_dir: Path | None, session_id: str,
) -> frozenset[str]:
    """Required servers the session's transcript shows never registered.

    Claims a server missing only on positive evidence: an absent transcript,
    or one that proves nothing about MCP listing, misses nothing.
    """
    required = required_session_servers(role)
    if not required or config_dir is None or not session_id:
        return frozenset()
    records = await asyncio.to_thread(read_transcript_records, config_dir, session_id)
    registered = registered_mcp_servers(records or [])
    return required - registered if registered is not None else frozenset()


class McpLossPath(StrEnum):
    """Where a lost required server was caught."""

    #: The watchdog's MCP watch ended the session before its work.
    STARTUP_POLL = 'startup_poll'
    #: The session ran to its end; its transcript shows the server never registered.
    POST_SESSION = 'post_session'


@dataclass(frozen=True)
class SessionMcpLoss:
    """A session that lost required per-invocation servers, and the CLI's error code for each."""

    path: McpLossPath
    session_id: str
    servers: frozenset[str]
    error_codes: Mapping[str, str | None]

    def __post_init__(self) -> None:
        if not self.servers:
            raise ValueError(f'SessionMcpLoss: servers is empty (error_codes={dict(self.error_codes)})')
        if set(self.error_codes) != set(self.servers):
            raise ValueError(
                f'SessionMcpLoss: error_codes keys {sorted(self.error_codes)} differ from '
                f'servers {sorted(self.servers)}'
            )


#: Sessions one invocation may run to recover a lost server: the first plus two resumes.
MCP_RECOVERY_MAX_ATTEMPTS = 3


async def session_mcp_loss(
    role: AgentRole,
    result: AgentResult,
    *,
    config_dir: Path | None,
    session_id: str,
) -> SessionMcpLoss | None:
    """The required servers *role*'s session *session_id* lost, or None.

    A run the watchdog ended on a connect failure is a startup loss, read off
    *result*. Otherwise the transcript is read once, off the loop, and a
    server is lost only on positive evidence: an absent transcript, or one
    that proves nothing about MCP listing, loses nothing.
    """
    failed: tuple[FailedMcpServer, ...] = getattr(result, 'failed_mcp_servers', ())
    if failed:
        return SessionMcpLoss(
            path=McpLossPath.STARTUP_POLL,
            session_id=session_id,
            servers=frozenset(server.name for server in failed),
            error_codes={server.name: server.error_code for server in failed},
        )
    required = required_session_servers(role)
    if not required or config_dir is None or not session_id:
        return None
    records = await asyncio.to_thread(read_transcript_records, config_dir, session_id)
    registered = registered_mcp_servers(records or [])
    if registered is None or not (missing := required - registered):
        return None
    codes = latest_failed_servers(records or [])
    return SessionMcpLoss(
        path=McpLossPath.POST_SESSION,
        session_id=session_id,
        servers=missing,
        error_codes={server: codes.get(server) for server in missing},
    )


def mcp_reconnect_resume_prompt(servers: frozenset[str]) -> str:
    """The continuation a session resumed to reconnect *servers* receives."""
    named = ', '.join(sorted(servers))
    return (
        f'Your MCP server(s) {named} failed to connect earlier in this session, so '
        f'their tools were missing. This resumed session retried the connection. '
        f'If you already finished work those tools record (a plan, marked steps, a '
        f'verdict), record it with them now rather than redoing it, then continue '
        f'where you left off. The orchestrator is closing any infra_issue escalation '
        f'you filed about {named}; do not raise it again.'
    )


def escalations_about_lost_servers(
    pending: Iterable[Escalation],
    *,
    role_name: str,
    servers: frozenset[str],
    since: datetime,
) -> list[Escalation]:
    """The pending level-0 infra_issue escalations *role_name* filed since *since* about a lost server.

    Agent escalations carry no server field, so naming a lost server in the
    summary or detail is the only tie to this loss.
    """
    selected: list[Escalation] = []
    for escalation in pending:
        if (
            escalation.status != 'pending'
            or escalation.level != 0
            or escalation.category != 'infra_issue'
            or escalation.agent_role != role_name
        ):
            continue
        try:
            filed_at = datetime.fromisoformat(escalation.timestamp)
        except ValueError:
            continue
        if filed_at.tzinfo is None or filed_at < since:
            continue
        text = f'{escalation.summary}\n{escalation.detail}'
        if any(server in text for server in servers):
            selected.append(escalation)
    return selected
