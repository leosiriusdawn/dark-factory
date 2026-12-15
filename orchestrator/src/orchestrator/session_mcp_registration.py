"""Which per-invocation MCP servers an agent session required, and whether its
transcript shows the CLI registered them.

The transcript is the only witness: the CLI runs ``--output-format json`` and
reports no MCP status, and it silently drops a server that misses MCP_TIMEOUT.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterable
from pathlib import Path

from shared.cli_invoke import read_transcript_records, transcript_evidence

from orchestrator.agents.roles import AgentRole

PLAN_TOOLS_MCP_SERVER = 'plan-tools'
VERDICT_TOOLS_MCP_SERVER = 'verdict-tools'
_FAMILY_SERVERS = {'plan_tools': PLAN_TOOLS_MCP_SERVER, 'verdict_tools': VERDICT_TOOLS_MCP_SERVER}
#: The servers spawned for one invocation and bound to its worktree; neither reaches a shared service.
PER_INVOCATION_MCP_SERVERS = frozenset(_FAMILY_SERVERS.values())

DEFERRED_TOOLS_DELTA = 'deferred_tools_delta'

_MCP_TOOL_PREFIX = 'mcp__'
_DELTA_NAME_FIELDS = ('addedNames', 'readdedNames')


def _server_of(tool_name: object) -> str | None:
    """``mcp__<server>__<tool>`` -> ``<server>``; anything else -> None."""
    if not isinstance(tool_name, str) or not tool_name.startswith(_MCP_TOOL_PREFIX):
        return None
    server, sep, _tool = tool_name.removeprefix(_MCP_TOOL_PREFIX).partition('__')
    return server if sep and server else None


def _delta_tool_names(record: object) -> list[object]:
    if not isinstance(record, dict) or record.get('type') != 'attachment':
        return []
    attachment = record.get('attachment')
    if not isinstance(attachment, dict) or attachment.get('type') != DEFERRED_TOOLS_DELTA:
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
