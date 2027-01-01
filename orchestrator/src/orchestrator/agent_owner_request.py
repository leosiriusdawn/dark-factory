"""Ask the running orchestrator that owns the project to carry out an operator's request.

A command tries the project lock first and acts itself while that is free.
When it is taken, the request goes to the loopback MCP server of whoever has
it, and nothing is changed here.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from shared.mcp_session import McpCallError, SyncMcpSession

from orchestrator.config import EscalationConfig
from orchestrator.mcp_lifecycle import escalation_mcp_url
from orchestrator.project_lock import ProjectLocked

__all__ = ['RequestRefused', 'ask_owner']


class RequestRefused(Exception):
    """The request was not carried out, and the message says why."""


def ask_owner(
    escalation: EscalationConfig, locked: ProjectLocked, tool: str, arguments: Mapping[str, Any], *,
    timeout_secs: float,
) -> dict[str, Any]:
    """What *tool* of the process that holds the project answered; ``RequestRefused`` if that is a refusal or nothing."""
    url = escalation_mcp_url(escalation)
    server = url.removesuffix('/mcp')  # The session adds the path itself.
    try:
        with SyncMcpSession(server, client_name='orchestrator-agent-host', timeout=timeout_secs) as session:
            answer = session.call_tool(tool, dict(arguments))
    except McpCallError as unanswered:
        raise RequestRefused(
            f'the project is owned by another process ({locked}), and its MCP server at {url} '
            f'did not carry the request out: {unanswered}') from unanswered
    if 'error' in answer:
        raise RequestRefused(f'{answer.get("code")}: {answer["error"]}')
    return answer
