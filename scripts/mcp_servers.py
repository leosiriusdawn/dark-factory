"""The client side scripts/ jobs use to find and call the fleet's MCP servers.

Where the escalation and fused-memory servers are, how to call one of their
tools, and how a store call's failure becomes one exception. It imports only
shared and dashboard, so every script can import it and none is imported back.
"""

from __future__ import annotations

import argparse
import functools
import os
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, Final

from dashboard.config import DEFAULT_FUSED_MEMORY_URLS, DashboardConfig
from shared.mcp_post import mcp_server_base
from shared.mcp_session import SyncMcpSession

__all__ = [
    'FUSED_MEMORY_URL_ENV',
    'EscalationUnconfigured',
    'Post',
    'ToolCall',
    'add_fused_memory_url_argument',
    'call_tool',
    'escalation_url',
    'fused_memory_url',
    'tool_call',
]

FUSED_MEMORY_URL_ENV: Final = 'FUSED_MEMORY_MCP_URL'


# ---------------------------------------------------------------------------
# Where the servers are.


def fused_memory_url(env: Mapping[str, str] = os.environ, *, override: str | None = None) -> str:
    """The fused-memory base URL: *override*, else ``$FUSED_MEMORY_MCP_URL``, else the dashboard default."""
    return override or env.get(FUSED_MEMORY_URL_ENV, DEFAULT_FUSED_MEMORY_URLS[0])


def add_fused_memory_url_argument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        '--fused-memory-url',
        default=None,
        help=f'fused-memory base URL (default: ${FUSED_MEMORY_URL_ENV} or {DEFAULT_FUSED_MEMORY_URLS[0]})',
    )


class EscalationUnconfigured(LookupError):
    """The project's orchestrator config names no escalation server."""


def escalation_url(project_root: Path) -> str:
    """The escalation server's MCP URL from *project_root*'s orchestrator config."""
    config = DashboardConfig(project_root=project_root)
    url = config.escalation_urls.get(config.project_root.name)
    if url is None:
        raise EscalationUnconfigured(f'{config.project_root} configures no escalation server (escalation.port)')
    return url


# ---------------------------------------------------------------------------
# Calling a tool.

ToolCall = Callable[[str, dict[str, object]], Mapping[str, object]]
"""One MCP tool call: tool name and arguments in, the tool's reply out."""

Post = Callable[..., Any]
"""``post(url, tool, arguments, *, timeout)``: one MCP tool call to the server at *url*, returning the tool's raw reply."""


def call_tool(base_url: str, tool: str, arguments: Mapping[str, Any], *, client_name: str, timeout: float) -> dict:
    """Call *tool* over a session of its own; *base_url* may be the server base or its ``/mcp`` endpoint."""
    with SyncMcpSession(mcp_server_base(base_url), client_name=client_name, timeout=timeout) as session:
        return session.call_tool(tool, arguments)


def tool_call(base_url: str, *, client_name: str, timeout: float) -> ToolCall:
    """A :data:`ToolCall` bound to the server at *base_url*, opening one session per call."""
    return functools.partial(call_tool, base_url, client_name=client_name, timeout=timeout)
