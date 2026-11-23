"""Which per-invocation MCP servers an agent session required, and whether its
transcript shows the CLI registered them.

The transcript is the only witness: the CLI runs ``--output-format json`` and
reports no MCP status, and it silently drops a server that misses MCP_TIMEOUT.
"""

from __future__ import annotations

from collections.abc import Iterable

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


def registered_mcp_servers(records: Iterable[object]) -> frozenset[str] | None:
    """Every MCP server any deferred_tools_delta offered to the agent.

    None means unknown: no delta named a single MCP tool, so the transcript
    proves nothing about how MCP tools are listed. Removals are not folded
    in, because the question is whether the server was ever offered.
    """
    servers = {
        server
        for record in records
        for name in _delta_tool_names(record)
        if (server := _server_of(name)) is not None
    }
    return frozenset(servers) if servers else None
