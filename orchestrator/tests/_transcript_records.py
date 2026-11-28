"""Claude CLI transcript records, built in the shapes the CLI writes them.

The one test-side copy of the record shapes
orchestrator/src/orchestrator/session_mcp_registration.py reads, so a change
in the CLI's format is fixed in one place.
"""

from __future__ import annotations

import json
from collections.abc import Iterable

WITHOUT_PLAN_TOOLS = ('Bash', 'mcp__fused-memory__search', 'mcp__escalation__escalate_info')
WITH_PLAN_TOOLS = (*WITHOUT_PLAN_TOOLS, 'mcp__plan-tools__create_plan')

USER = {'type': 'user', 'message': {'role': 'user', 'content': 'go'}}
ASSISTANT = {'type': 'assistant', 'message': {'role': 'assistant', 'content': []}}


def deferred_tools_delta(
    added: Iterable[str] = (), readded: Iterable[str] = (), removed: Iterable[str] = (),
) -> dict:
    """The attachment record listing the tools the CLI deferred, MCP tools among them."""
    return {
        'type': 'attachment',
        'attachment': {
            'type': 'deferred_tools_delta',
            'addedNames': list(added),
            'removedNames': list(removed),
            'readdedNames': list(readded),
            'pendingMcpServers': [],
            'needsAuthMcpServers': [],
        },
    }


def assistant_tool_use(name: str) -> dict:
    """An assistant turn calling the tool *name*."""
    return {
        'type': 'assistant',
        'message': {
            'role': 'assistant',
            'content': [{'type': 'tool_use', 'id': 'toolu_01', 'name': name, 'input': {}}],
        },
    }


def to_jsonl(records: Iterable[dict]) -> str:
    """*records* as transcript file text: one JSON object per line."""
    return ''.join(json.dumps(record) + '\n' for record in records)
