"""Probe-shaped ZCode values, shared by the zcode backend and invoke tests.

The shapes follow plans/zcode-harness-probe-2026-11.md. Each builder returns
a fresh value, so no test can mutate another's copy.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

BASE_URL = 'https://api.z.ai/api/anthropic'


def measured_output() -> dict[str, Any]:
    """The ``--output-format json`` object of one successful run."""
    return {
        'sessionId': 'sess-123',
        'traceId': 'trace-1',
        'turnId': 'turn-1',
        'response': 'probe complete',
        'usage': {
            'source': 'provider',
            'modelRequestCount': 2,
            'inputTokens': 1000,
            'outputTokens': 50,
            'totalTokens': 1050,
            'cacheReadTokens': 300,
            'cacheWriteTokens': 100,
            'reasoningTokens': 0,
        },
        'eventCount': 12,
        'projection': {'status': 'completed', 'turnCount': 1},
    }


def refused_stderr(status: int = 429, *, retry_after: str | None = '9827') -> str:
    """The stderr tail of a run the provider refused (exit 1, empty stdout).

    An excerpt of the measured Z.ai dump in
    /tmp/gate-8939/cell-zcode-20261113-retry.log, with its status and its
    ``retry-after`` header value swappable; ``retry_after=None`` drops that
    header line.
    """
    retry_line = '' if retry_after is None else f"    'retry-after': '{retry_after}',\n"
    return (
        "    'request-id': '2026111318183197e9e68bf57f4d46',\n"
        f'{retry_line}'
        "    server: 'ESA',\n"
        "    'x-site-cache-status': 'DYNAMIC'\n"
        '  },\n'
        f'  responseStatus: {status},\n'
        '  statusCode: undefined\n'
        '}\n'
        'Error: Turn execution failed (traceId: 0d7110fd-887e-4e63-837a-7efac0dcb30e)\n'
    )


LOG_DATE = '2026-12-20'


def zcode_log_event(event: str, *, duration_ms: int = 0, **context: Any) -> dict[str, Any]:
    """One line of ZCode 0.17.1's JSONL log (zai-org/ZCode a9fe401e adapters/src/logging/index.ts)."""
    return {
        'timestamp': f'{LOG_DATE}T21:00:00.000Z',
        'level': 'info',
        'event': event,
        'module': 'mcp',
        'message': event,
        'durationMs': duration_ms,
        'context': context,
    }


def race_log_events(server: str = 'plan-tools') -> list[dict[str, Any]]:
    """The measured 2026-12-20 sequence: *server* connected after the 15 s tool snapshot."""
    return [
        zcode_log_event('mcp.server.connect.started', mcpServerName=server),
        zcode_log_event(
            'mcp.startup.completed', duration_ms=15015,
            statusCounts={'connecting': 1}, toolCount=0,
        ),
        zcode_log_event('mcp.tools.registered', registeredToolCount=0),
        zcode_log_event('mcp.server.connected', duration_ms=15860, mcpServerName=server),
    ]


def on_time_log_events(*servers: str, tool_count: int = 22) -> list[dict[str, Any]]:
    """Every *server* connected before the startup tool snapshot."""
    return [
        *(zcode_log_event('mcp.server.connected', mcpServerName=name) for name in servers),
        zcode_log_event(
            'mcp.startup.completed', duration_ms=900,
            statusCounts={'connected': len(servers)}, toolCount=tool_count,
        ),
        zcode_log_event('mcp.tools.registered', registeredToolCount=tool_count),
    ]


def write_zcode_log(log_dir: Path, lines: list[Any], *, date: str = LOG_DATE) -> Path:
    """Append *lines* to ``zcode-<date>.jsonl``: dicts as JSON, strings verbatim."""
    log_dir.mkdir(parents=True, exist_ok=True)
    path = log_dir / f'zcode-{date}.jsonl'
    with path.open('a') as handle:
        for line in lines:
            handle.write((line if isinstance(line, str) else json.dumps(line)) + '\n')
    return path
