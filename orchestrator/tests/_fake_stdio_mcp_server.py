"""A stdlib-only stdio MCP server double, run by path with ``sys.executable -I``.

It serves newline-delimited JSON-RPC on stdio: ``ping`` answers {},
``initialize`` names the server by ``--name``, ``tools/list`` answers one tool
per ``--tool``, and notifications are ignored. On the first message it answers
it writes ``<--ready-dir>/<name>`` holding its pid: the witness that the server
was serving, and the pid a test checks is gone afterwards.

:func:`fake_server_entry` builds the Claude-format ``mcpServers`` entry that
launches it. The module imports nothing outside the standard library, because
``-I`` leaves the tests directory off ``sys.path``.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

SCRIPT = Path(__file__).resolve()


def fake_server_entry(name: str, ready_dir: Path, tools: tuple[str, ...] = ()) -> dict[str, Any]:
    """The Claude-format stdio entry that runs this server as *name*, exposing *tools*."""
    return {
        'command': sys.executable,
        'args': [
            '-I', str(SCRIPT), '--name', name, '--ready-dir', str(ready_dir),
            *(token for tool in tools for token in ('--tool', tool)),
        ],
    }


def _reply(request_id: Any, result: dict[str, Any]) -> str:
    return json.dumps({'jsonrpc': '2.0', 'id': request_id, 'result': result})


def _result(method: str, params: dict[str, Any], name: str, tools: list[str]) -> dict[str, Any]:
    if method == 'initialize':
        return {
            'protocolVersion': params.get('protocolVersion', '2025-06-18'),
            'capabilities': {'tools': {}},
            'serverInfo': {'name': name, 'version': '0'},
        }
    if method == 'tools/list':
        return {'tools': [
            {'name': tool, 'description': tool, 'inputSchema': {'type': 'object'}}
            for tool in tools
        ]}
    return {}


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument('--name', required=True)
    parser.add_argument('--ready-dir', type=Path, required=True)
    parser.add_argument('--tool', action='append', default=[])
    args = parser.parse_args(argv)
    marked = False
    for line in sys.stdin:
        try:
            message = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(message, dict) or 'id' not in message:
            continue
        if not marked:
            args.ready_dir.mkdir(parents=True, exist_ok=True)
            (args.ready_dir / args.name).write_text(str(os.getpid()))
            marked = True
        result = _result(
            str(message.get('method')), message.get('params') or {}, args.name, args.tool,
        )
        sys.stdout.write(_reply(message['id'], result) + '\n')
        sys.stdout.flush()


if __name__ == '__main__':
    main()
