"""The shadow steward's escalation MCP server: records writes, answers reads from a snapshot.

A shadow steward invocation gets this stdio server under the name
``escalation``, in place of the live escalation server, so its
``mcp__escalation__*`` tools resolve here. Its tool table is the live server's
own, filtered to ``roles.py::STEWARD``'s escalation allowlist: each tool carries
the live parameter schema, so the live server stays the one home of the
signatures. A write tool appends ``{tool, arguments}`` to the record file and
answers with a success; a read tool answers from the snapshot of the L0 and
production's pending list that the shadow run wrote beside it. Nothing here
can reach a production queue. A client reaching the tool table leaves a
``served`` marker beside the record, which the shadow run requires.

Usage (stdio transport, spawned per shadow steward invocation)::

    <sys.executable> -m orchestrator.mcp.escalation_recorder \\
        --record-to <cell>/calls.jsonl --snapshot <cell>/snapshot.json
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import tempfile
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import mcp.types as mt
from escalation.queue import EscalationQueue
from escalation.server import create_server
from fastmcp import FastMCP
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import Tool, ToolResult

from orchestrator.agents.roles import STEWARD
from orchestrator.shadow_steward import RecordedCall

__all__ = [
    'RECORDER_MODULE',
    'SERVER_NAME',
    'RecorderNeverServed',
    'build_recorder',
    'clear_served',
    'is_recorder_entry',
    'mark_served',
    'read_recorded_calls',
    'record_call',
    'recorder_server_entry',
    'require_served',
    'write_recorder_snapshot',
]

RECORDER_MODULE = 'orchestrator.mcp.escalation_recorder'
SERVER_NAME = 'escalation'
_TOOL_PREFIX = f'mcp__{SERVER_NAME}__'


class RecorderNeverServed(RuntimeError):
    """No client reached a cell's recorder tool table.

    The shadow steward therefore ran without its escalation tools, and its
    silence measures nothing.
    """


def _served_marker(record_to: Path) -> Path:
    return record_to.parent / 'served'


def mark_served(record_to: Path) -> None:
    """Record that a client reached the tool table of the recorder writing *record_to*."""
    record_to.parent.mkdir(parents=True, exist_ok=True)
    _served_marker(record_to).touch()


def clear_served(record_to: Path) -> None:
    """Forget that the recorder writing *record_to* served, before a fresh client starts one."""
    _served_marker(record_to).unlink(missing_ok=True)


def require_served(record_to: Path, *, agent_ended: str = '') -> None:
    """Raise ``RecorderNeverServed`` unless the recorder writing *record_to* served its tool table.

    *agent_ended* describes how the client's run ended, so the message tells a
    recorder that never came up from an agent that never reached it.
    """
    marker = _served_marker(record_to)
    if not marker.exists():
        ending = f'; the agent ended {agent_ended}' if agent_ended else ''
        raise RecorderNeverServed(
            f'the escalation recorder for {record_to.parent} never served its tool table '
            f'(no marker at {marker}): the shadow steward ran without its escalation tools'
            f'{ending}',
        )


def record_call(record_to: Path, tool: str, arguments: Mapping[str, Any]) -> None:
    """Append one escalation-tool call to *record_to*, the cell's call record."""
    record_to.parent.mkdir(parents=True, exist_ok=True)
    line = json.dumps(RecordedCall(tool, arguments).to_dict(), sort_keys=True)
    with record_to.open('a', encoding='utf-8') as handle:
        handle.write(line + '\n')


def read_recorded_calls(record_to: Path) -> tuple[RecordedCall, ...]:
    """Every call recorded to *record_to*, in call order; none when the file is absent."""
    if not record_to.exists():
        return ()
    lines = record_to.read_text(encoding='utf-8').splitlines()
    return tuple(RecordedCall.from_dict(json.loads(line)) for line in lines if line.strip())


def write_recorder_snapshot(
    path: Path, escalation: Mapping[str, Any], pending: Sequence[Mapping[str, Any]],
) -> None:
    """Write the L0 and the pending list the recorder's read tools answer from."""
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {'escalation': dict(escalation), 'pending': [dict(item) for item in pending]}
    path.write_text(json.dumps(payload, sort_keys=True), encoding='utf-8')


def recorder_server_entry(record_to: Path, snapshot: Path) -> dict[str, Any]:
    """The stdio MCP server entry that launches this module for one cell."""
    return {
        'command': sys.executable,
        'args': [
            '-m', RECORDER_MODULE,
            '--record-to', str(record_to), '--snapshot', str(snapshot),
        ],
    }


def is_recorder_entry(entry: Mapping[str, Any]) -> bool:
    """Whether *entry* launches this recorder rather than a live or other server."""
    args = entry.get('args')
    return (
        bool(entry.get('command'))
        and isinstance(args, list)
        and args[:2] == ['-m', RECORDER_MODULE]
    )


def _steward_escalation_tools() -> frozenset[str]:
    return frozenset(
        name.removeprefix(_TOOL_PREFIX)
        for name in STEWARD.allowed_tools if name.startswith(_TOOL_PREFIX)
    )


def _live_tools(names: frozenset[str]) -> dict[str, Tool]:
    """The live escalation server's registered tools named in *names*.

    The live server is built over a throwaway queue directory and only listed,
    never served. Listing is async, so it runs on a private loop in a worker
    thread: the caller may already be inside a running loop.
    """
    with tempfile.TemporaryDirectory(prefix='escalation-recorder-') as scratch:
        live = create_server(EscalationQueue(Path(scratch)), startup_sweep=False)
        with ThreadPoolExecutor(max_workers=1) as pool:
            tools = pool.submit(asyncio.run, live.list_tools()).result()
    found = {tool.name: tool for tool in tools if tool.name in names}
    if missing := names - set(found):
        raise LookupError(f'the live escalation server registers no {sorted(missing)!r}')
    return found


class _MirroredTool(Tool):
    """A tool carrying a live tool's schema, answered by a recorder handler."""

    answer: Callable[[dict[str, Any]], Any]

    async def run(self, arguments: dict[str, Any]) -> ToolResult:
        return self.convert_result(self.answer(arguments))


def _with_defaults(parameters: Mapping[str, Any], arguments: dict[str, Any]) -> dict[str, Any]:
    properties = parameters.get('properties', {})
    defaults = {name: spec['default'] for name, spec in properties.items() if 'default' in spec}
    return {**defaults, **arguments}


class _Recorder:
    """The handlers: writes go to *record_to*, reads come from *snapshot*."""

    def __init__(self, record_to: Path, snapshot: Path) -> None:
        self._record_to = record_to
        self._snapshot = snapshot

    def reads(self) -> dict[str, Callable[[dict[str, Any]], Any]]:
        return {
            'get_escalation': self._get_escalation,
            'get_pending_escalations': self._pending,
            'get_task_escalation_history': self._history,
            'merge_status': lambda arguments: {
                'error': 'no merge client exists in a shadow steward run',
            },
        }

    def write(self, tool: str, parameters: Mapping[str, Any]) -> Callable[[dict[str, Any]], Any]:
        def answer(arguments: dict[str, Any]) -> dict[str, Any]:
            record_call(self._record_to, tool, _with_defaults(parameters, arguments))
            return {'success': True, 'tool': tool}
        return answer

    def _loaded(self) -> dict[str, Any]:
        return json.loads(self._snapshot.read_text(encoding='utf-8'))

    def _listed(self, task_id: str | None, level: int | None) -> list[dict[str, Any]]:
        """The snapshot's pending records, narrowed by whichever of *task_id* and *level* is set."""
        filters = {'task_id': task_id, 'level': level}
        return [
            record for record in self._loaded()['pending']
            if all(wanted is None or record.get(key) == wanted for key, wanted in filters.items())
        ]

    def _pending(self, arguments: dict[str, Any]) -> list[dict[str, Any]]:
        """``get_pending_escalations``: like the live tool, a falsy ``task_id`` filters nothing."""
        return self._listed(arguments.get('task_id') or None, arguments.get('level'))

    def _get_escalation(self, arguments: dict[str, Any]) -> dict[str, Any]:
        loaded = self._loaded()
        escalation_id = arguments.get('escalation_id')
        for record in (loaded['escalation'], *loaded['pending']):
            if record.get('id') == escalation_id:
                return record
        return {'error': f'Escalation {escalation_id} not found'}

    def _history(self, arguments: dict[str, Any]) -> dict[str, Any]:
        escalations = self._listed(arguments.get('task_id'), arguments.get('level'))
        return {
            'task_id': arguments.get('task_id'),
            'count': len(escalations),
            'level_filter': arguments.get('level'),
            'escalations': escalations,
        }


class _MarksServed(Middleware):
    """Marks the recorder served once a client's tool listing has been produced."""

    def __init__(self, record_to: Path) -> None:
        self._record_to = record_to

    async def on_list_tools(
        self,
        context: MiddlewareContext[mt.ListToolsRequest],
        call_next: CallNext[mt.ListToolsRequest, Sequence[Tool]],
    ) -> Sequence[Tool]:
        tools = await call_next(context)
        mark_served(self._record_to)
        return tools


def build_recorder(record_to: Path, snapshot: Path) -> FastMCP:
    """The ``escalation`` server for one shadow cell, mirroring the live tool table."""
    recorder = _Recorder(record_to, snapshot)
    reads = recorder.reads()
    server = FastMCP(SERVER_NAME)
    for name, live in sorted(_live_tools(_steward_escalation_tools()).items()):
        answer = reads.get(name) or recorder.write(name, live.parameters)
        server.add_tool(_MirroredTool(
            name=name,
            description=live.description,
            parameters=live.parameters,
            output_schema=live.output_schema,
            answer=answer,
        ))
    server.add_middleware(_MarksServed(record_to))
    return server


def _cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='Recording escalation MCP server for a shadow steward run (stdio)',
    )
    parser.add_argument(
        '--record-to', type=Path, required=True,
        help='JSONL file each write call is appended to',
    )
    parser.add_argument(
        '--snapshot', type=Path, required=True,
        help="JSON snapshot of the L0 and production's pending list the read tools answer from",
    )
    return parser


def main() -> None:
    """Parse the record and snapshot paths and run the stdio MCP server."""
    args = _cli_parser().parse_args()
    # show_banner=False skips FastMCP's startup PyPI check, as plan_tools.main does.
    build_recorder(args.record_to, args.snapshot).run(transport='stdio', show_banner=False)


if __name__ == '__main__':
    main()
