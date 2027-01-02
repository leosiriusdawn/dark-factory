"""The stdio MCP server that stands in for one central server on an agent worker.

The agent's CLI starts one for each central server its role uses, under that
server's own name, so the agent's tool ids are the workstation's. Every request
becomes one call over the attempt's link (``agent_tool_link.py``), and the
answer is passed on as it came. The tools, their schemas and every check are
the workstation's.

The CLI waits only so long for its servers, so this imports the link and the
MCP SDK, and nothing of the orchestrator that they do not need.

Contract: ``plans/remote-agent-workers-prd.md`` §6.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from mcp import types
from mcp.server.lowlevel import Server
from mcp.server.stdio import stdio_server
from mcp.shared.exceptions import McpError
from pydantic import ValidationError

from orchestrator.agent_protocol import ToolMethod
from orchestrator.agent_tool_link import LinkedAnswer, LinkedCall, LinkLost, ask, has_link

__all__ = ['RelayedServers', 'main']

logger = logging.getLogger(__name__)

_MODULE = 'orchestrator.agent_tool_relay'


@dataclass(frozen=True)
class RelayedServers:
    """The ``mcp_lifecycle.py::McpConfigSource`` of a worker: a relay for each of *servers*, over one link."""

    servers: Sequence[str]
    link_dir: Path

    def mcp_config_json(
        self, escalation_url: str | None = None, *, escalation_identity: str | None = None,
    ) -> dict:
        """Where the servers are, and as whom they are asked, is the workstation's to know."""
        return {'mcpServers': {
            str(server): {
                'command': sys.executable,
                'args': ['-m', _MODULE, '--server', str(server), '--link', str(self.link_dir)]}
            for server in self.servers}}


@dataclass(frozen=True)
class _Relay:
    """Answers one CLI for the central server *server*."""

    server: str
    link_dir: Path

    async def serve(self) -> None:
        """Answer the requests on standard input until it ends."""
        mcp = Server(self.server)
        # Not through the SDK's decorators: they would check each call against a schema listed for that.
        mcp.request_handlers[types.ListToolsRequest] = self._list
        mcp.request_handlers[types.CallToolRequest] = self._call
        async with stdio_server() as (requests, answers):
            await mcp.run(requests, answers, mcp.create_initialization_options())

    async def _list(self, request: types.ListToolsRequest) -> types.ServerResult:
        answer = await self._ask(ToolMethod.LIST, None, {})
        try:
            return types.ServerResult(types.ListToolsResult.model_validate(answer.result))
        except ValidationError:
            said = answer.result if isinstance(answer.result, str) else 'the answer is no list of tools'
            raise McpError(types.ErrorData(code=types.INTERNAL_ERROR, message=said)) from None

    async def _call(self, request: types.CallToolRequest) -> types.ServerResult:
        answer = await self._ask(ToolMethod.CALL, request.params.name, request.params.arguments or {})
        try:
            result = types.CallToolResult.model_validate(answer.result)
        except ValidationError:
            said = answer.result if isinstance(answer.result, str) else 'the call was made, but its answer is no result'
            result = types.CallToolResult(content=[types.TextContent(type='text', text=said)], isError=True)
        return types.ServerResult(result)

    async def _ask(self, method: ToolMethod, tool: str | None, arguments: dict[str, Any]) -> LinkedAnswer:
        try:
            call = LinkedCall(
                call_id=str(uuid.uuid4()), server=self.server, method=method, tool=tool, arguments=arguments)
        except ValidationError:
            return LinkedAnswer(result='this is no call, so nothing was sent', is_error=True)
        try:
            return await ask(self.link_dir, call)
        except LinkLost as lost:
            logger.warning('call %s to %s/%s: %s', call.call_id, self.server, tool or method.value, lost)
            return LinkedAnswer(result=f'what the call did is unknown: {lost}', is_error=True)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog=_MODULE, description='Relay one central MCP server to an agent on a worker.')
    parser.add_argument('--server', required=True, metavar='NAME')
    parser.add_argument('--link', required=True, type=Path, metavar='DIRECTORY')
    options = parser.parse_args(argv)
    # Standard output is the protocol's. Only this module's own lines are told: the SDK's can quote a request.
    logging.basicConfig(stream=sys.stderr, level=logging.CRITICAL)
    logger.setLevel(logging.WARNING)
    if not has_link(options.link):
        logger.error('no worker serves tool calls in %s', options.link)
        return 1
    asyncio.run(_Relay(options.server, options.link).serve())
    return 0


if __name__ == '__main__':
    sys.exit(main())
