"""One call to a central MCP server, and what is known of it when no answer comes.

A lost answer says nothing about the call. So this client tells a call that
certainly never arrived from one that may have, and repeats only what the
server applies once. The two failures, and every log line, name the server and
the tool, never an argument, an answer or a header.

Contract: ``plans/remote-agent-workers-prd.md`` §6.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, Self

import httpx
from shared.mcp_envelope import tool_error_text, tool_text_blocks, tool_write_failure
from shared.mcp_post import mcp_server_base, open_mcp_client
from shared.mcp_session import McpCallError, McpSession

from orchestrator.agent_tool_policies import Caller, Consequence
from orchestrator.fm_retry import fm_retry_backoffs

__all__ = ['AnswerLost', 'Answered', 'CentralServer', 'NeverDelivered']


class NeverDelivered(Exception):
    """The server never got the call, so it did nothing."""


class AnswerLost(Exception):
    """The server may have got the call, and nobody here can say what it did."""


@dataclass(frozen=True)
class Answered:
    """What the server answered."""

    result: dict[str, Any] = field(repr=False)
    """The ``CallToolResult``, as it came."""
    failure: str | None = field(repr=False)
    """Why the call did not do what it was for; None when it did."""


@dataclass(frozen=True, kw_only=True)
class CentralServer:
    """One central server as one attempt's agent reaches it. Every call greets the server anew."""

    base_url: str = field(repr=False)
    headers: Mapping[str, str] = field(repr=False)
    client_name: str
    retry_backoffs: Sequence[float] | None = None
    """The sleeps before the repeats of a call that may be repeated; None for the schedule of a server restart."""

    @classmethod
    def from_entry(
        cls, entry: Mapping[str, Any], *, caller: Caller, retry_backoffs: Sequence[float] | None = None,
    ) -> Self:
        """The server that *entry* of an ``mcpServers`` config names, as *caller* reaches it."""
        return cls(
            base_url=mcp_server_base(entry['url']), headers=MappingProxyType(dict(entry.get('headers') or {})),
            client_name=caller.agent_id, retry_backoffs=retry_backoffs)

    async def list_tools(self, *, within_secs: float) -> list[dict[str, Any]]:
        """Its tools, as it lists them."""
        listing = _Delivery(self, 'tools/list')
        body = await listing.send({}, repeatable=True, within_secs=within_secs)
        tools = body['result'].get('tools') if isinstance(body.get('result'), dict) else None
        if not isinstance(tools, list):
            raise AnswerLost('tools/list was answered with no list of tools')
        return tools

    async def call(
        self, tool: str, arguments: Mapping[str, Any], *, consequence: Consequence, within_secs: float,
    ) -> Answered:
        """Call *tool* once, or as often as it takes when *consequence* allows a repeat.

        A ``KEYED`` call carries its own ``client_op_id`` in *arguments*.
        Raises ``NeverDelivered`` or ``AnswerLost``.
        """
        delivery = _Delivery(self, 'tools/call')
        body = await delivery.send(
            {'name': tool, 'arguments': arguments}, repeatable=consequence is not Consequence.ONCE,
            within_secs=within_secs)
        return _answered(tool, body, consequence)


class _Delivery:
    """One request, and whether any post of it may have reached the server."""

    def __init__(self, server: CentralServer, method: str) -> None:
        self._server = server
        self._method = method
        self._may_have_arrived = False

    async def send(self, params: Mapping[str, Any], *, repeatable: bool, within_secs: float) -> dict[str, Any]:
        """The JSON-RPC body the server answered with."""
        session = McpSession(
            self._server.base_url, client_name=self._server.client_name, post=self._post,
            retry_backoffs=self._backoffs() if repeatable else ())
        try:
            async with asyncio.timeout(within_secs):
                body = await session.call(self._method, params, timeout=within_secs)
        except TimeoutError:
            raise self._failed(f'no answer within {within_secs} seconds') from None
        except McpCallError as failure:
            # Its text can quote the answer, and what caused it the request.
            status = '' if failure.status is None else f' {failure.status}'
            raise self._failed(f'{failure.kind.value}{status}') from None
        if not isinstance(body, dict):
            raise AnswerLost(f'{self._method} was answered with no JSON object')
        return body

    def _backoffs(self) -> Sequence[float]:
        given = self._server.retry_backoffs
        return fm_retry_backoffs() if given is None else given

    def _failed(self, what: str) -> NeverDelivered | AnswerLost:
        return AnswerLost(what) if self._may_have_arrived else NeverDelivered(what)

    async def _post(
        self, endpoint: str, message: dict[str, Any], headers: dict[str, str], timeout: float,
    ) -> httpx.Response:
        """Post *message* with the server's own headers, and note what a failure leaves open about the request."""
        before = self._may_have_arrived
        if message['method'] == self._method:
            self._may_have_arrived = True
        async with open_mcp_client() as client:
            try:
                answer = await client.post(
                    endpoint, json=message, headers={**self._server.headers, **headers}, timeout=timeout)
            except (httpx.ConnectError, httpx.ConnectTimeout):
                self._may_have_arrived = before
                raise
        if answer.is_client_error:
            self._may_have_arrived = before
        return answer


def _answered(tool: str, body: Mapping[str, Any], consequence: Consequence) -> Answered:
    if (error := body.get('error')) is not None:
        said = str(error.get('message')) if isinstance(error, dict) else str(error)
        return Answered({'content': [{'type': 'text', 'text': said}], 'isError': True}, said)
    result = body.get('result')
    if not isinstance(result, dict):
        raise AnswerLost(f'{tool} was answered with no result')
    failure = tool_error_text(result)
    if failure is None and consequence is not Consequence.NONE:
        failure = _write_failure(body, result)
    return Answered(result, failure)


def _write_failure(body: Mapping[str, Any], result: Mapping[str, Any]) -> str | None:
    """Why *result* is not a successful change; ``tool_write_failure`` would log one it cannot read."""
    if isinstance(result.get('structuredContent'), dict) or _is_object(tool_text_blocks(result)[:1]):
        return tool_write_failure(body)
    return 'the answer holds no JSON object'


def _is_object(texts: Sequence[str]) -> bool:
    try:
        return any(isinstance(json.loads(text), dict) for text in texts)
    except ValueError:
        return False
