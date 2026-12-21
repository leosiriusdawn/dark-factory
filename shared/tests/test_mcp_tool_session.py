"""Tests for shared.mcp_session.McpToolSession, the async MCP client for scripts.

Every test runs against a real-socket :class:`StubMcpServer` and patches
nothing: the handshake, the reply and the failure kinds are observed on the
wire and at the session's public face.
"""
from __future__ import annotations

import threading
from collections.abc import Mapping
from typing import Any

import pytest

from shared.mcp_session import (
    MCP_PROTOCOL_VERSION,
    McpCallError,
    McpFailureKind,
    McpToolSession,
    is_timeout_failure,
)
from shared.testing_mcp_stub import StubAnswer, StubMcpServer
from shared.testing_sockets import refused_port

pytestmark = pytest.mark.medium

UPDATE_ARGS = {'id': '7', 'status': 'done'}

STATEFULNESS = pytest.mark.parametrize('stateful', [False, True], ids=['stateless', 'stateful'])


def _posted_methods(server: StubMcpServer) -> list[str]:
    return [r.body['method'] for r in server.requests if r.http_method == 'POST']


class TestEntering:
    @STATEFULNESS
    async def test_entering_handshakes_with_the_shared_protocol_and_the_given_name(self, stateful):
        with StubMcpServer(stateful=stateful) as server:
            async with McpToolSession(server.url, client_name='probe'):
                pass
            first = server.requests[0]
            methods = _posted_methods(server)

        assert first.body['method'] == 'initialize'
        assert first.body['params']['protocolVersion'] == MCP_PROTOCOL_VERSION
        assert first.body['params']['clientInfo']['name'] == 'probe'
        assert methods == ['initialize', 'notifications/initialized']

    async def test_entering_against_a_refused_port_raises_a_transport_failure(self):
        with refused_port() as port, pytest.raises(McpCallError) as excinfo:
            async with McpToolSession(f'http://127.0.0.1:{port}', client_name='probe'):
                pytest.fail('the session entered against a refused port')

        assert excinfo.value.kind is McpFailureKind.TRANSPORT


class TestCallTool:
    @STATEFULNESS
    async def test_the_reply_is_the_tool_payload_dict(self, stateful):
        with StubMcpServer(stateful=stateful, payload={'success': True}) as server:
            async with McpToolSession(server.url, client_name='probe') as session:
                reply = await session.call_tool('update_task', UPDATE_ARGS)

        assert reply == {'success': True}

    @STATEFULNESS
    async def test_a_tools_handler_answer_is_returned_as_the_reply(self, stateful):
        def tools(name: str, arguments: Mapping[str, Any]) -> Mapping[str, Any]:
            return {'tool': name, 'echo': dict(arguments)}

        with StubMcpServer(stateful=stateful, tools=tools) as server:
            async with McpToolSession(server.url, client_name='probe') as session:
                reply = await session.call_tool('get_task', {'id': '42'})
            sent = server.tool_call_arguments('get_task')

        assert reply == {'tool': 'get_task', 'echo': {'id': '42'}}
        assert sent == ({'id': '42'},)

    @STATEFULNESS
    async def test_an_is_error_answer_raises_a_tool_error_and_never_returns(self, stateful):
        with StubMcpServer(stateful=stateful, answer=StubAnswer.IS_ERROR) as server:
            async with McpToolSession(server.url, client_name='probe') as session:
                with pytest.raises(McpCallError) as excinfo:
                    await session.call_tool('update_task', UPDATE_ARGS)

        assert excinfo.value.kind is McpFailureKind.TOOL_ERROR


# The handler's own cap: a failing session must never leave a stub thread
# blocked past the test.
_HANDLER_WAIT_CAP_SECONDS = 5.0


def _blocking_tools(release: threading.Event):
    def tools(name: str, arguments: Mapping[str, Any]) -> Mapping[str, Any]:
        release.wait(_HANDLER_WAIT_CAP_SECONDS)
        return {'success': True}

    return tools


@pytest.mark.timing(reason='the per-call timeout that overrides the session default is the behaviour under test')
class TestPerCallTimeout:
    async def test_a_per_call_timeout_overrides_a_long_session_default(self):
        release = threading.Event()
        try:
            with StubMcpServer(stateful=False, tools=_blocking_tools(release)) as server:
                async with McpToolSession(server.url, client_name='probe', timeout=30) as session:
                    with pytest.raises(McpCallError) as excinfo:
                        await session.call_tool('update_task', UPDATE_ARGS, timeout=0.05)
                release.set()
        finally:
            release.set()

        assert is_timeout_failure(excinfo.value)

    async def test_no_per_call_timeout_keeps_the_session_default(self):
        release = threading.Event()
        try:
            with StubMcpServer(stateful=False, tools=_blocking_tools(release)) as server:
                async with McpToolSession(server.url, client_name='probe', timeout=0.05) as session:
                    with pytest.raises(McpCallError) as excinfo:
                        await session.call_tool('update_task', UPDATE_ARGS, timeout=None)
                release.set()
        finally:
            release.set()

        assert is_timeout_failure(excinfo.value)
