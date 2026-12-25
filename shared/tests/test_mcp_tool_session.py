"""Tests for shared.mcp_session.McpToolSession, the async MCP client for scripts.

Every test runs against a real-socket :class:`StubMcpServer` and patches
nothing: the handshake, the reply and the failure kinds are observed on the
wire and at the session's public face.
"""
from __future__ import annotations

import contextlib
import json
import threading
from collections.abc import Iterator, Mapping
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

from shared.mcp_session import (
    MCP_PROTOCOL_VERSION,
    McpCallError,
    McpFailureKind,
    McpToolSession,
    is_timeout_failure,
)
from shared.testing_mcp_stub import StubAnswer, StubMcpServer, tool_reply_body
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

    async def test_a_call_outside_the_block_raises(self):
        with StubMcpServer(stateful=False) as server:
            session = McpToolSession(server.url, client_name='probe')
            async with session:
                pass
            with pytest.raises(RuntimeError, match='async with'):
                await session.call_tool('update_task', UPDATE_ARGS)


class TestExiting:
    async def test_exit_releases_the_session_a_stateful_server_minted(self):
        with StubMcpServer(stateful=True) as server:
            async with McpToolSession(server.url, client_name='probe') as session:
                await session.call_tool('update_task', UPDATE_ARGS)
            minted = server.minted_session_ids
            still_open = server.open_session_ids

        assert len(minted) == 1
        assert still_open == frozenset()

    async def test_exit_after_a_failed_call_still_releases_the_session(self):
        with StubMcpServer(stateful=True, answer=StubAnswer.IS_ERROR) as server:
            with pytest.raises(McpCallError):
                async with McpToolSession(server.url, client_name='probe') as session:
                    await session.call_tool('update_task', UPDATE_ARGS)
            minted = server.minted_session_ids
            still_open = server.open_session_ids

        assert len(minted) == 1
        assert still_open == frozenset()

    async def test_exit_from_a_stateless_server_sends_no_release(self):
        with StubMcpServer(stateful=False) as server:
            async with McpToolSession(server.url, client_name='probe') as session:
                await session.call_tool('update_task', UPDATE_ARGS)
            verbs = {r.http_method for r in server.requests}

        assert verbs == {'POST'}

    async def test_a_failed_release_never_raises(self):
        with StubMcpServer(stateful=True) as server:
            async with McpToolSession(server.url, client_name='probe') as session:
                reply = await session.call_tool('update_task', UPDATE_ARGS)
                server.close()

        assert reply == {'success': True}

    async def test_each_entry_handshakes_afresh_and_releases_its_own_session(self):
        with StubMcpServer(stateful=True) as server:
            session = McpToolSession(server.url, client_name='probe')
            for _ in range(2):
                async with session:
                    await session.call_tool('update_task', UPDATE_ARGS)
            minted = server.minted_session_ids
            still_open = server.open_session_ids
            calls = server.tool_call_arguments('update_task')

        assert len(set(minted)) == 2
        assert still_open == frozenset()
        assert len(calls) == 2


class _KeepAliveHandler(BaseHTTPRequestHandler):
    """Answers an MCP exchange over HTTP/1.1 keep-alive, recording each request's client port."""

    protocol_version = 'HTTP/1.1'
    client_ports: list[int]

    def log_message(self, format: str, *args: Any) -> None:
        return

    def do_POST(self) -> None:
        self.client_ports.append(self.client_address[1])
        message = json.loads(self.rfile.read(int(self.headers['content-length'])))
        if 'id' not in message:
            body = b''
            self.send_response(202)
        else:
            body = json.dumps(tool_reply_body({'success': True}, request_id=message['id'])).encode()
            self.send_response(200)
            self.send_header('content-type', 'application/json')
        self.send_header('content-length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)


@contextlib.contextmanager
def _keep_alive_server() -> Iterator[tuple[str, list[int]]]:
    ports: list[int] = []
    handler = type('_Recording', (_KeepAliveHandler,), {'client_ports': ports})
    httpd = ThreadingHTTPServer(('127.0.0.1', 0), handler)
    thread = threading.Thread(target=httpd.serve_forever, kwargs={'poll_interval': 0.01}, daemon=True)
    thread.start()
    try:
        yield f'http://127.0.0.1:{httpd.server_address[1]}', ports
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join()


class TestPooling:
    async def test_every_post_of_a_block_rides_one_connection(self):
        with _keep_alive_server() as (url, ports):
            async with McpToolSession(url, client_name='probe') as session:
                for _ in range(3):
                    await session.call_tool('update_task', UPDATE_ARGS)

        # initialize, notifications/initialized and three tools/call posts.
        assert len(ports) == 5
        assert len(set(ports)) == 1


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
