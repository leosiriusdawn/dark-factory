"""Tests for shared.mcp_session.McpSession, the async MCP client.

Transport retry behaviour is driven through ``patch('httpx.AsyncClient')`` with
scripted answers: ConnectError/ReadTimeout/OSError sequences cannot be produced
cheaply by a socket. Wire facts (path, Accept, session id, clientInfo) are
observed by a real-socket :class:`shared.testing_mcp_stub.StubMcpServer`.
Everything is driven through ``initialize``/``call``/``call_tool``.
An injected ``post`` (task 6722) is observed by a recorder that answers from a
script, so no ``httpx.AsyncClient`` is involved at all.
"""
from __future__ import annotations

import asyncio
import copy
import json
import logging
import ssl
import threading
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any
from unittest.mock import AsyncMock, patch

import httpx
import pytest

from shared.mcp_envelope import EnvelopeParseError
from shared.mcp_post import MCP_POST_HEADERS
from shared.mcp_session import (
    MCP_PROTOCOL_VERSION,
    McpCallError,
    McpFailureKind,
    McpSession,
    SyncMcpSession,
    is_timeout_failure,
    read_tool_payload,
    tool_records,
)
from shared.testing_mcp_stub import (
    StubAnswer,
    StubMcpServer,
    tool_reply_body,
    wrapped_tool_reply_body,
)

pytestmark = pytest.mark.medium

BASE_URL = 'http://localhost:8002'
OK_BODY = {'jsonrpc': '2.0', 'id': 1, 'result': {'ok': True}}


def _session(retry_backoffs: Sequence[float] = ()) -> McpSession:
    return McpSession(BASE_URL, client_name='test-client', retry_backoffs=retry_backoffs)


def _response(
    status_code: int = 200,
    json_body: dict | None = None,
    session_id: str | None = None,
) -> httpx.Response:
    return httpx.Response(
        status_code=status_code,
        json=json_body or OK_BODY,
        headers={'content-type': 'application/json', **(
            {'mcp-session-id': session_id} if session_id else {}
        )},
        request=httpx.Request('POST', f'{BASE_URL}/mcp'),
    )


def _handshake(session_id: str | None = None) -> list[Any]:
    """The two answers an initialize handshake consumes."""
    return [_response(session_id=session_id), _response(status_code=202)]


@dataclass
class _Transport:
    client: AsyncMock
    sleep: AsyncMock

    def posted(self) -> list[dict]:
        return [c.kwargs['json'] for c in self.client.post.call_args_list]

    def posted_methods(self) -> list[str]:
        return [body['method'] for body in self.posted()]

    def session_header(self, index: int) -> str | None:
        return self.client.post.call_args_list[index].kwargs['headers'].get('Mcp-Session-Id')


@contextmanager
def _scripted(answers: Any) -> Iterator[_Transport]:
    """Patch the httpx client seam so each post() takes the next scripted answer."""
    client = AsyncMock()
    client.post.side_effect = answers
    with (
        patch('httpx.AsyncClient') as client_cls,
        patch('asyncio.sleep', new_callable=AsyncMock) as sleep,
    ):
        client_cls.return_value.__aenter__ = AsyncMock(return_value=client)
        client_cls.return_value.__aexit__ = AsyncMock(return_value=False)
        yield _Transport(client, sleep)


# ---------------------------------------------------------------------------
# Transport retry (moved from orchestrator/tests/test_mcp_retry.py)
# ---------------------------------------------------------------------------


class TestRequestRetry:
    async def test_succeeds_first_attempt(self):
        with _scripted([*_handshake('s1'), _response()]) as transport:
            result = await _session().call_tool('test', {})

        assert result == OK_BODY
        assert transport.posted_methods() == ['initialize', 'notifications/initialized', 'tools/call']
        assert transport.session_header(2) == 's1'

    async def test_retries_on_connect_error(self):
        fixed = (1.0, 2.0)
        answers = [
            httpx.ConnectError('Connection refused'),
            httpx.ConnectError('Connection refused'),
            *_handshake('new-session'),
        ]
        with _scripted(answers) as transport:
            await _session(fixed).initialize()

        assert transport.client.post.call_count == 4
        assert [c.args[0] for c in transport.sleep.call_args_list] == pytest.approx(list(fixed))
        assert transport.session_header(3) == 'new-session'

    async def test_retries_on_503(self):
        answers = [*_handshake(), _response(status_code=503), *_handshake(), _response()]
        with _scripted(answers) as transport:
            result = await _session((1.0,)).call_tool('t', {})

        assert result['result'] == {'ok': True}
        assert transport.posted_methods().count('tools/call') == 2

    async def test_an_exhausted_gateway_status_is_an_http_status_failure(self):
        """A 503 that outlasts the schedule is a server answer, not a lost connection."""
        answers = [*_handshake(), _response(status_code=503), *_handshake(), _response(status_code=503)]
        with _scripted(answers), pytest.raises(McpCallError) as excinfo:
            await _session((0.0,)).call_tool('t', {})

        assert excinfo.value.kind is McpFailureKind.HTTP_STATUS
        assert excinfo.value.status == 503
        assert '2 attempts' in str(excinfo.value)

    async def test_no_retry_on_400(self):
        with (
            _scripted([*_handshake(), _response(status_code=400)]) as transport,
            pytest.raises(McpCallError) as excinfo,
        ):
            await _session((1.0, 2.0)).call_tool('t', {})

        assert excinfo.value.kind is McpFailureKind.HTTP_STATUS
        assert excinfo.value.status == 400
        assert isinstance(excinfo.value.__cause__, httpx.HTTPStatusError)
        assert transport.posted_methods().count('tools/call') == 1

    async def test_exhausts_retries(self):
        fixed = (0.01, 0.01)
        with (
            _scripted(httpx.ConnectError('Connection refused')) as transport,
            pytest.raises(McpCallError) as excinfo,
        ):
            await _session(fixed).call_tool('t', {})

        err = excinfo.value
        assert transport.client.post.call_count == len(fixed) + 1
        assert err.kind is McpFailureKind.TRANSPORT
        assert isinstance(err, RuntimeError)
        assert f'{len(fixed) + 1} attempts' in str(err)
        assert 'ConnectError' in str(err)
        assert isinstance(err.__cause__, httpx.ConnectError)

    async def test_a_transient_failure_re_handshakes_before_the_retry(self):
        answers = [
            *_handshake('old'),
            httpx.ConnectError('refused'),
            *_handshake('fresh'),
            _response(),
            _response(),
        ]
        with _scripted(answers) as transport:
            session = _session((0.0,))
            await session.call_tool('t', {})
            await session.call_tool('t', {})

        assert transport.posted_methods() == [
            'initialize', 'notifications/initialized', 'tools/call',
            'initialize', 'notifications/initialized', 'tools/call', 'tools/call',
        ]
        assert transport.session_header(2) == 'old'
        assert transport.session_header(3) is None
        assert transport.session_header(5) == 'fresh'
        assert transport.session_header(6) == 'fresh'

    async def test_one_schedule_covers_the_handshake_and_the_request(self):
        answers = [
            httpx.ConnectError('refused'),
            *_handshake(),
            httpx.ConnectError('refused'),
            *_handshake(),
            _response(),
        ]
        with _scripted(answers) as transport:
            await _session((0.5, 1.5)).call_tool('t', {})

        assert [c.args[0] for c in transport.sleep.call_args_list] == [0.5, 1.5]

    async def test_a_handshake_failure_spends_the_calls_schedule(self):
        answers = [httpx.ConnectError('refused'), *_handshake(), httpx.ConnectError('refused')]
        with _scripted(answers) as transport, pytest.raises(McpCallError) as excinfo:
            await _session((0.5,)).call_tool('t', {})

        assert transport.posted_methods() == [
            'initialize', 'initialize', 'notifications/initialized', 'tools/call',
        ]
        assert '2 attempts' in str(excinfo.value)

    @pytest.mark.parametrize(
        'transient',
        [httpx.ReadTimeout(''), FileNotFoundError(2, 'No such file or directory')],
        ids=['read-timeout', 'oserror'],
    )
    async def test_retries_on_timeout_and_raw_oserror(self, transient):
        """ReadTimeout (empty str) and a raw OSError that httpx did not re-wrap
        both retry instead of escaping the loop (2026-04-20 incidents)."""
        answers = [*_handshake(), transient, *_handshake(), transient, *_handshake(), _response()]
        with _scripted(answers) as transport:
            result = await _session((0.0, 0.0)).call_tool('t', {})

        assert transport.posted_methods().count('tools/call') == 3
        assert result['result']['ok'] is True

    @pytest.mark.parametrize(
        'cause, type_name',
        [
            (FileNotFoundError(2, 'No such file or directory'), 'FileNotFoundError'),
            (httpx.ReadTimeout(''), 'ReadTimeout'),
        ],
        ids=['oserror', 'read-timeout'],
    )
    async def test_exhausted_failure_names_the_cause_type(self, cause, type_name):
        """str(cause) is empty or misleading, so the wrap must carry the type name."""
        fixed = (0.01, 0.01)
        with _scripted(cause) as transport, pytest.raises(McpCallError) as excinfo:
            await _session(fixed).call_tool('t', {})

        assert transport.client.post.call_count == len(fixed) + 1
        assert type_name in str(excinfo.value)
        assert excinfo.value.__cause__ is cause


class TestIsTimeoutFailure:
    """``is_timeout_failure`` recovers the timeout fact the exhausted-retry wrap erases."""

    async def _drive(self, cause: Exception) -> McpCallError:
        """The error a session really raises for *cause*, not an imitation of it."""
        with _scripted(cause), pytest.raises(McpCallError) as excinfo:
            await _session((0.01, 0.01)).call_tool('t', {})
        return excinfo.value

    async def test_a_real_exhausted_read_timeout_is_a_timeout(self):
        err = await self._drive(httpx.ReadTimeout(''))

        assert not isinstance(err, TimeoutError), (
            'the wrap is why a type check cannot answer this question'
        )
        assert is_timeout_failure(err)

    async def test_a_real_exhausted_connect_error_is_not_a_timeout(self):
        err = await self._drive(httpx.ConnectError('refused'))

        assert not is_timeout_failure(err)

    def test_bare_timeout_exceptions_are_timeouts(self):
        assert is_timeout_failure(httpx.TimeoutException('slow'))
        assert is_timeout_failure(httpx.ReadTimeout(''))
        assert is_timeout_failure(TimeoutError())

    def test_non_timeouts_are_not_timeouts(self):
        assert not is_timeout_failure(httpx.ConnectError('refused'))
        assert not is_timeout_failure(RuntimeError('no cause at all'))
        assert not is_timeout_failure(ValueError('unrelated'))

    def test_a_timeout_deep_in_a_none_terminated_chain_is_found(self):
        inner = RuntimeError('MCP tools/call failed after 3 attempts: ReadTimeout: ')
        inner.__cause__ = httpx.ReadTimeout('')
        outer = RuntimeError('search failed')
        outer.__cause__ = inner

        assert is_timeout_failure(outer)

    def test_a_cyclic_cause_chain_terminates(self):
        first = RuntimeError('first')
        second = RuntimeError('second')
        first.__cause__ = second
        second.__cause__ = first

        assert not is_timeout_failure(first)

    def test_a_cycle_containing_a_timeout_still_reports_it(self):
        slow = httpx.ReadTimeout('')
        wrapper = RuntimeError('wrapper')
        wrapper.__cause__ = slow
        slow.__cause__ = wrapper

        assert is_timeout_failure(wrapper)


class TestClientOpIdInjection:
    """A mutating task tool gets one client_op_id per logical call (task 2712)."""

    async def test_injects_client_op_id_for_mutating_tool(self):
        with _scripted([*_handshake(), _response()]) as transport:
            await _session().call_tool('update_task', {'id': '1'})

        op_id = transport.posted()[-1]['params']['arguments'].get('client_op_id')
        assert isinstance(op_id, str) and op_id

    async def test_same_client_op_id_across_transport_retries(self):
        """Bodies are snapshotted per post(): the payload is re-serialized each attempt."""
        bodies: list[dict] = []
        answers = iter([*_handshake(), httpx.ConnectError('x'), *_handshake(), _response()])

        async def capture_post(*args, **kwargs):
            bodies.append(copy.deepcopy(kwargs['json']))
            answer = next(answers)
            if isinstance(answer, Exception):
                raise answer
            return answer

        with _scripted(capture_post):
            await _session((0.0,)).call_tool('update_task', {'id': '1'})

        op_ids = [b['params']['arguments']['client_op_id'] for b in bodies if b['method'] == 'tools/call']
        assert len(op_ids) == 2
        assert op_ids[0] and op_ids[0] == op_ids[1]

    async def test_no_injection_for_read_tool(self):
        with _scripted([*_handshake(), _response()]) as transport:
            await _session().call_tool('get_tasks', {})

        assert 'client_op_id' not in transport.posted()[-1]['params']['arguments']

    async def test_preserves_caller_supplied_client_op_id(self):
        with _scripted([*_handshake(), _response()]) as transport:
            await _session().call_tool('update_task', {'id': '1', 'client_op_id': 'caller-set'})

        assert transport.posted()[-1]['params']['arguments']['client_op_id'] == 'caller-set'

    async def test_the_callers_arguments_are_not_written_to(self):
        arguments = {'id': '1'}
        params = {'name': 'update_task', 'arguments': {'id': '2'}}
        with _scripted([*_handshake(), _response(), _response()]) as transport:
            session = _session()
            await session.call_tool('update_task', arguments)
            await session.call('tools/call', params)

        assert arguments == {'id': '1'}
        assert params == {'name': 'update_task', 'arguments': {'id': '2'}}
        assert all('client_op_id' in body['params']['arguments'] for body in transport.posted()[2:])


class TestHandshakeRetry:
    async def test_notification_is_the_second_post_and_carries_no_id(self):
        with _scripted(_handshake()) as transport:
            await _session().initialize()

        notification = transport.posted()[1]
        assert notification['method'] == 'notifications/initialized'
        assert 'id' not in notification

    async def test_a_failed_notification_restarts_the_handshake(self):
        """The session it would have confirmed is dropped, so initialize runs again."""
        answers = [_response(session_id='lost'), httpx.ConnectError('refused'), *_handshake('kept')]
        with _scripted(answers) as transport:
            await _session((0.0,)).initialize()

        assert transport.posted_methods() == [
            'initialize', 'notifications/initialized', 'initialize', 'notifications/initialized',
        ]
        assert transport.session_header(2) is None
        assert transport.session_header(3) == 'kept'


class TestInjectedRetrySchedule:
    """The retry schedule is injected at construction (task 2706's window, task 2880's sentinel)."""

    FIXED = (0.5, 1.5, 3.0, 6.0)

    async def test_request_consumes_the_schedule_until_recovery(self):
        answers = [*_handshake(), *[httpx.ConnectError('refused')] * 4, *_handshake(), _response()]
        with _scripted(answers) as transport:
            result = await _session(self.FIXED).call_tool('t', {})

        assert result['result'] == {'ok': True}
        assert transport.posted_methods()[-1] == 'tools/call'
        assert [c.args[0] for c in transport.sleep.call_args_list] == list(self.FIXED)

    async def test_request_exhausts_the_schedule(self):
        with (
            _scripted(httpx.ConnectError('refused')) as transport,
            pytest.raises(McpCallError) as excinfo,
        ):
            await _session(self.FIXED).call_tool('t', {})

        assert transport.client.post.call_count == 5
        assert '5 attempts' in str(excinfo.value)

    async def test_the_handshake_consumes_the_schedule(self):
        answers = [_response(), *[httpx.ConnectError('refused')] * 4, *_handshake()]
        with _scripted(answers) as transport:
            await _session(self.FIXED).initialize()

        assert transport.client.post.call_count == 7
        assert [c.args[0] for c in transport.sleep.call_args_list] == list(self.FIXED)

    async def test_the_default_schedule_is_a_single_attempt(self):
        with (
            _scripted(httpx.ConnectError('refused')) as transport,
            pytest.raises(McpCallError) as excinfo,
        ):
            await McpSession(BASE_URL, client_name='test-client').call_tool('t', {})

        assert excinfo.value.kind is McpFailureKind.TRANSPORT
        assert transport.client.post.call_count == 1
        assert transport.sleep.call_count == 0


# ---------------------------------------------------------------------------
# Wire facts, observed by a real-socket stub server
# ---------------------------------------------------------------------------


def _session_headers(server: StubMcpServer) -> list[str | None]:
    return [r.headers.get('mcp-session-id') for r in server.requests]


class TestAgainstStubServer:
    async def test_initialize_advertises_the_protocol_version_and_client_name(self):
        with StubMcpServer(stateful=False) as server:
            await McpSession(server.url, client_name='alarm-poster').initialize()
            init = server.requests[0].body

        assert init['method'] == 'initialize'
        assert init['params']['protocolVersion'] == MCP_PROTOCOL_VERSION
        assert init['params']['clientInfo']['name'] == 'alarm-poster'

    async def test_every_request_hits_the_slashless_endpoint_with_the_canonical_accept(self):
        with StubMcpServer(stateful=False) as server:
            await McpSession(f'{server.url}/', client_name='c').call_tool('get_status', {})
            requests = server.requests

        assert [r.body['method'] for r in requests] == [
            'initialize', 'notifications/initialized', 'tools/call',
        ]
        assert {r.path for r in requests} == {'/mcp'}
        assert {r.headers['accept'] for r in requests} == {MCP_POST_HEADERS['Accept']}

    async def test_a_stateful_server_minted_id_is_echoed_and_never_invented(self):
        with StubMcpServer(stateful=True) as server:
            session = McpSession(server.url, client_name='c')
            await session.call_tool('get_status', {})
            await session.call_tool('get_status', {})
            sent = _session_headers(server)
            minted = server.minted_session_ids

        assert len(minted) == 1
        assert sent[0] is None
        assert sent[1:] == [minted[0]] * (len(sent) - 1)

    async def test_a_stateless_server_is_sent_no_session_id(self):
        with StubMcpServer(stateful=False) as server:
            await McpSession(server.url, client_name='c').call_tool('get_status', {})
            sent = _session_headers(server)

        assert sent == [None, None, None]

    async def test_an_sse_framed_tool_result_decodes_to_the_json_rpc_body(self):
        payload = {'statuses': {'7': 'done'}}
        with StubMcpServer(stateful=True, payload=payload) as server:
            body = await McpSession(server.url, client_name='c').call_tool('get_statuses', {})

        assert body['jsonrpc'] == '2.0'
        assert body['result']['structuredContent'] == payload

    async def test_call_auto_initializes_before_any_method(self):
        with StubMcpServer(stateful=True) as server:
            body = await McpSession(server.url, client_name='c').call('tools/list')
            methods = [r.body['method'] for r in server.requests]

        assert methods == ['initialize', 'notifications/initialized', 'tools/list']
        assert body['result'] == {'tools': []}

    async def test_a_stateful_retry_lands_in_a_fresh_session(self):
        """The dropped session is re-handshaken, so the retry is not refused 'Missing session ID'."""
        with StubMcpServer(stateful=True, unavailable_tool_calls=1) as server:
            session = McpSession(server.url, client_name='c', retry_backoffs=(0.0,))
            body = await session.call_tool('update_task', {'id': '7'})
            requests = server.requests
            minted = server.minted_session_ids

        tool_calls = [r for r in requests if r.body['method'] == 'tools/call']
        assert body['result']['structuredContent'] == {'success': True}
        assert len(minted) == 2
        assert [r.headers.get('mcp-session-id') for r in tool_calls] == list(minted)
        op_ids = {r.body['params']['arguments']['client_op_id'] for r in tool_calls}
        assert len(op_ids) == 1

    async def test_an_undecodable_body_is_a_typed_failure(self):
        with (
            StubMcpServer(stateful=False, answer=StubAnswer.NON_JSON_BODY) as server,
            pytest.raises(McpCallError) as excinfo,
        ):
            await McpSession(server.url, client_name='c').call_tool('update_task', {})

        assert excinfo.value.kind is McpFailureKind.UNDECODABLE

    async def test_gathered_calls_build_at_most_one_tls_context(self, monkeypatch):
        """At most one, not exactly one: an earlier test in this process may have built it."""
        built: list[ssl.SSLContext] = []
        create_default_context = ssl.create_default_context

        def recording(*args: Any, **kwargs: Any) -> ssl.SSLContext:
            built.append(create_default_context(*args, **kwargs))
            return built[-1]

        monkeypatch.setattr(ssl, 'create_default_context', recording)
        ids = [str(i) for i in range(5)]
        with StubMcpServer(stateful=False) as server:
            session = McpSession(server.url, client_name='c')
            await session.initialize()
            await asyncio.gather(*(session.call_tool('get_task', {'id': i}) for i in ids))
            arrived = server.tool_call_arguments('get_task')

        assert sorted(arguments['id'] for arguments in arrived) == ids
        assert len(built) <= 1


# ---------------------------------------------------------------------------
# An injected post carries every exchange (task 6722)
# ---------------------------------------------------------------------------


@dataclass
class _Posted:
    endpoint: str
    message: dict
    headers: dict
    timeout: float


class _Recorder:
    """An injected ``McpPost``: records each post and answers it from a script."""

    def __init__(self, answers: Sequence[Any]) -> None:
        self._answers = iter(answers)
        self.posts: list[_Posted] = []

    async def __call__(
        self, endpoint: str, message: dict, headers: dict, timeout: float,
    ) -> httpx.Response:
        self.posts.append(_Posted(endpoint, copy.deepcopy(message), dict(headers), timeout))
        answer = next(self._answers)
        if isinstance(answer, BaseException):
            raise answer
        return answer

    def methods(self) -> list[str]:
        return [p.message['method'] for p in self.posts]

    def timeouts(self) -> list[float]:
        return [p.timeout for p in self.posts]


@contextmanager
def _no_async_client() -> Iterator[None]:
    """Fail the test if anything builds an ``httpx.AsyncClient``."""
    def refuse(*args: Any, **kwargs: Any) -> None:
        raise AssertionError('an injected post must not open an httpx.AsyncClient')

    with patch('httpx.AsyncClient', side_effect=refuse):
        yield


class TestInjectedPost:
    async def test_every_exchange_goes_through_the_injected_post(self):
        recorder = _Recorder([*_handshake('minted'), _response()])
        with _no_async_client():
            session = McpSession(f'{BASE_URL}/', client_name='x', post=recorder)
            body = await session.call_tool('get_status', {})

        assert body == OK_BODY
        assert recorder.methods() == ['initialize', 'notifications/initialized', 'tools/call']
        assert {p.endpoint for p in recorder.posts} == {f'{BASE_URL}/mcp'}
        assert recorder.posts[0].headers == dict(MCP_POST_HEADERS)
        echoed = {**MCP_POST_HEADERS, 'Mcp-Session-Id': 'minted'}
        assert [p.headers for p in recorder.posts[1:]] == [echoed, echoed]

    async def test_a_transport_failure_of_the_injected_post_is_a_transport_failure(self):
        refused = httpx.ConnectError('refused')
        recorder = _Recorder([refused])
        with _no_async_client(), pytest.raises(McpCallError) as excinfo:
            await McpSession(BASE_URL, client_name='x', post=recorder).call_tool('t', {})

        assert excinfo.value.kind is McpFailureKind.TRANSPORT
        assert excinfo.value.__cause__ is refused


# ---------------------------------------------------------------------------
# Large replies
# ---------------------------------------------------------------------------

_MANY_OBJECTS = {'tasks': [{'id': i, 'm': {'a': 1}} for i in range(40_000)]}


class _DecodeProbe(httpx.Response):
    """A response whose ``json()`` publishes its decoding thread's CPU clock and span."""

    decoding_clock: int | None = None
    cpu_started = 0.0
    cpu_ended = 0.0

    def json(self, **kwargs: Any) -> Any:
        clock = time.pthread_getcpuclockid(threading.get_ident())
        self.cpu_started = time.clock_gettime(clock)
        self.decoding_clock = clock
        try:
            return super().json(**kwargs)
        finally:
            self.decoding_clock = None
            self.cpu_ended = time.clock_gettime(clock)

    def is_mid_decode(self, cpu_reading: float) -> bool:
        quarter = (self.cpu_ended - self.cpu_started) / 4
        return self.cpu_started + quarter < cpu_reading < self.cpu_ended - quarter


def _large_response(content: bytes) -> _DecodeProbe:
    return _DecodeProbe(
        200,
        content=content,
        headers={'content-type': 'application/json'},
        request=httpx.Request('POST', f'{BASE_URL}/mcp'),
    )


class _HeldDecode(httpx.Response):
    """A large reply from session *session_id* whose ``json()`` waits for ``release``."""

    def __init__(self, session_id: str) -> None:
        super().__init__(
            200,
            content=json.dumps(tool_reply_body(_MANY_OBJECTS)).encode(),
            headers={'content-type': 'application/json', 'mcp-session-id': session_id},
            request=httpx.Request('POST', f'{BASE_URL}/mcp'),
        )
        self.release = threading.Event()

    def json(self, **kwargs: Any) -> Any:
        self.release.wait()
        return super().json(**kwargs)


async def _call_sampling_decode(resp: _DecodeProbe) -> tuple[dict, list[float]]:
    """The reply, and the decoding thread's CPU clock as each loop turn during the decode read it."""
    session = McpSession(BASE_URL, client_name='x', post=_Recorder([*_handshake(), resp]))
    call = asyncio.create_task(session.call_tool('get_tasks', {}))
    readings: list[float] = []
    while not call.done():
        await asyncio.sleep(0)
        clock = resp.decoding_clock
        if clock is not None:
            readings.append(time.clock_gettime(clock))
    return await call, readings


class TestLargeReply:
    async def test_the_loop_turns_in_the_middle_of_a_large_decode(self):
        """Structural, not timed: a loop turn must land mid-way through the decode's own CPU progress.

        One ``json.loads`` that holds the GIL throughout lets no turn land
        there, whichever thread runs it, so decoding on the loop and a plain
        ``asyncio.to_thread`` both fail. The few attempts are for a host so
        loaded that the loop thread is not scheduled during one decode.
        """
        expected = tool_reply_body(_MANY_OBJECTS)
        content = json.dumps(expected).encode()
        turned_mid_decode = False
        for _ in range(5):
            resp = _large_response(content)
            body, readings = await _call_sampling_decode(resp)
            assert body == expected
            turned_mid_decode = any(resp.is_mid_decode(reading) for reading in readings)
            if turned_mid_decode:
                break

        assert turned_mid_decode

    async def test_a_large_sse_reply_decodes_to_the_json_rpc_body(self):
        with StubMcpServer(stateful=True, payload=_MANY_OBJECTS) as server:
            body = await McpSession(server.url, client_name='c').call_tool('get_tasks', {})

        assert body['jsonrpc'] == '2.0'
        assert body['result']['structuredContent'] == _MANY_OBJECTS

    async def test_a_large_undecodable_body_is_a_typed_failure(self):
        recorder = _Recorder([*_handshake(), _large_response(b'x' * 2_000_000)])
        with pytest.raises(McpCallError) as excinfo:
            await McpSession(BASE_URL, client_name='x', post=recorder).call_tool('get_tasks', {})

        assert excinfo.value.kind is McpFailureKind.UNDECODABLE

    async def test_a_reply_decoded_after_its_session_was_replaced_keeps_the_new_session(self):
        held = _HeldDecode('old')
        recorder = _Recorder([
            *_handshake('old'), held,
            httpx.ConnectError('server restarting'),
            *_handshake('new'), _response(), _response(),
        ])
        session = McpSession(BASE_URL, client_name='x', post=recorder)
        slow_call = asyncio.create_task(session.call_tool('get_tasks', {}))
        try:
            while len(recorder.posts) < 3:
                await asyncio.sleep(0)
            with pytest.raises(McpCallError):
                await session.call_tool('get_status', {})
            await session.call_tool('get_status', {})
            assert not slow_call.done()
        finally:
            held.release.set()
        await slow_call

        assert session.session_id == 'new'
        await session.call_tool('get_status', {})
        assert recorder.posts[-1].headers['Mcp-Session-Id'] == 'new'


@pytest.mark.timing(reason="the per-post timeout a cold session's handshake hands its post is the behaviour under test")
class TestHandshakeBudget:
    """A cold session's handshake posts spend the call's budget, capped at today's ceilings.

    The recorder answers at once, so no post waits: each ``timeout`` is a value
    passed through and asserted, never a wall-clock bound on the test.
    """

    async def test_a_short_call_timeout_bounds_every_post_of_a_cold_session(self):
        recorder = _Recorder([*_handshake(), _response()])
        await McpSession(BASE_URL, client_name='x', post=recorder).call_tool('t', {}, timeout=2)

        assert recorder.methods() == ['initialize', 'notifications/initialized', 'tools/call']
        assert recorder.timeouts() == [2, 2, 2]

    async def test_a_long_call_timeout_keeps_the_handshake_ceilings(self):
        recorder = _Recorder([*_handshake(), _response()])
        await McpSession(BASE_URL, client_name='x', post=recorder).call_tool('t', {}, timeout=120)

        assert recorder.timeouts() == [30, 10, 120]

    async def test_initialize_alone_keeps_the_handshake_ceilings(self):
        recorder = _Recorder(_handshake())
        await McpSession(BASE_URL, client_name='x', post=recorder).initialize()

        assert recorder.timeouts() == [30, 10]


def _session_warnings(caplog: pytest.LogCaptureFixture) -> list[Any]:
    return [
        r for r in caplog.records
        if r.name == 'shared.mcp_session' and r.levelno >= logging.WARNING
    ]


class TestAttemptWarnings:
    """A transient failure warns only when another attempt follows; the raised error reports the last."""

    async def test_a_single_attempt_failure_logs_no_warning(self, caplog):
        recorder = _Recorder([httpx.ConnectError('refused')])
        with (
            caplog.at_level(logging.WARNING, logger='shared.mcp_session'),
            pytest.raises(McpCallError),
        ):
            await McpSession(BASE_URL, client_name='x', post=recorder).call_tool('t', {})

        assert _session_warnings(caplog) == []

    async def test_each_retried_attempt_warns_and_the_raised_one_does_not(self, caplog):
        recorder = _Recorder([httpx.ConnectError('refused')] * 3)
        session = McpSession(BASE_URL, client_name='x', post=recorder, retry_backoffs=(0, 0))
        with (
            caplog.at_level(logging.WARNING, logger='shared.mcp_session'),
            pytest.raises(McpCallError) as excinfo,
        ):
            await session.call_tool('t', {})

        assert '3 attempts' in str(excinfo.value)
        assert len(recorder.posts) == 3
        messages = [r.getMessage() for r in _session_warnings(caplog)]
        assert len(messages) == 2, messages
        assert 'attempt 1/3' in messages[0]
        assert 'attempt 2/3' in messages[1]
        assert not any('attempt 3/3' in m for m in messages)

    async def test_a_recovered_retry_warned_once(self, caplog):
        recorder = _Recorder([httpx.ConnectError('refused'), *_handshake(), _response()])
        session = McpSession(BASE_URL, client_name='x', post=recorder, retry_backoffs=(0, 0))
        with caplog.at_level(logging.WARNING, logger='shared.mcp_session'):
            await session.call_tool('t', {})

        assert len(_session_warnings(caplog)) == 1


# ---------------------------------------------------------------------------
# read_tool_payload: the tool's value, or a typed refusal (task 6722)
# ---------------------------------------------------------------------------


def _tool_body(reply: dict) -> dict:
    return {'jsonrpc': '2.0', 'id': 1, 'result': reply}


_WRAPPED_LIST_BODY = wrapped_tool_reply_body([{'a': 1}])


class TestReadToolPayload:
    def test_a_wrap_result_list_is_returned(self):
        assert read_tool_payload('get_pending_escalations', _WRAPPED_LIST_BODY) == [{'a': 1}]

    def test_a_dict_payload_is_returned(self):
        body = _tool_body({'content': [{'type': 'text', 'text': '{"k": 1}'}], 'structuredContent': {'k': 1}})
        assert read_tool_payload('get_status', body) == {'k': 1}

    @pytest.mark.parametrize(
        'body, kind',
        [
            (
                _tool_body({'isError': True, 'content': [{'type': 'text', 'text': 'Error calling tool'}]}),
                McpFailureKind.TOOL_ERROR,
            ),
            (
                {'jsonrpc': '2.0', 'id': 1, 'error': {'code': -32602, 'message': 'Invalid params'}},
                McpFailureKind.JSON_RPC_ERROR,
            ),
            (_tool_body({'content': []}), McpFailureKind.REPLY_SHAPE),
            (_tool_body({'content': [{'type': 'text', 'text': 'not json'}]}), McpFailureKind.REPLY_SHAPE),
        ],
        ids=['is-error', 'json-rpc-error', 'empty-content', 'non-json-text'],
    )
    def test_a_reply_without_a_value_is_a_typed_refusal_naming_the_tool(self, body, kind):
        with pytest.raises(McpCallError) as excinfo:
            read_tool_payload('get_memory_status', body)

        assert excinfo.value.kind is kind
        assert 'get_memory_status' in str(excinfo.value)
        assert isinstance(excinfo.value.__cause__, EnvelopeParseError)


class TestToolRecords:
    """``tool_records`` is the list contract's one refusal, as ``call_tool``'s is the dict contract's."""

    @pytest.mark.parametrize('payload', [[{'id': 'esc-1'}], []], ids=['one-row', 'empty'])
    def test_a_list_payload_is_returned_unchanged(self, payload):
        assert tool_records('get_pending_escalations', payload) is payload

    @pytest.mark.parametrize(
        'payload',
        [{'result': []}, {'error': 'no such task'}, None, 'esc-1'],
        ids=['old-wrapper', 'error-refusal', 'null', 'str'],
    )
    def test_any_other_payload_is_a_reply_shape_failure_naming_the_tool(self, payload):
        with pytest.raises(McpCallError) as excinfo:
            tool_records('get_task_escalations', payload)

        assert excinfo.value.kind is McpFailureKind.REPLY_SHAPE
        assert 'get_task_escalations' in str(excinfo.value)
        assert repr(payload)[:20] in str(excinfo.value)


_EMPTY_WRAPPED_LIST_BODY = wrapped_tool_reply_body([])

_DICT_BODY = _tool_body({'content': [{'type': 'text', 'text': '{"k": 1}'}], 'structuredContent': {'k': 1}})

_IS_ERROR_BODY = _tool_body({'isError': True, 'content': [{'type': 'text', 'text': 'Error calling tool'}]})


@contextmanager
def _serving(tools_call_body: dict) -> Iterator[SyncMcpSession]:
    """A SyncMcpSession whose every tools/call is answered *tools_call_body*, after a stub handshake.

    StubMcpServer cannot serve an arbitrary body, so it arrives through an
    injected ``httpx.Client`` over a ``MockTransport``.
    """

    def answer(request: httpx.Request) -> httpx.Response:
        message = json.loads(request.content)
        if 'id' not in message:
            return httpx.Response(202)
        if message['method'] == 'initialize':
            return httpx.Response(200, json={'jsonrpc': '2.0', 'id': message['id'], 'result': {}})
        return httpx.Response(200, json={**tools_call_body, 'id': message['id']})

    with (
        httpx.Client(transport=httpx.MockTransport(answer)) as client,
        SyncMcpSession(BASE_URL, client_name='x', http_client=client) as session,
    ):
        yield session


class TestSyncSessionReads:
    """SyncMcpSession's two reads: ``call_tool_payload`` answers any JSON value, ``call_tool`` only a dict."""

    def test_call_tool_refuses_a_list_reply_as_a_reply_shape_failure(self):
        with _serving(_WRAPPED_LIST_BODY) as session, pytest.raises(McpCallError) as excinfo:
            session.call_tool('get_pending_escalations', {})

        assert excinfo.value.kind is McpFailureKind.REPLY_SHAPE

    def test_call_tool_payload_returns_a_wrap_result_list(self):
        with _serving(_WRAPPED_LIST_BODY) as session:
            assert session.call_tool_payload('get_pending_escalations', {}) == [{'a': 1}]

    def test_call_tool_payload_returns_an_empty_wrap_result_list(self):
        with _serving(_EMPTY_WRAPPED_LIST_BODY) as session:
            assert session.call_tool_payload('get_pending_escalations', {}) == []

    def test_call_tool_payload_returns_a_dict_payload_unchanged(self):
        with _serving(_DICT_BODY) as session:
            assert session.call_tool_payload('get_status', {}) == {'k': 1}

    def test_call_tool_payload_raises_a_tool_error_naming_the_tool(self):
        with _serving(_IS_ERROR_BODY) as session, pytest.raises(McpCallError) as excinfo:
            session.call_tool_payload('get_pending_escalations', {})

        assert excinfo.value.kind is McpFailureKind.TOOL_ERROR
        assert 'get_pending_escalations' in str(excinfo.value)
