"""Tests for dashboard.data.mcp_client — the dashboard's only MCP egress."""

from __future__ import annotations

import asyncio
import json
import logging
import sys
from collections.abc import Callable
from unittest.mock import AsyncMock

import httpx
import pytest
from _dashboard_helpers import (
    IS_ERROR_REPLY,
    SessionAwareHandler,
    cold_session_responses,
    json_reply,
    mcp_init_response,
    mcp_notify_response,
    mcp_sse_tool_response,
    mcp_tool_response,
    sse_reply_without_a_data_line,
)
from shared.mcp_post import MCP_POST_HEADERS, mcp_endpoint_url
from shared.mcp_session import McpFailureKind
from shared.testing_own_time import run_on_own_time

from dashboard.data import mcp_client, mcp_fanout
from dashboard.data.mcp_client import McpReplyError, enclosing_deadline, mcp_tool_call

pytestmark = pytest.mark.medium

#: A fresh interpreter importing one dashboard.data module, bounded by the
#: child's own time rather than the host's wall clock.
_PROBE_OWN_TIME_BUDGET_SECS = 60.0

#: Zero-sleep yields allowed for a posted call to reach the stub's dispatch.
_MAX_DISPATCH_YIELDS = 10_000


@pytest.fixture(autouse=True)
def _clean_sessions():
    """Reset the session cache and the fan-out failure streaks around each test."""
    mcp_client.reset_sessions()
    mcp_fanout.reset_failure_streaks()
    yield
    mcp_client.reset_sessions()
    mcp_fanout.reset_failure_streaks()


async def _call_answered_with(make_reply: Callable[[], httpx.Response]):
    """``mcp_tool_call`` over a MockTransport whose handshake succeeds and whose ``tools/call`` gets *make_reply*."""
    handler = SessionAwareHandler(make_raw_tool_response=make_reply)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        return await mcp_tool_call(client, 'http://localhost:8000', 'get_status', {})


def _wrap_result_reply(value: list) -> dict:
    """fastmcp 3.2.2's reply for a tool whose return annotation is not a plain object.

    The value rides in ``structuredContent['result']``, flagged by
    ``_meta.fastmcp.wrap_result``; an empty list carries no content blocks.
    """
    content = [{'type': 'text', 'text': json.dumps(value)}] if value else []
    return {
        'jsonrpc': '2.0', 'id': 1,
        'result': {
            '_meta': {'fastmcp': {'wrap_result': True}},
            'content': content,
            'structuredContent': {'result': value},
            'isError': False,
        },
    }


# ── layering (PRD B12) ──────────────────────────────────────────


def test_importing_mcp_fanout_does_not_load_memory() -> None:
    probe = 'import sys, dashboard.data.mcp_fanout; print("dashboard.data.memory" in sys.modules)'
    completed = run_on_own_time([sys.executable, '-c', probe], budget=_PROBE_OWN_TIME_BUDGET_SECS)
    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == 'False', (
        'importing dashboard.data.mcp_fanout loads dashboard.data.memory: '
        'the fan-out sits below the memory readers'
    )


#: The modules above the egress: importing mcp_client must load neither.
_ABOVE_THE_EGRESS = ('dashboard.data.mcp_fanout', 'dashboard.data.memory')


def test_importing_mcp_client_loads_neither_the_fanout_nor_memory() -> None:
    probe = (
        'import sys, dashboard.data.mcp_client; '
        f'print(sorted(m for m in {_ABOVE_THE_EGRESS!r} if m in sys.modules))'
    )
    completed = run_on_own_time([sys.executable, '-c', probe], budget=_PROBE_OWN_TIME_BUDGET_SECS)
    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == '[]', (
        f'importing dashboard.data.mcp_client loads {completed.stdout.strip()}: '
        'the egress sits below both'
    )


# ── D13: which failures evict the cached session ────────────────


def _initialize_posts(handler: SessionAwareHandler) -> int:
    return [c['method'] for c in handler.calls].count('initialize')


def _answer_cleanly(handler: SessionAwareHandler) -> None:
    """Turn every failure knob off, so the next ``tools/call`` gets a clean reply."""
    handler.error_on_tool = None
    handler.error_status = None
    handler.hang_always = False
    handler.make_raw_tool_response = None


class TestEvictionMatrix:
    """``mcp_tool_call`` evicts its cached session on a hang-shaped exit only.

    Eviction is observed at the public seam: a second call on the same client
    re-runs the handshake, so the stub sees two ``initialize`` posts; a kept
    session sees one. ``McpSession.call_tool`` has no knowledge of the cache,
    so the eviction can only happen here, and every MCP caller passes through
    here, ``task_runtime._probe_one`` included.
    """

    URL = 'http://localhost:8000'

    @pytest.mark.parametrize(
        ('knobs', 'raised', 'handshakes'),
        [
            pytest.param({}, None, 1, id='clean-reply-kept'),
            pytest.param(
                {'make_raw_tool_response': lambda: json_reply(IS_ERROR_REPLY)},
                McpReplyError, 1, id='reply-error-kept',
            ),
            pytest.param({'error_status': 500}, httpx.HTTPStatusError, 1, id='http-status-kept'),
            pytest.param(
                {'error_on_tool': httpx.ReadTimeout('')}, httpx.ReadTimeout, 2,
                id='httpx-timeout-evicted',
            ),
            pytest.param(
                {'error_on_tool': TimeoutError('slow')}, TimeoutError, 2,
                id='builtin-timeout-evicted',
            ),
        ],
    )
    async def test_a_failure_evicts_only_when_hang_shaped(self, knobs, raised, handshakes):
        handler = SessionAwareHandler({'ok': True}, **knobs)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            if raised is None:
                assert await mcp_tool_call(client, self.URL, 'get_status', {}) == {'ok': True}
            else:
                with pytest.raises(raised) as excinfo:
                    await mcp_tool_call(client, self.URL, 'get_status', {})
                assert type(excinfo.value) is raised, (
                    f'the failure must propagate as its own type, got {type(excinfo.value)}'
                )
            _answer_cleanly(handler)
            assert await mcp_tool_call(client, self.URL, 'get_status', {}) == {'ok': True}

        assert _initialize_posts(handler) == handshakes, (
            f'expected {handshakes} initialize post(s) across the two calls, '
            f'saw {_initialize_posts(handler)}'
        )

    async def test_a_cancelled_call_evicts_the_session(self):
        handler = SessionAwareHandler({'ok': True}, hang_always=True)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            hung = asyncio.create_task(mcp_tool_call(client, self.URL, 'get_status', {}))
            for _ in range(_MAX_DISPATCH_YIELDS):
                if handler.tool_calls:
                    break
                await asyncio.sleep(0)
            assert handler.tool_calls == 1, 'the hang must be in tools/call'

            hung.cancel()
            with pytest.raises(asyncio.CancelledError):
                await hung
            await mcp_client.cancel_inflight_exchanges()

            _answer_cleanly(handler)
            assert await mcp_tool_call(client, self.URL, 'get_status', {}) == {'ok': True}

        assert _initialize_posts(handler) == 2, (
            'a session cancelled mid-post must be evicted, or every later '
            'poll reuses the wedged session and hangs identically'
        )


# ── D13: the session reset leaves the fan-out's streaks alone ───


def test_reset_sessions_does_not_reset_fanout_failure_streaks(caplog):
    """A streak open before ``reset_sessions`` stays open after it."""
    caplog.set_level(logging.DEBUG, logger='dashboard.data.mcp_fanout')
    mcp_fanout.log_fanout_failure('probe', 'http://a', httpx.ConnectError('x'))

    mcp_client.reset_sessions()
    caplog.clear()
    mcp_fanout.log_fanout_failure('probe', 'http://a', httpx.ConnectError('x'))

    levels = [r.levelno for r in caplog.records if r.name == 'dashboard.data.mcp_fanout']
    assert levels == [logging.DEBUG], (
        f'the repeat failure must stay a DEBUG repeat of the open streak, got {levels}'
    )


# ── mcp_tool_call ───────────────────────────────────────────────


class TestMcpToolCall:
    """Tests for the low-level mcp_tool_call function."""

    async def test_successful_call(self):
        """Valid MCP response is parsed and inner dict returned."""
        expected = {'graphiti': {'connected': True}, 'mem0': {'connected': True}}
        handler = SessionAwareHandler(expected)

        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await mcp_tool_call(
                client, 'http://localhost:8000', 'get_status', {'project_id': 'dark_factory'}
            )

        assert result == expected

    async def test_session_initialization(self):
        """mcp_tool_call performs initialize + initialized notification before tool call."""
        handler = SessionAwareHandler({'ok': True})
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            await mcp_tool_call(client, 'http://localhost:9999', 'get_status', {})

        methods = [c['method'] for c in handler.calls]
        assert methods == ['initialize', 'notifications/initialized', 'tools/call']

    async def test_session_cached_across_calls(self):
        """Second call on same URL reuses session (no re-init)."""
        handler = SessionAwareHandler({'ok': True})
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            await mcp_tool_call(client, 'http://localhost:9998', 'get_status', {})
            await mcp_tool_call(client, 'http://localhost:9998', 'get_status', {})

        methods = [c['method'] for c in handler.calls]
        # init + notify + tool_call1 + tool_call2  (no second init)
        assert methods == [
            'initialize', 'notifications/initialized', 'tools/call', 'tools/call',
        ]

    async def test_timeout_propagates(self):
        """httpx.TimeoutException from the transport propagates to caller."""
        handler = SessionAwareHandler(error_on_all=httpx.TimeoutException('timed out'))
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            with pytest.raises(httpx.TimeoutException):
                await mcp_tool_call(client, 'http://localhost:8000', 'get_status', {})

    async def test_non_200_raises(self):
        """Non-200 HTTP status raises httpx.HTTPStatusError."""
        handler = SessionAwareHandler(error_status=500)
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            with pytest.raises(httpx.HTTPStatusError):
                await mcp_tool_call(client, 'http://localhost:8000', 'get_status', {})

    async def test_posts_to_correct_url_path(self):
        """mcp_tool_call posts to '{base_url}/mcp' (no trailing slash)."""
        captured_paths: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            captured_paths.append(request.url.path)
            body = json.loads(request.content)
            method = body.get('method', '')
            rid = body.get('id', 1)
            if method == 'initialize':
                return mcp_init_response(rid)
            if method.startswith('notifications/'):
                return mcp_notify_response()
            return mcp_tool_response({'ok': True}, rid)

        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            await mcp_tool_call(client, 'http://localhost:8000', 'get_status', {})

        assert all(p == '/mcp' for p in captured_paths), (
            f'Expected all paths to be /mcp, got {captured_paths}'
        )


# ── per-call timeout budget threading ──────────────────────────


class TestMcpToolCallTimeoutBudget:
    """A caller's per-call budget must reach EVERY post of the flow.

    ``timeout=`` on ``client.post`` bounds connect/read/write *and pool
    acquisition*. Without threading, a caller working to a 2.0s budget still
    waited up to httpx's 10s default for a pool slot on each of the three
    posts a cold session performs — the incoherence this closes. The
    ``notifications/initialized`` post is the subtlest of the three: it
    hardcoded 10 with no parameter at all.
    """

    @pytest.mark.timing(
        reason='the per-request budget each post of a cold session receives is the behaviour under test',
    )
    async def test_budget_reaches_every_post_of_a_cold_session(self):
        mock_client = AsyncMock()
        mock_client.post.side_effect = cold_session_responses({'ok': True})

        result = await mcp_tool_call(
            mock_client, 'http://localhost:8000', 'get_status', {}, timeout=2.0,
        )

        assert result == {'ok': True}
        posts = mock_client.post.call_args_list
        assert len(posts) == 3, (
            f'cold session should post initialize + notify + tools/call, '
            f'got {len(posts)} posts'
        )
        timeouts = [c.kwargs['timeout'] for c in posts]
        assert timeouts == [2.0, 2.0, 2.0], (
            f'the caller budget must reach every post (including the notify, '
            f'which hardcoded 10), got {timeouts}'
        )

    async def test_default_timeout_is_unchanged_at_ten(self):
        """Guard: the default must stay 10 — nothing is silently raised."""
        mock_client = AsyncMock()
        mock_client.post.side_effect = cold_session_responses({'ok': True})

        await mcp_tool_call(mock_client, 'http://localhost:8000', 'get_status', {})

        timeouts = [c.kwargs['timeout'] for c in mock_client.post.call_args_list]
        assert timeouts == [10, 10, 10], (
            f'omitting timeout must keep the pre-existing 10s default on every '
            f'post, got {timeouts}'
        )


def test_enclosing_deadline_headroom_dwarfs_scheduling_jitter():
    """Merely positive headroom would still let the outer timer win the race."""
    assert all(enclosing_deadline(b) - b >= 0.5 for b in (0.05, 5.0))


# ── SSE response parsing ───────────────────────────────────────


class TestSseResponseParsing:
    """A Streamable-HTTP SSE answer is decoded through the public seam.

    The decoder's own contract (both ``data:`` prefixes, last frame wins, the
    error wording) is owned and pinned by ``shared/tests/test_mcp_post.py``;
    these pin only that the dashboard's entry points route through it.
    """

    async def test_sse_framed_tool_reply_is_decoded(self):
        handler = SessionAwareHandler(
            make_raw_tool_response=lambda: mcp_sse_tool_response({'ok': True}),
        )
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            result = await mcp_tool_call(client, 'http://localhost:8000', 'get_status', {})

        assert result == {'ok': True}

    async def test_sse_reply_without_a_data_line_raises_value_error(self):
        handler = SessionAwareHandler(make_raw_tool_response=sse_reply_without_a_data_line)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            with pytest.raises(ValueError):
                await mcp_tool_call(client, 'http://localhost:8000', 'get_status', {})


# ── Headers ─────────────────────────────────────────────────────


class TestMcpHeaders:
    """Tests that the MCP client sends correct HTTP headers."""

    async def test_every_post_sends_the_shared_mcp_post_headers_to_the_shared_endpoint(self):
        """Initialize, notify and tools/call all carry shared.mcp_post's wire contract.

        The base is given WITH a trailing slash: the endpoint must still be the
        slash-less ``/mcp`` that ``mcp_endpoint_url`` produces.
        """
        base_url = 'http://localhost:8000/'
        server = SessionAwareHandler({'ok': True})
        posts: list[httpx.Request] = []

        async def recording_server(request: httpx.Request) -> httpx.Response:
            posts.append(request)
            return await server(request)

        async with httpx.AsyncClient(transport=httpx.MockTransport(recording_server)) as client:
            await mcp_tool_call(client, base_url, 'get_status', {})

        assert [c['method'] for c in server.calls] == [
            'initialize', 'notifications/initialized', 'tools/call',
        ]
        for request in posts:
            assert request.headers['content-type'] == MCP_POST_HEADERS['Content-Type']
            assert request.headers['accept'] == MCP_POST_HEADERS['Accept']
            assert str(request.url) == mcp_endpoint_url(base_url)

    async def test_session_id_sent_after_init(self):
        """After initialize, subsequent requests include Mcp-Session-Id header."""
        captured_headers: list[dict] = []

        def handler(request: httpx.Request) -> httpx.Response:
            captured_headers.append(dict(request.headers))
            body = json.loads(request.content)
            method = body.get('method', '')
            rid = body.get('id', 1)
            if method == 'initialize':
                return mcp_init_response(rid)
            if method.startswith('notifications/'):
                return mcp_notify_response()
            return mcp_tool_response({'ok': True}, rid)

        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            await mcp_tool_call(client, 'http://localhost:8000', 'get_status', {})

        # First request (initialize) has no session ID
        assert 'mcp-session-id' not in captured_headers[0]
        # Subsequent requests have the session ID
        for headers in captured_headers[1:]:
            assert headers.get('mcp-session-id') == 'test-session-id'


# ── Malformed responses ─────────────────────────────────────────


class TestMalformedResponse:
    """A reply that carries no tool value raises; it is never served as ``{}``."""

    async def test_missing_content_key(self):
        """Response with no result.content path is a REPLY_SHAPE failure."""
        reply = {'jsonrpc': '2.0', 'id': 1, 'result': {}}
        with pytest.raises(McpReplyError) as excinfo:
            await _call_answered_with(lambda: json_reply(reply))

        assert isinstance(excinfo.value, ValueError)
        assert excinfo.value.kind is McpFailureKind.REPLY_SHAPE

    async def test_empty_content_array(self):
        """Response with an empty content array and no structuredContent is REPLY_SHAPE."""
        reply = {'jsonrpc': '2.0', 'id': 1, 'result': {'content': []}}
        with pytest.raises(McpReplyError) as excinfo:
            await _call_answered_with(lambda: json_reply(reply))

        assert excinfo.value.kind is McpFailureKind.REPLY_SHAPE


# ── Logging ─────────────────────────────────────────────────────


class TestMcpToolCallLogging:
    """A reply that fails to decode is logged once, by the shared envelope reader."""

    async def test_invalid_inner_json_logs_warning(self, caplog):
        """Inner text is not JSON → one WARNING, then a REPLY_SHAPE McpReplyError."""
        reply = {
            'jsonrpc': '2.0', 'id': 1,
            'result': {'content': [{'type': 'text', 'text': 'not json!!!'}]},
        }
        with (
            caplog.at_level(logging.WARNING, logger='shared.mcp_envelope'),
            pytest.raises(McpReplyError) as excinfo,
        ):
            await _call_answered_with(lambda: json_reply(reply))

        assert excinfo.value.kind is McpFailureKind.REPLY_SHAPE
        assert any(
            r.levelno == logging.WARNING and r.name == 'shared.mcp_envelope'
            for r in caplog.records
        )


# ── Every reply failure is typed (task 6722, B9) ────────────────


class TestReplyFailuresAreTyped:
    """mcp_tool_call returns the tool's value or raises a typed failure.

    A transport failure keeps today's transport exception type; a reply with
    no value raises ``McpReplyError``, a ``ValueError`` whose ``kind`` is the
    shared ``McpFailureKind``.
    """

    async def test_is_error_reply_is_a_tool_error(self):
        with pytest.raises(McpReplyError) as excinfo:
            await _call_answered_with(lambda: json_reply(IS_ERROR_REPLY))

        assert excinfo.value.kind is McpFailureKind.TOOL_ERROR

    async def test_json_rpc_error_member_is_a_json_rpc_error(self):
        reply = {'jsonrpc': '2.0', 'id': 1, 'error': {'code': -32602, 'message': 'Invalid params'}}
        with pytest.raises(McpReplyError) as excinfo:
            await _call_answered_with(lambda: json_reply(reply))

        assert excinfo.value.kind is McpFailureKind.JSON_RPC_ERROR

    async def test_an_empty_202_answering_the_call_is_undecodable(self):
        with pytest.raises(McpReplyError) as excinfo:
            await _call_answered_with(lambda: httpx.Response(202))

        assert excinfo.value.kind is McpFailureKind.UNDECODABLE

    async def test_a_307_answering_the_call_is_the_transports_status_error(self):
        with pytest.raises(httpx.HTTPStatusError) as excinfo:
            await _call_answered_with(
                lambda: httpx.Response(307, headers={'location': 'http://localhost:8000/mcp/'}),
            )

        assert excinfo.value.response.status_code == 307

    @pytest.mark.parametrize('value', [[{'a': 1}], []], ids=['list', 'empty-list'])
    async def test_a_wrap_result_list_reply_returns_the_list(self, value):
        result = await _call_answered_with(lambda: json_reply(_wrap_result_reply(value)))

        assert result == value


# ── invalidate_session ──────────────────────────────────────────


class TestInvalidateSession:
    """Unit tests for the public invalidate_session helper.

    Each test relies on the module-scoped _clean_sessions autouse fixture
    (defined above) to guarantee a clean _sessions dict before and after.
    """

    def test_removes_cached_entry(self):
        """invalidate_session removes an existing entry keyed to the base URL."""
        from dashboard.data.mcp_client import _get_session, _sessions, invalidate_session

        _get_session(httpx.AsyncClient(), 'http://x:8000')
        assert 'http://x:8000' in _sessions

        invalidate_session('http://x:8000')
        assert 'http://x:8000' not in _sessions

    def test_trailing_slash_normalized(self):
        """invalidate_session with trailing slash removes entry keyed without slash."""
        from dashboard.data.mcp_client import _get_session, _sessions, invalidate_session

        # _get_session strips trailing slashes, so the key has none.
        _get_session(httpx.AsyncClient(), 'http://x:8000')
        assert 'http://x:8000' in _sessions

        # Caller passes URL with trailing slash — should still work.
        invalidate_session('http://x:8000/')
        assert 'http://x:8000' not in _sessions

    def test_unknown_url_is_no_op(self):
        """invalidate_session with a URL not in the cache does not raise."""
        from dashboard.data.mcp_client import invalidate_session

        # Must not raise — idempotent by design.
        invalidate_session('http://unknown:9999')
