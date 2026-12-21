"""Tests for dashboard.data.escalation_probe — the one escalation-URL probe."""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock

import httpx
import pytest
from _dashboard_helpers import (
    IS_ERROR_REPLY,
    PerPortMcpHandler,
    cold_session_responses,
    escalation_urls,
    json_reply,
)
from shared.testing_virtual_clock import virtual_clock_test

from dashboard.data import mcp_client
from dashboard.data.escalation_probe import ProbeReading, probe_escalation_urls
from dashboard.data.mcp_fanout import FanoutFailureKind, describe_exc

pytestmark = pytest.mark.medium

_TOOL = 'get_merge_halt_status'
_PROBE_DEADLINE_SECONDS = 0.05
_HOST_STALL_SECONDS = 2 * _PROBE_DEADLINE_SECONDS


@pytest.fixture(autouse=True)
def _clean_sessions():
    mcp_client.reset_sessions()
    yield
    mcp_client.reset_sessions()


def _dict_only(reply: object) -> dict:
    if not isinstance(reply, dict):
        raise ValueError(f'expected a dict reply, got {type(reply).__name__}')
    return reply


async def _probe(
    handler: PerPortMcpHandler,
    urls: dict[str, str],
    *,
    project=_dict_only,
    tool: str = _TOOL,
    arguments: dict | None = None,
    per_call_timeout: float = 2.0,
) -> dict[str, ProbeReading]:
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        return await probe_escalation_urls(
            client, urls, tool, arguments or {}, project,
            per_call_timeout=per_call_timeout,
        )


class TestReadings:
    async def test_empty_urls_returns_empty_and_issues_no_request(self):
        handler = PerPortMcpHandler()
        assert await _probe(handler, {}) == {}
        assert handler.requests == []

    async def test_one_reading_per_label_and_the_call_reaches_the_tool(self):
        handler = PerPortMcpHandler(replies={8100: {'a': 1}, 8101: {'b': 2}})
        result = await _probe(
            handler, escalation_urls(8100, 8101),
            project=lambda reply: ('projected', reply),
            arguments={'compact': True},
        )
        assert result == {
            'proj8100': ProbeReading('proj8100', ('projected', {'a': 1}), None, None),
            'proj8101': ProbeReading('proj8101', ('projected', {'b': 2}), None, None),
        }
        assert sorted(handler.tool_calls) == [
            (8100, _TOOL, {'compact': True}),
            (8101, _TOOL, {'compact': True}),
        ]


_HEALTHY = 8100
_FAILING = 8102


@pytest.mark.parametrize(
    ('knobs', 'kind', 'detail_has'),
    [
        ({'fail_ports': {_FAILING}}, FanoutFailureKind.UNREACHABLE, 'ConnectError: refused'),
        (
            {'raise_ports': {_FAILING: httpx.ReadError('connection reset by peer')}},
            FanoutFailureKind.UNREACHABLE, 'ReadError: connection reset by peer',
        ),
        (
            {'raise_ports': {_FAILING: httpx.RemoteProtocolError('peer closed')}},
            FanoutFailureKind.UNREACHABLE, 'RemoteProtocolError: peer closed',
        ),
        (
            {'raise_ports': {_FAILING: ConnectionResetError('reset')}},
            FanoutFailureKind.UNREACHABLE, 'ConnectionResetError: reset',
        ),
        ({'error_status_ports': {_FAILING: 500}}, FanoutFailureKind.UNREACHABLE, 'HTTPStatusError'),
        (
            {'raise_ports': {_FAILING: httpx.ConnectTimeout('connect timed out')}},
            FanoutFailureKind.DEADLINE, 'ConnectTimeout: connect timed out',
        ),
        (
            {'raw_tool_responses': {_FAILING: lambda: json_reply(IS_ERROR_REPLY)}},
            FanoutFailureKind.BAD_REPLY, 'McpReplyError',
        ),
        ({'replies': {_FAILING: []}}, FanoutFailureKind.BAD_REPLY, 'ValueError: expected a dict reply'),
        (
            {'raise_ports': {_FAILING: RuntimeError('session state went sideways')}},
            FanoutFailureKind.UNREACHABLE, 'RuntimeError: session state went sideways',
        ),
    ],
    ids=[
        'connect-error', 'read-error', 'remote-protocol-error', 'os-error', 'http-500',
        'connect-timeout', 'is-error-reply', 'project-value-error', 'unanticipated-runtime-error',
    ],
)
async def test_a_failure_is_contained_to_its_own_label(knobs, kind, detail_has):
    knobs = dict(knobs)
    replies = {_HEALTHY: {'ok': True}, **knobs.pop('replies', {})}
    handler = PerPortMcpHandler(replies=replies, **knobs)

    result = await _probe(handler, escalation_urls(_HEALTHY, _FAILING))

    assert result[f'proj{_HEALTHY}'] == ProbeReading(f'proj{_HEALTHY}', {'ok': True}, None, None)
    failed = result[f'proj{_FAILING}']
    assert failed.value is None
    assert failed.failure is kind
    assert detail_has in (failed.detail or ''), failed.detail


async def test_the_detail_is_describe_exc_of_the_failure():
    exc = httpx.ReadError('connection reset by peer')
    handler = PerPortMcpHandler(raise_ports={_FAILING: exc})
    result = await _probe(handler, escalation_urls(_FAILING))
    assert result[f'proj{_FAILING}'].detail == describe_exc(exc)


async def test_a_project_type_error_is_a_bad_reply():
    def explode(_reply: object) -> object:
        raise TypeError('unhashable thing')

    handler = PerPortMcpHandler(replies={_FAILING: {'x': 1}})
    result = await _probe(handler, escalation_urls(_FAILING), project=explode)
    reading = result[f'proj{_FAILING}']
    assert reading.failure is FanoutFailureKind.BAD_REPLY
    assert reading.detail == 'TypeError: unhashable thing'


async def test_a_projection_to_none_is_a_bad_reply():
    handler = PerPortMcpHandler(replies={_FAILING: {'x': 1}})
    result = await _probe(handler, escalation_urls(_FAILING), project=lambda _reply: None)
    reading = result[f'proj{_FAILING}']
    assert reading.failure is FanoutFailureKind.BAD_REPLY
    assert reading.detail == f'ValueError: {_TOOL} projected no value'


@virtual_clock_test
async def test_a_slow_port_beyond_the_budget_is_a_deadline():
    handler = PerPortMcpHandler(
        replies={_HEALTHY: {'ok': True}},
        slow_ports={8105: 0.5},
        stall_ports={_HEALTHY: _HOST_STALL_SECONDS},
    )
    result = await _probe(
        handler, escalation_urls(_HEALTHY, 8105), per_call_timeout=_PROBE_DEADLINE_SECONDS,
    )
    assert result[f'proj{_HEALTHY}'].failure is None
    assert result['proj8105'].failure is FanoutFailureKind.DEADLINE


@virtual_clock_test
async def test_a_whole_operation_expiry_names_its_budget():
    # Each post stays inside its own per-request bound, but the cold
    # session's three posts together outrun the enclosing deadline.
    per_call = 0.5
    handler = PerPortMcpHandler(slow_ports={8105: 1.0})
    result = await _probe(handler, escalation_urls(8105), per_call_timeout=per_call)
    reading = result['proj8105']
    assert reading.failure is FanoutFailureKind.DEADLINE
    budget = mcp_client.enclosing_deadline(per_call)
    assert f'{budget:.1f}s' in (reading.detail or ''), reading.detail
    assert reading.detail != 'TimeoutError'


@pytest.mark.parametrize('url', [
    'http://127.0.0.1:8100/mcp', 'http://127.0.0.1:8100/mcp/', 'http://127.0.0.1:8100',
])
async def test_every_endpoint_spelling_reaches_the_mcp_path(url):
    paths: list[str] = []
    inner = PerPortMcpHandler(replies={8100: {'ok': True}})

    async def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        return await inner(request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await probe_escalation_urls(
            client, {'proj': url}, _TOOL, {}, _dict_only, per_call_timeout=2.0,
        )
    assert result['proj'].failure is None
    assert paths and set(paths) == {'/mcp'}


async def test_the_per_call_budget_reaches_every_post():
    """AsyncMock, because MockTransport never surfaces the ``timeout`` kwarg."""
    url = 'http://127.0.0.1:8100'
    client = AsyncMock()
    client.post.side_effect = cold_session_responses({'ok': True}, url)

    result = await probe_escalation_urls(
        client, {'proj': f'{url}/mcp'}, _TOOL, {}, _dict_only, per_call_timeout=5.0,
    )

    assert result['proj'].failure is None, result
    timeouts = [c.kwargs['timeout'] for c in client.post.call_args_list]
    assert timeouts == [5.0, 5.0, 5.0]


async def test_cancelling_the_caller_propagates_out_of_the_probe():
    handler = PerPortMcpHandler(hang_ports={8100})
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        task = asyncio.create_task(probe_escalation_urls(
            client, escalation_urls(8100), _TOOL, {}, _dict_only, per_call_timeout=30.0,
        ))
        while not handler.tool_calls:
            await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await mcp_client.cancel_inflight_exchanges()


class TestSessionTeardown:
    async def test_a_wire_failure_drops_the_session(self):
        handler = PerPortMcpHandler(raw_tool_responses={8100: lambda: json_reply(IS_ERROR_REPLY)})
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            for _ in range(2):
                result = await probe_escalation_urls(
                    client, escalation_urls(8100), _TOOL, {}, _dict_only, per_call_timeout=2.0,
                )
                assert result['proj8100'].failure is FanoutFailureKind.BAD_REPLY
        assert handler.initializes(8100) == 2

    async def test_a_healthy_session_is_reused(self):
        handler = PerPortMcpHandler(replies={8100: {'ok': True}})
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            for _ in range(2):
                await probe_escalation_urls(
                    client, escalation_urls(8100), _TOOL, {}, _dict_only, per_call_timeout=2.0,
                )
        assert handler.initializes(8100) == 1


class TestProbeReadingInvariant:
    def test_value_or_returns_the_value_of_a_healthy_reading(self):
        reading = ProbeReading('p', 7, None, None)
        assert reading.value_or(lambda kind, detail: (kind, detail)) == 7

    def test_value_or_folds_a_failure(self):
        reading = ProbeReading('p', None, FanoutFailureKind.DEADLINE, 'TimeoutError: slow')
        assert reading.value_or(lambda kind, detail: (kind, detail)) == (
            FanoutFailureKind.DEADLINE, 'TimeoutError: slow',
        )

    @pytest.mark.parametrize(('value', 'failure', 'detail'), [
        (None, FanoutFailureKind.UNREACHABLE, None),
        (None, None, 'ConnectError: refused'),
        ({'x': 1}, FanoutFailureKind.BAD_REPLY, 'ValueError: no'),
        (None, None, None),
    ], ids=[
        'failure-without-detail', 'detail-without-failure', 'failure-with-value',
        'neither-value-nor-failure',
    ])
    def test_an_inconsistent_reading_is_refused(self, value, failure, detail):
        with pytest.raises(ValueError) as caught:
            ProbeReading('p', value, failure, detail)
        message = str(caught.value)
        assert f'failure={failure!r}' in message
        assert f'detail={detail!r}' in message
        assert f'value={value!r}' in message
