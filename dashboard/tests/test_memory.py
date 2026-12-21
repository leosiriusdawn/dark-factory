"""Tests for dashboard.data.memory — MCP session-based memory health metrics."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import UTC, datetime
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from _dashboard_helpers import (
    IS_ERROR_REPLY,
    SessionAwareHandler,
    cold_session_responses,
    json_reply,
    record_invalidations,
    sse_reply_without_a_data_line,
)
from shared.testing_virtual_clock import virtual_clock_test
from shared.write_queue_statuses import CLAIMABLE, WriteQueueStatus

from dashboard.data.datum import Datum, DatumState, unknown_datum, validate_datum
from dashboard.data.memory import get_curator_state

pytestmark = pytest.mark.medium


class TestSessionAwareHandler:
    """Unit tests for SessionAwareHandler port-tracking behaviour.

    These drive ``__call__`` directly rather than through a transport, so each
    is ``async`` and awaits it — the handler is a coroutine function so that
    ``hang_port``/``hang_always`` can park a post (see its docstring).
    """

    def _init_request(self, port: int = 9001) -> httpx.Request:
        """Build a minimal JSON-RPC initialize request targeting *port*."""
        body = json.dumps(
            {'jsonrpc': '2.0', 'id': 1, 'method': 'initialize'}
        ).encode()
        return httpx.Request('POST', f'http://localhost:{port}/mcp', content=body)

    def test_ports_seen_initializes_empty(self):
        """Handler initializes with an empty ports_seen set."""
        handler = SessionAwareHandler({'ok': True})
        assert handler.ports_seen == set()

    async def test_ports_seen_after_request(self):
        """After a request to port 9001, ports_seen contains 9001."""
        handler = SessionAwareHandler({'ok': True})
        await handler(self._init_request(9001))
        assert 9001 in handler.ports_seen

    async def test_calls_populated_for_successful_request(self):
        """handler.calls is populated after a successful request."""
        handler = SessionAwareHandler({'ok': True})
        await handler(self._init_request(9001))
        assert len(handler.calls) == 1
        assert handler.calls[0]['method'] == 'initialize'

    async def test_fail_port_raises_connect_error(self):
        """Request to fail_port raises httpx.ConnectError."""
        handler = SessionAwareHandler({'ok': True}, fail_port=9000)
        with pytest.raises(httpx.ConnectError):
            await handler(self._init_request(9000))

    async def test_fail_port_records_port_before_error(self):
        """Port is recorded in ports_seen even when ConnectError is raised."""
        handler = SessionAwareHandler({'ok': True}, fail_port=9000)
        with pytest.raises(httpx.ConnectError):
            await handler(self._init_request(9000))
        assert 9000 in handler.ports_seen
        assert len(handler.calls) == 0

    async def test_fail_port_does_not_affect_other_ports(self):
        """Requests to ports other than fail_port succeed normally."""
        handler = SessionAwareHandler({'ok': True}, fail_port=9000)
        response = await handler(self._init_request(9001))
        assert response.status_code == 200
        assert 9001 in handler.ports_seen
        assert 9000 not in handler.ports_seen

    async def test_portless_url_raises_assertion_error(self):
        """Request to a URL without an explicit port raises AssertionError."""
        handler = SessionAwareHandler({'ok': True})
        body = json.dumps({'jsonrpc': '2.0', 'id': 1, 'method': 'initialize'}).encode()
        request = httpx.Request('POST', 'http://localhost/mcp', content=body)
        with pytest.raises(AssertionError):
            await handler(request)

    async def test_hang_port_still_completes_the_handshake(self):
        """hang_port models a SILENT server, not a dead one: initialize answers.

        The distinction is what makes the hang reachable at all — a session is
        only cached (and so only wedge-able) once its handshake succeeded. If
        the hang check ever migrates above the initialize branch, every test
        that relies on it would park in the handshake instead of in
        ``tools/call``, and would still "pass" by timing out for the wrong
        reason.
        """
        handler = SessionAwareHandler({'ok': True}, hang_port=9000)
        response = await asyncio.wait_for(
            handler(self._init_request(9000)), timeout=5,
        )
        assert response.status_code == 200
        assert handler.tool_calls == 0, 'no tools/call was issued'


def _stall_host_before(port, seconds, handler):
    """Wrap *handler* so a request to *port* first blocks the loop THREAD for *seconds*.

    Models a starved xdist worker: the wall clock moves while the event loop cannot run.
    """

    async def stalled(request: httpx.Request) -> httpx.Response:
        if request.url.port == port:
            time.sleep(seconds)
        return await handler(request)

    return stalled


@pytest.fixture(autouse=True)
def _clean_sessions():
    """Reset the session cache and the fan-out failure streaks around each test."""
    from dashboard.data import mcp_client, mcp_fanout

    mcp_client.reset_sessions()
    mcp_fanout.reset_failure_streaks()
    yield
    mcp_client.reset_sessions()
    mcp_fanout.reset_failure_streaks()


class TestAggregateTimeoutBudget:
    """The status and queue reads must thread a budget to every post.

    ``metrics.py`` wraps ``get_memory_status`` and ``get_queue_stats`` in
    ``asyncio.wait_for``, but those wrappers bound the whole failover across
    N fused-memory URLs, so the outer bound alone left each individual post
    free to wait httpx's 10s default — including for a pool slot. The two
    layers are complementary, not redundant, so both must be present.
    """

    async def test_get_memory_status_threads_budget_across_failover(
        self, two_url_config,
    ):
        from dashboard.data.memory import get_memory_status

        url_a, url_b = two_url_config.fused_memory_urls
        mock_client = AsyncMock()
        # First URL's initialize post fails outright → fall through to the
        # second, which serves a full cold-session sequence.
        mock_client.post.side_effect = [
            httpx.ConnectError('refused'),
            *cold_session_responses({'graphiti': {'connected': True}}, url_b),
        ]

        result = await get_memory_status(mock_client, two_url_config, timeout=3.0)

        assert result.get('offline') is not True, f'expected failover success: {result}'
        posts = mock_client.post.call_args_list
        assert len(posts) == 4, (
            f'expected 1 failed post on {url_a} + 3 cold-session posts on '
            f'{url_b}, got {len(posts)}'
        )
        timeouts = [c.kwargs['timeout'] for c in posts]
        assert timeouts == [3.0] * 4, (
            f'the budget must reach every post of every URL tried, got {timeouts}'
        )

    async def test_get_memory_status_default_timeout_is_ten(self, two_url_config):
        """Guard: omitting the budget keeps the pre-existing 10s default."""
        from dashboard.data.memory import get_memory_status

        _url_a, url_b = two_url_config.fused_memory_urls
        mock_client = AsyncMock()
        mock_client.post.side_effect = cold_session_responses({'ok': True}, url_b)

        await get_memory_status(mock_client, two_url_config)

        timeouts = [c.kwargs['timeout'] for c in mock_client.post.call_args_list]
        assert timeouts == [10, 10, 10], f'default must stay 10, got {timeouts}'

    async def test_get_queue_stats_threads_budget_across_failover(self, two_url_config):
        from dashboard.data.memory import get_queue_stats

        url_a, _url_b = two_url_config.fused_memory_urls
        stats = {'counts': {'graphiti': 1}, 'oldest_pending_age_seconds': 2.0}
        mock_client = AsyncMock()
        # Both paths would answer; failover reads only the first — one cold
        # session, three posts.
        mock_client.post.side_effect = cold_session_responses(stats, url_a)

        result = await get_queue_stats(mock_client, two_url_config, timeout=3.0)

        assert result.get('offline') is not True, f'expected success: {result}'
        assert result['counts'] == {'graphiti': 1}, 'one path answers; nothing is summed'
        assert result['failed_paths'] == []
        timeouts = [c.kwargs['timeout'] for c in mock_client.post.call_args_list]
        assert timeouts == [3.0] * 3, (
            f'the budget must reach every post of the answering url, got {timeouts}'
        )

    async def test_get_queue_stats_default_timeout_is_ten(self, two_url_config):
        """Guard: omitting the budget keeps the pre-existing 10s default."""
        from dashboard.data.memory import get_queue_stats

        url_a, _url_b = two_url_config.fused_memory_urls
        stats = {'counts': {'graphiti': 1}, 'oldest_pending_age_seconds': 2.0}
        mock_client = AsyncMock()
        mock_client.post.side_effect = cold_session_responses(stats, url_a)

        await get_queue_stats(mock_client, two_url_config)

        timeouts = [c.kwargs['timeout'] for c in mock_client.post.call_args_list]
        assert timeouts == [10] * 3, f'default must stay 10, got {timeouts}'


class TestRemainingHelpersThreadTheirBudget:
    """The last two helpers that were still pinned to the 10s default.

    Threading the budget through most of this module but not these two left a
    live incoherence: /api/v2/dashboard/curator gathered get_curator_state
    alongside a fan_out_list_tickets leg honouring a 5s budget, so during a
    fused-memory outage one leg could still block for roughly N x 3 x 10s.
    ``get_wal_status`` had the same shape inside /memory.
    """

    async def test_get_wal_status_threads_budget_across_failover(self, two_url_config):
        from dashboard.data.memory import get_wal_status

        url_a, _url_b = two_url_config.fused_memory_urls
        payload = {'stores': {'tasks': {'busy': 0}}}
        mock_client = AsyncMock()
        # Both paths would answer; failover reads only the first — one cold
        # session, three posts.
        mock_client.post.side_effect = cold_session_responses(payload, url_a)

        result = await get_wal_status(mock_client, two_url_config, timeout=3.0)

        assert result.get('offline') is not True, f'expected success: {result}'
        assert set(result['stores']) == {url_a}, 'keyed by the answering path only'
        timeouts = [c.kwargs['timeout'] for c in mock_client.post.call_args_list]
        assert timeouts == [3.0] * 3, (
            f'the budget must reach every post of the answering url, got {timeouts}'
        )

    async def test_get_wal_status_default_timeout_is_ten(self, two_url_config):
        from dashboard.data.memory import get_wal_status

        url_a, _url_b = two_url_config.fused_memory_urls
        payload = {'stores': {}}
        mock_client = AsyncMock()
        mock_client.post.side_effect = cold_session_responses(payload, url_a)

        await get_wal_status(mock_client, two_url_config)

        timeouts = [c.kwargs['timeout'] for c in mock_client.post.call_args_list]
        assert timeouts == [10] * 3, f'default must stay 10, got {timeouts}'

    async def test_get_curator_state_threads_budget_across_failover(
        self, two_url_config,
    ):
        from dashboard.data.memory import get_curator_state

        url_a, url_b = two_url_config.fused_memory_urls
        mock_client = AsyncMock()
        mock_client.post.side_effect = [
            httpx.ConnectError('refused'),
            *cold_session_responses({'paused': False}, url_b),
        ]

        result = await get_curator_state(mock_client, two_url_config, timeout=3.0)

        assert result.get('offline') is not True, f'expected failover success: {result}'
        posts = mock_client.post.call_args_list
        assert len(posts) == 4, (
            f'expected 1 failed post on {url_a} + 3 cold-session posts on '
            f'{url_b}, got {len(posts)}'
        )
        timeouts = [c.kwargs['timeout'] for c in posts]
        assert timeouts == [3.0] * 4, (
            f'the budget must reach every post of every URL tried, got {timeouts}'
        )

    async def test_get_curator_state_default_timeout_is_ten(self, two_url_config):
        from dashboard.data.memory import get_curator_state

        _url_a, url_b = two_url_config.fused_memory_urls
        mock_client = AsyncMock()
        mock_client.post.side_effect = cold_session_responses({'paused': False}, url_b)

        await get_curator_state(mock_client, two_url_config)

        timeouts = [c.kwargs['timeout'] for c in mock_client.post.call_args_list]
        assert timeouts == [10, 10, 10], f'default must stay 10, got {timeouts}'


# ── SSE response parsing ───────────────────────────────────────


class TestSseResponseParsing:
    """A Streamable-HTTP SSE answer is decoded through the public seam.

    The decoder's own contract (both ``data:`` prefixes, last frame wins, the
    error wording) is owned and pinned by ``shared/tests/test_mcp_post.py``;
    these pin only that the dashboard's entry points route through it.
    """

    async def test_undecodable_reply_reports_memory_status_offline(self, dashboard_config):
        """ValueError is a per-URL soft failure (``FANOUT_FAILURE_EXCEPTIONS``)."""
        from dashboard.data.memory import get_memory_status

        handler = SessionAwareHandler(make_raw_tool_response=sse_reply_without_a_data_line)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            result = await get_memory_status(client, dashboard_config)

        assert result['offline'] is True


# ── get_memory_status (multi-URL) ──────────────────────────────


_STATUS_PAYLOAD = {
    'graphiti': {'connected': True},
    'mem0': {'connected': True},
    'projects': {
        'dark_factory': {'graphiti_nodes': 42, 'mem0_memories': 5},
    },
    'queue': {'counts': {'pending': 1, 'completed': 8}, 'oldest_pending_age_seconds': 1.2},
}


class TestGetMemoryStatus:
    """Tests for get_memory_status."""

    async def test_successful_status(self, dashboard_config):
        """Returns the parsed status dict from a successful MCP response."""
        from dashboard.data.memory import get_memory_status

        handler = SessionAwareHandler(_STATUS_PAYLOAD)
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await get_memory_status(client, dashboard_config)

        assert result == _STATUS_PAYLOAD
        assert result['projects']['dark_factory']['graphiti_nodes'] == 42

    async def test_all_servers_down_returns_offline(self, dashboard_config):
        """When all URLs fail, returns offline with combined error."""
        from dashboard.data.memory import get_memory_status

        handler = SessionAwareHandler(error_on_all=httpx.ConnectError('refused'))
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await get_memory_status(client, dashboard_config)

        assert result['offline'] is True
        assert 'error' in result

    async def test_first_server_down_falls_through(self, two_url_config):
        """If first URL fails, tries subsequent URLs.

        Uses a two-URL config [9000, 9001] so port 9000 is attempted first and
        fails, proving the fallback to 9001 is actually exercised (not a trivial
        pass where the first server already succeeds).
        """
        from dashboard.data.memory import get_memory_status

        handler = SessionAwareHandler(_STATUS_PAYLOAD, fail_port=9000)
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await get_memory_status(client, two_url_config)

        assert result == _STATUS_PAYLOAD
        assert 'offline' not in result
        # Prove port 9000 was actually attempted before falling through to 9001
        assert 9000 in handler.ports_seen
        # Prove the fallback server (9001) was actually reached
        assert 9001 in handler.ports_seen


# ── get_queue_stats (aggregation) ──────────────────────────────


_QUEUE_STATS_PAYLOAD = {
    'counts': {'pending': 3, 'in_flight': 1, 'retry': 0, 'completed': 10, 'dead': 0},
    'oldest_pending_age_seconds': 5.5,
}


class TestGetQueueStats:
    """Tests for get_queue_stats."""

    async def test_successful_stats(self, dashboard_config):
        """Returns the queue stats the answering server reports."""
        from dashboard.data.memory import get_queue_stats

        handler = SessionAwareHandler(_QUEUE_STATS_PAYLOAD)
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await get_queue_stats(client, dashboard_config)

        assert result['counts']['pending'] == 3
        assert result['oldest_pending_age_seconds'] == 5.5

    async def test_all_down_returns_offline(self, two_url_config):
        """When all servers are unreachable, returns offline naming each failure."""
        from dashboard.data.memory import get_queue_stats

        handler = SessionAwareHandler(error_on_all=httpx.ConnectError('refused'))
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await get_queue_stats(client, two_url_config)

        assert result['offline'] is True
        assert 'http://localhost:9000: ConnectError: refused' in result['error']
        assert 'http://localhost:9001: ConnectError: refused' in result['error']

    async def test_partial_failure_reads_the_next_path(self, two_url_config):
        """If the first path is down, the next one answers.

        Uses two_url_config [9000, 9001]: port 9000 fails, port 9001 succeeds.
        """
        from dashboard.data.memory import get_queue_stats

        handler = SessionAwareHandler(_QUEUE_STATS_PAYLOAD, fail_port=9000)
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await get_queue_stats(client, two_url_config)

        assert result['counts']['pending'] == 3
        assert 'offline' not in result
        # Prove both ports were actually contacted
        assert 9000 in handler.ports_seen
        assert 9001 in handler.ports_seen


def _raise_for_port(port, exc, handler):
    """Wrap *handler* so a request to *port* raises *exc* instead of dispatching."""

    async def failing(request: httpx.Request) -> httpx.Response:
        if request.url.port == port:
            raise exc
        return await handler(request)

    return failing


def _route_by_port(handlers):
    """A transport handler dispatching each request to ``handlers[port]``."""

    async def routed(request: httpx.Request) -> httpx.Response:
        return await handlers[request.url.port](request)

    return routed


class TestQueueAndWalFailOverNeverSum:
    """The queue and WAL reads fail over across network paths to ONE store.

    ``DASHBOARD_FUSED_MEMORY_URLS`` is failover-only, not sharding (DESIGN.md),
    so a failed first path is recorded, evicted and skipped, and the next
    path's answer is the whole reading. The queue answer names the paths that
    failed before the answering one.
    """

    FAILED = 'http://localhost:9000'
    ANSWERING = 'http://localhost:9001'

    async def _queue_stats(self, config, transport_handler):
        from dashboard.data.memory import get_queue_stats

        transport = httpx.MockTransport(transport_handler)
        async with httpx.AsyncClient(transport=transport) as client:
            return await get_queue_stats(client, config)

    async def test_a_refused_first_path_fails_over(self, two_url_config, monkeypatch):
        from dashboard.data import mcp_client

        invalidated = record_invalidations(monkeypatch, mcp_client)
        handler = SessionAwareHandler(_QUEUE_STATS_PAYLOAD, fail_port=9000)

        result = await self._queue_stats(two_url_config, handler)

        assert result['counts'] == _QUEUE_STATS_PAYLOAD['counts']
        assert result['oldest_pending_age_seconds'] == 5.5
        assert result['failed_paths'] == [self.FAILED]
        assert invalidated == [self.FAILED]

    async def test_a_read_error_on_the_first_path_fails_over(
        self, two_url_config, monkeypatch,
    ):
        from dashboard.data import mcp_client

        invalidated = record_invalidations(monkeypatch, mcp_client)
        handler = SessionAwareHandler(_QUEUE_STATS_PAYLOAD)

        result = await self._queue_stats(
            two_url_config, _raise_for_port(9000, httpx.ReadError('reset'), handler),
        )

        assert result['counts'] == _QUEUE_STATS_PAYLOAD['counts']
        assert result['failed_paths'] == [self.FAILED]
        assert invalidated == [self.FAILED]

    async def test_a_non_object_reply_on_the_first_path_fails_over(
        self, two_url_config, monkeypatch,
    ):
        from dashboard.data import mcp_client

        invalidated = record_invalidations(monkeypatch, mcp_client)
        handler = _route_by_port({
            9000: SessionAwareHandler(
                make_raw_tool_response=lambda: httpx.Response(
                    200,
                    json={
                        'jsonrpc': '2.0', 'id': 1,
                        'result': {'content': [{'type': 'text', 'text': '[1, 2]'}]},
                    },
                    headers={'mcp-session-id': 'test'},
                ),
            ),
            9001: SessionAwareHandler(_QUEUE_STATS_PAYLOAD),
        })

        result = await self._queue_stats(two_url_config, handler)

        assert result['counts'] == _QUEUE_STATS_PAYLOAD['counts']
        assert result['failed_paths'] == [self.FAILED]
        assert invalidated == [self.FAILED]

    async def test_wal_status_is_keyed_by_the_answering_path(self, two_url_config):
        from dashboard.data.memory import get_wal_status

        stores = {'graphiti': {'busy': 0}}
        handler = SessionAwareHandler({'stores': stores}, fail_port=9000)
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await get_wal_status(client, two_url_config)

        assert result == {'stores': {self.ANSWERING: stores}}


class TestWriteQueueDatum:
    """write_queue_datum: the one normaliser of the queue answer for /memory."""

    MEASURED_AT = datetime(2026, 10, 3, 12, 0, tzinfo=UTC)
    REACHABLE = {
        'counts': {'pending': 4, 'retry': 1, 'in_flight': 2, 'completed': 9},
        'oldest_pending_age_seconds': 12.5,
    }

    def test_reachable_answer_is_a_fresh_datum_of_the_shown_counts(self):
        from dashboard.data.memory import (
            WRITE_QUEUE_FRESHNESS_BOUND_SECONDS,
            write_queue_datum,
        )

        datum = write_queue_datum(self.REACHABLE, measured_at=self.MEASURED_AT)

        assert datum == Datum(
            {
                'pending': 4, 'retry': 1, 'parked': 0, 'dead': 0,
                'awaiting_operator': 0, 'oldest_pending_age_seconds': 12.5,
                'failed_paths': [],
            },
            self.MEASURED_AT,
            DatumState.FRESH,
            None,
            WRITE_QUEUE_FRESHNESS_BOUND_SECONDS,
        )

    def test_a_parked_backlog_is_shown(self):
        from dashboard.data.memory import write_queue_datum

        datum = write_queue_datum(
            {'counts': {'parked': 111, 'completed': 40}, 'oldest_pending_age_seconds': 86400.0},
            measured_at=self.MEASURED_AT,
        )

        assert datum.state is DatumState.FRESH
        assert datum.value is not None
        assert (datum.value['parked'], datum.value['pending']) == (111, 0)
        assert datum.value['oldest_pending_age_seconds'] == 86400.0

    def test_awaiting_operator_counts_the_parked_and_dead_rows(self):
        from dashboard.data.memory import write_queue_datum

        datum = write_queue_datum(
            {
                'counts': {
                    'pending': 4, 'retry': 1, 'parked': 111, 'in_flight': 3,
                    'completed': 40, 'dead': 2,
                },
                'oldest_pending_age_seconds': 86400.0,
            },
            measured_at=self.MEASURED_AT,
        )

        assert datum.value is not None
        assert datum.value['awaiting_operator'] == 113

    def test_the_shown_counts_follow_the_shared_vocabulary(self):
        from dashboard.data.memory import write_queue_datum

        datum = write_queue_datum(self.REACHABLE, measured_at=self.MEASURED_AT)

        assert datum.value is not None
        shown = [
            key for key in datum.value
            if key not in ('awaiting_operator', 'oldest_pending_age_seconds', 'failed_paths')
        ]
        assert shown == [s.value for s in (*CLAIMABLE, WriteQueueStatus.DEAD)]

    def test_a_failover_reading_is_fresh_and_names_the_failed_paths(self):
        from dashboard.data.memory import write_queue_datum

        datum = write_queue_datum(
            {**self.REACHABLE, 'failed_paths': ['http://localhost:9000']},
            measured_at=self.MEASURED_AT,
        )

        assert datum.state is DatumState.FRESH
        assert datum.value is not None
        assert datum.value['failed_paths'] == ['http://localhost:9000']

    def test_an_answer_without_failed_paths_names_none(self):
        from dashboard.data.memory import write_queue_datum

        datum = write_queue_datum(self.REACHABLE, measured_at=self.MEASURED_AT)

        assert datum.value is not None
        assert datum.value['failed_paths'] == []

    def test_offline_answer_is_unknown_with_the_verbatim_error(self):
        from dashboard.data.memory import (
            WRITE_QUEUE_FRESHNESS_BOUND_SECONDS,
            write_queue_datum,
        )

        datum = write_queue_datum(
            {'offline': True, 'error': 'X'}, measured_at=self.MEASURED_AT,
        )

        assert datum == unknown_datum('X', WRITE_QUEUE_FRESHNESS_BOUND_SECONDS)

    def test_offline_answer_without_an_error_still_says_why(self):
        from dashboard.data.memory import write_queue_datum

        datum = write_queue_datum({'offline': True}, measured_at=self.MEASURED_AT)

        assert datum.state is DatumState.UNKNOWN
        assert 'get_queue_stats' in (datum.reason or '')

    @pytest.mark.parametrize('stats', [REACHABLE, {'offline': True, 'error': 'X'}])
    def test_result_passes_the_datum_contract(self, stats):
        from dashboard.data.memory import write_queue_datum

        datum = write_queue_datum(stats, measured_at=self.MEASURED_AT)

        validate_datum(datum, self.MEASURED_AT)


class TestPlanRouteDatum:
    """plan_route_datum: the one normaliser of get_status's plan_route for /memory."""

    MEASURED_AT = datetime(2026, 10, 3, 12, 0, tzinfo=UTC)
    CAPPED = {
        'state': 'capped',
        'proxy_host': 'plan-proxy.internal',
        'capped_since': '2026-10-03T11:40:00+00:00',
        'resets_at': '2026-10-03T16:00:00+00:00',
        'next_probe_at': '2026-10-03T12:10:00+00:00',
        'parked_items': 3,
        'judge_fail_opens_since_latch': 2,
        'escalation_id': 'esc-plan-route-capped-1',
    }
    OK = {
        'state': 'ok',
        'proxy_host': 'plan-proxy.internal',
        'capped_since': None,
        'resets_at': None,
        'next_probe_at': None,
        'parked_items': 0,
        'judge_fail_opens_since_latch': 0,
        'escalation_id': None,
    }

    @staticmethod
    def _status(plan_route: object) -> dict:
        return {'graphiti': {}, 'mem0': {}, 'projects': {}, 'plan_route': plan_route}

    def test_a_capped_route_is_a_fresh_datum_of_exactly_its_fields(self):
        from dashboard.data.memory import PLAN_ROUTE_FRESHNESS_BOUND_SECONDS, plan_route_datum

        datum = plan_route_datum(
            self._status({**self.CAPPED, 'a_newer_servers_field': 1}),
            measured_at=self.MEASURED_AT,
        )

        assert datum == Datum(
            self.CAPPED,
            self.MEASURED_AT,
            DatumState.FRESH,
            None,
            PLAN_ROUTE_FRESHNESS_BOUND_SECONDS,
        )

    def test_an_ok_route_is_a_fresh_datum(self):
        from dashboard.data.memory import plan_route_datum

        datum = plan_route_datum(self._status(self.OK), measured_at=self.MEASURED_AT)

        assert datum.state is DatumState.FRESH
        assert datum.value == self.OK

    @pytest.mark.parametrize('plan_route', ['capped', None, ['ok']], ids=['str', 'null', 'list'])
    def test_a_plan_route_that_is_not_an_object_is_unknown(self, plan_route):
        from dashboard.data.memory import plan_route_datum

        datum = plan_route_datum(self._status(plan_route), measured_at=self.MEASURED_AT)

        assert datum.state is DatumState.UNKNOWN
        assert 'plan_route' in (datum.reason or '')

    def test_the_servers_own_failure_to_read_the_route_is_unknown_with_its_error(self):
        from dashboard.data.memory import PLAN_ROUTE_FRESHNESS_BOUND_SECONDS, plan_route_datum

        datum = plan_route_datum(
            self._status({'error': 'latch read failed'}), measured_at=self.MEASURED_AT,
        )

        assert datum == unknown_datum('latch read failed', PLAN_ROUTE_FRESHNESS_BOUND_SECONDS)

    def test_an_offline_status_is_unknown_with_the_verbatim_error(self):
        from dashboard.data.memory import PLAN_ROUTE_FRESHNESS_BOUND_SECONDS, plan_route_datum

        datum = plan_route_datum(
            {'offline': True, 'error': 'X'}, measured_at=self.MEASURED_AT,
        )

        assert datum == unknown_datum('X', PLAN_ROUTE_FRESHNESS_BOUND_SECONDS)

    def test_an_offline_status_without_an_error_still_says_why(self):
        from dashboard.data.memory import plan_route_datum

        datum = plan_route_datum({'offline': True}, measured_at=self.MEASURED_AT)

        assert datum.state is DatumState.UNKNOWN
        assert 'get_status' in (datum.reason or '')

    def test_a_server_that_reports_no_plan_route_is_unknown(self):
        from dashboard.data.memory import plan_route_datum

        datum = plan_route_datum(
            {'graphiti': {}, 'mem0': {}, 'projects': {}}, measured_at=self.MEASURED_AT,
        )

        assert datum.state is DatumState.UNKNOWN
        assert 'plan_route' in (datum.reason or '')

    @pytest.mark.parametrize(
        'status',
        [
            {'plan_route': CAPPED},
            {'plan_route': 'capped'},
            {'offline': True, 'error': 'X'},
            {},
        ],
        ids=['capped', 'not-an-object', 'offline', 'absent'],
    )
    def test_result_passes_the_datum_contract(self, status):
        from dashboard.data.memory import plan_route_datum

        datum = plan_route_datum(status, measured_at=self.MEASURED_AT)

        validate_datum(datum, self.MEASURED_AT)


# ── the queue and WAL reads obey the fan-out log policy ─────────


class TestAggregatingLoopsLogFailuresAtWarning:
    """A failed path under get_queue_stats / get_wal_status leaves one WARNING.

    The next path answers, so a partial outage is otherwise invisible to the
    caller; mcp_fanout's transition-only WARNING policy (task 3871) keeps a
    journal trace naming the read and the failed path without flooding.
    """

    async def test_get_queue_stats_partial_failure_warns_once_per_url(
        self, two_url_config, caplog,
    ):
        from dashboard.data.memory import get_queue_stats

        handler = SessionAwareHandler(_QUEUE_STATS_PAYLOAD, fail_port=9000)
        transport = httpx.MockTransport(handler)
        with caplog.at_level(logging.WARNING, logger='dashboard.data.mcp_fanout'):
            async with httpx.AsyncClient(transport=transport) as client:
                result = await get_queue_stats(client, two_url_config)

        assert 'offline' not in result, 'the reachable server still answers'
        warnings = [
            r.getMessage() for r in caplog.records
            if r.levelno == logging.WARNING and r.name == 'dashboard.data.mcp_fanout'
        ]
        assert len(warnings) == 1, (
            f'the one dead server must leave exactly one trace, got {warnings}'
        )
        assert 'get_queue_stats' in warnings[0] and '9000' in warnings[0], (
            f'the warning must name the path and the failing url, got {warnings[0]}'
        )

    async def test_get_wal_status_partial_failure_warns_once_per_url(
        self, two_url_config, caplog,
    ):
        from dashboard.data.memory import get_wal_status

        handler = SessionAwareHandler({'stores': {}}, fail_port=9000)
        transport = httpx.MockTransport(handler)
        with caplog.at_level(logging.WARNING, logger='dashboard.data.mcp_fanout'):
            async with httpx.AsyncClient(transport=transport) as client:
                result = await get_wal_status(client, two_url_config)

        assert 'offline' not in result, 'the reachable server still reports'
        warnings = [
            r.getMessage() for r in caplog.records
            if r.levelno == logging.WARNING and r.name == 'dashboard.data.mcp_fanout'
        ]
        assert len(warnings) == 1, (
            f'the one dead server must leave exactly one trace, got {warnings}'
        )
        assert 'get_wal_status' in warnings[0] and '9000' in warnings[0], (
            f'the warning must name the path and the failing url, got {warnings[0]}'
        )

    async def test_repeat_failures_do_not_flood(self, two_url_config, caplog):
        """A sustained partial outage warns once, not once per 2s poll."""
        from dashboard.data.memory import get_queue_stats

        handler = SessionAwareHandler(_QUEUE_STATS_PAYLOAD, fail_port=9000)
        transport = httpx.MockTransport(handler)
        with caplog.at_level(logging.WARNING, logger='dashboard.data.mcp_fanout'):
            async with httpx.AsyncClient(transport=transport) as client:
                for _ in range(5):
                    await get_queue_stats(client, two_url_config)

        warnings = [
            r for r in caplog.records
            if r.levelno == logging.WARNING and r.name == 'dashboard.data.mcp_fanout'
        ]
        assert len(warnings) == 1, (
            f'five poll cycles against one dead server must warn once, got '
            f'{[r.getMessage() for r in warnings]}'
        )


# ── one hung path must not starve the queue and WAL reads ───────


class TestQueueAndWalBoundEachPath:
    """A path that accepts the request and goes silent is bounded and skipped.

    get_queue_stats / get_wal_status fail over through ``first_success``, so
    each path's attempt carries its whole-operation deadline; on expiry the
    hung path is logged, invalidated and skipped, and the next path answers.

    Both run on shared/src/shared/testing_virtual_clock.py::virtual_clock_test.
    The outer ``asyncio.wait_for(..., 5)`` is mandatory: without it a regression
    parks until pytest-timeout kills the worker with no traceback.
    """

    DEADLINE_SECONDS = 0.05
    HOST_STALL_SECONDS = 2 * DEADLINE_SECONDS

    @pytest.fixture(autouse=True)
    def _short_deadline(self, monkeypatch):
        from dashboard.data import mcp_fanout

        monkeypatch.setattr(
            mcp_fanout, '_DEFAULT_PER_URL_DEADLINE_SECONDS', self.DEADLINE_SECONDS,
        )

    @virtual_clock_test
    async def test_get_queue_stats_skips_the_hung_path_and_reads_the_next(
        self, two_url_config, monkeypatch,
    ):
        from dashboard.data import mcp_client
        from dashboard.data.memory import get_queue_stats

        invalidated = record_invalidations(monkeypatch, mcp_client)
        hung = 'http://localhost:9000'
        handler = SessionAwareHandler(_QUEUE_STATS_PAYLOAD, hang_port=9000)
        transport = httpx.MockTransport(
            _stall_host_before(9001, self.HOST_STALL_SECONDS, handler),
        )

        async with httpx.AsyncClient(transport=transport) as client:
            result = await asyncio.wait_for(
                get_queue_stats(client, two_url_config), timeout=5,
            )

        assert 'offline' not in result, (
            f'the healthy server must still answer, got {result}'
        )
        assert result['counts']['pending'] == 3, (
            f"port 9001's reading must be served, got {result}"
        )
        assert result['failed_paths'] == [hung]
        assert 9001 in handler.ports_seen, 'the failover must reach the second url'
        # mcp_tool_call's own cancellation guard and first_success each evict
        # it, so the spy on mcp_client sees the hung path twice.
        assert set(invalidated) == {hung}, "only the hung url's session is evicted"

    @virtual_clock_test
    async def test_get_wal_status_skips_the_hung_path_and_reads_the_next(
        self, two_url_config, monkeypatch,
    ):
        from dashboard.data import mcp_client
        from dashboard.data.memory import get_wal_status

        invalidated = record_invalidations(monkeypatch, mcp_client)
        hung = 'http://localhost:9000'
        stores = {'graphiti': {'busy': 0}}
        handler = SessionAwareHandler({'stores': stores}, hang_port=9000)
        transport = httpx.MockTransport(
            _stall_host_before(9001, self.HOST_STALL_SECONDS, handler),
        )

        async with httpx.AsyncClient(transport=transport) as client:
            result = await asyncio.wait_for(
                get_wal_status(client, two_url_config), timeout=5,
            )

        assert 'offline' not in result, (
            f'the healthy server must still report, got {result}'
        )
        assert result['stores'] == {'http://localhost:9001': stores}, (
            f"only port 9001's per-url entry is expected, got {result}"
        )
        assert 9001 in handler.ports_seen, 'the failover must reach the second url'
        # mcp_tool_call's own cancellation guard and first_success each evict
        # it, so the spy on mcp_client sees the hung path twice.
        assert set(invalidated) == {hung}, "only the hung url's session is evicted"

# ── Every reply failure is typed (task 6722, B9) ────────────────


class TestReplyFailuresAreTyped:
    """A typed reply failure from ``mcp_client.mcp_tool_call`` reaches the Memory panel."""

    async def test_memory_status_answered_with_is_error_is_the_offline_state(self, dashboard_config):
        """The Memory panel shows an outage naming the failure, never an empty ``{}`` status."""
        from dashboard.data.memory import get_memory_status

        handler = SessionAwareHandler(make_raw_tool_response=lambda: json_reply(IS_ERROR_REPLY))
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            result = await get_memory_status(client, dashboard_config)

        assert result['offline'] is True
        assert 'McpReplyError' in result['error']
        assert 'IS_ERROR' in result['error']


# ── get_curator_state ───────────────────────────────────────────


def _make_test_config(*, fused_memory_urls: list[str], tmp_path=None):
    """Build a minimal DashboardConfig for get_curator_state tests."""
    from pathlib import Path

    from dashboard.config import DashboardConfig

    root = tmp_path or Path('/tmp/test-curator-state')
    return DashboardConfig(
        project_root=root,
        fused_memory_urls=fused_memory_urls,
    )


class TestGetCuratorState:
    """Tests for the get_curator_state helper in memory.py."""

    @pytest.mark.asyncio
    async def test_get_curator_state_returns_state_from_mcp(self):
        """Helper calls get_curator_state tool and returns the payload on success."""
        mcp_payload = {
            'paused': True,
            'paused_reason': 'all capped',
            'soonest_open_at': '2026-06-01T00:00:00+00:00',
            'account_count': 2,
        }

        config = _make_test_config(fused_memory_urls=['http://localhost:18765'])

        with patch('dashboard.data.memory.mcp_tool_call', new=AsyncMock(return_value=mcp_payload)):
            async with httpx.AsyncClient() as client:
                result = await get_curator_state(client, config)

        assert result == mcp_payload, f'Unexpected result: {result!r}'

    @pytest.mark.asyncio
    async def test_get_curator_state_returns_offline_dict_when_all_urls_fail(self):
        """Helper returns offline dict and calls mcp_tool_call once per URL on failure."""
        config = _make_test_config(
            fused_memory_urls=['http://localhost:18765', 'http://localhost:18766'],
        )

        with patch(
            'dashboard.data.memory.mcp_tool_call',
            new=AsyncMock(side_effect=httpx.ConnectError('refused')),
        ) as mock_call:
            async with httpx.AsyncClient() as client:
                result = await get_curator_state(client, config)

        assert result.get('offline') is True, f'Expected offline=True, got: {result!r}'
        assert 'error' in result, f'Expected error key, got: {result!r}'
        assert 'refused' in result['error'], f'Expected "refused" in error: {result["error"]!r}'
        assert mock_call.call_count == 2, (
            f'Expected mcp_tool_call called twice (once per URL), '
            f'got {mock_call.call_count}'
        )


# ── referent-source counts (task 3674) ─────────────────────────


_REFERENT_WINDOW = {
    'since': '2026-12-06T00:00:00+00:00',
    'until': '2026-12-13T00:00:00+00:00',
    'unit': 'writes',
    'sources': ['declared', 'metadata', 'derived', 'none'],
    'projects': [{
        'project_id': 'dark_factory',
        'writes': {'declared': 1, 'metadata': 0, 'derived': 2, 'none': 1},
        'unrecorded': 0, 'recorded': 4,
        'undeclared_fraction': 0.75, 'none_fraction': 0.25,
    }],
}


_REFERENT_BUDGET_S = 3.0


class TestGetReferentSourceCounts:
    async def test_it_asks_the_tool_for_the_window_and_returns_its_answer(self):
        from dashboard.data.memory import get_referent_source_counts

        config = _make_test_config(fused_memory_urls=['http://localhost:18765'])
        with patch(
            'dashboard.data.memory.mcp_tool_call', new=AsyncMock(return_value=_REFERENT_WINDOW),
        ) as mock_call:
            async with httpx.AsyncClient() as client:
                result = await get_referent_source_counts(client, config, timeout=_REFERENT_BUDGET_S, hours=168)

        assert result == _REFERENT_WINDOW
        [call] = mock_call.call_args_list
        assert call.args[2:] == ('get_referent_source_counts', {'hours': 168})
        assert call.kwargs['timeout'] == _REFERENT_BUDGET_S

    async def test_every_url_failing_is_the_offline_shape(self):
        from dashboard.data.memory import get_referent_source_counts

        config = _make_test_config(
            fused_memory_urls=['http://localhost:18765', 'http://localhost:18766'],
        )
        with patch(
            'dashboard.data.memory.mcp_tool_call',
            new=AsyncMock(side_effect=httpx.ConnectError('refused')),
        ) as mock_call:
            async with httpx.AsyncClient() as client:
                result = await get_referent_source_counts(client, config, timeout=_REFERENT_BUDGET_S, hours=168)

        assert result['offline'] is True
        assert 'refused' in result['error']
        assert mock_call.call_count == 2


class TestReferentSourceDatum:
    MEASURED_AT = datetime(2026, 12, 13, 12, 0, tzinfo=UTC)

    def test_a_good_answer_is_a_fresh_datum_of_the_payload(self):
        from dashboard.data.memory import (
            REFERENT_SOURCES_FRESHNESS_BOUND_SECONDS,
            referent_source_datum,
        )

        datum = referent_source_datum(_REFERENT_WINDOW, measured_at=self.MEASURED_AT)

        assert datum == Datum(
            _REFERENT_WINDOW, self.MEASURED_AT, DatumState.FRESH, None,
            REFERENT_SOURCES_FRESHNESS_BOUND_SECONDS,
        )

    def test_an_offline_answer_is_unknown_with_its_error(self):
        from dashboard.data.memory import (
            REFERENT_SOURCES_FRESHNESS_BOUND_SECONDS,
            referent_source_datum,
        )

        datum = referent_source_datum(
            {'offline': True, 'error': 'http://x: ConnectError: refused'},
            measured_at=self.MEASURED_AT,
        )

        assert datum == unknown_datum(
            'http://x: ConnectError: refused', REFERENT_SOURCES_FRESHNESS_BOUND_SECONDS,
        )

    def test_a_tool_error_is_unknown_never_a_fresh_empty_reading(self):
        from dashboard.data.memory import (
            REFERENT_SOURCES_FRESHNESS_BOUND_SECONDS,
            referent_source_datum,
        )

        datum = referent_source_datum(
            {'error': 'no journal', 'error_type': 'WriteJournalUnavailable'},
            measured_at=self.MEASURED_AT,
        )

        assert datum == unknown_datum('no journal', REFERENT_SOURCES_FRESHNESS_BOUND_SECONDS)

    _PREDATES_REASON = (
        'get_referent_source_counts returned no projects list: fused-memory predates task 3674'
    )

    @pytest.mark.defect('review:3674:d3f36b9135b7')
    def test_an_empty_answer_from_an_older_server_is_unknown_not_fresh(self):
        from dashboard.data.memory import (
            REFERENT_SOURCES_FRESHNESS_BOUND_SECONDS,
            referent_source_datum,
        )

        datum = referent_source_datum({}, measured_at=self.MEASURED_AT)

        assert datum == unknown_datum(self._PREDATES_REASON, REFERENT_SOURCES_FRESHNESS_BOUND_SECONDS)

    @pytest.mark.defect('review:3674:d3f36b9135b7')
    def test_an_answer_without_a_projects_key_is_unknown(self):
        from dashboard.data.memory import (
            REFERENT_SOURCES_FRESHNESS_BOUND_SECONDS,
            referent_source_datum,
        )
        raw = {k: v for k, v in _REFERENT_WINDOW.items() if k != 'projects'}

        datum = referent_source_datum(raw, measured_at=self.MEASURED_AT)

        assert datum == unknown_datum(self._PREDATES_REASON, REFERENT_SOURCES_FRESHNESS_BOUND_SECONDS)

    @pytest.mark.defect('review:3674:d3f36b9135b7')
    def test_a_projects_value_that_is_not_a_list_is_unknown(self):
        from dashboard.data.memory import (
            REFERENT_SOURCES_FRESHNESS_BOUND_SECONDS,
            referent_source_datum,
        )

        datum = referent_source_datum(
            {**_REFERENT_WINDOW, 'projects': {'dark_factory': {}}}, measured_at=self.MEASURED_AT,
        )

        assert datum == unknown_datum(self._PREDATES_REASON, REFERENT_SOURCES_FRESHNESS_BOUND_SECONDS)

    @pytest.mark.defect('review:3674:d3f36b9135b7')
    @pytest.mark.parametrize('entry', [
        pytest.param(
            {k: v for k, v in _REFERENT_WINDOW['projects'][0].items() if k != 'writes'},
            id='entry-without-writes',
        ),
        pytest.param(None, id='non-object-entry'),
    ])
    def test_a_project_entry_without_a_writes_object_is_unknown(self, entry):
        from dashboard.data.memory import referent_source_datum

        datum = referent_source_datum(
            {**_REFERENT_WINDOW, 'projects': [entry]}, measured_at=self.MEASURED_AT,
        )

        assert datum.state is DatumState.UNKNOWN
        assert datum.value is None
        assert datum.reason is not None
        assert 'writes' in datum.reason

    @pytest.mark.defect('review:3674:d3f36b9135b7')
    @pytest.mark.parametrize('entry', [
        pytest.param(
            {**_REFERENT_WINDOW['projects'][0], 'writes': {}}, id='empty-writes',
        ),
        pytest.param(
            {**_REFERENT_WINDOW['projects'][0], 'writes': {'declared': 1, 'derived': 2, 'none': 1}},
            id='a-served-source-without-a-count',
        ),
        pytest.param(
            {k: v for k, v in _REFERENT_WINDOW['projects'][0].items() if k != 'unrecorded'},
            id='entry-without-unrecorded',
        ),
        pytest.param(
            {**_REFERENT_WINDOW['projects'][0], 'recorded': None}, id='recorded-not-an-int',
        ),
    ])
    def test_a_project_entry_missing_a_rendered_count_is_unknown(self, entry):
        from dashboard.data.memory import referent_source_datum

        datum = referent_source_datum(
            {**_REFERENT_WINDOW, 'projects': [entry]}, measured_at=self.MEASURED_AT,
        )

        assert datum.state is DatumState.UNKNOWN
        assert datum.value is None
        assert datum.reason is not None
        assert repr(entry) in datum.reason

    @pytest.mark.defect('review:3674:d3f36b9135b7')
    @pytest.mark.parametrize('sources', [
        pytest.param(None, id='no-sources'),
        pytest.param('declared', id='sources-not-a-list'),
        pytest.param(['declared', 3], id='a-source-not-a-name'),
    ])
    def test_an_answer_without_a_sources_list_of_names_is_unknown(self, sources):
        from dashboard.data.memory import referent_source_datum

        datum = referent_source_datum(
            {**_REFERENT_WINDOW, 'sources': sources}, measured_at=self.MEASURED_AT,
        )

        assert datum.state is DatumState.UNKNOWN
        assert datum.value is None
        assert datum.reason is not None
        assert 'sources' in datum.reason

    def test_a_fifth_served_source_is_gated_like_the_four(self):
        from dashboard.data.memory import referent_source_datum
        entry = _REFERENT_WINDOW['projects'][0]

        datum = referent_source_datum(
            {
                **_REFERENT_WINDOW,
                'sources': [*_REFERENT_WINDOW['sources'], 'inferred'],
                'projects': [{**entry, 'writes': {**entry['writes'], 'inferred': 2}}],
            },
            measured_at=self.MEASURED_AT,
        )

        assert datum.state is DatumState.FRESH

    def test_an_empty_projects_list_is_still_a_fresh_measurement(self):
        from dashboard.data.memory import (
            REFERENT_SOURCES_FRESHNESS_BOUND_SECONDS,
            referent_source_datum,
        )
        raw = {**_REFERENT_WINDOW, 'projects': []}

        datum = referent_source_datum(raw, measured_at=self.MEASURED_AT)

        assert datum == Datum(
            raw, self.MEASURED_AT, DatumState.FRESH, None, REFERENT_SOURCES_FRESHNESS_BOUND_SECONDS,
        )
