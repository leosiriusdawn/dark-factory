"""Tests for dashboard.data.merge_halt — fan-out of get_merge_halt_status."""

from __future__ import annotations

import dataclasses
import json
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from _dashboard_helpers import PerPortMcpHandler, escalation_urls
from shared.testing_virtual_clock import virtual_clock_test

pytestmark = pytest.mark.medium


@pytest.fixture(autouse=True)
def _clean_sessions():
    from dashboard.data.mcp_client import reset_sessions
    reset_sessions()
    yield
    reset_sessions()


def _handler(replies: dict[int, object] | None = None, **knobs) -> PerPortMcpHandler:
    return PerPortMcpHandler(
        replies=replies, default_reply={'wired': False, 'halted': False}, **knobs,
    )


class TestGetMergeHaltStatus:
    """End-to-end tests for the fan-out helper."""

    async def test_empty_urls_returns_empty(self):
        from dashboard.data.merge_halt import get_merge_halt_status
        async with httpx.AsyncClient() as client:
            assert await get_merge_halt_status(client, {}) == {}

    async def test_all_succeed_returns_per_project_status(self):
        from dashboard.data.merge_halt import get_merge_halt_status
        handler = _handler({
            8100: {'wired': True, 'halted': False, 'owner_esc_id': None},
            8105: {'wired': True, 'halted': True, 'owner_esc_id': 'esc-7'},
        })
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await get_merge_halt_status(client, escalation_urls(8100, 8105))
        assert set(result) == {'proj8100', 'proj8105'}
        assert result['proj8100']['halted'] is False
        assert result['proj8100']['wired'] is True
        assert result['proj8100']['offline'] is False
        assert result['proj8105']['halted'] is True
        assert result['proj8105']['owner_esc_id'] == 'esc-7'

    async def test_an_admission_halt_is_carried_through(self):
        """The restart drain's admission halt reaches the dashboard wire (task 6451);
        an orchestrator on older code, which sends none, reads as None."""
        from dashboard.data.merge_halt import get_merge_halt_status
        admission = {
            'reason': 'fleet restart drain requested_ts=1',
            'holder': 'restart sweep pid 7',
            'since_ts': 1.5,
        }
        handler = _handler({
            8100: {
                'wired': True, 'halted': True, 'lane_halted': False,
                'owner_esc_id': None, 'admission_halt': admission,
            },
            8105: {'wired': True, 'halted': False, 'owner_esc_id': None},
        })
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await get_merge_halt_status(client, escalation_urls(8100, 8105))
        assert result['proj8100']['halted'] is True
        assert result['proj8100']['admission_halt'] == admission
        assert result['proj8105']['admission_halt'] is None

    async def test_connect_error_yields_offline_entry(self):
        from dashboard.data.merge_halt import get_merge_halt_status
        handler = _handler(
            {8100: {'wired': True, 'halted': False}},
            fail_ports={8102},
        )
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await get_merge_halt_status(client, escalation_urls(8100, 8102))
        assert result['proj8100']['wired'] is True
        assert result['proj8100']['offline'] is False
        assert result['proj8102']['offline'] is True
        assert result['proj8102']['wired'] is False
        assert result['proj8102']['halted'] is False
        assert 'ConnectError' in result['proj8102']['error']
        assert result['proj8102']['failure'] == 'unreachable'

    @virtual_clock_test
    async def test_timeout_yields_offline_entry(self):
        """A project that does not answer inside per_call_timeout is offline,
        while a sibling that did answer stays online.

        A shared/src/shared/testing_virtual_clock.py::virtual_clock_test, so
        host stalls cannot expire the deadline.
        """
        from dashboard.data.merge_halt import get_merge_halt_status

        handler = _handler(
            {8100: {'wired': True, 'halted': False}},
            slow_ports={8105: 0.5},
        )
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await get_merge_halt_status(
                client, escalation_urls(8100, 8105), per_call_timeout=0.05,
            )

        assert result['proj8100']['offline'] is False
        assert result['proj8105']['offline'] is True
        assert 'error' in result['proj8105']
        assert result['proj8105']['failure'] == 'deadline'

    async def test_all_known_projects_present_on_mixed_failures(self):
        from dashboard.data.merge_halt import get_merge_halt_status
        handler = _handler(
            {8100: {'wired': True, 'halted': False}},
            fail_ports={8102, 8105},
        )
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await get_merge_halt_status(client, escalation_urls(8100, 8102, 8105))
        # All projects must appear regardless of per-call failure.
        assert set(result) == {'proj8100', 'proj8102', 'proj8105'}


def _server_error() -> httpx.HTTPStatusError:
    request = httpx.Request('POST', 'http://127.0.0.1:8108/mcp')
    response = httpx.Response(500, request=request)
    return httpx.HTTPStatusError('server error', request=request, response=response)


class TestProbeFailuresAreContained:
    """No probe failure may escape get_merge_halt_status.

    The ``/merge-queue`` handler in ``dashboard/src/dashboard/api/merge_queue.py``
    gathers ``get_merge_halt_status`` bare, so any exception escaping it 500s
    ``/merge-queue`` instead of marking one project offline.
    """

    @pytest.mark.parametrize(
        'exc',
        [
            httpx.ConnectError('refused'),
            httpx.ReadTimeout('no bytes'),
            _server_error(),
            TimeoutError('whole-operation deadline'),
            ValueError('soft failure'),
            OSError('network is unreachable'),
            httpx.ReadError('connection reset by peer'),
            RuntimeError('session state went sideways'),
        ],
        ids=[
            'connect_error',
            'httpx_timeout',
            'http_status_error',
            'builtin_timeout',
            'value_error',
            'os_error',
            'read_error',
            'runtime_error',
        ],
    )
    async def test_failure_marks_only_that_project_offline(self, exc):
        """Listed explicitly, not derived from the site's catch tuple, so this
        pins the behaviour independently of how that tuple is spelled."""
        from dashboard.data.merge_halt import get_merge_halt_status
        handler = _handler(
            {8100: {'wired': True, 'halted': False}},
            raise_ports={8108: exc},
        )
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await get_merge_halt_status(client, escalation_urls(8100, 8108))

        assert result['proj8100']['offline'] is False
        assert result['proj8108']['offline'] is True
        assert result['proj8108']['wired'] is False
        assert result['proj8108']['halted'] is False
        assert 'error' in result['proj8108']
        assert result['proj8108']['failure'] in {'unreachable', 'deadline', 'bad_reply'}

    async def test_a_list_reply_marks_only_that_project_offline(self):
        from dashboard.data.merge_halt import get_merge_halt_status
        handler = _handler({8100: {'wired': True, 'halted': False}, 8108: []})
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await get_merge_halt_status(client, escalation_urls(8100, 8108))

        assert result['proj8100']['offline'] is False
        assert result['proj8108'] == {
            'wired': False, 'halted': False, 'offline': True,
            'failure': 'bad_reply', 'error': result['proj8108']['error'],
        }
        assert 'list' in result['proj8108']['error']


class TestProjectHaltStatus:
    def test_a_dict_reply_projects_the_five_fields(self):
        from dashboard.data.merge_halt import project_halt_status
        admission = {'reason': 'drain', 'holder': 'sweep', 'since_ts': 1.0}
        assert project_halt_status({
            'wired': True, 'halted': True, 'owner_esc_id': 'esc-7',
            'admission_halt': admission, 'lane_halted': False,
        }) == {
            'wired': True, 'halted': True, 'owner_esc_id': 'esc-7',
            'admission_halt': admission, 'offline': False,
        }

    def test_an_absent_wired_reads_true(self):
        from dashboard.data.merge_halt import project_halt_status
        assert project_halt_status({})['wired'] is True

    @pytest.mark.parametrize(('reply', 'type_name'), [([], 'list'), (None, 'NoneType')])
    def test_a_non_dict_reply_is_refused_naming_its_type(self, reply, type_name):
        from dashboard.data.merge_halt import project_halt_status
        with pytest.raises(ValueError, match=type_name):
            project_halt_status(reply)


_HEALTHY_PORT, _RESET_PORT, _LIST_PORT = 8631, 8632, 8633
_LIVE_QUEUE_REPLY = json.loads(
    (Path(__file__).resolve().parents[2] / 'shared' / 'tests' / 'fixtures'
     / 'merge_queue_snapshot_chain.json').read_text(),
)


def test_one_bad_orchestrator_cannot_500_the_merge_queue_route(client, tmp_path, monkeypatch):
    """Boundary rows 2-3: a reset label and a list-replying label each degrade alone."""
    roots = [(tmp_path / name).resolve() for name in ('alpha', 'beta', 'gamma')]
    for root in roots:
        root.mkdir()
    config = dataclasses.replace(
        client.app.state.config, project_root=roots[0], known_project_roots=roots[1:],
    )
    healthy, reset, listed = (config.project_labels.of(root) for root in roots)
    client.app.state.config = dataclasses.replace(config, escalation_urls={
        healthy: f'http://127.0.0.1:{_HEALTHY_PORT}/mcp',
        reset: f'http://127.0.0.1:{_RESET_PORT}/mcp',
        listed: f'http://127.0.0.1:{_LIST_PORT}/mcp',
    })
    handler = PerPortMcpHandler(
        tool_replies={
            (_HEALTHY_PORT, 'get_merge_halt_status'): {'wired': True, 'halted': False},
            (_HEALTHY_PORT, 'get_merge_queue'): _LIVE_QUEUE_REPLY,
        },
        replies={_LIST_PORT: []},
        raise_ports={_RESET_PORT: httpx.ReadError('connection reset by peer')},
    )
    mock_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    monkeypatch.setattr(client.app.state, 'http_client', mock_client)
    try:
        with patch('dashboard.api.merge_queue.lookup_tasks', new=AsyncMock(return_value={})):
            resp = client.get('/api/v2/dashboard/merge-queue')
    finally:
        client.portal.call(mock_client.aclose)

    assert resp.status_code == 200, resp.text
    queues = resp.json()['MERGE_QUEUE']
    assert queues[reset]['halt']['offline'] is True
    assert queues[reset]['halt']['failure'] == 'unreachable'
    assert 'ReadError' in queues[reset]['halt']['error']
    assert queues[listed]['halt']['offline'] is True
    assert queues[listed]['halt']['failure'] == 'bad_reply'
    for label in (reset, listed):
        assert queues[label]['verifying_now']['state'] == 'unknown'
    assert queues[healthy]['halt']['offline'] is False
    assert queues[healthy]['verifying_now']['state'] == 'fresh'
