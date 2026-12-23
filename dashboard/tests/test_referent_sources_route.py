"""`/api/v2/dashboard/referent-sources` serves the referent-source window as one Datum (task 3674)."""

from __future__ import annotations

import asyncio
import logging
from unittest.mock import AsyncMock, patch

import httpx
import pytest

pytestmark = pytest.mark.medium

_PATH = '/api/v2/dashboard/referent-sources'

_WINDOW = {
    'since': '2026-12-06T00:00:00+00:00',
    'until': '2026-12-13T00:00:00+00:00',
    'unit': 'writes',
    'sources': ['declared', 'metadata', 'derived', 'none'],
    'projects': [{
        'project_id': 'dark_factory',
        'writes': {'declared': 0, 'metadata': 0, 'derived': 0, 'none': 3},
        'unrecorded': 0, 'recorded': 3,
        'undeclared_fraction': 1.0, 'none_fraction': 1.0,
    }],
}


def _answering(tool_answer):
    """An ``mcp_tool_call`` stand-in that answers only the referent tool."""
    async def _call(_client, _url, tool, _args, **_kwargs):
        if tool != 'get_referent_source_counts':
            raise httpx.ConnectError(f'not this test: {tool}')
        if isinstance(tool_answer, BaseException):
            raise tool_answer
        return tool_answer
    return AsyncMock(side_effect=_call)


def _referent_calls(mock):
    return [c for c in mock.await_args_list if c.args[2] == 'get_referent_source_counts']


def test_a_good_answer_is_served_as_a_fresh_datum(client):
    mock = _answering(_WINDOW)
    with patch('dashboard.data.memory.mcp_tool_call', new=mock):
        resp = client.get(_PATH)

    assert resp.status_code == 200, resp.text
    body = resp.json()
    datum = body['REFERENT_SOURCE_COUNTS']
    assert datum['state'] == 'fresh'
    assert datum['value'] == _WINDOW
    assert 'served_at' in body
    calls = _referent_calls(mock)
    assert calls and all(c.args[3] == {'hours': 168} for c in calls)


def test_every_url_failing_serves_an_unknown_datum_not_a_500(client):
    with patch(
        'dashboard.data.memory.mcp_tool_call',
        new=_answering(httpx.ConnectError('refused')),
    ):
        resp = client.get(_PATH)

    assert resp.status_code == 200, resp.text
    datum = resp.json()['REFERENT_SOURCE_COUNTS']
    assert datum['state'] == 'unknown'
    assert datum['value'] is None
    assert 'refused' in datum['reason']


@pytest.mark.timing(reason='the route caps a hung MCP leg at enclosing_deadline(budget)')
def test_a_hung_tool_call_is_bounded_and_degrades(client, monkeypatch, caplog):
    from dashboard.api import referent_sources

    budget = 0.05
    monkeypatch.setattr(referent_sources, 'REFERENT_SOURCES_TIMEOUT_SECONDS', budget)
    cancelled: list[bool] = []

    async def _never_returns(*_args, **_kwargs):
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.append(True)
            raise
        return _WINDOW

    leg = AsyncMock(side_effect=_never_returns)
    with patch('dashboard.data.memory.get_referent_source_counts', new=leg), \
            caplog.at_level(logging.WARNING, logger=referent_sources.logger.name):
        resp = client.get(_PATH)

    assert resp.status_code == 200, 'a hung leg must degrade, not 500'
    assert resp.json()['REFERENT_SOURCE_COUNTS']['state'] == 'unknown'
    assert any(
        r.name == referent_sources.logger.name and r.exc_info for r in caplog.records
    ), 'a degraded panel must leave a journal line with its traceback'
    assert cancelled, 'asyncio.wait_for never cancelled the hung leg'
    assert leg.await_args is not None
    assert leg.await_args.kwargs.get('timeout') == budget


@pytest.mark.defect('review:3674:d3f36b9135b7')
def test_an_older_server_without_the_tool_is_unknown_not_a_fresh_empty_window(client):
    with patch('dashboard.data.memory.mcp_tool_call', new=_answering({})):
        resp = client.get(_PATH)

    assert resp.status_code == 200, resp.text
    datum = resp.json()['REFERENT_SOURCE_COUNTS']
    assert datum['state'] == 'unknown'
    assert datum['value'] is None
    assert 'predates task 3674' in datum['reason']


def test_a_normaliser_bug_is_not_blamed_on_the_leg(client):
    """Only the awaited fetch degrades to 'failed'; a reader bug surfaces as the bug it is."""
    with patch('dashboard.data.memory.mcp_tool_call', new=_answering(_WINDOW)), \
            patch(
                'dashboard.data.memory.referent_source_datum',
                side_effect=TypeError('normaliser bug'),
            ), \
            pytest.raises(TypeError, match='normaliser bug'):
        client.get(_PATH)
