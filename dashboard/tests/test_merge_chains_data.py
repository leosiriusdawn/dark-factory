"""Tests for the "Verifying now" reading of the live merge queue.

Subject: ``dashboard/src/dashboard/data/merge_chains.py::project_verifying_now``
(PRD ``plans/merge-chain-visibility-prd.md`` leaf α: D18, D20, D23, §8.3,
rows L2-L4 and L8), and the probe and route that serve its Datum.

Every projector case runs over the committed live-wire fixture
``shared/tests/fixtures/merge_queue_snapshot_chain.json`` (D23), or a deep copy
of it with one thing changed, so the keys the projector reads are checked
against a reply df's orchestrator really sent.
"""

from __future__ import annotations

import copy
import dataclasses
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from _dashboard_helpers import mcp_init_response, mcp_notify_response, mcp_tool_response

from dashboard.data.datum import Datum, DatumState
from dashboard.data.merge_chains import (
    LinkFlag,
    ReplyUnreadable,
    VerifyingNow,
    project_verifying_now,
)
from dashboard.data.merge_queue import (
    LIVE_QUEUE_FRESHNESS_BOUND_SECONDS,
    fetch_live_merge_queues,
    resolve_active,
    resolve_verifying_now,
)

FIXTURE_PATH = (
    Path(__file__).resolve().parents[2]
    / 'shared' / 'tests' / 'fixtures' / 'merge_queue_snapshot_chain.json'
)
FIXTURE: dict[str, Any] = json.loads(FIXTURE_PATH.read_text())


def _reply() -> dict[str, Any]:
    """A deep copy of the committed reply, safe to mutate."""
    return copy.deepcopy(FIXTURE)


def _verify_wire(reply: dict[str, Any]) -> dict[str, Any]:
    return reply['restart_drain']['verifies_in_flight'][0]


def _reservation_wire(reply: dict[str, Any]) -> dict[str, Any]:
    return reply['chain_reservations'][0]


def _entries_without(reply: dict[str, Any], task_id: str) -> list[dict[str, Any]]:
    return [e for e in reply['entries'] if e.get('task_id') != task_id]


class TestTheCommittedFixture:
    """L2: the committed reply projects to exactly the verify and chain it holds."""

    def test_the_fixture_is_not_vacuous_for_this_check(self):
        """A recapture with no verify or no reserved chain must fail here, loudly."""
        verifies = FIXTURE['restart_drain']['verifies_in_flight']
        reservations = FIXTURE['chain_reservations']
        assert len(verifies) >= 1
        assert len(reservations) >= 1
        assert len(reservations[0]['link_task_ids']) >= 1

    def test_projects_the_one_verify_with_its_chain(self):
        wire = _verify_wire(FIXTURE)
        reservation = _reservation_wire(FIXTURE)
        base = next(
            e['verify_base']['main_sha']
            for e in FIXTURE['entries']
            if e['task_id'] == wire['task_id'] and e.get('verify_base')
        )

        reading = project_verifying_now(FIXTURE)

        assert len(reading.verifies) == 1
        row = reading.verifies[0]
        assert row.task_id == '14669'
        assert row.kind == 'verify'
        assert row.host == 'verify-trial'
        assert row.started_at == datetime.fromtimestamp(wire['started_ts'], UTC)
        assert row.deadline_at == datetime.fromtimestamp(wire['deadline_ts'], UTC)
        assert row.base_main_sha == base
        assert row.chain is not None
        assert row.chain.owner_task_id == '14669'
        assert row.chain.tip == reservation['tip']
        assert row.chain.seconds_left == reservation['seconds_left']
        assert tuple(link.task_id for link in row.chain.links) == ('10621',)
        assert row.chain.links[0].flag is LinkFlag.LIVE
        assert reading.held_without_verify == ()

    def test_the_projection_does_not_mutate_the_reply(self):
        reply = _reply()
        project_verifying_now(reply)
        assert reply == FIXTURE


class TestChainLinks:
    """D18: links keep the reservation's land order; each flag reads one reply."""

    def test_links_keep_their_order_and_flag_by_listed_task_id(self):
        reply = _reply()
        reply['entries'].append({**reply['entries'][-1], 'task_id': '20002'})
        _reservation_wire(reply)['link_task_ids'] = ['20002', '30003', '10621']

        chain = project_verifying_now(reply).verifies[0].chain

        assert chain is not None
        assert [(link.task_id, link.flag) for link in chain.links] == [
            ('20002', LinkFlag.LIVE),
            ('30003', LinkFlag.NO_LIVE_REQUEST),
            ('10621', LinkFlag.LIVE),
        ]

    def test_a_link_with_no_entries_row_reads_no_live_request(self):
        """L3, first half: a reserved link task no entries[] row names."""
        reply = _reply()
        reply['entries'] = _entries_without(reply, '10621')

        chain = project_verifying_now(reply).verifies[0].chain

        assert chain is not None
        assert chain.links[0].flag is LinkFlag.NO_LIVE_REQUEST

    def test_a_link_with_no_row_under_a_finalizing_owner_reads_landing(self):
        """L3, second half: the owner's kind is finalizing, so the link is landing."""
        reply = _reply()
        reply['entries'] = _entries_without(reply, '10621')
        _verify_wire(reply)['kind'] = 'finalizing'

        chain = project_verifying_now(reply).verifies[0].chain

        assert chain is not None
        assert chain.links[0].flag is LinkFlag.LANDING

    def test_a_finalizing_owner_does_not_relabel_a_live_link(self):
        reply = _reply()
        _verify_wire(reply)['kind'] = 'finalizing'

        chain = project_verifying_now(reply).verifies[0].chain

        assert chain is not None
        assert chain.links[0].flag is LinkFlag.LIVE


class TestRowsWithMissingParts:
    def test_a_reservation_whose_owner_has_no_verify_is_held_without_verify(self):
        reply = _reply()
        reply['restart_drain']['verifies_in_flight'] = []

        reading = project_verifying_now(reply)

        assert reading.verifies == ()
        assert len(reading.held_without_verify) == 1
        held = reading.held_without_verify[0]
        assert held.owner_task_id == '14669'
        assert [(link.task_id, link.flag) for link in held.links] == [('10621', LinkFlag.LIVE)]

    def test_a_held_reservation_flags_an_unlisted_link_no_live_request(self):
        reply = _reply()
        reply['restart_drain']['verifies_in_flight'] = []
        reply['entries'] = _entries_without(reply, '10621')

        held = project_verifying_now(reply).held_without_verify[0]

        assert held.links[0].flag is LinkFlag.NO_LIVE_REQUEST

    def test_a_second_reservation_a_verifying_task_owns_is_held_without_verify(self):
        # Reservations are keyed by owner REQUEST id, so a task with two live
        # requests can own two; the verify row carries one, never both, and the
        # other must still be listed rather than dropped.
        reply = _reply()
        second = copy.deepcopy(_reservation_wire(reply))
        second['link_task_ids'] = ['777']
        reply['chain_reservations'].append(second)

        reading = project_verifying_now(reply)

        chain = reading.verifies[0].chain
        assert chain is not None
        assert [link.task_id for link in chain.links] == ['10621']
        assert [
            (held.owner_task_id, [link.task_id for link in held.links])
            for held in reading.held_without_verify
        ] == [('14669', ['777'])]

    def test_a_verify_with_no_reservation_has_no_chain(self):
        reply = _reply()
        reply['chain_reservations'] = []

        reading = project_verifying_now(reply)

        assert reading.verifies[0].chain is None
        assert reading.held_without_verify == ()

    def test_a_verify_with_no_host_keeps_host_none(self):
        reply = _reply()
        _verify_wire(reply)['host'] = None

        assert project_verifying_now(reply).verifies[0].host is None

    def test_a_verify_whose_task_has_no_entries_row_has_no_base(self):
        reply = _reply()
        reply['entries'] = _entries_without(reply, '14669')

        assert project_verifying_now(reply).verifies[0].base_main_sha is None

    def test_a_verify_whose_rows_carry_a_null_verify_base_has_no_base(self):
        reply = _reply()
        for entry in reply['entries']:
            entry['verify_base'] = None

        assert project_verifying_now(reply).verifies[0].base_main_sha is None

    def test_a_reservation_still_building_keeps_tip_none(self):
        reply = _reply()
        _reservation_wire(reply)['tip'] = None
        _reservation_wire(reply)['seconds_left'] = None

        chain = project_verifying_now(reply).verifies[0].chain

        assert chain is not None
        assert chain.tip is None
        assert chain.seconds_left is None


class TestAnUnreadableReply:
    """L4 (projector half) and every refusal naming the key path and the value."""

    def test_a_reply_without_restart_drain_predates_task_5371(self):
        reply = _reply()
        del reply['restart_drain']

        with pytest.raises(ReplyUnreadable) as caught:
            project_verifying_now(reply)

        assert 'predates task 5371' in caught.value.reason

    def test_a_non_numeric_started_ts_names_its_path_and_value(self):
        reply = _reply()
        _verify_wire(reply)['started_ts'] = 'x'

        with pytest.raises(ReplyUnreadable) as caught:
            project_verifying_now(reply)

        assert 'restart_drain.verifies_in_flight[0].started_ts' in caught.value.reason
        assert "'x'" in caught.value.reason

    def test_a_boolean_is_not_a_number(self):
        reply = _reply()
        _verify_wire(reply)['deadline_ts'] = True

        with pytest.raises(ReplyUnreadable) as caught:
            project_verifying_now(reply)

        assert 'restart_drain.verifies_in_flight[0].deadline_ts' in caught.value.reason

    def test_a_missing_chain_reservations_key_names_it(self):
        reply = _reply()
        del reply['chain_reservations']

        with pytest.raises(ReplyUnreadable) as caught:
            project_verifying_now(reply)

        assert 'chain_reservations' in caught.value.reason
        assert 'predates' not in caught.value.reason

    def test_link_task_ids_that_are_not_a_list_name_their_path(self):
        reply = _reply()
        _reservation_wire(reply)['link_task_ids'] = '10621'

        with pytest.raises(ReplyUnreadable) as caught:
            project_verifying_now(reply)

        assert 'chain_reservations[0].link_task_ids' in caught.value.reason

    def test_the_refusal_is_a_value_error(self):
        """An unprepared caller's ``except ValueError`` still catches it."""
        assert issubclass(ReplyUnreadable, ValueError)


class TestToWire:
    def test_the_wire_shape_is_exactly_the_served_keys(self):
        reply = _reply()
        reply['restart_drain']['verifies_in_flight'].append(
            {**_verify_wire(reply), 'task_id': '777', 'host': None},
        )
        reply['chain_reservations'].append(
            {'owner_task_id': '888', 'link_task_ids': ['10621'], 'tip': None, 'seconds_left': None},
        )

        # Round-trip through JSON: the served body is what the client reads.
        wire = json.loads(json.dumps(project_verifying_now(reply).to_wire()))

        assert set(wire) == {'verifies', 'held_without_verify'}
        row = wire['verifies'][0]
        assert set(row) == {
            'task_id', 'kind', 'host', 'started_at', 'deadline_at', 'base_main_sha', 'chain',
        }
        assert set(row['chain']) == {'owner_task_id', 'tip', 'seconds_left', 'links'}
        assert set(row['chain']['links'][0]) == {'task_id', 'flag'}
        assert row['chain']['links'][0]['flag'] == 'live'
        assert row['started_at'] == datetime.fromtimestamp(
            _verify_wire(FIXTURE)['started_ts'], UTC,
        ).isoformat()
        assert wire['verifies'][1]['chain'] is None
        assert [held['owner_task_id'] for held in wire['held_without_verify']] == ['888']

    def test_an_empty_reading_renders_empty_lists(self):
        assert VerifyingNow((), ()).to_wire() == {'verifies': [], 'held_without_verify': []}


# ---------------------------------------------------------------------------
# The probe: fetch_live_merge_queues stamps the reading as a Datum (D20).
# ---------------------------------------------------------------------------

NOW = datetime(2026, 12, 20, 7, 47, 30, tzinfo=UTC)


class _PerPortHandler:
    """Mock MCP server per port: *replies* answers get_merge_queue, *fail_ports* refuse."""

    def __init__(self, replies: dict[int, dict], *, fail_ports: frozenset[int] = frozenset()):
        self.replies = replies
        self.fail_ports = fail_ports

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        port = request.url.port
        assert port is not None
        if port in self.fail_ports:
            raise httpx.ConnectError('refused')
        body = json.loads(request.content)
        method = body.get('method', '')
        request_id = body.get('id', 1)
        if method == 'initialize':
            return mcp_init_response(request_id)
        if method.startswith('notifications/'):
            return mcp_notify_response()
        return mcp_tool_response(self.replies[port], request_id)


@pytest.fixture()
def _clean_sessions():
    from dashboard.data.mcp_client import reset_sessions
    reset_sessions()
    yield
    reset_sessions()


def _urls(*ports: int) -> dict[str, str]:
    return {f'proj{port}': f'http://127.0.0.1:{port}/mcp' for port in ports}


async def _probe(handler: _PerPortHandler, *ports: int) -> dict[str, dict]:
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        return await fetch_live_merge_queues(client, _urls(*ports), now=NOW)


@pytest.mark.usefixtures('_clean_sessions')
class TestTheProbeStampsTheReading:
    async def test_a_reachable_reply_is_fresh_at_the_passed_instant(self):
        result = await _probe(_PerPortHandler({8611: _reply()}), 8611)

        assert result['proj8611']['verifying_now'] == Datum(
            project_verifying_now(FIXTURE), NOW, DatumState.FRESH, None,
            LIVE_QUEUE_FRESHNESS_BOUND_SECONDS,
        )

    async def test_a_refused_probe_is_unknown_with_its_error(self):
        """L4, probe half: the probe's own error is the reason."""
        result = await _probe(_PerPortHandler({}, fail_ports=frozenset({8612})), 8612)

        live = result['proj8612']
        datum = live['verifying_now']
        assert datum.state is DatumState.UNKNOWN
        assert datum.value is None
        assert datum.as_of is None
        assert live['error'] in (datum.reason or '')
        assert datum.freshness_bound_seconds == LIVE_QUEUE_FRESHNESS_BOUND_SECONDS

    async def test_a_tool_error_is_unknown_with_that_error(self):
        result = await _probe(
            _PerPortHandler({8613: {'error': 'no merge worker attached'}}), 8613,
        )

        datum = result['proj8613']['verifying_now']
        assert datum.state is DatumState.UNKNOWN
        assert 'no merge worker attached' in (datum.reason or '')

    async def test_a_reply_that_predates_task_5371_is_unknown_and_keeps_its_entries(self):
        """L4: no restart_drain reads unknown, while the queue itself still serves."""
        reply = _reply()
        del reply['restart_drain']

        result = await _probe(_PerPortHandler({8614: reply}), 8614)

        live = result['proj8614']
        assert live['reachable'] is True
        assert [entry['task_id'] for entry in live['entries']] == ['14669', '10621']
        assert live['verifying_now'].state is DatumState.UNKNOWN
        assert 'predates task 5371' in (live['verifying_now'].reason or '')

    async def test_a_malformed_reply_is_unknown_naming_the_key_and_keeps_its_entries(self):
        reply = _reply()
        _verify_wire(reply)['started_ts'] = 'x'

        result = await _probe(_PerPortHandler({8615: reply}), 8615)

        live = result['proj8615']
        assert live['reachable'] is True
        assert len(live['entries']) == 2
        assert live['verifying_now'].state is DatumState.UNKNOWN
        assert 'restart_drain.verifies_in_flight[0].started_ts' in (
            live['verifying_now'].reason or ''
        )

    async def test_one_label_refused_and_one_answering(self):
        """L8, probe half: each label reads its own probe."""
        result = await _probe(
            _PerPortHandler({8617: _reply()}, fail_ports=frozenset({8616})), 8616, 8617,
        )

        refused, answering = result['proj8616'], result['proj8617']
        assert refused['verifying_now'].state is DatumState.UNKNOWN
        assert refused['error'] in (refused['verifying_now'].reason or '')
        assert answering['verifying_now'].state is DatumState.FRESH
        assert answering['verifying_now'].value == project_verifying_now(FIXTURE)


@pytest.mark.usefixtures('_clean_sessions')
class TestResolveVerifyingNow:
    async def test_a_label_with_no_probe_is_unknown_naming_it(self):
        live_map = await _probe(_PerPortHandler({8618: _reply()}), 8618)

        datum = resolve_verifying_now('nolabel', live_map)

        assert datum.state is DatumState.UNKNOWN
        assert 'nolabel' in (datum.reason or '')
        assert datum.freshness_bound_seconds == LIVE_QUEUE_FRESHNESS_BOUND_SECONDS

    async def test_no_probe_reads_as_the_in_queue_count_reads_it(self):
        # One absent probe, one wording: both readings of it say the same.
        live_map = await _probe(_PerPortHandler({8618: _reply()}), 8618)

        in_queue = resolve_active('nolabel', live_map, {}, now=NOW).in_queue

        assert resolve_verifying_now('nolabel', live_map).reason == in_queue.reason

    async def test_a_probed_label_reads_its_probe(self):
        live_map = await _probe(_PerPortHandler({8619: _reply()}), 8619)

        assert resolve_verifying_now('proj8619', live_map) is live_map['proj8619']['verifying_now']


# ---------------------------------------------------------------------------
# L8 at the route: one label unreachable, the other answering.
# ---------------------------------------------------------------------------

_REFUSED_PORT, _ANSWERING_PORT = 8621, 8622


async def _route_handler(request: httpx.Request) -> httpx.Response:
    """p1 refuses; p2 answers get_merge_queue with the fixture and its halt status."""
    if request.url.port != _ANSWERING_PORT:
        raise httpx.ConnectError('refused')
    body = json.loads(request.content)
    method = body.get('method', '')
    request_id = body.get('id', 1)
    if method == 'initialize':
        return mcp_init_response(request_id)
    if method.startswith('notifications/'):
        return mcp_notify_response()
    tool = body['params']['name']
    if tool == 'get_merge_queue':
        return mcp_tool_response(_reply(), request_id)
    if tool == 'get_merge_halt_status':
        return mcp_tool_response({'wired': True, 'halted': False}, request_id)
    raise httpx.ConnectError(f'refused: unexpected tool {tool!r}')


@pytest.mark.usefixtures('_clean_sessions')
def test_the_route_serves_each_labels_own_reading(client, tmp_path, monkeypatch):
    """L8: /merge-queue answers 200; the unreachable label is unknown, the other fresh."""
    a, b = (tmp_path / 'alpha').resolve(), (tmp_path / 'beta').resolve()
    for root in (a, b):
        root.mkdir()
    config = dataclasses.replace(client.app.state.config, project_root=a, known_project_roots=[b])
    label_a, label_b = config.project_labels.of(a), config.project_labels.of(b)
    client.app.state.config = dataclasses.replace(config, escalation_urls={
        label_a: f'http://127.0.0.1:{_REFUSED_PORT}/mcp',
        label_b: f'http://127.0.0.1:{_ANSWERING_PORT}/mcp',
    })
    mock_client = httpx.AsyncClient(transport=httpx.MockTransport(_route_handler))
    monkeypatch.setattr(client.app.state, 'http_client', mock_client)
    try:
        with patch('dashboard.api.merge_queue.lookup_tasks', new=AsyncMock(return_value={})):
            resp = client.get('/api/v2/dashboard/merge-queue')
    finally:
        client.portal.call(mock_client.aclose)

    assert resp.status_code == 200, resp.text
    body = resp.json()
    refused = body['MERGE_QUEUE'][label_a]['verifying_now']
    answering = body['MERGE_QUEUE'][label_b]['verifying_now']
    assert refused['state'] == 'unknown'
    assert 'ConnectError' in refused['reason']
    assert answering['state'] == 'fresh'
    assert answering['value']['verifies'][0]['task_id'] == '14669'
    assert answering['value']['verifies'][0]['chain']['links'] == [
        {'task_id': '10621', 'flag': 'live'},
    ]
    assert datetime.fromisoformat(answering['as_of']) <= datetime.fromisoformat(body['served_at'])
