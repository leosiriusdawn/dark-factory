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
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from dashboard.data.merge_chains import (
    LinkFlag,
    ReplyUnreadable,
    VerifyingNow,
    project_verifying_now,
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

        wire = project_verifying_now(reply).to_wire()
        json.dumps(wire)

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
