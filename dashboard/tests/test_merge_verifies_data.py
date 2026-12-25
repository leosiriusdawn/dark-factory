"""Tests for dashboard.data.merge_verifies — the Recent verifies list's wire shape."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest
from shared.runs_read.merge_lane import (
    MergeVerifyActivity,
    MergeVerifyRow,
    VerdictVoidRow,
    VerifyCancelRow,
)

from dashboard.data.merge_verifies import (
    MEMBERS_RECORDED_FROM,
    MembersReading,
    members_reading_of,
    verifies_wire,
)

_AT = datetime(2026, 12, 1, 9, 30, tzinfo=UTC)


def _verify(**overrides) -> MergeVerifyRow:
    fields = {
        'id': 1, 'timestamp': _AT, 'task_id': '7', 'runner': 'verify-a', 'passed': True,
        'duration_ms': 600000, 'runner_reason': 'prefer_remote_free',
        'base_relation': 'stacked', 'chain_items': 3, 'chain_task_ids': ('30', '10', '20'),
        'chain_id': None,
    }
    return MergeVerifyRow(**{**fields, **overrides})


def _pre_alpha(**overrides) -> MergeVerifyRow:
    return _verify(**{
        'runner': 'local', 'runner_reason': None, 'base_relation': None,
        'chain_items': None, 'chain_task_ids': None, **overrides,
    })


_CANCEL = VerifyCancelRow(
    id=2, timestamp=_AT, task_id='8', cause='cascade', elapsed_ms=120000,
    fraction=0.2, host='verify-a',
)
_VOID = VerdictVoidRow(
    id=3, timestamp=_AT, task_id='9', item_commit='b' * 40, killer_site='head_failed',
    verify_elapsed_ms=None, chain_id=None,
)


class TestMembersReading:
    def test_a_row_carrying_members_reads_recorded(self):
        assert members_reading_of(_verify()) is MembersReading.RECORDED

    def test_a_row_without_members_before_9908_reads_before_9908(self):
        row = _verify(chain_task_ids=None, timestamp=MEMBERS_RECORDED_FROM - timedelta(seconds=1))

        assert members_reading_of(row) is MembersReading.BEFORE_9908

    @pytest.mark.parametrize('after', [timedelta(0), timedelta(days=3)])
    def test_a_row_without_members_from_9908_on_reads_not_recorded(self, after):
        row = _verify(chain_task_ids=None, timestamp=MEMBERS_RECORDED_FROM + after)

        assert members_reading_of(row) is MembersReading.NOT_RECORDED

    def test_members_recorded_from_is_the_9908_landing_instant(self):
        assert datetime(2026, 11, 15, 11, 19, tzinfo=UTC) == MEMBERS_RECORDED_FROM

    def test_an_empty_member_list_reads_not_recorded_and_serves_null(self):
        row = _verify(chain_task_ids=())

        assert members_reading_of(row) is MembersReading.NOT_RECORDED
        (wire_row,) = verifies_wire(MergeVerifyActivity(verifies=(row,), verify_total=1))['rows']
        assert wire_row['members'] is None


class TestVerifiesWire:
    def test_the_wire_carries_rows_and_totals_in_the_activitys_order(self):
        newer, older = _verify(id=5, task_id='5'), _pre_alpha(id=4, task_id='4')
        activity = MergeVerifyActivity(
            verifies=(newer, older), verify_total=9,
            cancels=(_CANCEL,), cancel_total=3, voids=(_VOID,), void_total=2,
        )

        wire = verifies_wire(activity)

        assert set(wire) == {'rows', 'total', 'cancelled', 'voided'}
        assert [r['task_id'] for r in wire['rows']] == ['5', '4']
        assert wire['total'] == 9
        assert wire['cancelled']['total'] == 3 and len(wire['cancelled']['rows']) == 1
        assert wire['voided']['total'] == 2 and len(wire['voided']['rows']) == 1

    def test_a_verify_row_is_exactly_its_served_keys(self):
        wire = verifies_wire(MergeVerifyActivity(verifies=(_verify(chain_id='c-1'),), verify_total=1))

        assert wire['rows'] == [{
            'task_id': '7', 'timestamp': _AT.isoformat(), 'runner': 'verify-a',
            'passed': True, 'duration_ms': 600000, 'runner_reason': 'prefer_remote_free',
            'base_relation': 'stacked', 'chain_items': 3, 'deep': True,
            'members': ['30', '10', '20'], 'members_reading': 'recorded', 'chain_id': 'c-1',
        }]

    def test_a_cancel_row_is_exactly_its_served_keys(self):
        wire = verifies_wire(MergeVerifyActivity(cancels=(_CANCEL,), cancel_total=1))

        assert wire['cancelled']['rows'] == [{
            'task_id': '8', 'timestamp': _AT.isoformat(), 'cause': 'cascade',
            'elapsed_ms': 120000, 'fraction': 0.2, 'host': 'verify-a',
        }]

    def test_a_void_row_is_exactly_its_served_keys(self):
        wire = verifies_wire(MergeVerifyActivity(voids=(_VOID,), void_total=1))

        assert wire['voided']['rows'] == [{
            'task_id': '9', 'timestamp': _AT.isoformat(), 'item_commit': 'b' * 40,
            'killer_site': 'head_failed', 'verify_elapsed_ms': None, 'chain_id': None,
        }]

    def test_a_pre_alpha_row_serves_null_never_a_default(self):
        (row,) = verifies_wire(MergeVerifyActivity(verifies=(_pre_alpha(),), verify_total=1))['rows']

        assert (row['runner_reason'], row['base_relation'], row['chain_id']) == (None, None, None)
        assert (row['chain_items'], row['deep'], row['members']) == (None, False, None)

    def test_the_no_data_value_serves_empty_lists_and_zero_totals(self):
        assert verifies_wire(MergeVerifyActivity()) == {
            'rows': [], 'total': 0,
            'cancelled': {'rows': [], 'total': 0},
            'voided': {'rows': [], 'total': 0},
        }

    def test_the_wire_survives_json(self):
        activity = MergeVerifyActivity(
            verifies=(_verify(), _pre_alpha()), verify_total=2,
            cancels=(_CANCEL,), cancel_total=1, voids=(_VOID,), void_total=1,
        )
        wire = verifies_wire(activity)

        assert json.loads(json.dumps(wire)) == wire
