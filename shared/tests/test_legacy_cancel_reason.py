"""shared/src/shared/legacy_cancel_reason.py: what the legacy cancel_reason restamp writes.

Contract: plans/cancel-with-children-prd.md, the task-8264 amendment, and docs/task-authoring.md §9.
The fused-memory stamp_legacy_cancel_reason seam writes it and scripts/migrate_cancel_reasons.py
reports it from this one planner.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime

from shared.cancel_dispositions import (
    CancelReason,
    CancelReasonKind,
    parse_reason_record,
    reason_record_to_json,
    stamp_reason,
)
from shared.legacy_cancel_reason import LEGACY_REASON_KEYS, LegacyStamp, plan_legacy_stamp

_STAMPED_AT = datetime(2026, 12, 15, tzinfo=UTC)


def _record() -> dict[str, object]:
    return reason_record_to_json(
        stamp_reason(CancelReason(kind=CancelReasonKind.MOOT), stamped_at=_STAMPED_AT, stamped_by='claude-x')
    )


def test_a_row_already_holding_a_record_needs_no_stamp() -> None:
    assert plan_legacy_stamp({'cancel_reason': _record(), 'x_cancel_reason': 'old'}) is None


def test_the_stamp_names_only_the_legacy_keys_present_sorted() -> None:
    stamp = plan_legacy_stamp({'x_cancel_reason': 'old', 'superseded_by': [9], 'files': ['a']})

    assert stamp is not None
    assert stamp.legacy_keys == ('superseded_by', 'x_cancel_reason')
    assert dict(stamp.moved) == {}
    assert {'superseded_by', 'x_cancel_reason'} <= LEGACY_REASON_KEYS
    assert 'files' not in LEGACY_REASON_KEYS


def test_a_free_text_cancel_reason_moves_to_x_cancel_reason() -> None:
    stamp = plan_legacy_stamp({'cancel_reason': 'subsumed by #8949', 'x_subsumed_by': [8949]})

    assert stamp is not None
    assert dict(stamp.moved) == {'x_cancel_reason': 'subsumed by #8949'}
    assert stamp.legacy_keys == ('x_cancel_reason', 'x_subsumed_by')


def test_a_cancel_reason_that_does_not_parse_moves_aside_as_its_sorted_json() -> None:
    stamp = plan_legacy_stamp({'cancel_reason': {'kind': 'nope'}})

    assert stamp is not None
    assert dict(stamp.moved) == {'x_cancel_reason': json.dumps({'kind': 'nope'}, sort_keys=True)}
    assert stamp.legacy_keys == ('x_cancel_reason',)


def test_free_text_beside_a_differing_x_cancel_reason_moves_to_the_next_free_key() -> None:
    stamp = plan_legacy_stamp({'cancel_reason': 'free text', 'x_cancel_reason': 'other text'})

    assert stamp is not None
    assert dict(stamp.moved) == {'x_cancel_reason_2': 'free text'}
    assert stamp.legacy_keys == ('x_cancel_reason', 'x_cancel_reason_2')


def test_a_row_carrying_none_of_the_keys_stamps_an_empty_key_list() -> None:
    stamp = plan_legacy_stamp({'files': ['a']})

    assert stamp is not None
    assert stamp.legacy_keys == ()
    assert dict(stamp.moved) == {}


def test_fields_carry_the_moved_text_and_a_legacy_record() -> None:
    stamp = plan_legacy_stamp({'cancel_reason': 'subsumed by #8949', 'x_subsumed_by': [8949]})
    assert isinstance(stamp, LegacyStamp)

    fields = stamp.fields(stamped_at=_STAMPED_AT, stamped_by='migrate-cancel-reasons')

    assert sorted(fields) == ['cancel_reason', 'x_cancel_reason']
    assert fields['x_cancel_reason'] == 'subsumed by #8949'
    record = parse_reason_record(fields['cancel_reason'])
    assert record.kind == CancelReasonKind.LEGACY
    assert record.legacy_keys == stamp.legacy_keys
    assert record.stamped_by == 'migrate-cancel-reasons'
    assert record.stamped_at == _STAMPED_AT
