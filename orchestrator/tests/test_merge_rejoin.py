"""``merge_rejoin.py::pending_stamps`` reads each task's unconsumed rejoin stamp from ``find_tasks_by_metadata`` rows."""

from __future__ import annotations

import logging

import pytest
from shared.merge_rejoin_record import MergeRejoinRecord, RejoinKind, RejoinStamp

from orchestrator.merge_rejoin import pending_stamps


def _stamp(request_id: str) -> RejoinStamp:
    return RejoinStamp(
        request_id=request_id,
        outcome_kind=RejoinKind.RED_VERIFY,
        reason='post-merge verify red',
        tip=None,
        stamped_at='2026-12-09T10:00:00+00:00',
        files=('a.py',),
    )


def test_a_malformed_record_is_skipped_and_a_good_one_kept(caplog: pytest.LogCaptureFixture) -> None:
    good = _stamp('mr-good')
    rows = [
        {'task_id': '40', 'matched_value': {'count': 'many', 'stamp': 'torn'}},
        {'task_id': 41, 'matched_value': MergeRejoinRecord(count=1, stamp=good).to_metadata()},
    ]

    with caplog.at_level(logging.WARNING, logger='orchestrator.merge_rejoin'):
        assert pending_stamps(rows) == [('41', good)]

    assert [rec.getMessage() for rec in caplog.records] == [
        'Task 40: malformed merge_rejoin record skipped',
    ]


def test_a_consumed_record_has_no_pending_stamp() -> None:
    rows = [{'task_id': '40', 'matched_value': MergeRejoinRecord(count=2).to_metadata()}]

    assert pending_stamps(rows) == []
