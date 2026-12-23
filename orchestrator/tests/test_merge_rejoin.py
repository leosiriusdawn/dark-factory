"""``merge_rejoin.py``: the unconsumed stamps, the path a stamped start takes, and its ``task_rejoined_merge`` event."""

from __future__ import annotations

import logging
from unittest.mock import MagicMock

import pytest
from shared.merge_rejoin_record import (
    MergeRejoinRecord,
    RecordedVerifyFailure,
    RejoinKind,
    RejoinStamp,
)

from orchestrator.event_store import EventStore, EventType
from orchestrator.merge_lane import MergeBlockCategory, MergeOutcome
from orchestrator.merge_lane.disposition import MergeFailureDisposition
from orchestrator.merge_rejoin import (
    FallThroughCause,
    MergeEntry,
    RejoinStep,
    emit_task_rejoined_merge,
    merge_entry,
    pending_stamps,
    recorded_verify_failure,
)
from orchestrator.recovered_merge_owner import rejoin_kind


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


_RED_REASON = 'Post-merge verification failed: 1 test red\n\n<report>\nFAILED tests/a.py::t'


def _red_verify(disposition: MergeFailureDisposition) -> MergeOutcome:
    return MergeOutcome(
        'blocked',
        reason=_RED_REASON,
        failure_category='pytest',
        failure_cause_hint='tests/a.py::t',
        disposition=disposition,
        block_category=MergeBlockCategory.POST_MERGE_VERIFY,
    )


def _stamp_of(
    kind: RejoinKind, *, reason: str = _RED_REASON, verify_failure: RecordedVerifyFailure | None = None,
) -> RejoinStamp:
    return RejoinStamp(
        request_id='mr-red',
        outcome_kind=kind,
        reason=reason,
        tip='c' * 40,
        stamped_at='2026-12-13T10:00:00+00:00',
        files=('a.py',),
        verify_failure=verify_failure,
    )


@pytest.mark.parametrize(
    'disposition',
    [
        MergeFailureDisposition.BRANCH_BUG,
        MergeFailureDisposition.INTEGRATION_SKEW,
        MergeFailureDisposition.INDETERMINATE,
    ],
)
def test_a_red_verify_stamp_replays_its_recorded_failure_first(disposition: MergeFailureDisposition) -> None:
    outcome = _red_verify(disposition)
    stamp = _stamp_of(
        RejoinKind.RED_VERIFY,
        reason=outcome.reason,
        verify_failure=recorded_verify_failure(outcome, RejoinKind.RED_VERIFY),
    )

    entry = merge_entry(stamp)

    assert entry.step is RejoinStep.REPAIR_THEN_MERGE
    replayed = entry.repair_first
    assert replayed is not None
    assert (
        replayed.status, replayed.reason, replayed.block_category,
        replayed.failure_category, replayed.failure_cause_hint, replayed.disposition,
    ) == (
        outcome.status, outcome.reason, outcome.block_category,
        outcome.failure_category, outcome.failure_cause_hint, outcome.disposition,
    )
    assert rejoin_kind(replayed) is RejoinKind.RED_VERIFY


def test_a_content_conflict_records_no_verify_failure() -> None:
    outcome = _red_verify(MergeFailureDisposition.BRANCH_BUG)

    assert recorded_verify_failure(outcome, RejoinKind.CONTENT_CONFLICT) is None


def test_a_red_verify_stamp_without_a_recorded_failure_replays_its_reason_alone(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.WARNING, logger='orchestrator.merge_rejoin'):
        replayed = merge_entry(_stamp_of(RejoinKind.RED_VERIFY)).repair_first

    assert replayed is not None
    assert replayed.reason == _RED_REASON
    assert (replayed.failure_category, replayed.failure_cause_hint) == ('', '')
    assert replayed.disposition is MergeFailureDisposition.INDETERMINATE
    assert caplog.records == []


def test_an_unknown_recorded_disposition_replays_as_indeterminate(caplog: pytest.LogCaptureFixture) -> None:
    stamp = _stamp_of(
        RejoinKind.RED_VERIFY,
        verify_failure=RecordedVerifyFailure(category='pytest', cause_hint='t', disposition='a_newer_verdict'),
    )

    with caplog.at_level(logging.WARNING, logger='orchestrator.merge_rejoin'):
        replayed = merge_entry(stamp).repair_first

    assert replayed is not None
    assert replayed.disposition is MergeFailureDisposition.INDETERMINATE
    assert (replayed.failure_category, replayed.failure_cause_hint) == ('pytest', 't')
    [warning] = caplog.records
    assert warning.levelno == logging.WARNING
    assert 'mr-red' in warning.getMessage()
    assert 'a_newer_verdict' in warning.getMessage()


def test_a_content_conflict_stamp_enters_the_merge_phase_directly() -> None:
    assert merge_entry(_stamp_of(RejoinKind.CONTENT_CONFLICT)) == MergeEntry(RejoinStep.ENTERED_MERGE_PHASE, None)


@pytest.mark.parametrize('kind', list(RejoinKind))
def test_every_kind_has_a_merge_entry_that_repairs_first_exactly_when_its_step_says_so(kind: RejoinKind) -> None:
    entry = merge_entry(_stamp_of(kind))

    assert entry.step in {RejoinStep.ENTERED_MERGE_PHASE, RejoinStep.REPAIR_THEN_MERGE}
    assert (entry.repair_first is not None) == (entry.step is RejoinStep.REPAIR_THEN_MERGE)


@pytest.mark.parametrize(
    ('step', 'cause', 'expected'),
    [
        pytest.param(
            RejoinStep.FELL_THROUGH, FallThroughCause.TIP_UNRECORDED,
            {'step': 'fell_through', 'cause': 'tip_unrecorded'}, id='fell_through',
        ),
        pytest.param(
            RejoinStep.REPAIR_THEN_MERGE, None, {'step': 'repair_then_merge', 'cause': None}, id='repair_then_merge',
        ),
    ],
)
def test_the_event_carries_the_step_and_cause_as_plain_values(
    step: RejoinStep, cause: FallThroughCause | None, expected: dict[str, object],
) -> None:
    event_store = MagicMock(spec=EventStore)

    emit_task_rejoined_merge(event_store, task_id='7', stamp=_stamp_of(RejoinKind.RED_VERIFY), step=step, cause=cause)

    event_store.emit.assert_called_once_with(
        EventType.task_rejoined_merge,
        task_id='7',
        data={'request_id': 'mr-red', 'outcome_kind': 'red_verify', **expected},
    )
