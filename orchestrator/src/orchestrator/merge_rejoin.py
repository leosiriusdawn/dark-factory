"""The vocabulary of a restart rejoin, the path a stamped start takes, and the one writer of its ``task_rejoined_merge`` event.

Contract: plans/one-merge-request-per-task-prd.md D18 and its 2026-12-13 amendment.
"""

from __future__ import annotations

import enum
import logging
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from pydantic import ValidationError
from shared.merge_rejoin_record import (
    MergeRejoinRecord,
    RecordedVerifyFailure,
    RejoinKind,
    RejoinStamp,
)

from orchestrator.event_store import EventType
from orchestrator.merge_lane import MergeBlockCategory, MergeOutcome
from orchestrator.merge_lane.disposition import MergeFailureDisposition

if TYPE_CHECKING:
    from orchestrator.event_store import EventStore

__all__ = [
    'FallThroughCause',
    'MergeEntry',
    'RejoinStampUnwritten',
    'RejoinStep',
    'RejoinWrite',
    'emit_task_rejoined_merge',
    'merge_entry',
    'pending_stamps',
    'recorded_verify_failure',
]

logger = logging.getLogger(__name__)


class RejoinWrite(enum.StrEnum):
    """What writing a rejoin stamp did to the task row."""

    PENDED = 'pended'
    BOUND_REACHED = 'bound_reached'


class RejoinStep(enum.StrEnum):
    STAMPED = 'stamped'
    ENTERED_MERGE_PHASE = 'entered_merge_phase'
    REPAIR_THEN_MERGE = 'repair_then_merge'
    FELL_THROUGH = 'fell_through'


class FallThroughCause(enum.StrEnum):
    """Why a stamped workflow ran its full pipeline instead of entering the merge phase."""

    NO_PLAN = 'no_plan'
    PLAN_HAS_NO_FILES = 'plan_has_no_files'
    TIP_UNRECORDED = 'tip_unrecorded'
    WORK_MISSING = 'work_missing'
    WORK_UNREADABLE = 'work_unreadable'


@dataclass(frozen=True)
class MergeEntry:
    """How a stamped start enters its merge phase: directly, or by first repairing ``repair_first``."""

    step: RejoinStep
    repair_first: MergeOutcome | None


def recorded_verify_failure(outcome: MergeOutcome, kind: RejoinKind) -> RecordedVerifyFailure | None:
    if kind is not RejoinKind.RED_VERIFY:
        return None
    return RecordedVerifyFailure(
        category=outcome.failure_category,
        cause_hint=outcome.failure_cause_hint,
        disposition=outcome.disposition.value,
    )


def merge_entry(stamp: RejoinStamp) -> MergeEntry:
    if stamp.outcome_kind is not RejoinKind.RED_VERIFY:
        return MergeEntry(RejoinStep.ENTERED_MERGE_PHASE, None)
    return MergeEntry(RejoinStep.REPAIR_THEN_MERGE, _replayed_red_verify(stamp))


def _replayed_red_verify(stamp: RejoinStamp) -> MergeOutcome:
    recorded = stamp.verify_failure or RecordedVerifyFailure()
    return MergeOutcome(
        'blocked',
        reason=stamp.reason,
        block_category=MergeBlockCategory.POST_MERGE_VERIFY,
        failure_category=recorded.category,
        failure_cause_hint=recorded.cause_hint,
        disposition=_parsed_disposition(recorded.disposition, request_id=stamp.request_id),
    )


def _parsed_disposition(value: str, *, request_id: str) -> MergeFailureDisposition:
    """*value* as a disposition: INDETERMINATE when empty (a stamp written before dispositions were recorded) or unknown, which is logged."""
    try:
        return MergeFailureDisposition(value)
    except ValueError:
        if value:
            logger.warning(
                'Rejoin stamp from %s records disposition %r, which this reader does not know; '
                'replaying it as %s', request_id, value, MergeFailureDisposition.INDETERMINATE.value,
            )
        return MergeFailureDisposition.INDETERMINATE


class RejoinStampUnwritten(Exception):
    """The rejoin stamp did not reach the task store, so the task was not pended."""

    def __init__(self, task_id: str, detail: str) -> None:
        super().__init__(f'task {task_id}: the merge_rejoin stamp did not reach the store ({detail})')
        self.task_id = task_id


def emit_task_rejoined_merge(
    event_store: EventStore | None, *, task_id: str, stamp: RejoinStamp,
    step: RejoinStep, cause: FallThroughCause | None = None,
) -> None:
    if event_store is None:
        return
    event_store.emit(
        EventType.task_rejoined_merge,
        task_id=task_id,
        data={
            'request_id': stamp.request_id,
            'outcome_kind': stamp.outcome_kind.value,
            'step': step.value,
            'cause': cause.value if cause is not None else None,
        },
    )


def pending_stamps(matches: Iterable[Mapping[str, Any]]) -> list[tuple[str, RejoinStamp]]:
    """Each task's unconsumed stamp, from ``find_tasks_by_metadata`` rows carrying the record as ``matched_value``.

    A malformed record is logged and skipped: it restores no hold.
    """
    stamps: list[tuple[str, RejoinStamp]] = []
    for row in matches:
        try:
            record = MergeRejoinRecord.model_validate(row.get('matched_value'))
        except ValidationError:
            logger.warning('Task %s: malformed merge_rejoin record skipped', row.get('task_id'), exc_info=True)
            continue
        if record.stamp is not None:
            stamps.append((str(row['task_id']), record.stamp))
    return stamps
