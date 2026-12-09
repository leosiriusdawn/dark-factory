"""The vocabulary of a restart rejoin and the one writer of its ``task_rejoined_merge`` event (plans/one-merge-request-per-task-prd.md D18)."""

from __future__ import annotations

import enum
from typing import TYPE_CHECKING

from shared.merge_rejoin_record import RejoinStamp

from orchestrator.event_store import EventType

if TYPE_CHECKING:
    from orchestrator.event_store import EventStore

__all__ = [
    'FallThroughCause',
    'RejoinStampUnwritten',
    'RejoinStep',
    'RejoinWrite',
    'emit_task_rejoined_merge',
]


class RejoinWrite(enum.StrEnum):
    """What writing a rejoin stamp did to the task row."""

    PENDED = 'pended'
    BOUND_REACHED = 'bound_reached'


class RejoinStep(enum.StrEnum):
    STAMPED = 'stamped'
    ENTERED_MERGE_PHASE = 'entered_merge_phase'
    FELL_THROUGH = 'fell_through'


class FallThroughCause(enum.StrEnum):
    """Why a stamped workflow ran its full pipeline instead of entering the merge phase."""

    NO_PLAN = 'no_plan'
    PLAN_HAS_NO_FILES = 'plan_has_no_files'
    WORK_MISSING = 'work_missing'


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
