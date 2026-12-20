"""When an operator may cancel a declared merge train, and how its merge says where it stopped (task 7309).

A declared train is cancellable while it is queued, or merging before its CAS.
From its first CAS until its outcome is delivered, a cancel could abandon a
merge that still lands, so it is refused as a finalize window.  A cancelled
train's merge stops at the next checkpoint and reports which one.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from enum import StrEnum

from orchestrator.merge_lane.types import ItemLifecycleState, MergeCancelRefusal

logger = logging.getLogger('orchestrator.merge_lane')

_CANCELLABLE_TRAIN_STATES = frozenset({
    ItemLifecycleState.QUEUED,
    ItemLifecycleState.LANE_BUFFERED,
    ItemLifecycleState.MERGING,
})
"""The states in which a declared train's outcome is not yet decided.  Past
MERGING the merger has decided it and is delivering it."""


class TrainLandingWindow:
    """The train whose CAS is in progress, if any.

    Holds one request id at most: the merger runs trains inline, one at a time.
    """

    def __init__(self) -> None:
        self._held: str | None = None

    def enter(self, request_id: str) -> None:
        self._held = request_id

    def leave(self, request_id: str) -> None:
        if self._held == request_id:
            self._held = None

    def holds(self, request_id: str) -> bool:
        return self._held == request_id


def declared_train_refusal(
    request_id: str, state: ItemLifecycleState, window: TrainLandingWindow,
) -> MergeCancelRefusal | None:
    """Why an operator may not cancel the declared train *request_id* now, or None."""
    if state in _CANCELLABLE_TRAIN_STATES and not window.holds(request_id):
        return None
    return MergeCancelRefusal.FINALIZE_WINDOW


class TrainAbandonPoint(StrEnum):
    """Where a cancelled train's merge stopped."""

    BEFORE_MERGE = 'before_merge'
    BEFORE_VERIFY = 'before_verify'
    DURING_VERIFY = 'during_verify'
    BEFORE_CAS = 'before_cas'


@dataclass(frozen=True)
class TrainAbandoned:
    """What ``worker.py::_do_train_merge`` returns for a train whose future was cancelled."""

    point: TrainAbandonPoint


class TrainMergeAbandoned(Exception):
    """Raised inside a train's verify race or CAS port when its future was cancelled.

    ``worker.py::_do_train_merge`` converts it to :class:`TrainAbandoned`.
    """

    def __init__(self, point: TrainAbandonPoint) -> None:
        super().__init__(f'merge train abandoned {point.value}')
        self.point = point
