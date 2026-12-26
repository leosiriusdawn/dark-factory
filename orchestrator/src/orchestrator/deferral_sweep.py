"""The deferral sweep: release each deferred task whose hold has lapsed, and say why a hold is stuck.

Contract: plans/deferral-flip-condition-prd.md decision 7.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum

from shared.process_identity import Liveness
from shared.task_deferral import (
    CarriedByDeferral,
    Deferral,
    HeldBySessionDeferral,
    InvalidRecord,
    LapseCause,
    LegacyUnknownDeferral,
    PlanningDeferral,
    UntilConditionDeferral,
    lapse_cause,
)


class SurfaceReason(StrEnum):
    INVALID_RECORD = 'invalid_record'
    LIVENESS_UNKNOWN = 'liveness_unknown'
    OTHER_HOST = 'other_host'
    MERGE_IN_FLIGHT = 'merge_in_flight'
    MERGE_UNREADABLE = 'merge_unreadable'
    ECHO_MISSING = 'echo_missing'


@dataclass(frozen=True)
class Hold:
    surface: SurfaceReason | None = None


@dataclass(frozen=True)
class Notify:
    release_at: datetime


@dataclass(frozen=True)
class Flip:
    cause: LapseCause


Decision = Hold | Notify | Flip

_HOLDER_SURFACES = {
    None: Hold(surface=SurfaceReason.LIVENESS_UNKNOWN),
    Liveness.OTHER_HOST: Hold(surface=SurfaceReason.OTHER_HOST),
    Liveness.ALIVE: Hold(),
}


def _held_by_session(
    record: HeldBySessionDeferral,
    now: datetime,
    liveness: Liveness | None,
    dead_since: datetime | None,
    merge_in_flight: bool | None,
) -> Decision:
    if liveness is not Liveness.DEAD:
        return _HOLDER_SURFACES[liveness]
    first_dead = now if dead_since is None else dead_since
    if lapse_cause(record, now, first_dead) is None:
        return Notify(release_at=first_dead + timedelta(seconds=record.grace_secs))
    if merge_in_flight is None:
        return Hold(surface=SurfaceReason.MERGE_UNREADABLE)
    if merge_in_flight:
        return Hold(surface=SurfaceReason.MERGE_IN_FLIGHT)
    return Flip(LapseCause.HOLDER_LOST)


def decide(
    record: Deferral | InvalidRecord | None,
    now: datetime,
    liveness: Liveness | None,
    dead_since: datetime | None,
    merge_in_flight: bool | None,
) -> Decision:
    """What the sweep does with one deferred row this pass.

    liveness is the holder's, None when unreadable; dead_since is when this
    process first saw it dead; merge_in_flight None means the merge lane could
    not be read this pass. Each kind ignores the arguments not about it.
    """
    match record:
        case None | InvalidRecord():
            return Hold(surface=SurfaceReason.INVALID_RECORD)
        case UntilConditionDeferral():
            cause = lapse_cause(record, now, None)
            return Hold() if cause is None else Flip(cause)
        case HeldBySessionDeferral():
            return _held_by_session(record, now, liveness, dead_since, merge_in_flight)
        case CarriedByDeferral() | PlanningDeferral() | LegacyUnknownDeferral():
            return Hold()
