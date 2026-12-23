"""What owns a module-lock hold the Scheduler took for a task no workflow runs, and the claim taken over it.

Such a hold is restored at start-up (a recovered merge request or a rejoin
stamp owns it) or taken when a merge is submitted for the task (task 10214).
The rule: a hold owned by a rejoin stamp waits for a start and for nothing
else, so it keeps its keys but no one owns the task
(OPERATIONS.md §"Restart rejoin").
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import datetime
from enum import StrEnum

from orchestrator.id_tie_break import id_tie_break


class RestoredHoldKind(StrEnum):
    RECOVERED_REQUEST = 'recovered_request'
    """Owned by a recovered merge request still in the merge queue."""
    SUBMITTED_REQUEST = 'submitted_request'
    """Owned by a merge request submitted for a task no workflow held (task 10214)."""
    WAITING_FOR_START = 'waiting_for_start'
    """Owned by a rejoin stamp: it waits for the task's next start and for nothing else."""

    @property
    def waits_for_start(self) -> bool:
        return self in _WAITING_KINDS


_WAITING_KINDS: frozenset[RestoredHoldKind] = frozenset({RestoredHoldKind.WAITING_FOR_START})


class WaitStartMismatch(ValueError):
    """A restored hold whose wait start disagrees with its kind: a waiting kind carries a timezone-aware wait start, any other kind none."""

    def __init__(self, kind: RestoredHoldKind, waiting_since: datetime | None) -> None:
        super().__init__(
            f'A restored hold of kind {kind.value!r} carries a timezone-aware time it began '
            f'waiting exactly when its kind waits for a start; got waiting_since={waiting_since!r}'
        )


def _wait_start(kind: RestoredHoldKind, waiting_since: datetime | None) -> datetime:
    if waiting_since is None or waiting_since.utcoffset() is None:
        raise WaitStartMismatch(kind, waiting_since)
    return waiting_since


@dataclass(frozen=True)
class RestoredHold:
    """A restored hold's owner, when it began waiting for a start (None unless its kind waits), and the restored keys an unconfirmed claim unioned over (None with no claim)."""

    kind: RestoredHoldKind
    waiting_since: datetime | None = None
    under_claim: frozenset[str] | None = None

    def __post_init__(self) -> None:
        if self.kind.waits_for_start:
            _wait_start(self.kind, self.waiting_since)
        elif self.waiting_since is not None:
            raise WaitStartMismatch(self.kind, self.waiting_since)

    def claimed(self, keys: frozenset[str]) -> RestoredHold:
        return replace(self, under_claim=keys)

    def unclaimed(self) -> RestoredHold:
        return replace(self, under_claim=None)

    def waiting(self, since: datetime) -> RestoredHold:
        return replace(self, kind=RestoredHoldKind.WAITING_FOR_START, waiting_since=since)


@dataclass(frozen=True)
class StartFirstMember:
    """A task whose restored hold waits for a start, with the kind and the time it began waiting."""

    task_id: str
    kind: RestoredHoldKind
    waiting_since: datetime


def start_first_order(holds: Mapping[str, RestoredHold]) -> list[StartFirstMember]:
    """The holds that wait for a start, in the order the start-first step tries them: oldest wait first, then the id tie-break."""
    members = [
        StartFirstMember(task_id, hold.kind, _wait_start(hold.kind, hold.waiting_since))
        for task_id, hold in holds.items()
        if hold.kind.waits_for_start
    ]
    return sorted(members, key=lambda member: (member.waiting_since, id_tie_break(member.task_id)))
