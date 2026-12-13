"""What owns a module-lock hold the Scheduler restored at start-up, and the claim taken over it.

The rule: a hold owned by a rejoin stamp waits for a start and for nothing
else, so it keeps its keys but no one owns the task
(OPERATIONS.md §"Restart rejoin").
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
from enum import StrEnum


class RestoredHoldKind(StrEnum):
    RECOVERED_REQUEST = 'recovered_request'
    """Owned by a recovered merge request still in the merge queue."""
    WAITING_FOR_START = 'waiting_for_start'
    """Owned by a rejoin stamp: it waits for the task's next start and for nothing else."""

    @property
    def waits_for_start(self) -> bool:
        return self in _WAITING_KINDS


_WAITING_KINDS: frozenset[RestoredHoldKind] = frozenset({RestoredHoldKind.WAITING_FOR_START})


@dataclass(frozen=True)
class RestoredHold:
    """A restored hold's owner, when it began waiting for a start (None unless its kind waits), and the restored keys an unconfirmed claim unioned over (None with no claim)."""

    kind: RestoredHoldKind
    waiting_since: datetime | None = None
    under_claim: frozenset[str] | None = None

    def __post_init__(self) -> None:
        if self.kind.waits_for_start != (self.waiting_since is not None):
            raise ValueError(
                f'A restored hold of kind {self.kind.value!r} carries the time it began '
                f'waiting exactly when its kind waits for a start; got waiting_since={self.waiting_since!r}'
            )

    def claimed(self, keys: frozenset[str]) -> RestoredHold:
        return replace(self, under_claim=keys)

    def unclaimed(self) -> RestoredHold:
        return replace(self, under_claim=None)

    def waiting(self, since: datetime) -> RestoredHold:
        return replace(self, kind=RestoredHoldKind.WAITING_FOR_START, waiting_since=since)
