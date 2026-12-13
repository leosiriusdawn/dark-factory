"""What owns a module-lock hold the Scheduler restored at start-up, and the claim taken over it.

The rule: a hold owned by a rejoin stamp waits for a start and for nothing
else, so it keeps its keys but no one owns the task
(OPERATIONS.md §"Restart rejoin").
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from enum import StrEnum


class RestoredHoldKind(StrEnum):
    RECOVERED_REQUEST = 'recovered_request'
    """Owned by a recovered merge request still in the merge queue."""
    WAITING_FOR_START = 'waiting_for_start'
    """Owned by a rejoin stamp: it waits for the task's next start and for nothing else."""


@dataclass(frozen=True)
class RestoredHold:
    """A restored hold's owner, and the restored keys an unconfirmed claim unioned over (None with no claim)."""

    kind: RestoredHoldKind
    under_claim: frozenset[str] | None = None

    def claimed(self, keys: frozenset[str]) -> RestoredHold:
        return replace(self, under_claim=keys)

    def unclaimed(self) -> RestoredHold:
        return replace(self, under_claim=None)

    def waiting(self) -> RestoredHold:
        return replace(self, kind=RestoredHoldKind.WAITING_FOR_START)
