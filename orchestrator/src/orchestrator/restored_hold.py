"""What owns a module-lock hold the Scheduler restored at start-up, and the claim taken over it.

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


def start_first_order(holds: Mapping[str, RestoredHold]) -> list[str]:
    """The ids whose hold waits for a start, in the order the start-first step tries them: oldest wait first, then the id tie-break."""
    waiting: list[tuple[datetime, tuple[float, str], str]] = []
    for task_id, hold in holds.items():
        if not hold.kind.waits_for_start:
            continue
        if hold.waiting_since is None:
            raise ValueError(
                f'Task {task_id}: restored hold of kind {hold.kind.value!r} waits for a start '
                'but carries no waiting_since'
            )
        waiting.append((hold.waiting_since, id_tie_break(task_id), task_id))
    return [task_id for _since, _tie, task_id in sorted(waiting)]
