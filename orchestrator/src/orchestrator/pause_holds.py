"""The scheduler's active holds, one per pause class (plans/scheduler-pause-halt-retirement-prd.md decision 6, §6 invariant 2)."""
from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime

from orchestrator.pause_policy import PauseClass


@dataclass(frozen=True)
class PauseHold:
    pause_class: PauseClass
    reason: str
    held_since: datetime

    def __post_init__(self) -> None:
        if self.held_since.tzinfo is None:
            raise ValueError(
                f'held_since must be timezone-aware; got naive {self.held_since.isoformat()!r}'
            )


@dataclass(frozen=True)
class ActiveHolds:
    """At most one hold per class, ordered oldest first by ``held_since``."""

    holds: tuple[PauseHold, ...] = ()

    def __contains__(self, pause_class: object) -> bool:
        return any(hold.pause_class == pause_class for hold in self.holds)

    def __len__(self) -> int:
        return len(self.holds)

    def __bool__(self) -> bool:
        return bool(self.holds)

    def __iter__(self) -> Iterator[PauseHold]:
        return iter(self.holds)

    def get(self, pause_class: PauseClass) -> PauseHold | None:
        return next((h for h in self.holds if h.pause_class == pause_class), None)

    def with_hold(self, hold: PauseHold) -> ActiveHolds:
        if hold.pause_class in self:
            return self
        return ActiveHolds(tuple(sorted((*self.holds, hold), key=lambda h: h.held_since)))

    def without(self, pause_class: PauseClass) -> ActiveHolds:
        return ActiveHolds(tuple(h for h in self.holds if h.pause_class != pause_class))

    def oldest(self) -> PauseHold | None:
        return self.holds[0] if self.holds else None

    def classes(self) -> tuple[PauseClass, ...]:
        return tuple(hold.pause_class for hold in self.holds)
