"""When a run stops starting work: a deadline, read through an injectable clock."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta


def utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class RunBudget:
    """A run starts a piece of work only while *clock* reads before *deadline*; None never runs out."""

    deadline: datetime | None
    clock: Callable[[], datetime] = utc_now

    @classmethod
    def unbounded(cls) -> RunBudget:
        return cls(None)

    @classmethod
    def within(
        cls,
        started_at: datetime,
        bound_secs: float,
        *,
        share: float,
        clock: Callable[[], datetime] = utc_now,
    ) -> RunBudget:
        """The budget ending *share* of *bound_secs* after *started_at*."""
        if not 0 < share <= 1:
            raise ValueError(f'a run budget share must be in (0, 1], got {share!r}')
        if bound_secs <= 0:
            raise ValueError(f'a run budget bound_secs must be positive, got {bound_secs!r}')
        return cls(started_at + timedelta(seconds=share * bound_secs), clock)

    def spent(self) -> bool:
        return self.deadline is not None and self.clock() >= self.deadline

    def ran_out(self, before: str) -> str:
        """The one sentence saying the budget ran out before *before*."""
        at = self.deadline.isoformat() if self.deadline is not None else 'no deadline'
        return f"the run's time budget ran out at {at} before {before}"
