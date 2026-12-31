"""When a continuing dispatch hold is due another report: on a new cause, then per interval."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class _Report:
    cause: str
    at: float


class HoldReportLimiter:
    """The per-task reporting cadence of one kind of hold.  Times are monotonic seconds."""

    def __init__(self) -> None:
        self._last: dict[str, _Report] = {}

    def due(self, task_id: str, *, cause: str, now: float, interval: float) -> bool:
        """True iff the hold should be reported now; a True answer records the report.

        Due when nothing is on record for *task_id*, when *cause* differs from
        the last reported one, or once *interval* has passed since that report.
        """
        last = self._last.get(task_id)
        if last is not None and last.cause == cause and now - last.at < interval:
            return False
        self._last[task_id] = _Report(cause=cause, at=now)
        return True

    def forget(self, *task_ids: str) -> None:
        """End the hold of each of *task_ids*, so its next one is due at once."""
        for task_id in task_ids:
            self._last.pop(task_id, None)
