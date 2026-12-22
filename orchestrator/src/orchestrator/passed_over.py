"""Per-task count of dispatch scans that moved past a still-waiting candidate.

A candidate is passed over when a ranked scan dispatches a LOWER-ranked
candidate while it waits above the winner
(plans/scheduler-dispatch-scoring-and-lock-layer-prd.md C8).  The count is
observability only: nothing here may feed a dispatch-policy input (the skip
count, the starvation watchdog's lock refusals, a park or a pin).  The module
owns the counts and the stride rule; the scheduler decides who was passed over
and delivers the event.

The interface is deliberately narrow, with no per-task getter, so that the
count stays awkward to read from a policy decision.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass


@dataclass(frozen=True)
class PassOver:
    """One task passed over by one scan: its 1-based scan rank and its count after the scan."""

    task_id: str
    rank: int
    count: int


class PassedOverCounter:
    def __init__(self) -> None:
        self._counts: dict[str, int] = {}

    def record_scan(
        self, ranked: Sequence[tuple[int, str]], *, stride: int,
    ) -> tuple[PassOver, ...]:
        """Count one pass-over for each ``(rank, task_id)`` in *ranked*.

        Returns the passes whose new count is a multiple of *stride*: the ones
        an event is emitted for.  *stride* is validated before any count moves.
        """
        if stride < 1:
            raise ValueError(f'passed-over event stride must be >= 1, got {stride!r}')
        crossings = []
        for rank, task_id in ranked:
            count = self._counts.get(task_id, 0) + 1
            self._counts[task_id] = count
            if count % stride == 0:
                crossings.append(PassOver(task_id=task_id, rank=rank, count=count))
        return tuple(crossings)

    def forget(self, task_ids: Iterable[str]) -> None:
        for task_id in task_ids:
            self._counts.pop(task_id, None)

    def retain(self, task_ids: Iterable[str]) -> None:
        """Drop every count but those of *task_ids*: the tasks still waiting as candidates."""
        keep = frozenset(task_ids)
        self._counts = {task_id: count for task_id, count in self._counts.items() if task_id in keep}

    def tracked(self) -> frozenset[str]:
        return frozenset(self._counts)

    def snapshot(self) -> dict[str, int]:
        return dict(self._counts)
