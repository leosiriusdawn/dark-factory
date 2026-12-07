"""Classify runs.db ``task_results`` spend by what became of it.

A digest window's non-done spend is not all waste: a merge-deferred row whose
task later landed through a group or train merge, a requeued attempt of a task
that went on to land, and a dispatch the orchestrator's own restart drained
each mean something different from spend on a task that was cancelled or
dropped.  This module splits it on the row's outcome, its cancel cause and the
task's live status; orchestrator/src/orchestrator/digest.py::task_spend_in_window
owns the window read and the rendering.
"""

from __future__ import annotations

import enum
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from shared.task_statuses import TaskStatus

from orchestrator.run_store import TaskResultRecord
from orchestrator.workflow_types import SHUTDOWN_DRAIN_CANCEL_REASON, WorkflowOutcome


class SpendClass(enum.Enum):
    """What became of one row's spend; the value is the label a digest renders."""

    DONE = 'done on this attempt'
    MERGE_DEFERRED_THEN_LANDED = 'merge-deferred-then-landed'
    EARLIER_ATTEMPT_OF_LANDED = 'earlier attempts of tasks that landed'
    RESTART_OVERHEAD = 'restart overhead'
    NOT_LANDED_YET = 'not landed yet'
    DISCARDED = 'discarded'


LANDED_CLASSES: tuple[SpendClass, ...] = (
    SpendClass.DONE,
    SpendClass.MERGE_DEFERRED_THEN_LANDED,
    SpendClass.EARLIER_ATTEMPT_OF_LANDED,
)
"""The classes whose spend went on a task that landed, on this attempt or a later one."""


def _is_drain_cancel(record: TaskResultRecord) -> bool:
    return (
        record.outcome is WorkflowOutcome.CANCELLED
        and record.block_reason == SHUTDOWN_DRAIN_CANCEL_REASON
    )


def needs_task_status(record: TaskResultRecord) -> bool:
    """True when *record*'s class depends on its task's live status."""
    return record.outcome is not WorkflowOutcome.DONE and not _is_drain_cancel(record)


def spend_class(record: TaskResultRecord, status: TaskStatus | None) -> SpendClass:
    """Classify *record*; *status* is its task's live status, None when it left the store."""
    if record.outcome is WorkflowOutcome.DONE:
        return SpendClass.DONE
    if _is_drain_cancel(record):
        return SpendClass.RESTART_OVERHEAD
    if status == TaskStatus.DONE and record.outcome is WorkflowOutcome.MERGE_DEFERRED:
        return SpendClass.MERGE_DEFERRED_THEN_LANDED
    if status == TaskStatus.DONE:
        return SpendClass.EARLIER_ATTEMPT_OF_LANDED
    if status is None or status == TaskStatus.CANCELLED:
        return SpendClass.DISCARDED
    return SpendClass.NOT_LANDED_YET


@dataclass(frozen=True)
class TaskSpend:
    """One window's spend per :class:`SpendClass`, every class present in enum order."""

    by_class: tuple[tuple[SpendClass, float], ...]
    row_count: int

    def __post_init__(self) -> None:
        classes = tuple(cls for cls, _usd in self.by_class)
        if classes != tuple(SpendClass):
            raise ValueError(
                f'TaskSpend.by_class must list every SpendClass once, in enum order: '
                f'expected {[cls.name for cls in SpendClass]}, got {[cls.name for cls in classes]}'
            )

    @property
    def total_usd(self) -> float:
        return sum(usd for _cls, usd in self.by_class)

    def spend(self, cls: SpendClass) -> float:
        return dict(self.by_class)[cls]

    def share(self, cls: SpendClass) -> float | None:
        return self._share_of(self.spend(cls))

    @property
    def landed_usd(self) -> float:
        return sum(self.spend(cls) for cls in LANDED_CLASSES)

    @property
    def landed_share(self) -> float | None:
        return self._share_of(self.landed_usd)

    @property
    def non_done_usd(self) -> float:
        return self.total_usd - self.spend(SpendClass.DONE)

    @property
    def non_done_share(self) -> float | None:
        return self._share_of(self.non_done_usd)

    def _share_of(self, usd: float) -> float | None:
        total = self.total_usd
        return usd / total if total else None


def classify_task_spend(
    records: Iterable[TaskResultRecord], statuses: Mapping[str, TaskStatus],
) -> TaskSpend:
    """Sum each record's agent and steward spend into its :class:`SpendClass`."""
    spend = dict.fromkeys(SpendClass, 0.0)
    row_count = 0
    for record in records:
        cls = spend_class(record, statuses.get(record.task_id))
        spend[cls] += record.cost_usd + record.steward_cost_usd
        row_count += 1
    return TaskSpend(by_class=tuple(spend.items()), row_count=row_count)
