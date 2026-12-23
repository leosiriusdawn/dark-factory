"""Shared stand-ins for the merge pool's priority lookup and its pick (task 9935)."""
from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

from orchestrator.task_priority import TaskPriority

if TYPE_CHECKING:
    from orchestrator.merge_lane.types import MergeRequest


class PriorityTable:
    """A TaskPriorityLookup over a mutable dict, recording every task id it is asked
    about; an absent task has no known tier."""

    def __init__(self, rows: dict[str, TaskPriority] | None = None) -> None:
        self.rows = dict(rows or {})
        self.asked: list[str] = []

    def __call__(self, task_id: str, /) -> TaskPriority:
        self.asked.append(task_id)
        return self.rows.get(task_id, TaskPriority())


class Picker(Protocol):
    def pop_next_pickable(self) -> MergeRequest | None: ...


def drain_picks(intake: Picker) -> list[str]:
    """The task ids *intake* picks, in pick order, until it picks nothing."""
    picks: list[str] = []
    while (picked := intake.pop_next_pickable()) is not None:
        picks.append(picked.task_id)
    return picks
