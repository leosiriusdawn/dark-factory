"""Remembers, for each held workflow slot, the latest instant an allowance-reserve wait excused its task's silence, so an age measured across the wait starts no earlier than that instant."""

from __future__ import annotations

from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime

from shared.account_reserve import ReserveRefusal, ReserveWait, WorkKind


def reserve_waits_by_task(
    waits: Iterable[ReserveWait], project_id: str | None
) -> dict[str, ReserveRefusal]:
    """The refusal each task of *project_id* waits under, keeping the latest release per task."""
    by_task: dict[str, ReserveRefusal] = {}
    for wait in waits:
        caller = wait.caller
        if caller.kind is not WorkKind.TASK or caller.project_id != project_id:
            continue
        if caller.task_id is None:
            continue
        known = by_task.get(caller.task_id)
        if known is None or wait.refused.release_at > known.release_at:
            by_task[caller.task_id] = wait.refused
    return by_task


@dataclass(frozen=True)
class ReserveExcuse:
    """The reserve wait a task is in now (None once it ended) and the latest instant a wait excused it."""

    refused: ReserveRefusal | None
    excused_until: datetime


class ReserveWaitFloor:
    """Fed the reserve waits once per pass; remembers each held task's latest excused instant."""

    def __init__(self) -> None:
        self._excused_until: dict[str, datetime] = {}

    def observe(
        self, waits: Mapping[str, ReserveRefusal], *, held: Collection[str], now: datetime
    ) -> dict[str, ReserveExcuse]:
        """Forget tasks no longer held, excuse each held waiter up to min(*now*, its release),
        never moving back, and return an excuse for every remembered held task."""
        self._excused_until = {
            task_id: instant for task_id, instant in self._excused_until.items() if task_id in held
        }
        for task_id in held:
            refused = waits.get(task_id)
            if refused is None:
                continue
            excused = min(now, refused.release_at)
            remembered = self._excused_until.get(task_id)
            if remembered is None or excused > remembered:
                self._excused_until[task_id] = excused
        return {
            task_id: ReserveExcuse(refused=waits.get(task_id), excused_until=instant)
            for task_id, instant in self._excused_until.items()
        }
