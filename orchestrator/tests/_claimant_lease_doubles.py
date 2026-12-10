"""A dict-backed stand-in for the claim columns ClaimantLease reads and writes."""

from __future__ import annotations

import enum
from collections.abc import Awaitable, Callable
from typing import Any


class _Absent(enum.Enum):
    ABSENT = enum.auto()


RowHook = Callable[[str], Awaitable[None]]


class FakeClaimantRows:
    """Satisfies ``orchestrator.claimant_lease.ClaimantRows`` over in-memory rows.

    ``writes`` records every ``set_task_claimant`` call as ``(task_id, fields)``
    with only the columns the call named; ``rows`` holds the columns as applied.
    A hook, when set, is awaited before the call answers, so a test can hold or
    strand one task's call.

    ``fail_writes`` fails writes the way ``Scheduler.set_task_claimant`` does:
    while a task's count is positive, a write for it decrements the count, is
    still recorded in ``writes`` as an attempt, is not applied to ``rows``, and
    returns False rather than raising.
    """

    def __init__(self, statuses: dict[str, str] | None = None) -> None:
        self.statuses: dict[str, str] = dict(statuses or {})
        self.rows: dict[str, dict[str, Any]] = {}
        self.writes: list[tuple[str, dict[str, Any]]] = []
        self.status_reads: list[str] = []
        self.status_hook: RowHook | None = None
        self.write_hook: RowHook | None = None
        self.fail_writes: dict[str, int] = {}

    async def get_status(self, task_id: str) -> str | None:
        self.status_reads.append(task_id)
        if self.status_hook is not None:
            await self.status_hook(task_id)
        return self.statuses.get(task_id, 'in-progress')

    async def set_task_claimant(
        self,
        task_id: str,
        *,
        claimant_run_id: str | None | _Absent = _Absent.ABSENT,
        heartbeat_at: str | None | _Absent = _Absent.ABSENT,
    ) -> bool:
        if self.write_hook is not None:
            await self.write_hook(task_id)
        fields: dict[str, Any] = {}
        if claimant_run_id is not _Absent.ABSENT:
            fields['claimant_run_id'] = claimant_run_id
        if heartbeat_at is not _Absent.ABSENT:
            fields['heartbeat_at'] = heartbeat_at
        self.writes.append((task_id, fields))
        if self.fail_writes.get(task_id, 0) > 0:
            self.fail_writes[task_id] -= 1
            return False
        self.rows.setdefault(task_id, {}).update(fields)
        return True

    def writes_for(self, task_id: str) -> list[dict[str, Any]]:
        return [fields for tid, fields in self.writes if tid == task_id]
