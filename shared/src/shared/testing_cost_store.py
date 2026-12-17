"""A real CostStore that signals each account event it has written, for tests in any suite.

A UsageGate writes its account events fire-and-forget, so a test that reads them back must first
wait for the write to land. Waiting on this store's signal replaces polling the table. It lives
in the shipped ``shared`` package, beside :mod:`shared.testing_reserve`, because the fused-memory,
scripts and orchestrator suites cannot import ``shared/tests``.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from pathlib import Path

from shared.cost_store import CostStore

__all__ = ['WRITE_TIMEOUT_SECS', 'SignallingCostStore']

WRITE_TIMEOUT_SECS = 5.0


class SignallingCostStore(CostStore):
    """A CostStore that signals each account event it has finished writing; the rows are unchanged."""

    def __init__(self, db_path: Path) -> None:
        super().__init__(db_path)
        self._written: Counter[str] = Counter()
        self._changed = asyncio.Condition()

    async def save_account_event(
        self,
        *,
        account_name: str,
        event_type: str,
        project_id: str | None,
        run_id: str | None,
        details: str | None,
        created_at: str,
    ) -> None:
        await super().save_account_event(
            account_name=account_name,
            event_type=event_type,
            project_id=project_id,
            run_id=run_id,
            details=details,
            created_at=created_at,
        )
        async with self._changed:
            self._written[event_type] += 1
            self._changed.notify_all()

    def recorded(self, event_type: str) -> int:
        """How many rows of *event_type* this store has written so far."""
        return self._written[event_type]

    async def written(self, event_type: str, count: int = 1, timeout: float = WRITE_TIMEOUT_SECS) -> None:
        """Return once *count* rows of *event_type* have been written."""
        async with self._changed:
            await asyncio.wait_for(self._changed.wait_for(lambda: self._written[event_type] >= count), timeout)
