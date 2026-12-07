"""Shared EventStore test doubles for orchestrator tests.

``_RecordingEventStore`` captures emits in memory and opens no sqlite file;
``EventBellStore`` is a real sqlite store a test can also await an emission on.

Lives in _recording_event_store.py (not conftest.py) to follow the
`_orch_helpers.py` pattern: importable from any test file without
triggering sys.modules['conftest'] collisions across subprojects.
"""
from __future__ import annotations

import asyncio
from pathlib import Path

from orchestrator.event_store import EventStore, EventType


class _RecordingEventStore(EventStore):
    """An EventStore capturing emit() calls in-memory; opens no sqlite file."""

    def __init__(self, run_id: str = 'run-test') -> None:
        object.__init__(self)
        self.events: list[tuple[str, dict]] = []
        # Several dispatch sites read ``event_store.run_id`` unconditionally
        # when threading cost telemetry into ``invoke_with_cap_retry`` (e.g.
        # steward.py / dry_run_unblock.py); expose it so this store can stand
        # in for those sites, not just workflow._invoke (which gates the read
        # behind ``if self.cost_store``).
        self.run_id = run_id

    def emit(
        self,
        event_type,
        *,
        task_id=None,
        phase=None,
        role=None,
        data=None,
        cost_usd=None,
        duration_ms=None,
    ) -> None:
        self.events.append((
            str(event_type),
            {
                'task_id': task_id,
                'data': dict(data or {}),
            },
        ))


_BellKey = tuple[EventType, str | None]


class EventBellStore(EventStore):
    """A real sqlite EventStore that also rings a per-(event type, task) asyncio.Event once that event is emitted."""

    def __init__(self, db_path: Path, run_id: str = 'run-test') -> None:
        super().__init__(db_path, run_id=run_id)
        self._bells: dict[_BellKey, asyncio.Event] = {}
        self._rung: set[_BellKey] = set()

    def bell(self, event_type: EventType, task_id: str | None) -> asyncio.Event:
        key = (event_type, task_id)
        if key not in self._bells:
            self._bells[key] = asyncio.Event()
            if key in self._rung:
                self._bells[key].set()
        return self._bells[key]

    def emit(
        self,
        event_type: EventType,
        *,
        task_id: str | None = None,
        phase: str | None = None,
        role: str | None = None,
        data: dict | None = None,
        cost_usd: float | None = None,
        duration_ms: int | None = None,
    ) -> int | None:
        row_id = super().emit(
            event_type, task_id=task_id, phase=phase, role=role, data=data,
            cost_usd=cost_usd, duration_ms=duration_ms,
        )
        key = (event_type, task_id)
        self._rung.add(key)
        if key in self._bells:
            self._bells[key].set()
        return row_id
