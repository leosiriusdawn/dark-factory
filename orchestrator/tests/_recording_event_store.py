"""Shared EventStore test doubles for orchestrator tests.

``_RecordingEventStore`` captures emits in memory and opens no sqlite file;
``EventBellStore`` is a real sqlite store a test can also await an emission on.

Lives in _recording_event_store.py (not conftest.py) to follow the
`_orch_helpers.py` pattern: importable from any test file without
triggering sys.modules['conftest'] collisions across subprojects.
"""
from __future__ import annotations

import asyncio
from collections.abc import Collection
from datetime import UTC, datetime
from pathlib import Path

from orchestrator.event_store import EventStore, EventType


class _RecordingEventStore(EventStore):
    """An EventStore capturing emit() calls in-memory; opens no sqlite file.

    ``events`` holds one (event_type, {task_id, data}) pair per emit.
    ``emit`` returns a row id, and the two cross-run reads the merge lane's
    batch state rebuilds from (``fetch_newest``, ``fetch_events_after``)
    answer from the captured events, as the real store answers from its rows.
    ``fetch_events_by_type_all_runs`` serves what was emitted too, as rows
    with ids 1..n in emit order, so a ReviewCheckpoint can read its backlog
    from this double.
    """

    def __init__(self, run_id: str = 'run-test') -> None:
        object.__init__(self)
        self.events: list[tuple[str, dict]] = []
        self._rows: list[dict] = []
        self._stamps: list[str] = []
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
    ) -> int:
        self.events.append((
            str(event_type),
            {
                'task_id': task_id,
                'data': dict(data or {}),
            },
        ))
        stamp = datetime.now(UTC).isoformat()
        self._stamps.append(stamp)
        self._rows.append({
            'id': len(self.events),
            'timestamp': stamp,
            'run_id': self.run_id,
            'task_id': task_id,
            'event_type': str(event_type),
            'phase': phase,
            'role': role,
            'data': dict(data or {}),
            'cost_usd': cost_usd,
            'duration_ms': duration_ms,
        })
        return len(self.events)

    def fetch_events_by_type_all_runs(
        self, event_type, *, task_id=None, after_id=0, fire_safe=True,
    ) -> list[dict]:
        return [
            dict(row) for row in self._rows
            if row['event_type'] == str(event_type)
            and (task_id is None or row['task_id'] == task_id)
            and row['id'] > after_id
        ]

    def _row(self, index: int) -> dict:
        event_type, fields = self.events[index]
        return {
            'id': index + 1, 'timestamp': self._stamps[index], 'run_id': self.run_id,
            'task_id': fields['task_id'], 'event_type': event_type, 'data': dict(fields['data']),
        }

    def fetch_newest(self, event_type: EventType) -> dict | None:
        matching = [i for i, (kind, _) in enumerate(self.events) if kind == event_type.value]
        return self._row(matching[-1]) if matching else None

    def fetch_events_after(
        self, event_types: Collection[EventType], after_id: int, limit: int,
    ) -> list[dict]:
        kinds = {t.value for t in event_types}
        rows = [self._row(i) for i, (kind, _) in enumerate(self.events) if kind in kinds and i + 1 > after_id]
        return rows[:limit]


_BellKey = tuple[EventType, str | None]


class EventBellStore(EventStore):
    """A real sqlite EventStore that also rings a per-(event type, task) asyncio.Event once that event is emitted."""

    def __init__(self, db_path: Path, run_id: str = 'run-test') -> None:
        super().__init__(db_path, run_id=run_id)
        self._bells: dict[_BellKey, asyncio.Event] = {}

    def bell(self, event_type: EventType, task_id: str | None) -> asyncio.Event:
        return self._bells.setdefault((event_type, task_id), asyncio.Event())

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
        self.bell(event_type, task_id).set()
        return row_id
