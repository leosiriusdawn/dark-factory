"""Shared minimal EventStore test double for orchestrator tests.

Lives in _recording_event_store.py (not conftest.py) to follow the
`_orch_helpers.py` pattern: importable from any test file without
triggering sys.modules['conftest'] collisions across subprojects.
"""
from __future__ import annotations

from datetime import UTC, datetime

from orchestrator.event_store import EventStore


class _RecordingEventStore(EventStore):
    """An EventStore capturing emit() calls in-memory; opens no sqlite file.

    ``events`` holds one (event_type, {task_id, data}) pair per emit.  The
    cross-run reader serves what was emitted, as rows with ids 1..n in emit
    order, so a ReviewCheckpoint can read its backlog from this double.
    """

    def __init__(self, run_id: str = 'run-test') -> None:
        object.__init__(self)
        self.events: list[tuple[str, dict]] = []
        self._rows: list[dict] = []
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
        self._rows.append({
            'id': len(self.events),
            'timestamp': datetime.now(UTC).isoformat(),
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
