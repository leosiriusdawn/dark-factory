"""``RecentRowsEventStore``: the in-memory ``_RecordingEventStore`` that also reads the newest rows of a type.

The merge lane's rate window seeds from ``fetch_recent_events_by_type`` and then
reads on with ``fetch_events_after``; this store answers both from the captured
events, as ``EventStore`` answers them from its rows, and opens no sqlite file,
so a test can write hundreds of rows through the lane's real writers quickly.
"""
from __future__ import annotations

from _recording_event_store import _RecordingEventStore

from orchestrator.event_store import EventType


class RecentRowsEventStore(_RecordingEventStore):

    def fetch_recent_events_by_type(self, event_type: str | EventType, *, limit: int) -> list[dict]:
        """The newest *limit* rows of *event_type* across all runs, oldest first."""
        kind = event_type.value if isinstance(event_type, EventType) else str(event_type)
        rows = [self._row(i) for i, (recorded, _) in enumerate(self.events) if recorded == kind]
        return rows[max(len(rows) - limit, 0):]
