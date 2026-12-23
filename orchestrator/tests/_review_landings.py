"""Write merge_finalized landings the review cadence reads, shaped exactly like production's rows."""

from __future__ import annotations

from orchestrator.event_store import EventStore, EventType
from orchestrator.merge_lane.types import TerminalOutcomeRecord


def record_landing(
    store: EventStore, task_id: str, merge_sha: str | None, *, state: str = 'done',
) -> int:
    """Emit one merge_finalized row through the production serializer; return its events-table id."""
    record = TerminalOutcomeRecord(
        request_id=f'mr-{task_id}',
        task_id=task_id,
        branch=f'task/{task_id}',
        state=state,
        merge_sha=merge_sha,
    )
    row_id = store.emit(
        EventType.merge_finalized,
        task_id=task_id,
        phase='merge',
        data=record.merge_finalized_data(absorbed_request_ids=[], queue_to_land_secs=None),
    )
    assert row_id is not None, 'merge_finalized emit failed'
    return row_id
