"""Drives for the merge gates' measurements: a reporter or settler to pass in, and the rows it wrote."""

from __future__ import annotations

from typing import Any

from orchestrator.event_store import EventStore, EventType
from orchestrator.merge_lane.gate_measurement import GateSettler, GateUnmeasuredReporter


def gate_reporter(event_store: EventStore | None = None) -> GateUnmeasuredReporter:
    return GateUnmeasuredReporter(event_store=event_store, escalations=None)


def gate_settler(
    event_store: EventStore | None = None, *, task_id: str | None = None,
) -> GateSettler:
    return GateSettler(gate_reporter(event_store), task_id=task_id)


def unmeasured_rows(event_store: EventStore) -> list[dict[str, Any]]:
    """The data of every ``merge_gate_unmeasured`` row, oldest first."""
    return [row['data'] for row in event_store.fetch_events_by_type(EventType.merge_gate_unmeasured)]
