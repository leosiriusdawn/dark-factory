"""Record each verify command run as one ``verify_command_resources`` runs.db event.

PRD ``plans/per-consumer-resource-recording-prd.md`` C4 and D8 (leaf 5): the
dispatching orchestrator writes one row per command a verify ran, carrying the
command's C4 record verbatim beside the dispatcher's own stamps. The payload's
one home is the comment beside ``EventType.verify_command_resources`` in
``shared/src/shared/run_events.py``.
"""

from __future__ import annotations

from collections.abc import Iterable

from orchestrator.event_store import EventStore, EventType
from orchestrator.verify_command_resources import CommandResources

__all__ = ['LOCAL_RUNNER', 'emit_command_resources']

#: The runner name of a verify run on the dispatcher's own host.
LOCAL_RUNNER = 'local'


def emit_command_resources(
    event_store: EventStore | None,
    records: Iterable[CommandResources],
    *,
    runner: str,
    task_id: str | None,
    merge_sha: str | None = None,
    request_id: str | None = None,
) -> None:
    """Write one event per record in *records*, in order; nothing without a store."""
    if event_store is None:
        return
    for record in records:
        event_store.emit(
            EventType.verify_command_resources,
            task_id=task_id,
            phase='verify',
            role=record.role,
            data={
                'runner': runner,
                'task_id': task_id,
                'merge_sha': merge_sha,
                'request_id': request_id,
                'record': record.to_dict(),
            },
        )
