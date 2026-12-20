"""Record each verify command run as one ``verify_command_resources`` runs.db event.

PRD ``plans/per-consumer-resource-recording-prd.md`` C4 and D8 (leaf 5): the
dispatching orchestrator writes one row per command a verify ran, carrying the
command's C4 record verbatim beside the dispatcher's own stamps. The payload's
one home is the comment beside ``EventType.verify_command_resources`` in
``shared/src/shared/run_events.py``.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterable

from orchestrator.event_store import EventStore, EventType
from orchestrator.verify_command_resources import CommandResources

__all__ = ['emit_command_resources', 'emit_command_resources_off_loop']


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


async def emit_command_resources_off_loop(
    event_store: EventStore | None,
    records: Iterable[CommandResources],
    *,
    runner: str,
    task_id: str | None,
    merge_sha: str | None = None,
    request_id: str | None = None,
) -> None:
    """:func:`emit_command_resources` on a worker thread, for a caller on the event loop.

    Each ``EventStore.emit`` opens its own connection and commits with an
    fsync, and a multi-module verify writes a row per command, so the burst
    would otherwise block the loop that also drives the merge lane. Returns
    once every row is written; no thread is taken when there is nothing to write.
    """
    records = tuple(records)
    if event_store is None or not records:
        return
    await asyncio.to_thread(
        emit_command_resources, event_store, records,
        runner=runner, task_id=task_id, merge_sha=merge_sha, request_id=request_id,
    )
