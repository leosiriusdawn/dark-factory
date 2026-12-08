"""Tests for the durable write-ahead journal (EventJournal).

EventJournal is the durable-at-enqueue store backing EventQueue: each event is
persisted (stdlib sqlite3, WAL + synchronous=FULL) BEFORE the in-memory
``put_nowait``, so a hard kill between enqueue and drain no longer silently
drops in-flight events. Every operation runs on the journal's one writer
thread and is awaited from the loop. These tests exercise the store in
isolation; the EventQueue-level durability/recovery behaviour is covered in
test_event_queue.py.
"""

from __future__ import annotations

import asyncio
import logging
import sqlite3
import threading
import uuid
from datetime import UTC, datetime
from unittest.mock import ANY, patch

import pytest
from shared import sqlite_sync_base

from fused_memory.models.reconciliation import (
    EventSource,
    EventType,
    ReconciliationEvent,
)
from fused_memory.recon_state import event_journal as event_journal_module
from fused_memory.recon_state.event_journal import EventJournal

WRITER_THREAD_PREFIX = 'event-journal-writer'


def _make_event(
    project_id: str = 'test-project',
    event_type: EventType = EventType.task_created,
    agent_id: str | None = 'agent-x',
) -> ReconciliationEvent:
    """Mirror of test_event_queue.py's _make_event, with a non-None agent_id
    so round-trip assertions cover the nullable column."""
    return ReconciliationEvent(
        id=str(uuid.uuid4()),
        type=event_type,
        source=EventSource.agent,
        project_id=project_id,
        timestamp=datetime.now(UTC),
        payload={'test': True, 'nested': {'a': 1}},
        agent_id=agent_id,
    )


@pytest.mark.asyncio
async def test_append_is_durable_across_reopen(tmp_path):
    """append() durably persists a row: a FRESH EventJournal opened on the SAME
    path (simulating a process restart) returns the event from load_unprocessed().
    """
    db_path = tmp_path / 'event_journal.db'
    event = _make_event()

    journal = EventJournal(db_path)
    await journal.append(event)
    # Close cleanly — the durability guarantee is the commit, not the close;
    # a fresh connection over the same file must still see the row.
    await asyncio.to_thread(journal.close)

    # Simulate a process restart: brand-new EventJournal over the same file.
    reopened = EventJournal(db_path)
    try:
        recovered = await reopened.load_unprocessed()
    finally:
        await asyncio.to_thread(reopened.close)

    assert len(recovered) == 1
    got = recovered[0]
    # Round-trip every load-bearing field.
    assert got.id == event.id
    assert got.type == event.type
    assert got.source == event.source
    assert got.project_id == event.project_id
    assert got.timestamp == event.timestamp
    assert got.agent_id == event.agent_id
    assert got.payload == event.payload


@pytest.mark.asyncio
async def test_mark_processed_removes_only_that_row(tmp_path):
    """mark_processed(id) removes exactly that event; others remain unprocessed.

    And mark_processed on an unknown id is a harmless no-op.
    """
    db_path = tmp_path / 'event_journal.db'
    journal = EventJournal(db_path)
    try:
        first = _make_event()
        second = _make_event()
        await journal.append(first)
        await journal.append(second)

        # Unknown id → no-op (does not raise, removes nothing).
        await journal.mark_processed('nonexistent-id')
        assert {e.id for e in await journal.load_unprocessed()} == {first.id, second.id}

        # Processing the first removes only its row.
        await journal.mark_processed(first.id)
        remaining = await journal.load_unprocessed()
        assert [e.id for e in remaining] == [second.id]
    finally:
        await asyncio.to_thread(journal.close)


@pytest.mark.asyncio
async def test_the_journal_applies_the_shared_durability_pragmas(tmp_path):
    """EventJournal configures its connection through the shared sync helper.

    A ``wraps=`` spy rather than a stub: the journal applies its pragmas in
    ``__init__``, so the real helper must still run for the store to work.
    """
    with patch.object(
        event_journal_module,
        'apply_full_durability_pragmas_sync',
        wraps=sqlite_sync_base.apply_full_durability_pragmas_sync,
    ) as spy:
        journal = EventJournal(tmp_path / 'event_journal.db')
    try:
        spy.assert_called_once_with(ANY, busy_timeout_ms=5000)
        assert isinstance(spy.call_args.args[0], sqlite3.Connection)

        event = _make_event()
        await journal.append(event)
        assert [e.id for e in await journal.load_unprocessed()] == [event.id]
    finally:
        await asyncio.to_thread(journal.close)


@pytest.mark.asyncio
async def test_every_journal_operation_runs_on_its_writer_thread(tmp_path, caplog):
    """Each operation logs one debug record from the writer thread, naming that
    thread in its message: the systemd-journal signal that no sqlite call ran
    on the event loop."""
    caplog.set_level(logging.DEBUG, logger=event_journal_module.__name__)
    journal = EventJournal(tmp_path / 'event_journal.db')
    try:
        event = _make_event()
        await journal.append(event)
        await journal.mark_processed(event.id)
        await journal.load_unprocessed()
    finally:
        await asyncio.to_thread(journal.close)

    records = [r for r in caplog.records if r.name == event_journal_module.__name__]
    for operation in ('append', 'mark_processed', 'load_unprocessed'):
        assert any(operation in r.getMessage().split() for r in records), (
            operation, [r.getMessage() for r in records],
        )
    loop_thread = threading.current_thread().name
    for record in records:
        assert (record.threadName or '').startswith(WRITER_THREAD_PREFIX), record.threadName
        assert record.threadName != loop_thread
        assert record.threadName in record.getMessage()


@pytest.mark.asyncio
async def test_close_commits_appends_submitted_before_it(tmp_path):
    db_path = tmp_path / 'event_journal.db'
    journal = EventJournal(db_path)
    events = [_make_event() for _ in range(5)]
    appends = [asyncio.ensure_future(journal.append(e)) for e in events]
    await asyncio.sleep(0)

    await asyncio.to_thread(journal.close)

    await asyncio.gather(*appends)
    reopened = EventJournal(db_path)
    try:
        assert {e.id for e in await reopened.load_unprocessed()} == {e.id for e in events}
    finally:
        await asyncio.to_thread(reopened.close)


@pytest.mark.asyncio
async def test_mark_processed_blocking_deletes_from_a_worker_thread_and_refuses_a_loop_thread(
    tmp_path,
):
    journal = EventJournal(tmp_path / 'event_journal.db')
    try:
        event = _make_event()
        await journal.append(event)

        with pytest.raises(RuntimeError, match='event loop'):
            journal.mark_processed_blocking(event.id)
        assert [e.id for e in await journal.load_unprocessed()] == [event.id]

        await asyncio.to_thread(journal.mark_processed_blocking, event.id)
        assert await journal.load_unprocessed() == []
    finally:
        await asyncio.to_thread(journal.close)


@pytest.mark.asyncio
async def test_a_closed_journal_refuses_new_work(tmp_path):
    journal = EventJournal(tmp_path / 'event_journal.db')
    await asyncio.to_thread(journal.close)

    with pytest.raises(RuntimeError, match='closed'):
        await journal.append(_make_event())
