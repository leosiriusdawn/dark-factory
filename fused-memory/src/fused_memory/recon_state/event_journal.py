"""Durable write-ahead journal for reconciliation events, written on one thread.

:class:`EventJournal` is the durable-at-enqueue store backing
:class:`~fused_memory.recon_state.event_queue.EventQueue`. Every event is
committed here (WAL + ``synchronous=FULL``) *before* it is handed to the
in-memory ``asyncio.Queue``. This makes the in-memory queue a dispatch cache
over a durable row: a hard kill (``kill -9``) between enqueue and drain no
longer silently drops in-flight events — startup recovery re-enqueues every
surviving row (see ``EventQueue.recover``).

One writer thread
-----------------
A dedicated single-worker thread, named by ``WRITER_THREAD_NAME_PREFIX``,
opens the stdlib ``sqlite3`` connection and runs every statement on it, in
submission order.
The connection keeps sqlite3's default ``check_same_thread``, so sqlite3 itself
refuses any other thread. :meth:`EventJournal.append`,
:meth:`EventJournal.mark_processed` and :meth:`EventJournal.load_unprocessed`
are awaited: the event loop hands each operation to the writer and stays free
while its commit, or a busy wait on a contended database, runs there (INV-8,
PRD D15). :meth:`EventJournal.mark_processed_blocking` serves a thread running
no event loop, such as the dead-letter writer. A submitted operation cannot be
cancelled, so it runs even if its awaiter is cancelled. Each operation logs one
debug line naming the thread it ran on. The server logs at INFO
(``server/main.py``) and has no per-logger level setting, so confirming after a
deploy that journal commits run on the writer thread needs this module's
logger temporarily raised to DEBUG.
"""

from __future__ import annotations

import asyncio
import functools
import json
import logging
import sqlite3
import threading
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path
from typing import TypeVar

from shared.sqlite_sync_base import apply_full_durability_pragmas_sync

from fused_memory.models.reconciliation import ReconciliationEvent

logger = logging.getLogger(__name__)

WRITER_THREAD_NAME_PREFIX = 'event-journal-writer'

_JOURNAL_BUSY_TIMEOUT_MS = 5000

_JOURNAL_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS event_journal (
    id TEXT PRIMARY KEY,
    payload TEXT NOT NULL,
    enqueued_at TEXT NOT NULL
);
"""

_Result = TypeVar('_Result')


def _log_on_writer(operation: str, detail: str) -> None:
    logger.debug(
        'EventJournal: %s %s on thread %s',
        operation, detail, threading.current_thread().name,
    )


class EventJournal:
    """Durable write-ahead log of in-flight reconciliation events.

    A surviving row means "enqueued but not yet committed to the buffer nor
    dead-lettered". :meth:`append` persists a row durably; :meth:`mark_processed`
    deletes it once the drainer has handed the event off; :meth:`load_unprocessed`
    reconstructs every surviving row on startup.
    """

    def __init__(self, path: Path | str):
        self._path = Path(path)
        self._executor = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix=WRITER_THREAD_NAME_PREFIX,
        )
        self._submit_lock = threading.Lock()
        self._closed = False
        try:
            self._conn = self._executor.submit(self._open).result()
        except BaseException:
            self._executor.shutdown(wait=True)
            raise

    async def append(self, event: ReconciliationEvent) -> None:
        """Durably persist *event* (INSERT OR REPLACE + commit).

        Returns once the row is on disk (WAL + ``synchronous=FULL``) — the
        durable-at-enqueue guarantee. INSERT OR REPLACE keyed on the event id
        (a UUID) makes a re-append of the same event idempotent.
        """
        await asyncio.wrap_future(self._submit(functools.partial(self._insert, event)))

    async def mark_processed(self, event_id: str) -> None:
        """Delete the journal row for *event_id* (harmless no-op if absent).

        A DELETE — not an ``UPDATE processed=1`` flag — so the write-ahead log
        stays bounded to only in-flight events and needs no separate GC pass:
        the event's durable record already lives in ``event_buffer`` (on commit)
        or the dead-letter JSONL (on divert), so a processed row would be pure
        dead weight. Returns once the delete is committed, matching :meth:`append`.
        """
        await asyncio.wrap_future(self._submit(functools.partial(self._delete, event_id)))

    def mark_processed_blocking(self, event_id: str) -> None:
        """:meth:`mark_processed` for a thread running no event loop: block it until the delete commits."""
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            self._submit(functools.partial(self._delete, event_id)).result()
            return
        raise RuntimeError(
            'EventJournal.mark_processed_blocking blocks its thread until the '
            'delete commits; on a thread running an event loop, await '
            'mark_processed instead'
        )

    async def load_unprocessed(self) -> list[ReconciliationEvent]:
        """Reconstruct every surviving (unprocessed) row, oldest-first.

        "Unprocessed" == every row still present: :meth:`mark_processed` deletes
        rows once their event is committed to the buffer or dead-lettered, so the
        surviving set is exactly the in-flight events to redeliver on startup.
        """
        return await asyncio.wrap_future(self._submit(self._select_all))

    def close(self) -> None:
        """Run every operation submitted before this call, close the connection and join the writer (idempotent)."""
        with self._submit_lock:
            if self._closed:
                return
            self._closed = True
            self._executor.submit(self._conn.close)
        self._executor.shutdown(wait=True)

    def _submit(self, operation: Callable[[], _Result]) -> Future[_Result]:
        """Queue *operation* on the writer thread behind a future that cannot be cancelled."""
        outcome: Future[_Result] = Future()
        outcome.set_running_or_notify_cancel()
        with self._submit_lock:
            if self._closed:
                raise RuntimeError(f'EventJournal {self._path} is closed')
            self._executor.submit(_settle, operation, outcome)
        return outcome

    def _open(self) -> sqlite3.Connection:
        # Defensive: the data dir usually already exists (EventBuffer lives
        # alongside), but sqlite3.connect fails if the parent is missing.
        self._path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(self._path))
        try:
            apply_full_durability_pragmas_sync(conn, busy_timeout_ms=_JOURNAL_BUSY_TIMEOUT_MS)
            conn.executescript(_JOURNAL_SCHEMA_SQL)
            conn.commit()
        except BaseException:
            conn.close()
            raise
        _log_on_writer('open', str(self._path))
        return conn

    def _insert(self, event: ReconciliationEvent) -> None:
        self._conn.execute(
            'INSERT OR REPLACE INTO event_journal (id, payload, enqueued_at) '
            'VALUES (?, ?, ?)',
            (event.id, json.dumps(event.model_dump(mode='json')), event.timestamp.isoformat()),
        )
        self._conn.commit()
        _log_on_writer('append', f'event={event.id} committed')

    def _delete(self, event_id: str) -> None:
        self._conn.execute('DELETE FROM event_journal WHERE id = ?', (event_id,))
        self._conn.commit()
        _log_on_writer('mark_processed', f'event={event_id} committed')

    def _select_all(self) -> list[ReconciliationEvent]:
        rows = self._conn.execute(
            'SELECT payload FROM event_journal ORDER BY enqueued_at, id'
        ).fetchall()
        _log_on_writer('load_unprocessed', f'read {len(rows)} row(s)')
        return [ReconciliationEvent.model_validate(json.loads(payload)) for (payload,) in rows]


def _settle(operation: Callable[[], _Result], outcome: Future[_Result]) -> None:
    """Run *operation* on the writer thread and resolve *outcome* with what it returned or raised."""
    try:
        result = operation()
    except BaseException as exc:
        outcome.set_exception(exc)
    else:
        outcome.set_result(result)
