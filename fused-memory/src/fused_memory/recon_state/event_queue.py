"""In-memory event queue with background drainer.

Decouples MCP-tool write paths from the SQLite-backed :class:`EventBuffer`.
Callers await :meth:`EventQueue.enqueue`, which commits the event to the
durable :class:`EventJournal` when one is configured and then ``put_nowait``-s
it, and return to the MCP boundary without waiting on the buffer. The
journal's sqlite work runs on the journal's own writer thread, so the event
loop never waits on a commit (INV-8). A single background drainer task pulls
events out of the queue and pushes them into the buffer, retrying transient
SQLite failures (``aiosqlite.OperationalError``) with exponential backoff.
Events that hit non-retriable errors or overflow the queue are handed to a
dedicated dead-letter writer thread, which appends them to a JSONL file for
manual replay and then releases their journal rows.

Design rationale: before WP-B, a locked ``reconciliation.db`` surfaced as
an MCP error on ``submit_task`` / ``set_task_status`` / etc., even after the
canonical tasks.json / Graphiti / Mem0 write succeeded. Agents retried and
created duplicates (2026-04-17 reify incident). The queue lets the canonical
write return success immediately; journal persistence becomes eventually
consistent.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import json
import logging
import os
import random
import time
from collections import deque
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

import aiosqlite

from fused_memory.recon_state.dead_letter_writer import DeadLetterWriter
from fused_memory.recon_state.event_journal import EventJournal

if TYPE_CHECKING:
    from concurrent.futures import Future

    from fused_memory.models.reconciliation import ReconciliationEvent
    from fused_memory.recon_state.event_buffer import EventBuffer

logger = logging.getLogger(__name__)

def _dead_letter_record(
    event: ReconciliationEvent, *, reason: str, attempts: int,
) -> dict[str, Any]:
    return {
        'event': event.model_dump(mode='json'),
        'reason': reason,
        'attempts': attempts,
        'failed_at': datetime.now(UTC).isoformat(),
    }


def _release_row_once_written(journal: EventJournal, event_id: str, ok: bool) -> None:
    """``on_settled`` hook of a journaled event's dead-letter write.

    Runs before the write's future resolves: on the dead-letter writer thread,
    or inline when the hand-off itself failed. A written record's journal row
    is deleted here, blocking that thread until the journal's writer commits,
    so the row is already gone when the future resolves. A failed write, or a
    journal that has already closed, keeps the row for
    :meth:`EventQueue.recover` to redeliver.
    """
    if not ok:
        logger.warning(
            'EventQueue: dead-letter record for event=%s was not written; its '
            'journal row is kept for recover()',
            event_id,
        )
        return
    try:
        journal.mark_processed_blocking(event_id)
    except Exception as exc:
        logger.warning(
            'EventQueue: could not release the journal row of dead-lettered '
            'event=%s; recover() will redeliver it: %s',
            event_id, exc,
        )


def _iter_lines_reversed(
    path: Path,
    chunk_size: int = 8192,
    max_line_bytes: int = 1_048_576,
) -> Iterator[str]:
    """Yield lines from *path* newest-first without materialising the whole file.

    Opens *path* in binary mode, seeks to the end, and walks backward in
    *chunk_size* chunks, stitching partial lines across chunk boundaries.
    Decodes each line as UTF-8 with ``errors='replace'`` so malformed bytes
    pass through rather than raising — the ``json.JSONDecodeError`` path in
    :meth:`EventQueue.read_dead_letters` handles them gracefully.

    Empty lines are yielded as-is; callers should strip and skip blank lines.

    Args:
        path: Path to the JSONL file.
        chunk_size: Read granularity in bytes (default 8 KiB).
        max_line_bytes: Safety cap on the internal carry buffer.  When a
            partial-line fragment exceeds this threshold (e.g. from a
            corrupted file or a rogue writer), the accumulated bytes are
            yielded immediately with a warning so the downstream
            ``json.loads`` call treats them as a malformed line and skips
            them.  Defaults to 1 MiB.

    Raises:
        OSError: If the file cannot be opened or read.  Callers should catch
            and log.
    """
    with path.open('rb') as f:
        remaining = f.seek(0, 2)
        carry = b''
        while remaining > 0:
            to_read = min(chunk_size, remaining)
            remaining -= to_read
            f.seek(remaining)
            chunk = f.read(to_read)
            # Prepend older bytes to the fragment accumulated from the right.
            data = chunk + carry
            lines = data.split(b'\n')
            # lines[0]  — leftmost fragment; may extend further left in the file.
            # lines[1:] — complete lines (each starts after a '\n' boundary).
            carry = lines[0]
            if len(carry) > max_line_bytes:
                logger.warning(
                    '_iter_lines_reversed: carry buffer exceeded %d bytes in %s; '
                    'yielding truncated fragment as malformed — downstream '
                    'json.loads will skip it',
                    max_line_bytes, path,
                )
                yield carry.decode('utf-8', errors='replace')
                carry = b''
            for line in reversed(lines[1:]):
                yield line.decode('utf-8', errors='replace')
        # Yield the oldest fragment (the first line in the file, which has no
        # preceding '\n' so it stays in carry after the loop).
        if carry:
            yield carry.decode('utf-8', errors='replace')


class EventQueue:
    """Non-blocking in-memory hand-off to :class:`EventBuffer`.

    Drainer ownership: exactly one coroutine consumes the queue. Events are
    committed to SQLite one-by-one (no batching — keeps recovery simple and
    matches the existing ``EventBuffer.push`` contract). On retriable errors
    the same event is re-tried with exponential backoff; on non-retriable
    errors the event is diverted to the dead-letter file.
    """

    def __init__(
        self,
        event_buffer: EventBuffer,
        *,
        dead_letter_path: Path | str,
        maxsize: int = 10_000,
        retry_initial_seconds: float = 0.1,
        retry_max_seconds: float = 30.0,
        shutdown_flush_seconds: float = 10.0,
        overflow_warn_interval_seconds: float = 60.0,
        max_bytes: int | None = None,
        keep_rotations: int = 3,
        journal_path: Path | str | None = None,
    ):
        self._buffer = event_buffer
        self._dead_letter_path = Path(dead_letter_path)
        self._dead_letter_writer = DeadLetterWriter(
            self._dead_letter_path, max_bytes=max_bytes, keep_rotations=keep_rotations,
        )
        # Durable-at-enqueue write-ahead log, written on its own thread. None
        # (the default) is the off-switch: a journal-less enqueue adds no
        # durable write, which test_enqueue_returns_immediately pins. main.py
        # wires the real path (data_dir/'event_journal.db').
        self._journal = EventJournal(journal_path) if journal_path is not None else None
        self._queue: asyncio.Queue[ReconciliationEvent] = asyncio.Queue(maxsize=maxsize)
        self._retry_initial = retry_initial_seconds
        self._retry_max = retry_max_seconds
        self._shutdown_flush = shutdown_flush_seconds
        self._overflow_warn_interval = overflow_warn_interval_seconds
        self._drainer_task: asyncio.Task | None = None
        # Event-loop reference captured at start(). Used only by
        # replay_dead_letters, which runs in an asyncio.to_thread worker, to
        # marshal enqueue() (which mutates the thread-unsafe asyncio.Queue)
        # onto the loop thread. None until start() runs.
        self._loop: asyncio.AbstractEventLoop | None = None
        self._closed = False
        # Stats surface for WP-C watchdog / WP-D policy.
        self._last_commit_ts: float | None = None
        self._overflow_drops = 0
        self._retry_in_flight = 0
        self._events_committed = 0
        self._last_overflow_warn_ts: float = 0.0
        # Ring buffer of recent drainer attempts — feeds the watchdog's
        # diagnostic payload so operators can see what wedged the writer.
        # Each entry: (monotonic_ts, event_id, event_type, status, attempts)
        self._recent_ops: deque[tuple[float, str, str, str, int]] = deque(maxlen=20)

    # ── lifecycle ──────────────────────────────────────────────────────

    async def start(self) -> None:
        """Recover unprocessed journal rows, then spawn the background drainer."""
        if self._drainer_task is not None:
            raise RuntimeError('EventQueue already started')
        # Capture the loop so replay_dead_letters, which runs in an
        # asyncio.to_thread worker, can marshal enqueue() onto this thread.
        self._loop = asyncio.get_running_loop()
        # Ensure dead-letter directory exists.
        await asyncio.to_thread(
            self._dead_letter_path.parent.mkdir, parents=True, exist_ok=True
        )
        # Re-enqueue any events that were durable in the journal but never
        # committed to the buffer (kill -9 between enqueue and drain) BEFORE the
        # drainer starts, so recovery is complete the moment draining begins.
        if self._journal is not None:
            await self.recover()
        self._drainer_task = asyncio.create_task(
            self._drain_loop(), name='event-queue-drainer',
        )
        logger.info(
            'EventQueue started (maxsize=%d, dead_letter=%s)',
            self._queue.maxsize, self._dead_letter_path,
        )

    async def recover(self) -> int:
        """Re-enqueue unprocessed journal rows onto the in-memory queue.

        The durable-at-enqueue guarantee: rows surviving in the journal are
        events that were persisted but never committed to the buffer nor
        dead-lettered. Each is ``put_nowait``-ed back onto the in-memory queue
        for the drainer to commit — WITHOUT re-appending (the durable row already
        exists). Redelivery is at-least-once, so the drainer may re-push an
        already-committed event; ``EventBuffer.push`` is idempotent (INSERT OR
        IGNORE) so that is a harmless no-op. On overflow the event is
        dead-lettered (``recover_overflow``); the hand-off returns once the
        record is written and its journal row released. Returns the number of
        events recovered.
        """
        if self._journal is None:
            return 0
        events = await self._journal.load_unprocessed()
        recovered = 0
        for event in events:
            try:
                self._queue.put_nowait(event)
                recovered += 1
            except asyncio.QueueFull:
                self._overflow_drops += 1
                await asyncio.wrap_future(self._hand_off_to_dead_letter(
                    event, reason='recover_overflow', attempts=0,
                ))
        if recovered:
            logger.info(
                'EventQueue.recover: re-enqueued %d unprocessed event(s) from journal',
                recovered,
            )
        return recovered

    async def close(self) -> None:
        """Flush the queue within ``shutdown_flush_seconds`` then stop the drainer.

        Events that cannot be flushed in time, the queued residue and the
        event the drainer holds mid-push or mid-backoff, are handed to the
        dead-letter writer with ``reason="shutdown_timeout"``. A cancelled push
        may still land in the buffer; ``EventBuffer.push`` is idempotent on the
        event id, so replaying it is harmless and delivery stays at-least-once.
        Returns once every handed-off record is written and its journal row
        released.
        """
        if self._closed:
            return
        self._closed = True

        if self._drainer_task is not None:
            await self._stop_drainer(self._drainer_task)
            self._drainer_task = None

        # Close the durable journal last: every surviving in-flight event has
        # now been either committed to the buffer (drainer marked it processed)
        # or handed to the dead-letter writer, and the flush waits until each
        # written record's journal row is released. Closing joins the journal's
        # writer thread, so it runs off the loop.
        await self.flush_dead_letters()
        if self._journal is not None:
            await asyncio.to_thread(self._journal.close)

    async def _stop_drainer(self, drainer: asyncio.Task) -> None:
        """Give ``drainer`` the bounded flush window, cancel it, and dead-letter the residue."""
        # Bounded flush: let the drainer finish what it can.
        try:
            await asyncio.wait_for(
                self._queue.join(), timeout=self._shutdown_flush,
            )
        except TimeoutError:
            logger.warning(
                'EventQueue shutdown flush window (%.1fs) elapsed with '
                '%d events remaining — diverting to dead-letter',
                self._shutdown_flush, self._queue.qsize(),
            )

        # Cancel drainer — remaining events go to dead-letter below.
        drainer.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await drainer

        # Collect the residue for the dead-letter writer. Using get_nowait
        # avoids awaiting after cancellation.
        residue: list[ReconciliationEvent] = []
        while True:
            try:
                event = self._queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            residue.append(event)
            # Don't task_done() here — the drainer already abandoned the
            # contract; the queue is going away.

        if residue:
            for event in residue:
                self._hand_off_to_dead_letter(event, reason='shutdown_timeout', attempts=0)
            logger.warning(
                'EventQueue: dead-lettered %d events on shutdown', len(residue),
            )

    # ── test helper ───────────────────────────────────────────────────

    async def _drain_for_test(self, *, timeout: float | None = 5.0) -> None:
        """Wait until the internal queue is fully drained and its dead letters written.

        This method exists so that rotation/integration tests do not reach into
        ``self._queue`` directly.  It is NOT part of the public contract of
        EventQueue — do not call it in production code.  If ``self._queue`` is
        ever renamed or restructured, only this one method needs to change.
        ``timeout=None`` waits with no deadline, leaving the bound to the test
        runner's own timeout.
        """
        async def _drained() -> None:
            await self._queue.join()
            await self.flush_dead_letters()

        await asyncio.wait_for(_drained(), timeout=timeout)

    async def flush_dead_letters(self) -> None:
        """Return once every dead-letter record handed off before the call is written or has failed.

        By then each written record's journal row has been released on the
        dead-letter writer thread, which is why :meth:`close` calls it before
        closing the journal.
        """
        await asyncio.wrap_future(self._dead_letter_writer.flushed())

    # ── enqueue (awaited, event-loop thread only) ──────────────────────

    async def enqueue(self, event: ReconciliationEvent) -> bool:
        """Enqueue an event. Returns True on accept, False on overflow.

        Callers await it; it returns once the event is durable in the journal
        (when one is configured) and on the in-memory queue. On overflow the
        event is handed to the dead-letter writer and an overflow warning is
        logged (rate-limited to once per ``overflow_warn_interval_seconds``).

        With a journal, the append and the put run as one hand-off shielded
        from the caller's cancellation, so a caller cancelled mid-append still
        leaves its event on the in-memory queue once the row commits. A failed
        append raises to the caller and is logged naming the event, the only
        report a cancelled caller's failure gets.

        Await it on the thread running the queue's event loop: the in-memory
        ``asyncio.Queue`` is not thread-safe.
        """
        if self._closed:
            # Shutting down — divert straight to dead-letter so nothing is lost.
            # The journal may already be closed here, so do NOT touch it; the
            # dead-letter file provides durability for post-close events.
            self._dead_letter_writer.append(
                _dead_letter_record(event, reason='post_close', attempts=0),
            )
            return False
        if self._journal is None:
            return self._put_or_divert(event)
        return await asyncio.shield(self._journaled_hand_off(self._journal, event))

    async def _journaled_hand_off(self, journal: EventJournal, event: ReconciliationEvent) -> bool:
        # Durable-at-enqueue: commit the event BEFORE the in-memory put, so a
        # hard kill between here and the drainer's commit cannot silently drop
        # it. The in-memory queue is a dispatch cache over this durable row;
        # startup recover() re-enqueues survivors.
        try:
            await journal.append(event)
        except Exception:
            # A caller cancelled mid-append never sees this error; the log is
            # then the only record of the lost event.
            logger.exception(
                'EventQueue: journal append failed for event=%s; the event is '
                'neither journaled nor queued',
                event.id,
            )
            raise
        return self._put_or_divert(event)

    def _put_or_divert(self, event: ReconciliationEvent) -> bool:
        """Put *event* on the in-memory queue, or hand it to the dead-letter writer when full."""
        try:
            self._queue.put_nowait(event)
            return True
        except asyncio.QueueFull:
            self._overflow_drops += 1
            self._hand_off_to_dead_letter(event, reason='overflow_drop', attempts=0)
            now = time.monotonic()
            if (now - self._last_overflow_warn_ts) >= self._overflow_warn_interval:
                self._last_overflow_warn_ts = now
                logger.warning(
                    'EventQueue overflow — capacity=%d, total_drops=%d '
                    '(event diverted to dead-letter)',
                    self._queue.maxsize, self._overflow_drops,
                )
            return False

    # ── stats surface ──────────────────────────────────────────────────

    def stats(self) -> dict:
        """Snapshot of queue health. Feeds WP-C watchdog and WP-D policy."""
        return {
            'queue_depth': self._queue.qsize(),
            'queue_capacity': self._queue.maxsize,
            'last_commit_ts': self._last_commit_ts,
            'events_committed': self._events_committed,
            'overflow_drops': self._overflow_drops,
            'dead_letters': self._dead_letter_writer.records_written,
            'dead_letters_pending': self._dead_letter_writer.records_pending,
            'retry_in_flight': self._retry_in_flight,
            'drainer_running': (
                self._drainer_task is not None and not self._drainer_task.done()
            ),
        }

    def recent_ops(self) -> list[dict]:
        """Snapshot of the last ~20 drainer attempts (oldest first).

        Feeds the watchdog's wedge-diagnostic payload. ``status`` is one of
        ``committed``, ``retrying``, or ``dead_letter``.
        """
        return [
            {
                'monotonic_ts': ts,
                'event_id': event_id,
                'event_type': event_type,
                'status': status,
                'attempts': attempts,
            }
            for (ts, event_id, event_type, status, attempts) in self._recent_ops
        ]

    # ── drainer loop ───────────────────────────────────────────────────

    async def _drain_loop(self) -> None:
        """Pull events from the queue and commit to the buffer, with retry."""
        while True:
            event = await self._queue.get()
            try:
                await self._commit_with_retry(event)
            finally:
                # Always mark task_done so queue.join() unblocks even on
                # drainer errors — otherwise shutdown hangs.
                self._queue.task_done()

    async def _commit_with_retry(self, event: ReconciliationEvent) -> None:
        """Attempt to persist ``event``, retrying transient SQLite failures.

        On retriable errors (``aiosqlite.OperationalError``): exponential
        backoff with jitter, unlimited retries. The event is held across its
        pushes and retry backoffs; a cancel there hands it to the dead-letter
        writer as ``shutdown_timeout``.

        On non-retriable errors: log and dead-letter immediately.
        """
        delay = self._retry_initial
        attempts = 0
        event_type = event.type.value if hasattr(event.type, 'value') else str(event.type)
        while True:
            attempts += 1
            try:
                with self._dead_lettered_if_cancelled(event, attempts):
                    await self._buffer.push(event)
            except aiosqlite.OperationalError as exc:
                # Retriable — the buffer's SQLite connection is locked or
                # transiently unavailable. Keep trying.
                if attempts == 1:
                    self._retry_in_flight += 1
                self._recent_ops.append(
                    (time.monotonic(), event.id, event_type, 'retrying', attempts),
                )
                logger.warning(
                    'EventQueue.drain: transient SQLite error (event=%s, '
                    'attempt=%d, sleep=%.2fs): %s',
                    event.id, attempts, delay, exc,
                )
                with self._dead_lettered_if_cancelled(event, attempts):
                    await asyncio.sleep(delay + random.uniform(0, delay * 0.2))
                delay = min(delay * 2.0, self._retry_max)
            except Exception as exc:
                # Non-retriable — schema / serialization / programmer error.
                # Dead-letter and move on; don't let one bad event wedge the
                # drainer.
                logger.error(
                    'EventQueue.drain: non-retriable error for event=%s: %s',
                    event.id, exc, exc_info=True,
                )
                await asyncio.wrap_future(self._hand_off_to_dead_letter(
                    event, reason='non_retriable', attempts=attempts,
                ))
                if self._retry_in_flight > 0 and attempts > 1:
                    self._retry_in_flight = max(0, self._retry_in_flight - 1)
                self._recent_ops.append(
                    (time.monotonic(), event.id, event_type, 'dead_letter', attempts),
                )
                return
            else:
                # Committed durably to the buffer — drop the journal row. The
                # push-then-mark order is deliberate: a crash in between leaves
                # the row for recover() to redeliver, and EventBuffer.push is
                # idempotent (INSERT OR IGNORE) so the redelivery is a no-op.
                if self._journal is not None:
                    await self._journal.mark_processed(event.id)
                self._last_commit_ts = time.time()
                self._events_committed += 1
                if self._retry_in_flight > 0 and attempts > 1:
                    self._retry_in_flight = max(0, self._retry_in_flight - 1)
                self._recent_ops.append(
                    (time.monotonic(), event.id, event_type, 'committed', attempts),
                )
                return

    @contextlib.contextmanager
    def _dead_lettered_if_cancelled(
        self, event: ReconciliationEvent, attempts: int,
    ) -> Iterator[None]:
        """Hand the held ``event`` to the dead-letter writer if the drainer is cancelled here.

        The hand-off is not awaited: the drainer is going away, and close()'s
        flush_dead_letters() waits for the write and the journal-row release.
        """
        try:
            yield
        except asyncio.CancelledError:
            self._hand_off_to_dead_letter(event, reason='shutdown_timeout', attempts=attempts)
            raise

    # ── dead-letter ────────────────────────────────────────────────────

    def _hand_off_to_dead_letter(
        self,
        event: ReconciliationEvent,
        *,
        reason: str,
        attempts: int,
    ) -> Future[bool]:
        """Hand a journaled event to the dead-letter writer.

        Its journal row is released on the dead-letter writer thread only once
        the record is on disk, so a kill -9 while the append is pending leaves
        the event in the journal rather than in neither store. The returned
        future resolves ``True`` once the record is written and its row
        released, ``False`` if the write failed; the release is the write's
        ``on_settled`` hook, which runs before the future resolves.
        """
        release_row = None
        if self._journal is not None:
            release_row = functools.partial(_release_row_once_written, self._journal, event.id)
        return self._dead_letter_writer.append(
            _dead_letter_record(event, reason=reason, attempts=attempts),
            on_settled=release_row,
        )

    # ── read dead-letters ──────────────────────────────────────────────

    def _dead_letter_paths(self) -> list[Path]:
        """Return the ordered list of dead-letter paths: current, then .1, .2 …

        The writer owns the rotation naming, so reading, counting and replay
        enumerate exactly the files it rotates through.
        """
        return self._dead_letter_writer.paths()

    def read_dead_letters(
        self,
        *,
        limit: int | None = None,
        project_id: str | None = None,
    ) -> list[dict]:
        """Return dead-letter records from the JSONL file(s), newest-first.

        Enumerates :attr:`_dead_letter_path`, then ``.1``, ``.2`` … up to
        ``keep_rotations`` siblings.  Within each file lines are reversed so
        the newest record appears first.  Records from the current file
        precede those from rotated siblings.

        Args:
            limit: Maximum number of records to return.  *None* means all.
            project_id: When given, only records whose
                ``event['project_id']`` matches are included.

        Returns:
            A list of dicts with keys ``event``, ``reason``, ``attempts``,
            ``failed_at``.  Never raises — I/O errors yield an empty list
            plus a logged warning.
        """
        results: list[dict] = []
        try:
            for path in self._dead_letter_paths():
                if not path.exists():
                    continue
                try:
                    # Stream lines newest-first without materialising the file.
                    for line in _iter_lines_reversed(path):
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            rec = json.loads(line)
                        except json.JSONDecodeError as exc:
                            logger.warning(
                                'EventQueue.read_dead_letters: malformed line in %s: %s',
                                path, exc,
                            )
                            continue

                        # Filter by project_id if requested.
                        if project_id is not None:
                            event = rec.get('event') or {}
                            if event.get('project_id') != project_id:
                                continue

                        results.append(rec)
                        if limit is not None and len(results) >= limit:
                            return results
                except OSError as exc:
                    logger.warning(
                        'EventQueue.read_dead_letters: cannot read %s: %s', path, exc,
                    )
                    continue

        except Exception as exc:
            logger.warning(
                'EventQueue.read_dead_letters: unexpected error: %s', exc,
            )
            return []

        return results

    def count_dead_letters(self, *, project_id: str | None = None) -> int:
        """Return the number of dead-letter records across JSONL file(s).

        A faster equivalent of ``len(self.read_dead_letters(project_id=...))``:
        streams the JSONL files without materialising records into memory.
        Intended for hot-path callers such as :func:`get_status` that only
        need the count, not the record contents.

        When *project_id* is ``None`` (the common/hot path), each file is
        opened in binary mode and non-empty lines are counted in a single
        forward pass — no ``json.loads`` calls, no dict allocations, and no
        reverse-seek machinery.  **Note:** malformed JSON lines are counted
        as records in this path (they are non-empty bytes), whereas
        :meth:`read_dead_letters` skips them with a logged warning.  The
        discrepancy is bounded by the rate of file corruption and is
        acceptable for status reporting.

        When *project_id* is provided, a forward binary scan with
        ``json.loads`` per line is used to filter by
        ``event['project_id']``; malformed lines are skipped with a logged
        warning (same behaviour as :meth:`read_dead_letters`).

        Robustness contract mirrors :meth:`read_dead_letters`:

        - Per-file ``OSError`` is caught, logged, and the file is skipped.
        - An outer ``except Exception`` catches anything unexpected, logs at
          ``error`` level so operators notice, and returns ``0`` rather than
          propagating (since this is a health-check path).

        Args:
            project_id: When given, only records whose
                ``event['project_id']`` matches are counted.

        Returns:
            The integer count.  Never raises.
        """
        count = 0
        try:
            for path in self._dead_letter_paths():
                if not path.exists():
                    continue
                try:
                    if project_id is None:
                        # Hot path: forward binary scan — count non-empty lines
                        # without json.loads.  Order is irrelevant for counting.
                        with path.open('rb') as f:
                            count += sum(1 for line in f if line.strip())
                    else:
                        # Filter path: forward binary scan with json.loads.
                        with path.open('rb') as f:
                            for raw in f:
                                line = raw.strip()
                                if not line:
                                    continue
                                try:
                                    rec = json.loads(line)
                                except json.JSONDecodeError as exc:
                                    logger.warning(
                                        'EventQueue.count_dead_letters: malformed line in %s: %s',
                                        path, exc,
                                    )
                                    continue
                                event = rec.get('event') or {}
                                if event.get('project_id') == project_id:
                                    count += 1
                except OSError as exc:
                    logger.warning(
                        'EventQueue.count_dead_letters: cannot read %s: %s', path, exc,
                    )
                    continue

        except Exception as exc:
            # Log at error (not warning like read_dead_letters) so that
            # operators notice a genuine bug on the frequently-polled
            # get_status path rather than seeing a silent zero.
            logger.error(
                'EventQueue.count_dead_letters: unexpected error: %s', exc,
            )
            return 0

        return count

    # ── replay dead-letters ────────────────────────────────────────────

    def _loop_for_replay(self) -> asyncio.AbstractEventLoop:
        """Return the queue's loop, refusing a caller whose own thread runs a loop.

        :meth:`replay_dead_letters` blocks its thread on each marshalled
        enqueue: on the queue's own loop that deadlocks, and on any other loop
        it stalls every coroutine there (INV-8).
        """
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            raise RuntimeError(
                'EventQueue.replay_dead_letters blocks its thread on each '
                'enqueue, so it must not run on a thread with a running event '
                'loop; call it through asyncio.to_thread'
            )
        if self._loop is None:
            raise RuntimeError(
                'EventQueue.replay_dead_letters invoked before start() captured '
                'the loop — cannot marshal enqueue onto the loop safely'
            )
        return self._loop

    def replay_dead_letters(self, *, project_id: str | None = None) -> dict[str, int]:
        """Re-enqueue dead-lettered reconciliation events through :meth:`enqueue`.

        For each existing dead-letter file (current + rotations) this atomically
        snapshots it to a ``.replaying`` temp via ``os.replace`` — race-safe
        against concurrent appends by the :class:`DeadLetterWriter` and
        self-guarding against re-replay (a second call finds nothing left to
        snapshot). The ``.replaying`` suffix is non-numeric, so the writer's
        orphan-rotation purge and :meth:`_dead_letter_paths` ignore it. Each record is read
        oldest-first; when ``project_id`` is None or matches, its event is
        reconstructed and re-enqueued through the normal :meth:`enqueue` path (so
        it regains durable-at-enqueue semantics and overflow safety). Records
        that fail to parse/reconstruct (counted in ``failed``) and records
        filtered out by ``project_id`` are written back to the current
        dead-letter file — replay never silently drops data (loud-over-silent).
        Snapshots are unlinked once fully processed.

        Thread-safety: this runs only off the event-loop thread; the MCP
        ``replay_event_dead_letters`` tool calls it through
        ``asyncio.to_thread``. A thread running an event loop is refused before
        any file is touched. The blocking dead-letter file I/O runs on the
        calling thread, while each enqueue is marshalled onto the queue's loop
        and the calling thread blocks on its result, so the thread-unsafe
        in-memory ``asyncio.Queue`` is only mutated on the loop and a record
        counts as replayed only once its enqueue completed.

        Note: ``project_id`` is NOT canonicalized (matches the dead-letter tool
        convention). Returns ``{'replayed': N, 'failed': M}``.
        """
        from fused_memory.models.reconciliation import ReconciliationEvent

        loop = self._loop_for_replay()
        replayed = 0
        failed = 0
        leftovers: list[str] = []
        for path in self._dead_letter_paths():
            if not path.exists():
                continue
            snapshot = Path(f'{path}.replaying')
            try:
                os.replace(path, snapshot)
            except OSError as exc:
                logger.warning(
                    'EventQueue.replay_dead_letters: cannot snapshot %s: %s',
                    path, exc,
                )
                continue
            try:
                content = snapshot.read_text(encoding='utf-8')
            except OSError as exc:
                # Leave the .replaying snapshot on disk so its records are not
                # lost — an operator can recover them (loud-over-silent).
                logger.error(
                    'EventQueue.replay_dead_letters: cannot read snapshot %s: %s',
                    snapshot, exc,
                )
                continue
            for raw in content.splitlines():
                line = raw.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                    event = ReconciliationEvent.model_validate(rec['event'])
                except Exception as exc:
                    logger.warning(
                        'EventQueue.replay_dead_letters: unparseable record kept '
                        'as leftover (from %s): %s', path, exc,
                    )
                    failed += 1
                    leftovers.append(line)
                    continue
                if (
                    project_id is not None
                    and rec['event'].get('project_id') != project_id
                ):
                    leftovers.append(line)
                    continue
                # Normal enqueue path → re-journaled (durable-at-enqueue) and
                # overflow-safe (an overflow goes back to the dead-letter writer).
                asyncio.run_coroutine_threadsafe(self.enqueue(event), loop).result()
                replayed += 1
            snapshot.unlink(missing_ok=True)

        if leftovers:
            self._dead_letter_path.parent.mkdir(parents=True, exist_ok=True)
            with self._dead_letter_path.open('a', encoding='utf-8') as fh:
                for line in leftovers:
                    fh.write(line + '\n')

        logger.info(
            'EventQueue.replay_dead_letters: replayed=%d failed=%d (project_id=%s)',
            replayed, failed, project_id,
        )
        return {'replayed': replayed, 'failed': failed}
