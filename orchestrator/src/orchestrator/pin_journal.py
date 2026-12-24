"""Project the pin journal into runs.db, exactly once per journal row.

Every pin transition is journaled in scheduler_overrides.db in the same
transaction as the override write (shared/src/shared/scheduler_overrides.py).
:class:`PinJournalProjector` is the one producer of pin events in runs.db: each
scheduler tick it copies a bounded batch of journal rows and dispatch cohorts
into runs.db through ``EventStore.emit_idempotent``, then advances the
journal's sync marker.  A crash between the two replays the same rows, which
the mutation_id index makes a no-op.  The wire format is defined in
shared/src/shared/pin_vocab.py.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import TYPE_CHECKING

from shared.run_events import IdempotentEvent

from orchestrator.sentinel_l1 import SentinelL1, file_sentinel_l1, resolve_sentinel_l1
from orchestrator.streaks import StreakCounter

if TYPE_CHECKING:
    from escalation.queue import EscalationQueue
    from shared.scheduler_overrides import PinJournal

    from orchestrator.event_store import EventStore

logger = logging.getLogger(__name__)

PIN_JOURNAL_SENTINEL = '__pin_journal_sync__'
"""The sentinel task id of the L1 filed when projection keeps failing (INV-4)."""


class PinJournalProjector:
    """Copies one project's pin journal into runs.db, a bounded batch per tick.

    A checkpoint of the whole pin membership is written on the first sync in
    each process and after a journal gap (the journal's max seq below its sync
    marker: rows vanished or the file was recreated).  A checkpoint that fails
    to write stays due.  Synced rows older than *retention* are pruned at most
    once per *prune_interval*.
    """

    def __init__(
        self,
        clock: Callable[[], datetime],
        *,
        batch_limit: int = 256,
        retention: timedelta = timedelta(days=90),
        prune_interval: timedelta = timedelta(hours=1),
        failure_alert_threshold: int = 5,
    ) -> None:
        self._clock = clock
        self._batch_limit = batch_limit
        self._retention = retention
        self._prune_interval = prune_interval
        self._failures: StreakCounter[None] = StreakCounter(threshold=failure_alert_threshold)
        self._checkpoint_due = True
        self._last_prune: datetime | None = None
        self._resolve_due = True

    @property
    def consecutive_failures(self) -> int:
        """Ticks in a row whose projection failed; 0 after a success."""
        return self._failures.value(None)

    async def tick(
        self,
        journal: PinJournal,
        events: EventStore,
        project_root: str,
        escalation_queue: EscalationQueue | None,
    ) -> None:
        """Project one batch; never raises.

        A failure is logged with its streak count and, at the alert threshold,
        files a sentinel L1; the next success resolves it.
        """
        try:
            await asyncio.to_thread(self._sync, journal, events, project_root)
        except Exception as exc:
            step = self._failures.failure(None)
            logger.warning(
                'pin journal projection failed (%d in a row): %s',
                step.count, exc, exc_info=True,
            )
            if step.fired:
                file_sentinel_l1(escalation_queue, _failure_l1(project_root, step.count, exc))
                self._resolve_due = True
            return
        self._failures.clear(None)
        if self._resolve_due:
            resolve_sentinel_l1(
                escalation_queue, PIN_JOURNAL_SENTINEL,
                'Pin journal projection succeeded again.',
            )
            self._resolve_due = False

    def _sync(self, journal: PinJournal, events: EventStore, project_root: str) -> None:
        now = self._clock()
        state = journal.sync_state(project_root)
        synced_seq = state.synced_seq
        if state.max_seq < synced_seq:
            journal.reset_sync(project_root)
            synced_seq = 0
            self._checkpoint_due = True
        batch = journal.pending(project_root, after_seq=synced_seq, limit=self._batch_limit)
        out: list[IdempotentEvent] = []
        if self._checkpoint_due:
            out.append(journal.checkpoint(project_root, at=now).to_event())
        out.extend(entry.to_event() for entry in batch.entries)
        out.extend(cohort.to_event() for cohort in batch.cohorts)
        if out:
            events.emit_idempotent(out)
        if batch.entries or batch.cohorts:
            journal.mark_synced(
                project_root,
                through_seq=batch.entries[-1].seq if batch.entries else synced_seq,
                cohorts=batch.cohorts,
                synced_at=now,
            )
        self._checkpoint_due = False
        if self._last_prune is None or now - self._last_prune >= self._prune_interval:
            journal.prune(project_root, before=now - self._retention)
            self._last_prune = now


def _failure_l1(project_root: str, failures: int, exc: Exception) -> SentinelL1:
    return SentinelL1(
        sentinel=PIN_JOURNAL_SENTINEL,
        category='infra_issue',
        summary=f'Pin journal projection into runs.db failed {failures} ticks in a row',
        detail=(
            f'PinJournalProjector could not copy the pin journal of {project_root} '
            f'from scheduler_overrides.db into runs.db: {type(exc).__name__}: {exc}. '
            'Pin events stop reaching runs.db while this lasts; the journal keeps '
            'them, and they are projected once the write succeeds.'
        ),
        suggested_action=(
            'Check that runs.db and scheduler_overrides.db are writable and not '
            'locked; the L1 resolves itself on the next successful projection.'
        ),
    )
