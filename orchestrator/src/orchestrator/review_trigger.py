"""Start the review checkpoint a merge landing makes due, at most one at a time, beside dispatch.

The merge worker's on_merge_landed hook calls note_landing.  The check runs
as its own task, created inside that hook, so its first step comes after the
landing's merge_finalized done-callback; a row that lands later is counted
at the next landing anyway, because the backlog is read from run events.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime

from orchestrator.review_cadence import ReviewMode
from orchestrator.review_checkpoint import ReviewCheckpoint, ReviewReport

logger = logging.getLogger(__name__)

_LABELS = {ReviewMode.FOCUSED: 'Review checkpoint', ReviewMode.FULL: 'Full review'}


def _utc_now() -> datetime:
    return datetime.now(UTC)


class ReviewTrigger:
    def __init__(
        self,
        on_report: Callable[[ReviewReport, str], Awaitable[None]],
        *,
        now: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._on_report = on_report
        self._now = now
        self._check: asyncio.Task[None] | None = None

    def note_landing(self, checkpoint: ReviewCheckpoint) -> asyncio.Task[None] | None:
        """Start checking whether *checkpoint* has a review due; None while the last check or review still runs."""
        if self._check is not None:
            return None
        check = asyncio.create_task(self._run_due(checkpoint), name='review-checkpoint')
        self._check = check
        check.add_done_callback(self._finished)
        return check

    async def _run_due(self, checkpoint: ReviewCheckpoint) -> None:
        # due_review reads runs.db synchronously, and the read grows with the
        # landings since the last full review, so it runs off the event loop.
        mode = await asyncio.to_thread(checkpoint.due_review, self._now())
        if mode is None:
            return
        report = await (checkpoint.run_full() if mode is ReviewMode.FULL else checkpoint.run_focused())
        await self._on_report(report, _LABELS[mode])

    def _finished(self, check: asyncio.Task[None]) -> None:
        self._check = None
        if check.cancelled():
            return
        error = check.exception()
        if error is not None:
            logger.error('Review checkpoint failed; the next landing checks again', exc_info=error)
