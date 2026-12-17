"""Counts consecutive failed resume-row writes; the scheduler's row hook notes each write's outcome once.

The hook never lets a failed write fail the lock change it rides on
(plans/resume-interrupted-tasks-prd.md 5.1), so a resume record that stays
broken would otherwise leave only WARNING lines while its rows go stale for the
next start-up to restore from.  This makes such a streak loud (INV-4).
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from pathlib import Path

from orchestrator.sentinel_l1 import SentinelL1

logger = logging.getLogger(__name__)

RESUME_ROW_FAULT_STREAK_LIMIT = 3
RESUME_ROW_FAULT_SENTINEL = '__resume_record_write_failure__'


class ResumeRowFaults:
    """Files one L1 from the third consecutive failed row write, and resolves it on the next write that lands.

    While the streak lasts it files again only at each further multiple of the
    limit, so an L1 resolved mid-streak comes back without an escalation-queue
    scan on every write.
    """

    def __init__(
        self,
        *,
        escalate: Callable[[SentinelL1], None],
        resolve: Callable[[str, str], None],
    ) -> None:
        self._escalate = escalate
        self._resolve = resolve
        self._count = 0
        # True at start: a previous process may have stopped with its escalation open.
        self._escalation_may_be_open = True

    def note_failure(self, task_id: str, store: Path, error: Exception) -> None:
        self._count += 1
        if self._count % RESUME_ROW_FAULT_STREAK_LIMIT == 0:
            self._file(task_id, store, error)

    def note_success(self) -> None:
        self._count = 0
        if self._escalation_may_be_open:
            self._escalation_may_be_open = False
            resolution = 'the resume record took a row write again'
            self._deliver(lambda: self._resolve(RESUME_ROW_FAULT_SENTINEL, resolution))

    def _file(self, task_id: str, store: Path, error: Exception) -> None:
        self._escalation_may_be_open = True
        l1 = SentinelL1(
            sentinel=RESUME_ROW_FAULT_SENTINEL,
            category='infra_issue',
            summary=f'{self._count} consecutive resume-row writes failed',
            detail=(
                f'The last, for task {task_id} in {store}, failed with {error!r}. '
                'Every lock change still went through, but each failed write left '
                "that task's resume row stale or missing, and the next start-up "
                'restores held files from those rows.'
            ),
            suggested_action='repair_the_resume_record_store',
        )
        self._deliver(lambda: self._escalate(l1))

    def _deliver(self, call: Callable[[], None]) -> None:
        try:
            call()
        except Exception:
            logger.warning('resume-row fault streak: delivery failed', exc_info=True)
