"""The age bound on the landed-outbox rows RC-3 keeps for parked tasks.

RC-3 keeps a parked task's landed row, the durable proof that its merge landed
(``orchestrator/src/orchestrator/merge_lane/worker.py::reconcile_landed_row``,
``'skipped_parked'``). Its exit owner is leaf η's landed reconciler (task 4651,
``docs/prds/landed-not-done-recovery.md``), and the next reconcile pass
consumes the row once the task is terminal. This module bounds the hold for
what η does not reach: ``deferred`` tasks, train members, and rows left by any
other stall. The caller is
``orchestrator/src/orchestrator/harness.py::Harness._reconcile_landed_outbox``.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Protocol

from escalation.categories import EscalationCategory
from escalation.models import Escalation

if TYPE_CHECKING:
    from collections.abc import Sequence

    from orchestrator.merge_lane.landed_outbox import LandedRow

logger = logging.getLogger(__name__)

AGENT_ROLE = 'harness-parked-landed-rows'
SENTINEL = '__parked_landed_rows__'


class ParkedRowsQueue(Protocol):
    """The escalation-queue calls :func:`file_overdue_parked_rows` makes."""

    def has_open_l1(self, task_id: str, *, category: str) -> bool: ...

    def make_id(self, key: str) -> str: ...

    def submit(self, escalation: Escalation) -> object: ...


def parked_row_ages(parked: Sequence[LandedRow], *, now: float) -> str:
    """Render each kept row as ``<task_id>=<hours>h``, space-separated; ``'none'`` for no rows."""
    return ' '.join(f'{row.task_id}={_age(row, now)}' for row in parked) or 'none'


def file_overdue_parked_rows(
    parked: Sequence[LandedRow],
    *,
    now: float,
    max_age_secs: float,
    escalation_queue: ParkedRowsQueue | None,
) -> str | None:
    """File one blocking L1 listing the rows of *parked* older than *max_age_secs*; its id, else None.

    The L1 is keyed on :data:`SENTINEL`, never on a row's task, so it cannot
    hold a task against the done-flip its exit owner performs. It is not filed
    again while one is open, and a failure to file is logged, never raised.
    """
    overdue = [row for row in parked if now - row.landed_at > max_age_secs]
    if not overdue or escalation_queue is None:
        return None
    category = EscalationCategory.LANDED_ROW_PARKED_OVERDUE
    try:
        if escalation_queue.has_open_l1(SENTINEL, category=category):
            return None
        esc = _build_escalation(
            overdue, escalation_id=escalation_queue.make_id(SENTINEL),
            now=now, max_age_secs=max_age_secs,
        )
        escalation_queue.submit(esc)
    except Exception:
        logger.warning(
            'Failed to file %s escalation for %d parked landed-outbox row(s) — continuing without it',
            category, len(overdue), exc_info=True,
        )
        return None
    logger.warning(
        '%d landed-outbox row(s) kept for parked tasks past %s (%s); filed %s',
        len(overdue), _hours(max_age_secs), parked_row_ages(overdue, now=now), esc.id,
    )
    return esc.id


def _age(row: LandedRow, now: float) -> str:
    return _hours(now - row.landed_at)


def _hours(secs: float) -> str:
    return f'{secs / 3600:.1f}h'


def _build_escalation(
    overdue: Sequence[LandedRow], *, escalation_id: str, now: float, max_age_secs: float,
) -> Escalation:
    return Escalation(
        id=escalation_id,
        task_id=SENTINEL,
        agent_role=AGENT_ROLE,
        severity='blocking',
        level=1,
        category=EscalationCategory.LANDED_ROW_PARKED_OVERDUE,
        summary=(
            f'{len(overdue)} landed-outbox row(s) kept for parked tasks past '
            f'{_hours(max_age_secs)}: {parked_row_ages(overdue, now=now)}'
        ),
        detail=_render_detail(overdue, now=now, max_age_secs=max_age_secs),
        suggested_action=(
            'Drive each listed task to done or cancelled; the next landed-outbox '
            'reconcile pass then consumes its row. Resolve this L1 once the list is handled.'
        ),
    )


def _render_detail(overdue: Sequence[LandedRow], *, now: float, max_age_secs: float) -> str:
    lines = [f'Landed-outbox rows kept for parked tasks longer than {_hours(max_age_secs)}:']
    lines += [
        f'- task {row.task_id}: age {_age(row, now)}, advanced_sha {row.advanced_sha}, '
        f'branch_tip_sha {row.branch_tip_sha}'
        for row in overdue
    ]
    lines += [
        '',
        "Each row is the durable proof that its task's merge landed on main. RC-3 "
        '(merge_lane/worker.py::reconcile_landed_row) keeps it while the task is '
        'parked (deferred, blocked or merge-deferred) and writes nothing.',
        '',
        'EXIT: drive the task to done or cancelled, and the next reconcile pass '
        "consumes its row. Leaf η's landed reconciler (task 4651) does this for a "
        'merge-deferred task without metadata.train. A train member\'s flip to done '
        'stays with the train-merge worker. Nothing automatic reaches a deferred task.',
    ]
    return '\n'.join(lines)
