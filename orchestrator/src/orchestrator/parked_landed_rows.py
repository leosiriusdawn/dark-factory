"""The age bound on the landed-outbox rows RC-3 keeps for parked tasks.

RC-3 keeps a parked task's landed row, the durable proof that its merge landed
(``orchestrator/src/orchestrator/merge_lane/worker.py::reconcile_landed_row``,
``'skipped_parked'``). The row leaves once its task is terminal: the next
startup's landed-outbox reconcile pass consumes it then. Which owner, if any,
drives each parked status there is the exit text of the L1 this module holds
(:func:`_render_detail`). That one sentinel L1 is open exactly while some kept
row is older than the bound; it is filed and resolved through
``orchestrator/src/orchestrator/sentinel_l1.py``. The caller is
``orchestrator/src/orchestrator/harness.py::Harness._reconcile_landed_outbox``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from escalation.categories import EscalationCategory

from orchestrator.sentinel_l1 import SentinelL1, file_sentinel_l1, resolve_sentinel_l1

if TYPE_CHECKING:
    from collections.abc import Sequence

    from escalation.queue import EscalationQueue

    from orchestrator.merge_lane.landed_outbox import LandedRow

AGENT_ROLE = 'harness-parked-landed-rows'
SENTINEL = '__parked_landed_rows__'
_CLEARED = 'No landed-outbox row kept for a parked task is past the age bound any longer.'


def parked_row_ages(parked: Sequence[LandedRow], *, now: float) -> str:
    """Render each kept row as ``<task_id>=<hours>h``, space-separated; ``'none'`` for no rows."""
    return ' '.join(f'{row.task_id}={_age(row, now)}' for row in parked) or 'none'


def sync_parked_rows_l1(
    parked: Sequence[LandedRow],
    *,
    now: float,
    max_age_secs: float,
    escalation_queue: EscalationQueue | None,
) -> None:
    """Hold one blocking L1 open exactly while a row of *parked* is older than *max_age_secs*.

    The L1 is keyed on :data:`SENTINEL`, never on a row's task, so it cannot
    hold a task against the done-flip its exit owner performs. It is filed
    when absent and resolved once no row is overdue; an open one keeps the
    list it was filed with. Never raises.
    """
    overdue = [row for row in parked if now - row.landed_at > max_age_secs]
    if not overdue:
        resolve_sentinel_l1(escalation_queue, SENTINEL, _CLEARED, agent_role=AGENT_ROLE)
        return
    file_sentinel_l1(escalation_queue, SentinelL1(
        sentinel=SENTINEL,
        category=EscalationCategory.LANDED_ROW_PARKED_OVERDUE,
        agent_role=AGENT_ROLE,
        summary=(
            f'{len(overdue)} landed-outbox row(s) kept for parked tasks past '
            f'{_hours(max_age_secs)}: {parked_row_ages(overdue, now=now)}'
        ),
        detail=_render_detail(overdue, now=now, max_age_secs=max_age_secs),
        suggested_action=(
            'Drive each listed task to done or cancelled; the next startup consumes '
            'its row and resolves this L1 once no kept row is past the bound.'
        ),
    ))


def _age(row: LandedRow, now: float) -> str:
    return _hours(now - row.landed_at)


def _hours(secs: float) -> str:
    return f'{secs / 3600:.1f}h'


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
        'EXIT: drive the task to done or cancelled. The next orchestrator '
        "startup's landed-outbox reconcile pass then consumes its row. By status:",
        '- blocked: the stranded sweep (harness.py::Harness._reconcile_stranded_in_progress) '
        'marks the task done once it finds the landing on main, unless an open '
        'escalation holds the task.',
        '- merge-deferred with metadata.train: the train-merge worker owns the flip to done.',
        '- merge-deferred without metadata.train: nothing automatic yet. Leaf η\'s '
        'landed reconciler (task 4651, not yet landed) is to drive it to done; '
        'until then, drive it by hand.',
        '- deferred: nothing automatic reaches it; drive it by hand.',
        '',
        'This L1 resolves itself at the first startup that finds no kept row past '
        'the bound. Its list is as of filing: the startup summary line '
        "'_reconcile_landed_outbox: ... parked_ages=' shows the rows kept now.",
    ]
    return '\n'.join(lines)
