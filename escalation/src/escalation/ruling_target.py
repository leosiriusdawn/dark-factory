"""Which store task a restart, park or abandon ruled on an escalation record acts on.

A record under a harness sentinel names no store task; its ruling reaches one
only through the record's ``target_task_id``.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from escalation.action_effects import TEARDOWN_DISPOSITIONS, WORKFLOW_PARK
from escalation.models import Escalation, is_sentinel_subject


def ruling_target(record: Escalation, disposition: str) -> str | None:
    """The store task a teardown *disposition* ruled on *record* acts on, or None when it acts on none."""
    if disposition not in TEARDOWN_DISPOSITIONS:
        raise ValueError(
            f'ruling_target: disposition {disposition!r} is not a teardown; '
            f'legal: {sorted(TEARDOWN_DISPOSITIONS)}'
        )
    if not is_sentinel_subject(record.task_id):
        return record.task_id
    if disposition == WORKFLOW_PARK:
        # A park holds its task only through an open record under the task's
        # own id (escalation/src/escalation/pins.py); a sentinel record is
        # filed never to be one.
        return None
    target = record.target_task_id
    if target and not is_sentinel_subject(target):
        return target
    return None


def sentinel_ruling_refusal(
    *, action: str, disposition: str, head: Escalation, candidates: Sequence[Escalation],
) -> dict[str, Any] | None:
    """The ``resolve_issue`` refusal for a teardown ruling some acting record cannot carry to a task, else None.

    *candidates* are ``escalation/src/escalation/policy_gate.py::cascade_candidates`` of
    *head*. The records the ruling acts on are its pending members when it has any (an L2
    head minted under a sentinel id is only a label), else the candidates themselves.
    """
    if disposition not in TEARDOWN_DISPOSITIONS:
        return None
    acting = [record for record in candidates if record.id != head.id] or list(candidates)
    unreached = [record for record in acting if ruling_target(record, disposition) is None]
    if not unreached:
        return None
    records = [
        {'escalation_id': r.id, 'task_id': r.task_id, 'target_task_id': r.target_task_id}
        for r in unreached
    ]
    if disposition == WORKFLOW_PARK:
        named = ', '.join(f'{r.id} (subject {r.task_id}, task {r.target_task_id})' for r in unreached)
        tasks = [r.target_task_id for r in unreached if r.target_task_id]
        defer = ' '.join(
            f"set_task_status(id='{task}', status='deferred', deferral={{'kind': "
            f"'until_condition', 'condition': 'Leo rules {head.id}', 'reason': '<one line>'}})."
            for task in tasks
        )
        return {
            'error': (
                f'refusing to park {head.id}: {named} is filed under a sentinel, and a record '
                'under a sentinel never holds its task (escalation/src/escalation/pins.py), so '
                'the park could not hold it and the stranded-blocked sweep would re-pend it; '
                'the record is unchanged'
            ),
            'code': 'park_on_sentinel_subject',
            'escalation_id': head.id,
            'records': records,
            'hint': (
                (f'to hold the task, defer it on fused-memory: {defer} -- see '
                 'docs/task-authoring.md §9 "Deferring a task". ' if defer else '')
                + f"Otherwise rule action='restart', 'abandon' or 'close_only' on {head.id}."
            ),
        }
    named = ', '.join(f'{r.id} (subject {r.task_id})' for r in unreached)
    return {
        'error': (
            f'refusing to {action} {head.id}: {named} is filed under a sentinel and carries no '
            'target_task_id, so the ruling would act on no task; the record is unchanged'
        ),
        'code': 'ruling_names_no_task',
        'escalation_id': head.id,
        'records': records,
        'hint': (
            f"close {head.id} with action='close_only', then rule on the task's own record, "
            'or release its workflow with release_workflow.'
        ),
    }
