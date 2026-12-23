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


def defer_hint(task_id: str, escalation_id: str) -> str:
    """The fused-memory call that holds *task_id* deferred until a human rules *escalation_id*.

    The one copy of that call's shape, shared by every park refusal that points to deferral.
    """
    return (
        f"set_task_status(id='{task_id}', status='deferred', deferral={{'kind': "
        f"'until_condition', 'condition': 'Leo rules {escalation_id}', 'reason': '<one line>'}})"
    )


DEFER_HINT_DOC = 'docs/task-authoring.md §9 "Deferring a task"'


def acting_records(head: Escalation, candidates: Sequence[Escalation]) -> list[Escalation]:
    """The records a ruling on *head* acts on: its pending members when it has any, else *candidates*.

    An L2 head minted under a sentinel id is only a label for its members.
    """
    return [record for record in candidates if record.id != head.id] or list(candidates)


def ruled_task_ids(
    disposition: str, head: Escalation, candidates: Sequence[Escalation],
) -> list[str]:
    """The distinct store tasks a teardown *disposition* ruled on *head* acts on: the head's own first, then each pending member's.

    Those are the records ``orchestrator/src/orchestrator/harness.py::Harness._on_escalation_resolved`` tears down.
    """
    records = [head, *(r for r in candidates if r.id != head.id)]
    targets = (ruling_target(record, disposition) for record in records)
    return list(dict.fromkeys(task for task in targets if task is not None))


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
    unreached = [
        record for record in acting_records(head, candidates)
        if ruling_target(record, disposition) is None
    ]
    if not unreached:
        return None
    records = [
        {'escalation_id': r.id, 'task_id': r.task_id, 'target_task_id': r.target_task_id}
        for r in unreached
    ]
    if disposition == WORKFLOW_PARK:
        named = ', '.join(
            f'{r.id} (subject {r.task_id}'
            + (f', task {r.target_task_id})' if r.target_task_id else ')')
            for r in unreached
        )
        tasks = [r.target_task_id for r in unreached if r.target_task_id]
        defer = ' '.join(f'{defer_hint(task, head.id)}.' for task in tasks)
        # Restart and abandon reach a task only through every unreached record's
        # target; an untargeted one would be refused as ruling_names_no_task.
        all_targeted = len(tasks) == len(unreached)
        otherwise = (
            f"Otherwise rule action='restart', 'abandon' or 'close_only' on {head.id}."
            if all_targeted else
            f"Otherwise close {head.id} with action='close_only', then rule on the task's "
            'own record, or release its workflow with release_workflow.'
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
                 f'{DEFER_HINT_DOC}. ' if defer else '')
                + otherwise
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
