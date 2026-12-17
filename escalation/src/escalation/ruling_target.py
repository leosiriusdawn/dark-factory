"""Which store task a restart, park or abandon ruled on an escalation record acts on.

A record under a harness sentinel names no store task; its ruling reaches one
only through the record's ``target_task_id``.
"""

from __future__ import annotations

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
