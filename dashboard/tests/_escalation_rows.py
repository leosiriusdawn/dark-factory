"""One escalation record, and one /escalations source row, as the tests build them.

``escalation_record`` is a record as the escalation server writes it, and
``escalation_queue_row`` is a row of
``dashboard.data.escalations.build_escalation_queues``: that record plus its
owning project. The shaper projects the row to a field allowlist and refuses a
row missing one, so a new row field is threaded through here once.
"""

from __future__ import annotations

from typing import Any

from escalation.models import Escalation


def escalation_record(
    esc_id: str, *, task_id: str = '1', summary: str | None = None, **fields: Any,
) -> dict:
    """An ``implementer``'s blocking ``design_concern`` record, overridable field by field."""
    return Escalation(
        id=esc_id, task_id=task_id, agent_role='implementer', severity='blocking',
        category='design_concern',
        summary=f'summary of {esc_id}' if summary is None else summary,
        **fields,
    ).to_dict()


def escalation_queue_row(
    esc_id: str, *, project: str | None = 'projA', project_root: str | None = '/p/projA',
    **fields: Any,
) -> dict:
    """A ``build_escalation_queues`` row: :func:`escalation_record` plus its owning project."""
    return {**escalation_record(esc_id, **fields), 'project': project, 'project_root': project_root}
