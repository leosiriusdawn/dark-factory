"""The single construction site for a directly-submitted pending ``Escalation``.

Callers wrap ``seed_escalation`` to supply their own default *summary*: tests
that share one module-scoped queue rely on it to name the module that seeded a
record. *task_id* doubles as the ``queue.make_id`` namespace key only as a test
convenience; ``escalation/src/escalation/queue.py::make_id`` explains why the
two differ in production.
"""

from __future__ import annotations

from typing import Any

from shared.cancel_dispositions import ChildRelation, rows_to_json
from shared.testing_cancel_children import child_row

from escalation.models import Escalation
from escalation.queue import EscalationQueue


def seed_escalation(
    queue: EscalationQueue,
    *,
    level: int,
    task_id: str,
    agent_role: str = 'implementer',
    summary: str | None = None,
    **kw: Any,
) -> Escalation:
    """Build a pending escalation at *level*, submit it to *queue*, and return it."""
    if summary is None:
        summary = f'seeded test escalation (level={level})'
    kw.setdefault('severity', 'blocking')
    kw.setdefault('category', 'scope_violation')
    esc = Escalation(
        id=queue.make_id(task_id),
        task_id=task_id,
        agent_role=agent_role,
        level=level,
        summary=summary,
        **kw,
    )
    queue.submit(esc)
    return esc


def seed_cancel_children_residue(
    queue: EscalationQueue,
    parent: str,
    *,
    severity: str = 'blocking',
    level: int = 1,
) -> Escalation:
    """Seed the record ``cancel_backstop`` files for cancelled *parent*: two live children, never dispositioned."""
    first_child = int(parent) * 10
    return seed_escalation(
        queue,
        level=level,
        task_id=parent,
        agent_role='reconciliation',
        category='scope_violation',
        severity=severity,
        summary=f'cancelled task {parent} left live children undispositioned',
        detail=f'Task {parent} is cancelled and its children were never dispositioned.',
        suggested_action=f'/cancel-with-children {parent} --late',
        cancel_children=rows_to_json([
            child_row(first_child + 1, relation=ChildRelation.SPAWNED_FROM),
            child_row(first_child + 2, relation=ChildRelation.DEPENDENT),
        ]),
    )
