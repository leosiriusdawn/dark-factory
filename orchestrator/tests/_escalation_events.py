"""Drive the harness's escalation resolve callback with the event the queue would deliver.

The one test seam that CALLS the private ``Harness._on_escalation_resolved``
directly; tests that wire a real queue name it too, in their registration
(``queue.set_resolve_callback(harness._on_escalation_resolved)``, or a
wrapper that only moves the call onto a loop). A record
handed here must be one the queue could deliver: terminal, or pending under a
park (its own, or its *parent*'s). A closed cascade member comes with its
parent, which ``cascade_parent`` builds. The event is built by the production
builder, ``escalation/src/escalation/resolution_events.py::resolution_event``,
which refuses a shape the queue never delivers.
"""

from __future__ import annotations

import dataclasses
from typing import Any

from escalation.models import Escalation, ResolutionEvent
from escalation.resolution_events import resolution_event

from orchestrator.harness import Harness


def cascade_parent(member: Escalation, **fields: Any) -> Escalation:
    """The L2 whose cascade closed *member*: the record its ``cascade_parent_id`` names.

    Its status, resolver, time and ruling (``resolution_action``, ``recut``)
    default to *member*'s, so its event rules as *member*'s own close would;
    *fields* override any of them.
    """
    if member.cascade_parent_id is None:
        raise ValueError(f'cascade_parent: {member.id} names no cascade parent')
    defaults: dict[str, Any] = {
        'id': member.cascade_parent_id, 'level': 2, 'members': [member.id], 'cascade_parent_id': None,
    }
    return dataclasses.replace(member, **(defaults | fields))


def deliver(
    harness: Harness, record_or_event: Escalation | ResolutionEvent, *,
    parent: Escalation | None = None,
) -> None:
    """Hand *harness*'s resolve callback the event for *record_or_event*, ruled by *parent* if given."""
    if isinstance(record_or_event, ResolutionEvent):
        if parent is not None:
            raise TypeError('deliver: an event already names its ruling; pass no parent')
        event = record_or_event
    else:
        event = resolution_event(record_or_event, parent=parent)
    harness._on_escalation_resolved(event)
