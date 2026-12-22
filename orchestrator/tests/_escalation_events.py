"""Drive the harness's escalation resolve callback with the event the queue would deliver.

The one test seam that names the private ``Harness._on_escalation_resolved``:
every other test reaches it through this module or through a real queue's
production registration. A record handed here must be one the queue could
deliver: terminal, or pending under a park (its own, or its *parent*'s).
The event is built by the production builder,
``escalation/src/escalation/resolution_events.py::resolution_event``.
"""

from __future__ import annotations

from typing import Any

from escalation.models import Escalation, ResolutionEvent
from escalation.resolution_events import resolution_event


def deliver(
    harness: Any, record_or_event: Escalation | ResolutionEvent, *,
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
