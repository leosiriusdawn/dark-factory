"""How a resolved or parked escalation record becomes the resolve callback's event.

The contract is ``plans/review-all-s2-typed-escalation-record-facts-prd.md`` C3.
"""

from __future__ import annotations

import copy

from escalation.action_effects import default_action
from escalation.models import Escalation, EscalationStatus, ResolutionEvent, parse_action

__all__ = ['resolution_event']


def resolution_event(record: Escalation, *, parent: Escalation | None = None) -> ResolutionEvent:
    """The event for *record*, ruled on by *parent* (its cascade parent) or by itself.

    The ruling record's stated action wins; otherwise the default its status
    implies (``action_effects.default_action``). A member's own action never
    beats its parent's ruling. Raises ``ValueError`` when *parent* is given for
    a record that names no cascade parent, or when the ruling is open and
    states no action.
    """
    if parent is not None and record.cascade_parent_id is None:
        raise ValueError(
            f'resolution_event: cascade_parent_id is None on {record.id}, so {parent.id} '
            'cannot be its ruling record'
        )
    ruling = parent if parent is not None else record
    stated = ruling.resolution_action
    if stated is not None:
        effective = parse_action(stated, record_id=ruling.id)
    elif ruling.status == EscalationStatus.PENDING:
        names = record.id if parent is None else f'{record.id} (ruled by {parent.id})'
        raise ValueError(
            f'resolution_event: no effective action for {names}: the ruling record is '
            'open and states no action'
        )
    else:
        effective = default_action(ruling.status)
    return ResolutionEvent(
        record=copy.deepcopy(record),
        effective_action=effective,
        action_stated=stated is not None,
        kind='parked' if record.status == EscalationStatus.PENDING else 'resolved',
        recut=ruling.recut,
        ruling_record_id=ruling.id,
        ruling_resolved_at=ruling.resolved_at,
    )
