"""How a resolved or parked escalation record becomes the resolve callback's event.

The contract is ``plans/review-all-s2-typed-escalation-record-facts-prd.md`` C3.
"""

from __future__ import annotations

import copy

from escalation.action_effects import default_action
from escalation.models import (
    TERMINAL_STATUSES,
    Escalation,
    EscalationStatus,
    ResolutionEvent,
    parse_action,
)

__all__ = ['resolution_event']


def resolution_event(record: Escalation, *, parent: Escalation | None = None) -> ResolutionEvent:
    """The event for *record*, ruled on by *parent* (its cascade parent) or by itself.

    The ruling record's stated action wins; otherwise the default its status
    implies (``action_effects.default_action``). A member's own action never
    beats its parent's ruling. A closed member is ruled by the parent its
    ``cascade_parent_id`` names; a held (pending) member by the L2 parking it,
    which may differ from the co-parent ``cascade_parent_id`` already named.

    Raises ``ValueError`` for a shape the queue never delivers: *parent* given
    for a record that names no cascade parent; a closed record that names one
    but is given no *parent*, or another one; or an open ruling that states no
    action.
    """
    if parent is not None and record.cascade_parent_id is None:
        raise ValueError(
            f'resolution_event: cascade_parent_id is None on {record.id}, so {parent.id} '
            'cannot be its ruling record'
        )
    if record.status in TERMINAL_STATUSES and record.cascade_parent_id is not None:
        if parent is None:
            raise ValueError(
                f'resolution_event: closed {record.id} names cascade parent '
                f'{record.cascade_parent_id} but was given no parent to rule it'
            )
        if parent.id != record.cascade_parent_id:
            raise ValueError(
                f'resolution_event: closed {record.id} names cascade parent '
                f'{record.cascade_parent_id}, not {parent.id}'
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
