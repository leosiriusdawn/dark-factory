"""The escalation server's wire answers to the policy table's verdicts.

Task 8422, ``plans/decision-stream-prd.md`` §5.2. ``escalation.authority``
decides whether the executor may act on or claim a record, and whether the
coordinator must wait for an executor claim. This module reads the queue's
class switches (``escalation.policy_state``), asks those questions, and shapes
each answer as the dict ``resolve_issue`` or ``claim_policy_class`` returns,
the residue verdict of :func:`~escalation.authority.residue_close_blockers` (task
12940) and the merge-halt verdict of :func:`~escalation.authority.halt_close_blockers`
(task 14655) included, each a :class:`SeatClosePolicy` row walked by
:func:`automated_seat_close_refusal`.
Three functions here write: :func:`perform_claim` stamps the claim through
``EscalationQueue.claim_policy_class``, :func:`perform_release` clears it through
``EscalationQueue.release_policy_class`` (task 8477), and
:func:`note_unidentified_act` records an act through
``EscalationQueue.record_unidentified_act`` (task 15754).
The rest read the state file at most.

:func:`note_unidentified_act` also shapes the identity warning (S2 PRD ε, row
18a): it adds ``identity_warning`` to a successful authority-bearing answer given
to an UNIDENTIFIED connection and logs one WARNING line, until ο turns the same
text into a refusal.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from escalation.authority import (
    COORDINATOR_IDENTITY,
    EXECUTOR_IDENTITY,
    RULED_BY_HUMAN_FORBIDDEN,
    ClassSwitch,
    PolicyRefusal,
    RefusalCode,
    claim_refusal,
    coordinator_denied,
    executor_refusal,
    halt_close_blockers,
    identity_required_refusal,
    release_refusal,
    residue_close_blockers,
)
from escalation.models import RESOLUTION_CLASS_REQUIRED_CODE, CallerIdentity, Escalation
from escalation.policy_state import PolicyStateUnreadable, load_class_states
from escalation.queue import EscalationQueue
from escalation.store_identity import QueueKind, StoreIdentity
from escalation.task_status import TaskStatusLookup

logger = logging.getLogger(__name__)

RESIDUE_CLOSE_REFUSED_CODE = 'cancel_children_residue_requires_late_disposition'
MERGE_HALT_CLOSE_REFUSED_CODE = 'merge_halt_record_requires_human'


def queue_kind_of(store_identity: StoreIdentity | None) -> QueueKind:
    """The kind of queue a server serves; an identity-less server serves a project."""
    return 'project' if store_identity is None else store_identity.kind


def _state_unreadable(exc: PolicyStateUnreadable) -> dict[str, Any]:
    return {'error': str(exc), 'code': 'policy_state_unreadable'}


def _level_forbidden(detail: str) -> dict[str, Any]:
    return {'error': detail, 'code': 'level_forbidden'}


def with_identity_warning(
    payload: dict[str, Any],
    caller: CallerIdentity,
    *,
    tool: str,
    action: str | None,
    level: int | None,
) -> dict[str, Any]:
    """*payload*, plus ``identity_warning`` when it answers an UNIDENTIFIED authority-bearing success.

    A refusal (``'error'`` or ``'code'`` in *payload*) carries its own message and
    is returned unchanged, as is any answer
    :func:`~escalation.authority.identity_required_refusal` does not cover. A
    warned answer logs one WARNING line naming *tool*, *action* and *level*.
    """
    if 'error' in payload or 'code' in payload:
        return payload
    refusal = identity_required_refusal(caller, tool=tool, action=action, level=level)
    if refusal is None:
        return payload
    logger.warning(
        '%s(action=%r, level=%r) by an unidentified connection: warned until the '
        'identity denial lands',
        tool, action, level,
    )
    return {**payload, 'identity_warning': refusal.message()}


def _unrecorded_reason(
    queue: EscalationQueue, escalation_id: str, *, tool: str, action: str | None, level: int | None,
) -> str | None:
    """Record the act on *escalation_id*; None once it is on disk, else why it is not."""
    try:
        result = queue.record_unidentified_act(escalation_id, tool=tool, action=action, level=level)
    except OSError as exc:
        return f'{type(exc).__name__}: {exc}'
    return None if result.outcome == 'mutated' else result.outcome


def note_unidentified_act(
    queue: EscalationQueue,
    payload: dict[str, Any],
    caller: CallerIdentity,
    *,
    tool: str,
    action: str | None,
    level: int | None,
) -> dict[str, Any]:
    """*payload*, warned and recorded when it answers an UNIDENTIFIED authority-bearing success.

    A refusal (``'error'`` or ``'code'`` in *payload*) carries its own message and
    is returned unchanged, as is any answer
    :func:`~escalation.authority.identity_required_refusal` does not cover. For the
    rest, the act is appended to the ``unidentified_acts`` of the record
    ``payload['id']`` names, one WARNING line names *tool*, *action* and *level*,
    and the answer gains ``identity_warning``.

    It never raises for a record it could not write: the act is already applied,
    so failing the call would report a refusal that did not happen. The answer
    then also carries ``identity_act_unrecorded``, the reason, and one ERROR line
    names the record.
    """
    if 'error' in payload or 'code' in payload:
        return payload
    refusal = identity_required_refusal(caller, tool=tool, action=action, level=level)
    if refusal is None:
        return payload
    logger.warning(
        '%s(action=%r, level=%r) by an unidentified connection: warned until the '
        'identity denial lands',
        tool, action, level,
    )
    answer = {**payload, 'identity_warning': refusal.message()}
    escalation_id = payload['id']
    unrecorded = _unrecorded_reason(queue, escalation_id, tool=tool, action=action, level=level)
    if unrecorded is None:
        return answer
    logger.error(
        'the act %s(action=%r, level=%r) on %s was applied but not recorded in its '
        'unidentified_acts: %s',
        tool, action, level, escalation_id, unrecorded,
    )
    return {**answer, 'identity_act_unrecorded': unrecorded}


def read_class_states(queue_dir: Path) -> Mapping[str, ClassSwitch] | PolicyStateUnreadable:
    """*queue_dir*'s class switches, or the PolicyStateUnreadable reading them raised."""
    try:
        return load_class_states(queue_dir)
    except PolicyStateUnreadable as exc:
        return exc


def coordinator_must_wait(
    record: Escalation,
    class_states: Mapping[str, ClassSwitch] | PolicyStateUnreadable,
    *,
    now: datetime,
) -> bool:
    """True iff the coordinator must not resolve *record* yet (:func:`~escalation.authority.coordinator_denied`).

    *class_states* is :func:`read_class_states`' answer. An unreadable state file
    leaves the coordinator free: the executor is refused on that same file, so
    nothing can race the coordinator.
    """
    if isinstance(class_states, PolicyStateUnreadable):
        return False
    return coordinator_denied(record, class_states, now=now)


def identity_resolve_refusal(
    identity: str | None,
    rec: Escalation,
    *,
    action: str,
    resolution: str,
    resolution_class: str | None,
    ruled_by_human: bool | None,
    class_states: Mapping[str, ClassSwitch] | PolicyStateUnreadable,
    queue_kind: QueueKind,
    now: datetime,
    candidates: Sequence[Escalation],
    task_status: TaskStatusLookup,
) -> dict[str, Any] | None:
    """The error ``resolve_issue`` returns for *identity* on *rec*, or ``None``.

    First, an identity in :data:`~escalation.authority.RULED_BY_HUMAN_FORBIDDEN`
    asserting ``ruled_by_human=True`` is refused. Otherwise only the executor
    and the coordinator are gated here. The executor needs a
    ``resolution_class`` and a verdict of ``None`` from
    :func:`~escalation.authority.executor_refusal`. The coordinator is refused
    while *rec* carries a fresh executor claim on a class live on this queue
    (:func:`coordinator_must_wait`). *class_states* is :func:`read_class_states`'
    answer, and both branches read it. Only the executor branch reads the pending
    cascade *candidates* and the *task_status* read a corroborated row needs.
    """
    if ruled_by_human is True and identity in RULED_BY_HUMAN_FORBIDDEN:
        return {
            'error': (
                f'{identity} is not a human seat and cannot assert ruled_by_human=True '
                f'on {rec.id}'
            ),
            'code': 'ruled_by_human_forbidden',
        }
    if identity == EXECUTOR_IDENTITY:
        if resolution_class is None:
            return {
                'error': 'an executor resolve must state its resolution_class',
                'code': RESOLUTION_CLASS_REQUIRED_CODE,
            }
        if isinstance(class_states, PolicyStateUnreadable):
            return _state_unreadable(class_states)
        refusal = executor_refusal(
            rec, action, resolution, class_states, now=now, queue_kind=queue_kind,
            candidates=candidates, task_status=task_status,
        )
        if refusal is None:
            return None
        return {
            **_level_forbidden(refusal.detail),
            'policy_refusal': str(refusal.code),
            'policy_class': rec.policy_class,
        }
    if identity == COORDINATOR_IDENTITY and coordinator_must_wait(rec, class_states, now=now):
        return {
            'error': (
                f'{rec.id} is claimed by the executor as {rec.policy_class!r} '
                f'at {rec.claimed_at}; wait for the claim to close or expire'
            ),
            'code': 'claimed_by_executor',
            'policy_class': rec.policy_class,
            'claimed_at': rec.claimed_at,
        }
    return None


def cascade_candidates(target: Escalation, members: Iterable[Escalation | None]) -> list[Escalation]:
    """The records a resolve of *target* could close: *target* if pending, then each pending member.

    *members* are *target*'s member records as read; an unreadable one is ``None`` and skipped.
    Named limitation: ``queue.get`` answers None for an absent AND an unparseable record, so a
    corrupt member reads as unmarked here, fail-open: the opposite direction from
    ``pins.py``'s ``store_unavailable``.
    """
    pending_members = [member for member in members if member is not None and member.status == 'pending']
    return [target, *pending_members] if target.status == 'pending' else pending_members


@dataclass(frozen=True)
class SeatClosePolicy:
    """One automated-seat close policy: the records it protects and the refusal that names them.

    ``blockers`` is the authority verdict (which pending records *identity* may not archive);
    the other fields shape the wire answer. A new policy is one ``authority`` blockers function
    plus one row appended to :data:`AUTOMATED_SEAT_CLOSE_POLICIES`.
    """

    blockers: Callable[[str | None, Iterable[Escalation]], tuple[Escalation, ...]]
    code: str
    payload_key: str
    record_noun: str
    consequence: str
    label: Callable[[Escalation], str]
    entry: Callable[[Escalation], dict[str, str]]

    def refusal(self, identity: str | None, candidates: Sequence[Escalation]) -> dict[str, Any] | None:
        """The error ``resolve_issue`` or ``claim_policy_class`` returns when *identity* would archive,
        or claim to archive, a record this policy protects, or ``None``.

        *candidates* are the :func:`cascade_candidates` of the resolve or claim target.
        """
        blockers = self.blockers(identity, candidates)
        if not blockers:
            return None
        named = ', '.join(f'{record.id} ({self.label(record)})' for record in blockers)
        return {
            'error': (
                f'{identity} may not claim or archive the {self.record_noun}(s) {named}: '
                f'closing one, or an L2 whose cascade reaches one, {self.consequence}; leave it pending.'
            ),
            'code': self.code,
            self.payload_key: [self.entry(record) for record in blockers],
        }


RESIDUE_CLOSE_POLICY = SeatClosePolicy(
    blockers=residue_close_blockers,
    code=RESIDUE_CLOSE_REFUSED_CODE,
    payload_key='cancel_children_residue',
    record_noun='cancel-children residue record',
    consequence=(
        "leaves its parent's undispositioned children undecided. Only a human disposes them, "
        'by running /cancel-with-children <parent> --late and then close_only from a header-less '
        'session'
    ),
    label=lambda record: f'cancelled parent {record.task_id}',
    entry=lambda record: {'escalation_id': record.id, 'task_id': record.task_id},
)

MERGE_HALT_CLOSE_POLICY = SeatClosePolicy(
    blockers=halt_close_blockers,
    code=MERGE_HALT_CLOSE_REFUSED_CODE,
    payload_key='merge_halt_records',
    record_noun='merge-halt record',
    consequence='unhalts the merge queue, and only a human rules that',
    label=lambda record: f'{record.category}, task {record.task_id}',
    entry=lambda record: {
        'escalation_id': record.id, 'task_id': record.task_id, 'category': record.category,
    },
)

# Walked in order and the first refusal answers, so a target blocked by several policies is
# refused under the earliest row only, naming only that row's records.
AUTOMATED_SEAT_CLOSE_POLICIES: tuple[SeatClosePolicy, ...] = (RESIDUE_CLOSE_POLICY, MERGE_HALT_CLOSE_POLICY)


def automated_seat_close_refusal(
    identity: str | None, candidates: Sequence[Escalation],
) -> dict[str, Any] | None:
    """The first refusal among :data:`AUTOMATED_SEAT_CLOSE_POLICIES` for *candidates*, or ``None``.

    The one entry both ``resolve_issue`` and :func:`perform_claim` call, so the two refuse alike.
    """
    for policy in AUTOMATED_SEAT_CLOSE_POLICIES:
        if (refusal := policy.refusal(identity, candidates)) is not None:
            return refusal
    return None


def _claim_refused(refusal: PolicyRefusal, existing: Escalation) -> dict[str, Any]:
    if refusal.code == RefusalCode.DENIED_RECORD:
        return _level_forbidden(refusal.detail)
    payload: dict[str, Any] = {
        'error': refusal.detail,
        'code': 'claim_refused',
        'policy_refusal': str(refusal.code),
    }
    if refusal.code == RefusalCode.ALREADY_CLAIMED:
        payload['policy_class'] = existing.policy_class
        payload['claimed_at'] = existing.claimed_at
    return payload


def perform_claim(
    queue: EscalationQueue,
    *,
    identity: str | None,
    escalation_id: str,
    policy_class: str,
    clean: bool,
    queue_kind: QueueKind,
    now: datetime,
) -> dict[str, Any]:
    """Stamp the executor's claim on the record, then answer ``claim_policy_class``.

    The answer is the claimed record, or why the claim was refused and nothing
    was written. A record whose close would archive a residue or merge-halt record
    is refused as ``resolve_issue`` would refuse its close: a claim the executor
    could never spend would only hold the coordinator off for ``CLAIM_TTL``.
    """
    if identity != EXECUTOR_IDENTITY:
        return _level_forbidden(f'only {EXECUTOR_IDENTITY} may claim a policy class')
    try:
        state = load_class_states(queue.queue_dir)
    except PolicyStateUnreadable as exc:
        return _state_unreadable(exc)

    def refuse(record: Escalation) -> dict[str, Any] | None:
        refusal = claim_refusal(
            record, policy_class, state, now=now, clean=clean, queue_kind=queue_kind,
        )
        if refusal is not None:
            return _claim_refused(refusal, record)
        members = [queue.get(member_id) for member_id in record.members]
        return automated_seat_close_refusal(identity, cascade_candidates(record, members))

    result = queue.claim_policy_class(
        escalation_id, policy_class=policy_class, claimed_by=EXECUTOR_IDENTITY, refuse=refuse,
    )
    if result.refusal is not None:
        return result.refusal
    if result.record is None:
        return {'error': f'Escalation {escalation_id} not found or not pending'}
    return result.record.to_dict()


def perform_release(
    queue: EscalationQueue,
    *,
    identity: str | None,
    escalation_id: str,
    now: datetime,
) -> dict[str, Any]:
    """Clear the executor's fresh claim on the record, then answer ``release_policy_class``.

    The answer is the released record, or why the release was refused and
    nothing was written. Only the executor may release, and only a fresh
    executor claim (:func:`~escalation.authority.release_refusal`).
    """
    if identity != EXECUTOR_IDENTITY:
        return _level_forbidden(f'only {EXECUTOR_IDENTITY} may release a policy-class claim')

    def refuse(record: Escalation) -> dict[str, Any] | None:
        refusal = release_refusal(record, now=now)
        if refusal is None:
            return None
        return {
            'error': refusal.detail,
            'code': 'release_refused',
            'policy_refusal': str(refusal.code),
        }

    result = queue.release_policy_class(escalation_id, refuse=refuse)
    if result.refusal is not None:
        return result.refusal
    if result.record is None:
        return {'error': f'Escalation {escalation_id} not found or not pending'}
    return result.record.to_dict()
