"""The escalation server's wire answers to the policy table's verdicts.

Task 8422, ``plans/decision-stream-prd.md`` §5.2. ``escalation.authority``
decides whether the executor may act on or claim a record, and whether the
coordinator must wait for an executor claim. This module reads the queue's
class switches (``escalation.policy_state``), asks those questions, and shapes
each answer as the dict ``resolve_issue`` or ``claim_policy_class`` returns,
the residue verdict of :func:`~escalation.authority.residue_close_blockers` (task
12940) and the merge-halt verdict of :func:`~escalation.authority.halt_close_blockers`
(task 14655) included, both through :func:`automated_seat_close_refusal`.
:func:`perform_claim` is the one function here that writes: it stamps the
claim through ``EscalationQueue.claim_policy_class``. The rest read the state
file at most.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

from escalation.authority import (
    COORDINATOR_IDENTITY,
    EXECUTOR_IDENTITY,
    RULED_BY_HUMAN_FORBIDDEN,
    PolicyRefusal,
    RefusalCode,
    claim_refusal,
    coordinator_denied,
    executor_refusal,
    halt_close_blockers,
    residue_close_blockers,
)
from escalation.models import RESOLUTION_CLASS_REQUIRED_CODE, Escalation
from escalation.policy_state import PolicyStateUnreadable, load_class_states
from escalation.queue import EscalationQueue
from escalation.store_identity import QueueKind, StoreIdentity

RESIDUE_CLOSE_REFUSED_CODE = 'cancel_children_residue_requires_late_disposition'
MERGE_HALT_CLOSE_REFUSED_CODE = 'merge_halt_record_requires_human'


def queue_kind_of(store_identity: StoreIdentity | None) -> QueueKind:
    """The kind of queue a server serves; an identity-less server serves a project."""
    return 'project' if store_identity is None else store_identity.kind


def _state_unreadable(exc: PolicyStateUnreadable) -> dict[str, Any]:
    return {'error': str(exc), 'code': 'policy_state_unreadable'}


def _level_forbidden(detail: str) -> dict[str, Any]:
    return {'error': detail, 'code': 'level_forbidden'}


def identity_resolve_refusal(
    identity: str | None,
    rec: Escalation,
    *,
    action: str,
    resolution: str,
    resolution_class: str | None,
    ruled_by_human: bool | None,
    queue_dir: Path,
    queue_kind: QueueKind,
    now: datetime,
) -> dict[str, Any] | None:
    """The error ``resolve_issue`` returns for *identity* on *rec*, or ``None``.

    First, an identity in :data:`~escalation.authority.RULED_BY_HUMAN_FORBIDDEN`
    asserting ``ruled_by_human=True`` is refused. Otherwise only the executor
    and the coordinator are gated here. The executor needs a
    ``resolution_class`` and a verdict of ``None`` from
    :func:`~escalation.authority.executor_refusal`. The coordinator is refused
    while *rec* carries a fresh executor claim.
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
        try:
            state = load_class_states(queue_dir)
        except PolicyStateUnreadable as exc:
            return _state_unreadable(exc)
        refusal = executor_refusal(
            rec, action, resolution, state, now=now, queue_kind=queue_kind,
        )
        if refusal is None:
            return None
        return {
            **_level_forbidden(refusal.detail),
            'policy_refusal': str(refusal.code),
            'policy_class': rec.policy_class,
        }
    if identity == COORDINATOR_IDENTITY and coordinator_denied(rec, now):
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
    """
    pending_members = [member for member in members if member is not None and member.status == 'pending']
    return [target, *pending_members] if target.status == 'pending' else pending_members


def residue_close_refusal(identity: str | None, candidates: Sequence[Escalation]) -> dict[str, Any] | None:
    """The error ``resolve_issue`` or ``claim_policy_class`` returns when *identity* would archive,
    or claim to archive, a residue record, or ``None``.

    *candidates* are the :func:`cascade_candidates` of the resolve or claim target.
    """
    blockers = residue_close_blockers(identity, candidates)
    if not blockers:
        return None
    named = ', '.join(f'{record.id} (cancelled parent {record.task_id})' for record in blockers)
    return {
        'error': (
            f'{identity} may not claim or archive the cancel-children residue record(s) {named}: '
            'closing one, or an L2 whose cascade reaches one, leaves its parent\'s '
            'undispositioned children undecided. Only a human disposes them, by running '
            '/cancel-with-children <parent> --late and then close_only from a header-less '
            'session; leave it pending.'
        ),
        'code': RESIDUE_CLOSE_REFUSED_CODE,
        'cancel_children_residue': [
            {'escalation_id': record.id, 'task_id': record.task_id} for record in blockers
        ],
    }


def halt_close_refusal(identity: str | None, candidates: Sequence[Escalation]) -> dict[str, Any] | None:
    """The error ``resolve_issue`` or ``claim_policy_class`` returns when *identity* would archive,
    or claim to archive, a merge-halt record, or ``None``.

    *candidates* are the :func:`cascade_candidates` of the resolve or claim target.
    """
    blockers = halt_close_blockers(identity, candidates)
    if not blockers:
        return None
    named = ', '.join(f'{record.id} ({record.category}, task {record.task_id})' for record in blockers)
    return {
        'error': (
            f'{identity} may not claim or archive the merge-halt record(s) {named}: '
            'closing one, or an L2 whose cascade reaches one, unhalts the merge queue, '
            'and only a human rules that; leave it pending.'
        ),
        'code': MERGE_HALT_CLOSE_REFUSED_CODE,
        'merge_halt_records': [
            {'escalation_id': record.id, 'task_id': record.task_id, 'category': record.category}
            for record in blockers
        ],
    }


def automated_seat_close_refusal(
    identity: str | None, candidates: Sequence[Escalation],
) -> dict[str, Any] | None:
    """The first automated-seat close refusal for *candidates*: residue, then merge-halt, or ``None``.

    The one entry both ``resolve_issue`` and :func:`perform_claim` call, so the two refuse alike.
    """
    if (residue := residue_close_refusal(identity, candidates)) is not None:
        return residue
    return halt_close_refusal(identity, candidates)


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
