"""The ordered refusal gates of ``resolve_issue`` and ``promote_to_l2`` over frozen inputs.

The gates are pure over those inputs bar one read port: ``ResolveGateInput.task_status``,
the blocking task-store read a corroborated policy row calls (task 9765).
"""

from __future__ import annotations

import dataclasses
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType
from typing import Any, TypeVar

from shared.eval_lane import eval_lane_provenance

from escalation.abandon_children import AbandonDispositions
from escalation.action_effects import (
    DISMISSING_ACTIONS,
    RESOLVE_ACTIONS,
    ActionPrecondition,
    RecordDisposition,
    TaskEffect,
)
from escalation.authority import (
    PROMOTE_ALLOWED,
    ClassSwitch,
    effective_levels,
    l2_auto_close_class,
)
from escalation.declared_pins import blocking_pin_declarations, format_refusal
from escalation.models import (
    INVALID_DUPLICATE_OF_CODE,
    PROMOTED_LEVEL,
    CallerIdentity,
    Escalation,
    duplicate_of_conflict,
    duplicate_of_survivor_conflict,
)
from escalation.pins import classify_pins
from escalation.policy_gate import (
    automated_seat_close_refusal,
    cascade_candidates,
    identity_resolve_refusal,
)
from escalation.policy_state import PolicyStateUnreadable
from escalation.ruling_target import DEFER_HINT_DOC, defer_hint, sentinel_ruling_refusal
from escalation.store_identity import QueueKind
from escalation.task_status import TaskStatusLookup

_RESERVED_FACT_KEYS = frozenset({'code', 'gate'})


def _require_refusal_shape(gate: str, code: str, facts: Mapping[str, Any]) -> None:
    if not gate or not code:
        raise ValueError(
            f'Refusal needs a non-empty gate and code; got gate={gate!r}, code={code!r}'
        )
    reserved = sorted(_RESERVED_FACT_KEYS & set(facts))
    if reserved:
        raise ValueError(
            f'Refusal facts must not carry the reserved keys {reserved!r} '
            f'(gate={gate!r}, code={code!r}): response() adds them'
        )


@dataclass(frozen=True)
class Refusal:
    """One gate's refusal: the refusing *gate*, its wire *code*, and every other payload key."""

    gate: str
    code: str
    facts: Mapping[str, Any]

    def __post_init__(self) -> None:
        _require_refusal_shape(self.gate, self.code, self.facts)
        object.__setattr__(self, 'facts', MappingProxyType(dict(self.facts)))

    def response(self) -> dict[str, Any]:
        """The tool's wire answer: the facts plus ``code`` and ``gate``."""
        return {**self.facts, 'code': self.code, 'gate': self.gate}

    @classmethod
    def from_response(cls, gate: str, payload: Mapping[str, Any]) -> Refusal:
        """Adapt a dict-returning refusal helper's wire *payload* into *gate*'s Refusal."""
        if 'code' not in payload:
            raise ValueError(f'gate {gate!r} answered a refusal payload with no code: {dict(payload)!r}')
        facts = {key: value for key, value in payload.items() if key != 'code'}
        return cls(gate=gate, code=payload['code'], facts=facts)


_In = TypeVar('_In')

Gate = Callable[[_In], Refusal | None]


def first_refusal(gates: Sequence[Gate[_In]], ctx: _In) -> Refusal | None:
    """The first refusal *gates* answer for *ctx*, asked in order; None when every gate admits."""
    for gate in gates:
        if (refusal := gate(ctx)) is not None:
            return refusal
    return None


# ---------------------------------------------------------------------------
# resolve_issue
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ResolveGateInput:
    """The parsed resolve, read once before the first gate and shared by the gates and the effect.

    ``members`` (the raw member reads, None entries included) and ``dispositions`` are
    effect-only: no gate reads them; the archive effect does (the abandon pre-flight and
    ``queue.resolve``'s children). The gates judge ``candidates`` instead.

    ``caller`` is the call's one parse of its capability headers (identity, levels, channel);
    :attr:`identity` is its asserted identity.
    ``class_states`` is the policy-state file as read, or the PolicyStateUnreadable it raised.
    :attr:`record_disposition` is the row's record column, so the write a resolve makes is
    read from ``effect`` and never from the action name.
    ``survivor`` is the record ``duplicate_of`` names, as read from either tier; None when
    no duplicate_of was given or it names no record.
    ``task_status`` is the blocking task-store read the corroborated policy rows call
    (``authority.py::corroboration_refusal``); it raises when the store cannot answer.
    """

    action: str
    resolution: str
    resolution_class: str | None
    ruled_by_human: bool | None
    caller: CallerIdentity
    rec: Escalation
    members: tuple[Escalation | None, ...]
    candidates: tuple[Escalation, ...]
    effect: TaskEffect | None
    acknowledged_pins: tuple[str, ...]
    dispositions: AbandonDispositions
    class_states: Mapping[str, ClassSwitch] | PolicyStateUnreadable
    queue_kind: QueueKind
    now: datetime
    duplicate_of: str | None
    survivor: Escalation | None
    task_status: TaskStatusLookup

    @property
    def identity(self) -> str | None:
        """The caller's asserted identity, None when it sent none."""
        return self.caller.identity

    @property
    def record_disposition(self) -> RecordDisposition | None:
        """Where the row leaves the record; None for an action Table B has no row for."""
        return None if self.effect is None else self.effect.record_disposition

    @property
    def archives(self) -> bool:
        """Whether the row archives the record; False for an action Table B has no row for."""
        return self.record_disposition is not None and self.record_disposition.archives


def capability_ceiling(ctx: ResolveGateInput) -> Refusal | None:
    """Refuse a connection whose level ceiling excludes the record, bar the task-2630 L2 carve-out.

    The carve-out (``authority.py::l2_auto_close_class``) is asked only when the ceiling denies.
    """
    effective = effective_levels(ctx.caller)
    rec = ctx.rec
    if effective is None or rec.level in effective:
        return None
    if l2_auto_close_class(
        identity=ctx.identity, action=ctx.action, record=rec, candidates=ctx.candidates,
        resolution=ctx.resolution, task_status=ctx.task_status,
    ) is not None:
        return None
    return Refusal(
        gate='capability_ceiling', code='level_forbidden',
        facts={'error': f'connection not permitted to change level-{rec.level} escalations'},
    )


def identity_policy(ctx: ResolveGateInput) -> Refusal | None:
    """Refuse what the caller's identity may not do here (``policy_gate.py::identity_resolve_refusal``)."""
    refusal = identity_resolve_refusal(
        ctx.identity, ctx.rec, action=ctx.action, resolution=ctx.resolution,
        resolution_class=ctx.resolution_class, ruled_by_human=ctx.ruled_by_human,
        class_states=ctx.class_states, queue_kind=ctx.queue_kind, now=ctx.now,
        candidates=ctx.candidates, task_status=ctx.task_status,
    )
    return None if refusal is None else Refusal.from_response('identity_policy', refusal)


def table_b(ctx: ResolveGateInput) -> Refusal | None:
    """Refuse an action Table B has no TaskEffect for (``action_effects.py::effect_for``)."""
    if ctx.effect is not None:
        return None
    rec = ctx.rec
    expected = [str(action) for action in RESOLVE_ACTIONS]
    return Refusal(
        gate='table_b', code='illegal_transition',
        facts={'error': (
            f'illegal resolution: no TaskEffect for (action={ctx.action!r}, '
            f'level={rec.level}, category={rec.category!r}); expected '
            f'action in {expected}'
        )},
    )


def sentinel_subject(ctx: ResolveGateInput) -> Refusal | None:
    """Refuse a teardown some acting record cannot carry to a store task (task 14098)."""
    if ctx.effect is None:
        return None
    refusal = sentinel_ruling_refusal(
        action=ctx.action, disposition=ctx.effect.workflow_disposition, head=ctx.rec,
        candidates=ctx.candidates,
    )
    return None if refusal is None else Refusal.from_response('sentinel_subject', refusal)


@dataclass(frozen=True)
class UnmetPrecondition:
    """What a precondition check found: the wire *code* and its facts.

    ``action_preconditions`` turns it into its own Refusal, adding the precondition and
    the action, so a check never names the gate that asks it.
    """

    code: str
    facts: Mapping[str, Any]

    def __post_init__(self) -> None:
        object.__setattr__(self, 'facts', MappingProxyType(dict(self.facts)))


PreconditionCheck = Callable[[ResolveGateInput], UnmetPrecondition | None]


def _not_info_severity(ctx: ResolveGateInput) -> UnmetPrecondition | None:
    """Find the action on a record that never pins its task.

    Whether it pins is the pin chain's answer (``pins.py::classify_pins``), whose
    non-pinning class is the info record (link 1). A row that keeps the record open to
    hold its task could not hold that record's task (task 6578). The chain is asked with
    no live claimant, because the park's teardown kills the run before the
    stranded-blocked sweep looks.
    """
    rec = ctx.rec
    if not classify_pins(rec.task_id, [rec], live_claimant=False).non_pinning:
        return None
    return UnmetPrecondition(code='park_on_info', facts={
        'error': (
            f'refusing to {ctx.action} info-severity escalation {rec.id} (task '
            f'{rec.task_id}): an info record never pins its task (pins.py '
            f'link 1), so the {ctx.action} could not hold it and the stranded-blocked '
            'sweep would re-pend it'
        ),
        'hint': (
            f'to hold task {rec.task_id}, defer it on fused-memory: '
            f'{defer_hint(rec.task_id, rec.id)} -- see {DEFER_HINT_DOC}. Otherwise leave '
            f"{rec.id} pending, or close it with action='close_only'."
        ),
        'escalation_id': rec.id,
        'task_id': rec.task_id,
    })


# The check behind each ActionPrecondition a Table B row may declare; a test pins totality.
PRECONDITION_CHECKS: Mapping[ActionPrecondition, PreconditionCheck] = MappingProxyType({
    ActionPrecondition.NOT_INFO_SEVERITY: _not_info_severity,
})


def action_preconditions(ctx: ResolveGateInput) -> Refusal | None:
    """Refuse an action whose row declares a precondition the record does not meet.

    A new action's legality is its row's ``preconditions``, never its name. They are
    checked in ``ActionPrecondition`` declaration order, so which refusal answers does not
    depend on frozenset hash order.
    """
    if ctx.effect is None:
        return None
    for precondition in ActionPrecondition:
        if precondition not in ctx.effect.preconditions:
            continue
        if (unmet := PRECONDITION_CHECKS[precondition](ctx)) is not None:
            return Refusal(gate='action_preconditions', code=unmet.code, facts={
                **unmet.facts, 'precondition': str(precondition), 'action': ctx.action,
            })
    return None


def duplicate_of_survivor(ctx: ResolveGateInput) -> Refusal | None:
    """Refuse a ``duplicate_of`` the row cannot carry, or one no survivor answers to (S2 PRD C5).

    Both rules are the ones ``EscalationQueue.resolve`` enforces too: only a dismissing
    row names a survivor (``models.py::duplicate_of_conflict``), and the survivor, of
    any status, is judged by its own id (``models.py::duplicate_of_survivor_conflict``),
    so an alias of a record, or of the record itself, is refused.
    """
    if ctx.duplicate_of is None or ctx.effect is None:
        return None
    rec = ctx.rec
    disposition = ctx.effect.record_disposition
    if (conflict := duplicate_of_conflict(rec.id, ctx.duplicate_of, dismiss=disposition.dismisses)) is not None:
        error = conflict if disposition.dismisses else (
            f'{conflict}; action {ctx.action!r} leaves the record {disposition}, and only '
            f"{' or '.join(DISMISSING_ACTIONS)} dismiss it"
        )
    elif (conflict := duplicate_of_survivor_conflict(rec.id, ctx.duplicate_of, ctx.survivor)) is not None:
        error = conflict
    else:
        return None
    return Refusal(gate='duplicate_of_survivor', code=INVALID_DUPLICATE_OF_CODE, facts={
        'error': error,
        'escalation_id': rec.id,
        'duplicate_of': ctx.duplicate_of,
        'action': ctx.action,
    })


def declared_pin(ctx: ResolveGateInput) -> Refusal | None:
    """Refuse archiving a pending candidate whose pin is declared and not acknowledged (task 4377)."""
    if not ctx.archives:
        return None
    blocked = blocking_pin_declarations(ctx.candidates, acknowledged=ctx.acknowledged_pins)
    if not blocked:
        return None
    return Refusal(gate='declared_pin', code='declared_pin_refused', facts={
        'error': format_refusal(blocked),
        'declared_pins': [
            {
                'escalation_id': d.escalation_id,
                'declared_by': list(d.declared_by),
                'reason': d.reason,
            }
            for d in blocked
        ],
    })


def automated_seat_close(ctx: ResolveGateInput) -> Refusal | None:
    """Refuse an automated seat archiving a record only a human may close (``policy_gate.py::AUTOMATED_SEAT_CLOSE_POLICIES``)."""
    if not ctx.archives:
        return None
    refusal = automated_seat_close_refusal(ctx.identity, ctx.candidates)
    return None if refusal is None else Refusal.from_response('automated_seat_close', refusal)


RESOLVE_GATES: tuple[Gate[ResolveGateInput], ...] = (
    capability_ceiling,
    identity_policy,
    table_b,
    sentinel_subject,
    action_preconditions,
    duplicate_of_survivor,
    declared_pin,
    automated_seat_close,
)


class RefusedUnderLock(Exception):
    """A gate refused the record as re-read under its lock, inside ``EscalationQueue.resolve`` (task 8477).

    Raised by the guard ``resolve_issue`` hands ``queue.resolve``, which writes nothing
    and propagates it; ``refusal`` is answered as a snapshot refusal is.
    """

    def __init__(self, refusal: Refusal) -> None:
        super().__init__(f'{refusal.gate} refused under the lock: {refusal.code}')
        self.refusal = refusal


def rejudged(
    ctx: ResolveGateInput,
    fresh: Escalation,
    *,
    members: tuple[Escalation | None, ...],
    class_states: Mapping[str, ClassSwitch] | PolicyStateUnreadable,
    now: datetime,
    task_status: TaskStatusLookup,
) -> ResolveGateInput:
    """*ctx* re-based on *fresh*, the record as re-read under its lock (task 8477).

    *members* are the caller's reads of *fresh*'s members, not the snapshot's:
    ``queue.resolve`` cascades over the re-read record's members, so a member folded
    in after the snapshot is judged too. The cascade candidates are recomputed from
    them; the class states, clock and task-status read are also the caller's fresh ones.
    """
    return dataclasses.replace(
        ctx, rec=fresh, members=members, candidates=tuple(cascade_candidates(fresh, members)),
        class_states=class_states, now=now, task_status=task_status,
    )


# ---------------------------------------------------------------------------
# promote_to_l2
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class PromoteCaller:
    """What the caller gates judge: who calls, and the task id it would mint the L2 under."""

    caller: CallerIdentity
    task_id: str

    @property
    def identity(self) -> str | None:
        """The caller's asserted identity, None when it sent none."""
        return self.caller.identity


@dataclass(frozen=True)
class PromoteGateInput:
    """The promote's one off-loop read, over the JOINING members only.

    ``joining`` maps each member id no other pending L2 holds to its record (None when it
    does not resolve); ``claimed`` maps each held id to the other pending L2s holding it.
    Every mapping is frozen with its values, as ResolveGateInput's tuples are:
    :meth:`claimed_json` is the wire shape.
    ``derived_severity`` is None when a severity was given or the members say nothing.
    ``fold_target`` is the pending L2 with this root cause, or None on the create path.
    """

    task_id: str
    explicit_severity: str | None
    derived_severity: str | None
    joining: Mapping[str, Escalation | None]
    claimed: Mapping[str, tuple[str, ...]]
    usable_ids: tuple[str, ...]
    unusable_ids: tuple[str, ...]
    sentinel_task_ids: frozenset[str]
    eval_lane_members: Mapping[str, str]
    fold_target: str | None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'joining', MappingProxyType(dict(self.joining)))
        object.__setattr__(self, 'claimed', MappingProxyType(
            {member_id: tuple(parents) for member_id, parents in self.claimed.items()},
        ))
        object.__setattr__(self, 'eval_lane_members', MappingProxyType(dict(self.eval_lane_members)))

    def claimed_json(self) -> dict[str, list[str]]:
        """``claimed`` as the wire answers it: each held id to a fresh list of its other L2s."""
        return {member_id: list(parents) for member_id, parents in self.claimed.items()}


def _eval_lane_contained(gate: str, subject: str) -> Refusal:
    """The refusal for an eval-lane *subject*: nothing is minted."""
    return Refusal(gate=gate, code='eval_lane_contained', facts={'error': (
        f'{subject}; eval-lane escalations are contained to the eval harness '
        'and never promoted to the human L2 queue. Close the eval-lane L1(s) '
        "with resolve_issue(action='close_only', resolution_class='benign') "
        'and re-promote only the production members, if any, under a '
        'production task_id.'
    )})


def promote_identity(promote: PromoteCaller) -> Refusal | None:
    """Authorise a promote by identity first, then by the levels ceiling of an unidentified caller.

    An asserted identity is admitted when it is in ``authority.PROMOTE_ALLOWED`` and refused
    otherwise, whatever its levels (the auto-watcher's {0,1} ceiling is not asked). With no
    identity, a levels header whose ceiling lacks level 2 is refused. A header-less caller is
    admitted, and warned and stamped unidentified by the server (S2 ε) until ο refuses it.
    """
    if promote.identity is not None:
        if promote.identity in PROMOTE_ALLOWED:
            return None
        return Refusal(gate='promote_identity', code='level_forbidden', facts={
            'error': f'identity {promote.identity!r} is not permitted to mint L2 escalations',
        })
    ceiling = effective_levels(promote.caller)
    if ceiling is not None and PROMOTED_LEVEL not in ceiling:
        return Refusal(gate='promote_identity', code='level_forbidden', facts={
            'error': f'connection not permitted to mint level-{PROMOTED_LEVEL} escalations',
        })
    return None


def eval_lane_task(promote: PromoteCaller) -> Refusal | None:
    """Refuse a promote under an eval-lane task id."""
    reason = eval_lane_provenance(promote.task_id)
    if reason is None:
        return None
    return _eval_lane_contained(
        'eval_lane_task', f'task_id {promote.task_id!r} is an eval-lane artifact ({reason})',
    )


def already_clustered(ctx: PromoteGateInput) -> Refusal | None:
    """Refuse a promote none of whose members may join: each is in another pending L2 (task 3587)."""
    if ctx.joining:
        return None
    return Refusal(gate='already_clustered', code='members_already_clustered', facts={
        'status': 'refused',
        'claimed': ctx.claimed_json(),
        'next_action': 'amend or fold into the named parent instead',
    })


def eval_lane_members(ctx: PromoteGateInput) -> Refusal | None:
    """Refuse a cluster carrying an eval-lane member, judged from the member's own record."""
    if not ctx.eval_lane_members:
        return None
    named = ', '.join(
        f'{member_id} ({reason})' for member_id, reason in ctx.eval_lane_members.items()
    )
    return _eval_lane_contained('eval_lane_members', f'member(s) {named} are eval-lane artifacts')


def info_only(ctx: PromoteGateInput) -> Refusal | None:
    """Refuse a cluster that derives ``'info'``: it never enters L2 by default (info-l0 router D4).

    ``members`` names only the records the derivation used, each safe to close at L1; an
    explicit severity bypasses the gate.
    """
    if ctx.explicit_severity is not None or ctx.derived_severity != 'info':
        return None
    return Refusal(gate='info_only', code='info_only_cluster', facts={
        'status': 'refused',
        'members': list(ctx.usable_ids),
        'unusable': list(ctx.unusable_ids),
        'derived_severity': 'info',
        'next_action': (
            "close the listed info members at L1 (resolve_issue action='close_only'), "
            'or, if your analysis finds the cluster collectively blocking, re-issue '
            'promote_to_l2 with an explicit severity'
        ),
    })


def sentinel_task_id(ctx: PromoteGateInput) -> Refusal | None:
    """Refuse minting an all-sentinel cluster under a task id not its own (task 4541).

    A fold keeps the existing L2's own task id, so the gate abstains while ``fold_target`` is set.
    """
    if ctx.fold_target is not None or not ctx.sentinel_task_ids:
        return None
    if ctx.task_id in ctx.sentinel_task_ids:
        return None
    required = sorted(ctx.sentinel_task_ids)
    joining_ids = list(ctx.joining)
    return Refusal(gate='sentinel_task_id', code='sentinel_task_id_required', facts={
        'error': (
            f'every resolvable member of {joining_ids} is a sentinel-class '
            f'record, so the L2 must be minted under one of their own task '
            f'ids {required}, not {ctx.task_id!r}: an L2 minted under the real '
            'task id is read by every veto predicate on that task, so the '
            'alarm about a hold would become part of the hold. Re-issue '
            'with task_id set to one of required_task_ids.'
        ),
        'required_task_ids': required,
    })


PROMOTE_CALLER_GATES: tuple[Gate[PromoteCaller], ...] = (promote_identity, eval_lane_task)

PROMOTE_GATES: tuple[Gate[PromoteGateInput], ...] = (
    already_clustered,
    eval_lane_members,
    info_only,
    sentinel_task_id,
)
