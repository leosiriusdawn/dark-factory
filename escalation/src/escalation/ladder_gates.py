"""The ordered, pure refusal gates of ``resolve_issue`` and ``promote_to_l2`` over frozen inputs."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from types import MappingProxyType
from typing import Any, TypeVar

from escalation.abandon_children import AbandonDispositions
from escalation.action_effects import RESOLVE_ACTIONS, TaskEffect
from escalation.authority import ROLE_LEVEL_ALLOWLIST, ClassSwitch, l2_auto_close_class
from escalation.declared_pins import blocking_pin_declarations, format_refusal
from escalation.models import Escalation
from escalation.pins import classify_pins
from escalation.policy_gate import automated_seat_close_refusal, identity_resolve_refusal
from escalation.policy_state import PolicyStateUnreadable
from escalation.ruling_target import DEFER_HINT_DOC, defer_hint, sentinel_ruling_refusal
from escalation.store_identity import QueueKind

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


class ResolveBranch(StrEnum):
    """Which write a resolve that passes every gate makes: ``queue.park`` or ``queue.resolve``."""

    PARK = 'park'
    ARCHIVE = 'archive'


@dataclass(frozen=True)
class ResolveGateInput:
    """Everything a resolve gate reads, parsed and read once before the first gate.

    ``levels`` is the parsed ``X-Escalation-Levels`` header, or None when none was sent.
    ``class_states`` is the policy-state file as read, or the PolicyStateUnreadable it raised.
    """

    action: str
    resolution: str
    resolution_class: str | None
    ruled_by_human: bool | None
    identity: str | None
    levels: frozenset[int] | None
    rec: Escalation
    members: tuple[Escalation | None, ...]
    candidates: tuple[Escalation, ...]
    effect: TaskEffect | None
    branch: ResolveBranch
    acknowledged_pins: tuple[str, ...]
    dispositions: AbandonDispositions
    class_states: Mapping[str, ClassSwitch] | PolicyStateUnreadable
    queue_kind: QueueKind
    now: datetime


def _effective_levels(identity: str | None, levels: frozenset[int] | None) -> frozenset[int] | None:
    """The levels a connection may change; None for unrestricted (decision D7).

    A role in ROLE_LEVEL_ALLOWLIST is authoritative and a header only narrows it. Any other
    connection gets its header's levels, and a header-less one is never default-denied.
    """
    role_ceiling = ROLE_LEVEL_ALLOWLIST.get(identity) if identity is not None else None
    if role_ceiling is None:
        return levels
    return role_ceiling & levels if levels is not None else role_ceiling


def capability_ceiling(ctx: ResolveGateInput) -> Refusal | None:
    """Refuse a connection whose level ceiling excludes the record, bar the task-2630 L2 carve-out.

    The carve-out (``authority.py::l2_auto_close_class``) is asked only when the ceiling denies.
    """
    effective = _effective_levels(ctx.identity, ctx.levels)
    rec = ctx.rec
    if effective is None or rec.level in effective:
        return None
    if l2_auto_close_class(
        identity=ctx.identity, level=rec.level, action=ctx.action,
        category=rec.category, agent_role=rec.agent_role, resolution=ctx.resolution,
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


def park_on_info(ctx: ResolveGateInput) -> Refusal | None:
    """Refuse parking a record that never pins its task.

    Whether it pins is the pin chain's answer (``pins.py::classify_pins``), whose
    non-pinning class is the info record (link 1). A park could not hold that record's
    task (task 6578). The chain is asked with no live claimant, because the park's
    teardown kills the run before the stranded-blocked sweep looks.
    """
    rec = ctx.rec
    if ctx.branch is not ResolveBranch.PARK:
        return None
    if not classify_pins(rec.task_id, [rec], live_claimant=False).non_pinning:
        return None
    return Refusal(gate='park_on_info', code='park_on_info', facts={
        'error': (
            f'refusing to park info-severity escalation {rec.id} (task '
            f'{rec.task_id}): an info record never pins its task (pins.py '
            'link 1), so the park could not hold it and the stranded-blocked '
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


def declared_pin(ctx: ResolveGateInput) -> Refusal | None:
    """Refuse archiving a pending candidate whose pin is declared and not acknowledged (task 4377)."""
    if ctx.branch is not ResolveBranch.ARCHIVE:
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
    if ctx.branch is not ResolveBranch.ARCHIVE:
        return None
    refusal = automated_seat_close_refusal(ctx.identity, ctx.candidates)
    return None if refusal is None else Refusal.from_response('automated_seat_close', refusal)


RESOLVE_GATES: tuple[Gate[ResolveGateInput], ...] = (
    capability_ceiling,
    identity_policy,
    table_b,
    sentinel_subject,
    park_on_info,
    declared_pin,
    automated_seat_close,
)
