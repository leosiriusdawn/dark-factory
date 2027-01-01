"""An operator's request about one remote attempt as plain text and numbers, and the typed request it stands for.

The MCP tools ``recover_agent_attempt`` and ``abandon_agent_attempt`` take
these arguments, and ``agent_recovery_control.py`` sends them. So both ways of
the translation are here.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from enum import StrEnum
from typing import Final, TypeVar

from orchestrator.agent_attempt_state import EffectOutcome, Termination, TerminationKind
from orchestrator.agent_protocol import RequestRef
from orchestrator.agent_recovery import AbandonOrder

__all__ = ['MALFORMED_REQUEST', 'MalformedRequest', 'abandon_arguments', 'abandon_order', 'filled', 'request_ref']

MALFORMED_REQUEST: Final = 'malformed_request'
"""The code of an answer that refuses an argument."""

_E = TypeVar('_E', bound=StrEnum)


class MalformedRequest(ValueError):
    """An argument cannot be used; the message names it."""


def request_ref(request_id: str, generation: int) -> RequestRef:
    try:
        request = uuid.UUID(request_id)
    except ValueError:
        raise MalformedRequest(f'request_id {request_id!r} is not a full request id') from None
    if generation < 1:
        raise MalformedRequest(f'generation must be at least 1, got {generation}')
    return RequestRef(request_id=request, generation=generation)


def filled(name: str, text: str) -> str:
    """*text*, which argument *name* may not leave blank."""
    if not text.strip():
        raise MalformedRequest(f'{name} must not be blank')
    return text


def abandon_order(
    *, operator: str, reason: str, loss: str, termination_kind: str | None, termination_evidence: str | None,
    effects: Mapping[str, str], discard_copy: bool,
) -> AbandonOrder:
    return AbandonOrder(
        operator=filled('operator', operator), reason=filled('reason', reason), loss=filled('loss', loss),
        termination=_termination(termination_kind, termination_evidence),
        effects={
            call_id: _member(f'effects[{call_id}]', outcome, EffectOutcome) for call_id, outcome in effects.items()},
        discard_copy=discard_copy)


def abandon_arguments(order: AbandonOrder) -> dict[str, object]:
    """The arguments ``abandon_order`` reads *order* back from."""
    proof = order.termination
    return {
        'operator': order.operator, 'reason': order.reason, 'loss': order.loss,
        'termination_kind': proof and proof.kind.value, 'termination_evidence': proof and proof.evidence,
        'effects': {call_id: outcome.value for call_id, outcome in order.effects.items()},
        'discard_copy': order.discard_copy,
    }


def _termination(kind: str | None, evidence: str | None) -> Termination | None:
    if kind is None and evidence is None:
        return None
    if kind is None:
        raise MalformedRequest('termination_kind is missing, and termination_evidence says nothing without it')
    parsed = _member('termination_kind', kind, TerminationKind)
    if evidence is None or not evidence.strip():
        raise MalformedRequest(f'termination_evidence is missing for termination_kind {parsed}')
    return Termination(kind=parsed, evidence=evidence)


def _member(name: str, value: str, kind: type[_E]) -> _E:
    try:
        return kind(value)
    except ValueError:
        raise MalformedRequest(f'{name} is {value!r}, and must be one of {[member.value for member in kind]}') from None
