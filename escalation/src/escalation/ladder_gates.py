"""The ordered, pure refusal gates of ``resolve_issue`` and ``promote_to_l2`` over frozen inputs."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, TypeVar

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
