"""The routing-rejection vocabulary as values: which layer refused which model, and why.

Contract: plans/review-all-s25-scripts-instruments-prd.md C4 (this leaf), D7 (the structured
values travel on the ``routing_decision`` event only) and D8 (``parse_legacy`` is the one string
decoder, for rows written before the values existed).
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Final, TypeVar

__all__ = [
    'MODEL_REJECTIONS',
    'RejectionLayer',
    'RejectionReason',
    'RouteRejection',
]

_SEPARATOR = ':'

_E = TypeVar('_E', bound=StrEnum)


class RejectionLayer(StrEnum):
    CONFIG = 'config'
    POLICY_RULE = 'policy_rule'
    METADATA_OVERRIDE = 'metadata_override'


class RejectionReason(StrEnum):
    NOT_IN_ALLOWLIST = 'model-not-in-allowlist'
    CEILING_EXHAUSTED = 'model-ceiling-exhausted'
    CEILING_UNEVALUATED = 'model-ceiling-unevaluated'
    CAPACITY_EXHAUSTED = 'model-capacity-exhausted'
    NOT_IN_LADDER = 'model-not-in-ladder'


#: The reasons a formed candidate model was refused for. A ladder miss forms no candidate.
MODEL_REJECTIONS: Final[frozenset[RejectionReason]] = frozenset(
    reason for reason in RejectionReason if reason is not RejectionReason.NOT_IN_LADDER
)


@dataclass(frozen=True)
class RouteRejection:
    layer: RejectionLayer
    reason: RejectionReason
    model: str | None

    def __post_init__(self) -> None:
        if not isinstance(self.layer, RejectionLayer):
            raise ValueError(f'layer must be a RejectionLayer member; got {self.layer!r}')
        if not isinstance(self.reason, RejectionReason):
            raise ValueError(f'reason must be a RejectionReason member; got {self.reason!r}')
        if self.model is not None and not (isinstance(self.model, str) and self.model):
            raise ValueError(f'model must be None or a non-empty str; got {self.model!r}')
        if self.reason is RejectionReason.NOT_IN_LADDER and self.model is not None:
            raise ValueError(
                f'a {self.reason.value} rejection forms no candidate, so it names no model; '
                f'got model={self.model!r}'
            )

    def render(self) -> str:
        """The ``'<layer>:<reason>'`` spelling the metadata mirror and pre-λ rows carry."""
        return f'{self.layer.value}{_SEPARATOR}{self.reason.value}'

    def to_dict(self) -> dict[str, str | None]:
        return {'layer': self.layer.value, 'reason': self.reason.value, 'model': self.model}

    @classmethod
    def from_dict(cls, d: Mapping[str, object]) -> RouteRejection:
        """Decode :meth:`to_dict`'s output; any malformed field raises ValueError naming it."""
        layer = _member(RejectionLayer, 'layer', d)
        reason = _member(RejectionReason, 'reason', d)
        if 'model' not in d:
            raise ValueError(f"routing rejection has no 'model' key: {dict(d)!r}")
        model = d['model']
        if model is not None and not isinstance(model, str):
            raise ValueError(f'routing rejection model must be None or a str; got {model!r}')
        return cls(layer, reason, model)

    @classmethod
    def parse_legacy(cls, entry: str) -> RouteRejection | None:
        """Decode a rendered ``'<layer>:<reason>'`` entry; the model is unknown, so None.

        Returns None for anything :meth:`render` cannot have produced.
        """
        layer_text, separator, reason_text = entry.partition(_SEPARATOR)
        if not separator:
            return None
        try:
            return cls(RejectionLayer(layer_text), RejectionReason(reason_text), None)
        except ValueError:
            return None


def _member(enum: type[_E], field: str, d: Mapping[str, object]) -> _E:
    if field not in d:
        raise ValueError(f'routing rejection has no {field!r} key: {dict(d)!r}')
    value = d[field]
    try:
        return enum(value)
    except ValueError:
        raise ValueError(
            f'routing rejection {field} {value!r} is not a {enum.__name__} member'
        ) from None
