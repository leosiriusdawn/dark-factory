"""``metadata.rider_ledger`` and the rider records fused-memory and the orchestrator both parse.

Contract: plans/followup-riders-prd.md §4.4 and §3 decisions 7 and 11. ``rider_ledger`` sits on a
held task and counts the hosts it was offered to and the declines it drew. It is machine-written
only, by fused-memory/src/fused_memory/middleware/rider_carry.py. ``RiderMode`` names the three
rollout modes, of which task 8438 delivers ``observe`` only.

This module is also the one home of that writer's wire vocabulary, request and reply, so both
sides import it: ``OfferedRider`` is one entry of the offer list the orchestrator sends, and
``RiderApplyResult`` (its ``RiderOutcome`` entries, their ``RiderApplied`` and ``RiderSkip``
values) is the reply rider_carry.py returns and
orchestrator/src/orchestrator/riders.py::recorded_rider_ids validates.

This module does not import ``shared.task_metadata``: that module imports ``RiderLedger``
downward for its SLICES row.
"""

from __future__ import annotations

from collections.abc import Mapping
from enum import StrEnum
from typing import Any, Final, Literal, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    NonNegativeInt,
    PositiveInt,
    field_validator,
    model_validator,
)

from shared.followup_hold_records import PromotionCause

__all__ = [
    'RIDER_LEDGER_METADATA_KEY',
    'DeferredPromotion',
    'OfferedRider',
    'RiderApplied',
    'RiderApplyResult',
    'RiderLedger',
    'RiderMode',
    'RiderOutcome',
    'RiderSkip',
    'read_rider_ledger',
]

RIDER_LEDGER_METADATA_KEY: Final = 'rider_ledger'

_RECORD_CONFIG = ConfigDict(frozen=True, extra='forbid')

#: Causes a rider's guard never defers (decision 11): a human release is never held back, and a
#: rider's own close is the promotion the deferral waits for.
_NEVER_DEFERRED = frozenset({PromotionCause.HUMAN, PromotionCause.RIDER})


class RiderMode(StrEnum):
    """The rollout mode of the rider pass: ledger only, a sampled shadow verdict, or a real carry."""

    OBSERVE = 'observe'
    SHADOW = 'shadow'
    OFFER = 'offer'


class DeferredPromotion(BaseModel):
    """A promotion of a carried rider that the rider guard held back until the carry ends."""

    model_config = _RECORD_CONFIG

    by: PromotionCause
    ref: str | None
    at: str
    guard: Literal['rider']

    @field_validator('by')
    @classmethod
    def _deferrable(cls, by: PromotionCause) -> PromotionCause:
        if by in _NEVER_DEFERRED:
            raise ValueError(
                f'a {by.value} promotion is never deferred (plans/followup-riders-prd.md §3 decision 11)'
            )
        return by


class RiderLedger(BaseModel):
    """A held task's rider history: offers, declines, the last host, and the carry's stamps."""

    model_config = _RECORD_CONFIG

    offers: NonNegativeInt = 0
    declines: NonNegativeInt = 0
    last_offered_at: str | None = None
    last_host: int | None = None
    last_decline_reason: str | None = None
    carried_at: str | None = None
    deliverable_at: str | None = None
    deferred_promotion: DeferredPromotion | None = None

    def offered(self, *, host_id: int, at: str) -> RiderLedger:
        """This ledger with one more offer, made by *host_id* at *at* (ISO-8601 UTC)."""
        return self.model_copy(update={'offers': self.offers + 1, 'last_host': host_id, 'last_offered_at': at})


class OfferedRider(BaseModel):
    """One offer the orchestrator records: the held task and its 1-based rank for the host."""

    model_config = _RECORD_CONFIG

    rider_id: int
    rank: PositiveInt


class RiderApplied(StrEnum):
    """What one offer did to its rider. Task 8439 adds carried, declined, stale_offer and shadow."""

    OFFERED = 'offered'
    SKIPPED = 'skipped'


class RiderSkip(StrEnum):
    """Why an offer was not recorded."""

    NOT_FOUND = 'not_found'
    LEDGER_MALFORMED = 'ledger_malformed'


class RiderOutcome(BaseModel):
    """One offer's outcome. ``reason`` is set exactly when ``applied`` is SKIPPED; construction enforces it."""

    model_config = _RECORD_CONFIG

    rider_id: int
    applied: RiderApplied
    reason: RiderSkip | None = None

    @model_validator(mode='after')
    def _reason_exactly_when_skipped(self) -> Self:
        if (self.reason is not None) != (self.applied is RiderApplied.SKIPPED):
            reason = None if self.reason is None else self.reason.value
            raise ValueError(
                'a rider outcome carries a reason exactly when it is skipped; '
                f'got applied={self.applied.value!r}, reason={reason!r}'
            )
        return self


class RiderApplyResult(BaseModel):
    """The outcomes of one host's offers, in the order they were sent: the ``apply_rider_verdicts`` reply."""

    model_config = _RECORD_CONFIG

    host_id: int
    outcomes: tuple[RiderOutcome, ...]


def read_rider_ledger(metadata: Mapping[str, Any]) -> RiderLedger:
    """The ledger in *metadata*, or an empty one when the key is absent; raises ``ValidationError`` when malformed."""
    if RIDER_LEDGER_METADATA_KEY not in metadata:
        return RiderLedger()
    return RiderLedger.model_validate(metadata[RIDER_LEDGER_METADATA_KEY])
