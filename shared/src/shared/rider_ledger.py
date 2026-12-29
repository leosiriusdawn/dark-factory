"""``metadata.rider_ledger`` and the rider records fused-memory and the orchestrator both parse.

Contract: plans/followup-riders-prd.md §4.4 and §3 decisions 7 and 11. ``rider_ledger`` sits on a
held task and counts the hosts it was offered to and the declines it drew; ``rider_of`` names the
host that carries it now. Both are machine-written only, by
fused-memory/src/fused_memory/middleware/rider_carry.py. ``RiderMode`` names the three rollout modes.

This module is also the one home of that writer's wire vocabulary, request and reply, so both
sides import it: ``OfferedRider`` is one entry of the offer list the orchestrator sends, with the
architect's or the harness's answer to it, and ``RiderApplyResult`` (its ``RiderOutcome`` entries,
their ``RiderApplied`` and ``RiderSkip`` values, and the ``CarriedHost`` record) is the reply
rider_carry.py returns and orchestrator/src/orchestrator/riders.py::apply_result validates.

The two sides are deployed at different times and refuse keys they do not know. So ``merged_keys``
and ``host``, which the first release of these records lacked, are written only when they hold
something, and an orchestrator still on that release can read what observe mode writes.

This module does not import ``shared.task_metadata``: that module imports ``RiderLedger``
downward for its SLICES row.
"""

from __future__ import annotations

from collections.abc import Mapping
from enum import StrEnum
from operator import not_
from typing import Any, Final, Literal, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    NonNegativeInt,
    PositiveInt,
    field_validator,
    model_validator,
)

from shared.followup_hold_records import PromotionCause
from shared.followup_items import FollowupItem

__all__ = [
    'RIDER_LEDGER_METADATA_KEY',
    'RIDER_OF_METADATA_KEY',
    'CarriedHost',
    'DeferredPromotion',
    'OfferedRider',
    'RiderApplied',
    'RiderApplyResult',
    'RiderDecline',
    'RiderLedger',
    'RiderMode',
    'RiderOutcome',
    'RiderSkip',
    'RiderVerdictKind',
    'changed_rider_keys',
    'read_rider_ledger',
]

RIDER_LEDGER_METADATA_KEY: Final = 'rider_ledger'
#: The id of the host carrying the task, an int; absent on a task no host carries.
RIDER_OF_METADATA_KEY: Final = 'rider_of'

_RECORD_CONFIG = ConfigDict(frozen=True, extra='forbid')

#: Causes a rider's guard never defers (decision 11): a human release is never held back, and a
#: rider's own close is the promotion the deferral waits for.
_NEVER_DEFERRED = frozenset({PromotionCause.HUMAN, PromotionCause.RIDER})


class RiderMode(StrEnum):
    """The rollout mode of the rider pass: ledger only, a sampled shadow verdict, or a real carry."""

    OBSERVE = 'observe'
    SHADOW = 'shadow'
    OFFER = 'offer'


class RiderVerdictKind(StrEnum):
    """The answer to one offer: the host carries the rider, or it does not."""

    ACCEPT = 'accept'
    DECLINE = 'decline'


class RiderDecline(StrEnum):
    """Why a host does not carry a rider it was offered (plans/followup-riders-prd.md §4.2)."""

    DIFFERENT_INTENT = 'different_intent'
    OUTSIDE_PLAN_KEYS = 'outside_plan_keys'
    TOO_LARGE = 'too_large'
    ALREADY_DONE = 'already_done'
    OTHER = 'other'
    NO_VERDICT = 'no_verdict'
    STALE_OFFER = 'stale_offer'
    ITEMS_CAP = 'items_cap'
    PASS_INVALID = 'pass_invalid'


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
    """A held task's rider history: offers, declines, the last host, and the carry's stamps.

    ``merged_keys`` are the item keys the carry added to the host's ``followup_items``, so ending
    the carry removes exactly those.
    """

    model_config = _RECORD_CONFIG

    offers: NonNegativeInt = 0
    declines: NonNegativeInt = 0
    last_offered_at: str | None = None
    last_host: int | None = None
    last_decline_reason: str | None = None
    carried_at: str | None = None
    merged_keys: tuple[str, ...] = Field(default=(), exclude_if=not_)
    deliverable_at: str | None = None
    deferred_promotion: DeferredPromotion | None = None

    def offered(self, *, host_id: int, at: str) -> RiderLedger:
        """This ledger with one more offer, made by *host_id* at *at* (ISO-8601 UTC)."""
        return self.model_copy(update={'offers': self.offers + 1, 'last_host': host_id, 'last_offered_at': at})

    def declined(self, reason: RiderDecline) -> RiderLedger:
        """This ledger with one more decline, for *reason*."""
        return self.model_copy(update={'declines': self.declines + 1, 'last_decline_reason': reason.value})

    def carried(self, *, at: str, merged_keys: tuple[str, ...]) -> RiderLedger:
        """This ledger stamped with a carry begun at *at* that added *merged_keys* to the host."""
        return self.model_copy(update={'carried_at': at, 'merged_keys': merged_keys})


class OfferedRider(BaseModel):
    """One offer the orchestrator records: the held task, its 1-based rank for the host, and its answer.

    ``verdict`` is None when no rider pass answered the offer. ``reason`` is set exactly when
    ``verdict`` is DECLINE; construction enforces it.
    """

    model_config = _RECORD_CONFIG

    rider_id: int
    rank: PositiveInt
    verdict: RiderVerdictKind | None = None
    reason: RiderDecline | None = None

    @model_validator(mode='after')
    def _reason_exactly_when_declined(self) -> Self:
        if (self.reason is not None) != (self.verdict is RiderVerdictKind.DECLINE):
            raise ValueError(
                'an offered rider carries a reason exactly when its verdict is decline; '
                f'got verdict={_value_of(self.verdict)!r}, reason={_value_of(self.reason)!r}'
            )
        return self


class RiderApplied(StrEnum):
    """What one offer did to its rider.

    OFFERED and SHADOW counted the offer alone, in observe and shadow mode. CARRIED and DECLINED
    applied an offer-mode verdict. STALE_OFFER is an accept the store no longer allows, recorded
    as a decline. SKIPPED wrote nothing.
    """

    OFFERED = 'offered'
    SHADOW = 'shadow'
    CARRIED = 'carried'
    DECLINED = 'declined'
    STALE_OFFER = 'stale_offer'
    SKIPPED = 'skipped'


class RiderSkip(StrEnum):
    """Why an offer was not recorded."""

    NOT_FOUND = 'not_found'
    LEDGER_MALFORMED = 'ledger_malformed'


class RiderOutcome(BaseModel):
    """One offer's outcome.

    ``reason`` is set exactly when ``applied`` is SKIPPED, and ``merged_keys``, the item keys the
    carry added to the host, only when it is CARRIED; construction enforces both.
    """

    model_config = _RECORD_CONFIG

    rider_id: int
    applied: RiderApplied
    reason: RiderSkip | None = None
    merged_keys: tuple[str, ...] = Field(default=(), exclude_if=not_)

    @model_validator(mode='after')
    def _reason_exactly_when_skipped(self) -> Self:
        if (self.reason is not None) != (self.applied is RiderApplied.SKIPPED):
            raise ValueError(
                'a rider outcome carries a reason exactly when it is skipped; '
                f'got applied={self.applied.value!r}, reason={_value_of(self.reason)!r}'
            )
        return self

    @model_validator(mode='after')
    def _merged_keys_only_when_carried(self) -> Self:
        if self.merged_keys and self.applied is not RiderApplied.CARRIED:
            raise ValueError(
                'a rider outcome names merged_keys only when it is carried; '
                f'got applied={self.applied.value!r}, merged_keys={self.merged_keys!r}'
            )
        return self


class CarriedHost(BaseModel):
    """The host row as a carry wrote it.

    The two fingerprints are ``shared.task_text_fingerprint.task_text_fingerprint`` of the host's
    text read and written under one lock, so a plan that held the first may take the second.
    """

    model_config = _RECORD_CONFIG

    text_fp_before: str
    text_fp_after: str
    details: str
    followup_items: tuple[FollowupItem, ...]


class RiderApplyResult(BaseModel):
    """The ``apply_rider_verdicts`` reply: one host's outcomes, in the order its offers were sent.

    ``host`` is present exactly when some outcome is CARRIED; construction enforces it.
    """

    model_config = _RECORD_CONFIG

    host_id: int
    outcomes: tuple[RiderOutcome, ...]
    host: CarriedHost | None = Field(default=None, exclude_if=not_)

    @model_validator(mode='after')
    def _host_exactly_when_carried(self) -> Self:
        carried = [outcome.rider_id for outcome in self.outcomes if outcome.applied is RiderApplied.CARRIED]
        if (self.host is not None) != bool(carried):
            raise ValueError(
                'an apply result has a host record exactly when a rider is carried; '
                f'got carried riders {carried}, host={self.host!r}'
            )
        return self


def read_rider_ledger(metadata: Mapping[str, Any]) -> RiderLedger:
    """The ledger in *metadata*, or an empty one when the key is absent; raises ``ValidationError`` when malformed."""
    if RIDER_LEDGER_METADATA_KEY not in metadata:
        return RiderLedger()
    return RiderLedger.model_validate(metadata[RIDER_LEDGER_METADATA_KEY])


def changed_rider_keys(
    stored: Mapping[str, Any], payload: Mapping[str, Any], *, replace: bool,
) -> tuple[str, ...]:
    """The machine-written rider keys that writing *payload* over *stored* would add, alter or remove.

    *replace* is a whole-metadata write, which removes a stored key *payload* omits; any other
    write leaves such a key alone. An unchanged echo of a stored key is not a change.
    """
    written = payload if replace else {**stored, **payload}
    return tuple(
        key for key in (RIDER_OF_METADATA_KEY, RIDER_LEDGER_METADATA_KEY)
        if (key in stored) != (key in written) or stored.get(key) != written.get(key)
    )


def _value_of(member: StrEnum | None) -> str | None:
    return None if member is None else member.value
