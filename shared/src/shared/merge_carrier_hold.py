"""A hand-parked carrier's hold, which the abandoned merge-deferred sweep respects (task 13019).

An operator or skill parking a hand-carried task merge-deferred sets
``metadata.merge_carrier_hold`` through ``update_task`` to a record of who
holds it, since when and why (task 15758). A bare ``true`` is the legacy form:
it holds, with holder, start and reason unknown. While the task is held,
``orchestrator/src/orchestrator/merge_deferred_recovery.py`` counts it as owned
and never re-drives it, and files an alarm once the hold is older than 24 h.
``Scheduler.mark_done`` resets the key to False when the task goes done. The
operator's view is OPERATIONS.md § "Abandoned merge-deferred members (task
4737)".

This module is the key's one home. It sits below its readers:
``merge_deferred_recovery.py`` imports the scheduler, so the scheduler cannot
take the key from there. It imports only the standard library, because
``skills/review-all/scripts/program/state.py`` loads it without site-packages.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Final

__all__ = [
    'CARRIER_HOLD_RECORD_SHAPE',
    'MERGE_CARRIER_HOLD_KEY',
    'CarrierHold',
    'CarrierHoldRecord',
    'LegacyCarrierHold',
    'MalformedCarrierHold',
    'carrier_held',
    'parse_carrier_hold',
]

MERGE_CARRIER_HOLD_KEY: Final = 'merge_carrier_hold'

CARRIER_HOLD_RECORD_SHAPE: Final = (
    '{"holder": "<session or skill>", "since": "<ISO-8601 UTC>", "reason": "<what it waits for>"}'
)


@dataclass(frozen=True)
class CarrierHoldRecord:
    """Who holds the carrier, since when (aware UTC), and what it waits for."""

    holder: str
    since: datetime
    reason: str


@dataclass(frozen=True)
class LegacyCarrierHold:
    """The bare literal true: it holds, and its holder, start and reason are unknown."""


CarrierHold = CarrierHoldRecord | LegacyCarrierHold


class MalformedCarrierHold(ValueError):
    """A value under the key that is neither a hold nor the absence of one."""

    def __init__(self, problem: str) -> None:
        super().__init__(
            f'{MERGE_CARRIER_HOLD_KEY} {problem}; expected {CARRIER_HOLD_RECORD_SHAPE}'
        )


def parse_carrier_hold(metadata: Mapping[str, Any] | None) -> CarrierHold | None:
    """The hold *metadata* carries, or None when it carries none.

    Raises MalformedCarrierHold for any other value under the key.
    """
    value = metadata.get(MERGE_CARRIER_HOLD_KEY) if isinstance(metadata, Mapping) else None
    if value is None or value is False:
        return None
    if value is True:
        return LegacyCarrierHold()
    if not isinstance(value, Mapping):
        raise MalformedCarrierHold(f'is {value!r}, not a record')
    return CarrierHoldRecord(
        holder=_text(value, 'holder'),
        since=_instant(value, 'since'),
        reason=_text(value, 'reason'),
    )


def carrier_held(metadata: Mapping[str, Any] | None) -> bool:
    """Whether *metadata* carries a well-formed hold; a malformed value does not hold."""
    try:
        return parse_carrier_hold(metadata) is not None
    except MalformedCarrierHold:
        return False


def _text(record: Mapping[str, Any], field: str) -> str:
    value = record.get(field)
    if not isinstance(value, str) or not value.strip():
        raise MalformedCarrierHold(f'field {field!r} is {value!r}, not a non-blank string')
    return value


def _instant(record: Mapping[str, Any], field: str) -> datetime:
    text = _text(record, field)
    try:
        instant = datetime.fromisoformat(text)
        in_utc = instant.astimezone(UTC)
    except (ValueError, OverflowError) as exc:
        raise MalformedCarrierHold(f'field {field!r} is {text!r}, not an ISO-8601 time') from exc
    if instant.utcoffset() is None:
        raise MalformedCarrierHold(f'field {field!r} is {text!r}, which has no UTC offset')
    return in_utc
