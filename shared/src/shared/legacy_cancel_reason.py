"""What the legacy cancel_reason restamp writes on a cancelled row that has no reason record.

Contract: plans/cancel-with-children-prd.md (the task-8264 amendment) and docs/task-authoring.md §9.
The record is ``{kind: 'legacy', legacy_keys: [...]}``: it points at the reason-ish keys the row
already carries, which stay in place, and guesses no more specific kind. A pre-gate cancel_reason
that is not a record moves aside in the same write, by shared.cancel_dispositions::preserved_text_fields.
The fused-memory write and scripts/migrate_cancel_reasons.py's dry-run report both derive from
plan_legacy_stamp, so the report describes exactly what the write lands.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any, Final

from shared.cancel_dispositions import (
    CANCEL_REASON_KEY,
    PRESERVED_TEXT_KEY,
    is_reason_record,
    legacy_reason,
    preserved_text_fields,
    reason_record_to_json,
)

__all__ = ['LEGACY_REASON_KEYS', 'LegacyRestampRefusal', 'LegacyStamp', 'plan_legacy_stamp']

LEGACY_REASON_KEYS: Final = frozenset({
    PRESERVED_TEXT_KEY,
    'cancellation_reason',
    'cancelled_reason',
    'x_cancelled_reason',
    'cancellation_rationale',
    'superseded_reason',
    'x_superseded_reason',
    'x_acceptance_reason',
    'superseded_by',
    'x_superseded_by',
    'x_subsumed_by',
    'subsumed_by',
    'x_coalesced_into',
    'x_replacement',
    'duplicate_of',
    'x_cancelled_as_duplicate_of',
    'x_subsumed_reason',
    'x_superseded_note',
    'x_superseded_by_prd',
    'x_superseded_by_task',
    'x_superseded_by_label',
    'superseded_by_ruling',
    'x_superseded_by_ruling',
    'x_cancel_ruling',
    'duplicate_note',
})


class LegacyRestampRefusal(StrEnum):
    """Why the restamp seam refuses a row: it stamps only a cancelled row whose metadata reads."""

    NOT_CANCELLED = 'not_cancelled'
    METADATA_UNREADABLE = 'metadata_unreadable'


@dataclass(frozen=True)
class LegacyStamp:
    """One row's write: the keys its legacy record names, and any free text moved aside."""

    legacy_keys: tuple[str, ...]
    moved: Mapping[str, str] = field(default_factory=dict)

    def fields(self, *, stamped_at: datetime, stamped_by: str | None) -> dict[str, Any]:
        """The metadata keys the restamp merges onto the row."""
        record = legacy_reason(legacy_keys=self.legacy_keys, stamped_at=stamped_at, stamped_by=stamped_by)
        return {**self.moved, CANCEL_REASON_KEY: reason_record_to_json(record)}


def plan_legacy_stamp(metadata: Mapping[str, Any]) -> LegacyStamp | None:
    """The row's legacy stamp, or None for a row whose cancel_reason is already a record."""
    if is_reason_record(metadata.get(CANCEL_REASON_KEY)):
        return None
    moved = preserved_text_fields(metadata)
    present = LEGACY_REASON_KEYS.intersection(metadata)
    return LegacyStamp(tuple(sorted({*present, *moved})), moved=moved)
