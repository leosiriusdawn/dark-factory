"""``metadata.early_start``: this task's branch was started on queued work.

Contract: plans/start-on-queued-work-prd.md section 5.3. The mark says only that a stack-base
ledger record exists for the branch; which work the branch is built on lives in the ledger alone.
A re-cut parks that record with the branch and writes the dropped value (``ledger_record`` False)
in place of the mark, since a merge-mode metadata write cannot delete a key (section 5.8).
The schema lives in shared so fused-memory's write boundary validates the same class.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from pydantic import BaseModel, ConfigDict, ValidationError

__all__ = [
    'EARLY_START_METADATA_KEY',
    'EarlyStartMark',
    'dropped_early_start_mark',
    'early_start_mark',
    'has_early_start_mark',
]

EARLY_START_METADATA_KEY = 'early_start'


class EarlyStartMark(BaseModel):
    model_config = ConfigDict(frozen=True, extra='forbid')

    ledger_record: bool


def early_start_mark() -> dict[str, Any]:
    """The mark's value, as written under ``metadata.early_start``."""
    return EarlyStartMark(ledger_record=True).model_dump()


def dropped_early_start_mark() -> dict[str, Any]:
    """The value a re-cut writes under ``metadata.early_start``: the branch no longer has a ledger record."""
    return EarlyStartMark(ledger_record=False).model_dump()


def has_early_start_mark(metadata: Mapping[str, Any] | None) -> bool:
    """Whether *metadata* carries a well-formed mark saying a ledger record exists, as a dict or as the typed slice.

    The dropped value reads False, as an absent or malformed mark does.
    """
    if metadata is None:
        return False
    raw = metadata.get(EARLY_START_METADATA_KEY)
    if isinstance(raw, EarlyStartMark):
        return raw.ledger_record
    if not isinstance(raw, Mapping):
        return False
    try:
        mark = EarlyStartMark.model_validate(raw)
    except ValidationError:
        return False
    return mark.ledger_record
