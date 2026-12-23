"""Reading one field out of a Claude CLI session-transcript record.

The real CLI nests a record's fields under ``record['message'][key]``; a flat
``record[key]`` is also accepted (older records, and the ``nested=False`` half
of the transcript detectors' parametrized fixtures). Read a record's fields
through :func:`record_field` rather than restating that rule, so a CLI nesting
change is a fix in this one place.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from datetime import datetime
from typing import TypeGuard, TypeVar

__all__ = ['SYNTHETIC_MODEL_SENTINEL', 'aware_timestamp', 'is_list', 'is_non_empty_str', 'record_field']

#: The CLI's ``message.model`` on records it synthesised itself (usage-limit
#: notices, "No response requested.") rather than received from a model.
SYNTHETIC_MODEL_SENTINEL = '<synthetic>'

_FieldT = TypeVar('_FieldT')


def record_field(
    record: object,
    key: str,
    accepts: Callable[[object], TypeGuard[_FieldT]],
) -> _FieldT | None:
    """Return *record*'s *key* field, tolerating both transcript nestings.

    The nested value wins when *accepts* it, else the flat one; anything else
    (a non-mapping record, a missing key, a value *accepts* rejects) yields
    None rather than raising.
    """
    if not isinstance(record, Mapping):
        return None
    message = record.get('message')
    if isinstance(message, Mapping) and accepts(nested := message.get(key)):
        return nested
    flat = record.get(key)
    return flat if accepts(flat) else None


def is_list(value: object) -> TypeGuard[list]:
    return isinstance(value, list)


def is_non_empty_str(value: object) -> TypeGuard[str]:
    return isinstance(value, str) and bool(value)


def aware_timestamp(value: object) -> datetime | None:
    """A record's ISO ``timestamp`` as a tz-aware datetime; None when absent, unparseable or naive."""
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else None
