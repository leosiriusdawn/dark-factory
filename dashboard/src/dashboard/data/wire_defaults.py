"""How a compact dashboard payload picks a row default, and how it omits a key by one.

Both compare a value in type as well as in value.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

_MIN_ROWS_SHARING_A_DEFAULT = 2


def typed(value: object) -> tuple[type, object]:
    """*value* beside its type, so ``False`` and ``0``, which the client reads apart, never compare equal."""
    return type(value), value


def shared_scalars(rows: Sequence[Mapping[str, Any]], keys: Iterable[str]) -> dict[str, Any]:
    """For each of *keys*, the scalar the most of *rows* hold, where at least two hold it.

    A key no two rows share a scalar under is left out, and an object or array
    is never shared. Every row must hold every one of *keys*.
    """
    shared = {}
    for key in keys:
        held = Counter(typed(row[key]) for row in rows if not isinstance(row[key], (dict, list)))
        for (_, value), count in held.most_common(1):
            if count >= _MIN_ROWS_SHARING_A_DEFAULT:
                shared[key] = value
    return shared


def omit_defaults(entry: Mapping[str, Any], defaults: Mapping[str, Any]) -> dict[str, Any]:
    """*entry* without each key whose value is its entry in *defaults*; a key *defaults* lacks always stays."""
    return {
        key: value
        for key, value in entry.items()
        if key not in defaults or typed(value) != typed(defaults[key])
    }
