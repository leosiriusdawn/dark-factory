"""The rule a compact dashboard payload omits a key by: its value is its default's, in type as well as in value."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any


def typed(value: object) -> tuple[type, object]:
    """*value* beside its type, so ``False`` and ``0``, which the client reads apart, never compare equal."""
    return type(value), value


def omit_defaults(entry: Mapping[str, Any], defaults: Mapping[str, Any]) -> dict[str, Any]:
    """*entry* without each key whose value is its entry in *defaults*; a key *defaults* lacks always stays."""
    return {
        key: value
        for key, value in entry.items()
        if key not in defaults or typed(value) != typed(defaults[key])
    }
