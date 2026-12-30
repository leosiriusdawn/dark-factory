"""Typed reading of the test-unit cache's wire objects, by the documents and the parts they are made of
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.4): each value a loader cannot type is refused
naming the field, and so is each value a document's own invariants refuse.
"""

from __future__ import annotations

import json
import math
from collections.abc import Callable, Collection, Iterable, Mapping
from datetime import datetime
from enum import StrEnum
from types import MappingProxyType
from typing import TypeVar, cast

from orchestrator.verify_cache.instants import require_aware
from orchestrator.verify_cache.wire import typed_field, wire_fields

_E = TypeVar('_E', bound=StrEnum)
_T = TypeVar('_T')


class Fields:
    """One wire object whose keys are exactly *required* and those of *optional* it has; typed reads name the field."""

    def __init__(
        self, raw: object, where: str, required: Collection[str], optional: Collection[str] = (),
    ) -> None:
        present = frozenset(optional) & raw.keys() if isinstance(raw, dict) else frozenset()
        self._fields = wire_fields(raw, frozenset(required) | present, where)
        self.where = where

    def has(self, name: str) -> bool:
        return name in self._fields

    def is_null(self, name: str) -> bool:
        return self._fields[name] is None

    def at(self, name: str) -> str:
        return f'{self.where}.{name}'

    def typed(self, name: str, kind: type[_T]) -> _T:
        return typed_field(self._fields, name, kind, self.where)

    def text(self, name: str) -> str:
        value = self.typed(name, str)
        if not value:
            raise ValueError(f'{self.at(name)} is empty')
        return value

    def optional_text(self, name: str) -> str | None:
        return None if self.is_null(name) else self.text(name)

    def flag(self, name: str) -> bool:
        return self.typed(name, bool)

    def integer(self, name: str) -> int:
        return self.typed(name, int)

    def number(self, name: str) -> float:
        value = self._fields[name]
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise TypeError(f'{self.at(name)} must be a number, got {type(value).__name__} {value!r}')
        return float(value)

    def optional_number(self, name: str) -> float | None:
        return None if self.is_null(name) else self.number(name)

    def instant(self, name: str) -> datetime:
        value = datetime.fromisoformat(self.text(name))
        require_aware(self.at(name), value)
        return value

    def choice(self, name: str, kind: type[_E]) -> _E:
        return member(kind, self.typed(name, str), self.at(name))

    def items(self, name: str) -> list[object]:
        return self.typed(name, list)

    def objects(self, name: str, decode: Callable[[object, str], _T]) -> tuple[_T, ...]:
        return tuple(decode(raw, f'{self.at(name)}[{index}]') for index, raw in enumerate(self.items(name)))

    def texts(self, name: str) -> tuple[str, ...]:
        """A list of distinct non-empty strings, in its order."""
        values = self.items(name)
        for index, value in enumerate(values):
            if not isinstance(value, str) or not value:
                raise TypeError(f'{self.at(name)}[{index}] must be a non-empty string, got {value!r}')
        return distinct(cast(list[str], values), self.at(name))

    def mapping(self, name: str) -> dict[str, object]:
        return self.typed(name, dict)

    def text_map(self, name: str) -> Mapping[str, str]:
        mapping = self.mapping(name)
        for key, value in mapping.items():
            if not key or not isinstance(value, str):
                raise TypeError(f'{self.at(name)}[{key!r}] must be a string, got {value!r}')
        return MappingProxyType(cast(dict[str, str], mapping))

    def object(self, name: str, required: Collection[str], optional: Collection[str] = ()) -> Fields:
        return Fields(self._fields[name], self.at(name), required, optional)


def canonical_json(value: object) -> str:
    """The one text of a JSON *value*: what is compared for equality and named by its digest."""
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False)


def member(kind: type[_E], value: str, where: str) -> _E:
    try:
        return kind(value)
    except ValueError:
        raise ValueError(f'{where} must be one of {[known.value for known in kind]}, got {value!r}') from None


def distinct(values: Iterable[str], where: str) -> tuple[str, ...]:
    ordered = tuple(values)
    seen: set[str] = set()
    for value in ordered:
        if value in seen:
            raise ValueError(f'{where} names {value!r} twice')
        seen.add(value)
    return ordered


def require_seconds(where: str, value: float | None) -> None:
    if value is not None and (not math.isfinite(value) or value < 0):
        raise ValueError(f'{where} must be a finite number of seconds >= 0, got {value!r}')


def require_variable_name(where: str, name: str) -> None:
    if not name or '=' in name or '\0' in name:
        raise ValueError(f'{where} {name!r} is not a variable name')
