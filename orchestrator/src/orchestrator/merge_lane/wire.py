"""Reading the fields of an events-db row the merge lane wrote.

Each reader returns the field's value or raises ``MergeEvidenceDecodeError``
naming the bad field by its dotted path from the row (*at* is the path of the
value read, '' for the row itself). ``constructed`` and ``nested`` do the same
for a value type's own checks: an invariant it breaks is refused at *at*.
"""
from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from enum import StrEnum
from typing import Any, TypeVar

from shared.merge_evidence import Check, MergeEvidenceDecodeError, MergeEvidenceViolation

__all__ = [
    'check_from_wire',
    'constructed',
    'field',
    'mapping',
    'member',
    'nested',
    'number',
    'path',
    'seconds',
    'strings',
]

_E = TypeVar('_E', bound=StrEnum)
_T = TypeVar('_T')


def path(at: str, key: str) -> str:
    return f'{at}.{key}' if at else key


def mapping(data: object, at: str) -> Mapping[str, Any]:
    if not isinstance(data, Mapping):
        raise MergeEvidenceDecodeError(at or '<row>', data, 'expected a mapping')
    return data


def field(row: Mapping[str, Any], at: str, key: str, kind: type, *, optional: bool = False) -> Any:
    """*row*'s *key*, of exactly *kind* (a list may be a tuple), or None when *optional* and null."""
    where = path(at, key)
    if key not in row:
        raise MergeEvidenceDecodeError(where, None, 'missing')
    value = row[key]
    if value is None and optional:
        return None
    if type(value) is not kind and not (kind is list and isinstance(value, (list, tuple))):
        expected = f'{kind.__name__} or null' if optional else kind.__name__
        raise MergeEvidenceDecodeError(where, value, f'expected {expected}')
    return value


def member(enum: type[_E], row: Mapping[str, Any], at: str, key: str) -> _E:
    raw = field(row, at, key, str)
    try:
        return enum(raw)
    except ValueError:
        raise MergeEvidenceDecodeError(path(at, key), raw, f'not a {enum.__name__} value') from None


def strings(row: Mapping[str, Any], at: str, key: str) -> list[str]:
    values = field(row, at, key, list)
    for i, value in enumerate(values):
        if type(value) is not str:
            raise MergeEvidenceDecodeError(f'{path(at, key)}[{i}]', value, 'expected str')
    return list(values)


def _finite(row: Mapping[str, Any], at: str, key: str, expected: str) -> float:
    if key not in row:
        raise MergeEvidenceDecodeError(path(at, key), None, 'missing')
    value = row[key]
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise MergeEvidenceDecodeError(path(at, key), value, f'expected {expected}')
    return float(value)


def number(row: Mapping[str, Any], at: str, key: str) -> float:
    """*row*'s *key* as a finite number; the range is the value type's to check."""
    return _finite(row, at, key, 'a finite number')


def seconds(row: Mapping[str, Any], at: str, key: str) -> float:
    """*row*'s *key* as a finite, non-negative count of seconds."""
    value = _finite(row, at, key, 'seconds')
    if value < 0:
        raise MergeEvidenceDecodeError(path(at, key), row[key], 'expected seconds')
    return value


def constructed(at: str, build: Callable[[], _T], *violations: type[Exception]) -> _T:
    """*build*'s value, with one of *violations* it raises reported as a decode error at *at*."""
    try:
        return build()
    except violations as exc:
        raise MergeEvidenceDecodeError(at or '<row>', None, str(exc)) from None


def nested(at: str, decode: Callable[[], _T], *violations: type[Exception]) -> _T:
    """``constructed`` for a *decode* that names a bad field from its own top: the path is re-prefixed with *at*."""
    def decoded() -> _T:
        try:
            return decode()
        except MergeEvidenceDecodeError as exc:
            raise MergeEvidenceDecodeError(path(at, exc.field), exc.value, str(exc)) from None

    return constructed(at, decoded, *violations)


def check_from_wire(data: object, at: str) -> Check:
    """The check ``Check.to_event_data`` wrote, read at *at*."""
    return nested(at, lambda: Check.from_event_data(data), MergeEvidenceViolation)
