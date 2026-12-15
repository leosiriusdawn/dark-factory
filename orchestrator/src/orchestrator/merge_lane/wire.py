"""Reading the fields of an events-db row the merge lane wrote.

Each reader returns the field's value or raises ``MergeEvidenceDecodeError``
naming the bad field by its dotted path from the row (*at* is the path of the
mapping read, '' for the row itself).
"""
from __future__ import annotations

import math
from collections.abc import Mapping
from enum import StrEnum
from typing import Any, TypeVar

from shared.merge_evidence import MergeEvidenceDecodeError

__all__ = ['field', 'mapping', 'member', 'path', 'seconds', 'strings']

_E = TypeVar('_E', bound=StrEnum)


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


def seconds(row: Mapping[str, Any], at: str, key: str) -> float:
    """*row*'s *key* as a finite, non-negative count of seconds."""
    if key not in row:
        raise MergeEvidenceDecodeError(path(at, key), None, 'missing')
    value = row[key]
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
        raise MergeEvidenceDecodeError(path(at, key), value, 'expected seconds')
    return float(value)
