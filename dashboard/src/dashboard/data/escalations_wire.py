"""The /api/v2/dashboard/escalations wire encoding of its ESCALATIONS block; dashboard/src/dashboard/static/redux/escalations_wire.js::expandEscalations is its one inverse."""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from typing import Any

_NEVER_DEFAULTED = 'id'

_MIN_ROWS_SHARING_A_DEFAULT = 2


class _EnvelopeTable:
    """Each distinct card envelope once, in first-seen order, and the index it was given."""

    def __init__(self) -> None:
        self._index: dict[tuple[tuple[str, Any], ...], int] = {}

    def index_of(self, envelope: Mapping[str, Any]) -> int:
        return self._index.setdefault(tuple(envelope.items()), len(self._index))

    def envelopes(self) -> list[dict[str, Any]]:
        return [dict(items) for items in self._index]


def _require_uniform_rows(label: str, rows: Sequence[Mapping[str, Any]]) -> None:
    """One key set, ``task`` included, across *rows*, so an omitted key can only mean its default."""
    if not rows:
        return
    expected = rows[0].keys() | {'task'}
    for row in rows:
        if row.keys() != expected:
            raise ValueError(
                f'escalations row {label!r}/{row.get("id")!r} lacks {sorted(expected - row.keys())} '
                f'and has unexpected {sorted(row.keys() - expected)}'
            )


def _split_card(row: Mapping[str, Any], table: _EnvelopeTable) -> dict[str, Any]:
    entry = {key: value for key, value in row.items() if key != 'task'}
    envelope = {key: value for key, value in row['task'].items() if key != 'value'}
    return {**entry, 'card': row['task']['value'], 'envelope_ix': table.index_of(envelope)}


def _typed(value: object) -> tuple[type, object]:
    """*value* beside its type, so ``False`` and ``0``, which the client reads apart, never compare equal."""
    return type(value), value


def _row_defaults(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """The scalar the most of *rows* hold under each key, where at least two hold it; *rows* share one key set."""
    defaults = {}
    for key in rows[0] if rows else ():
        if key == _NEVER_DEFAULTED:
            continue
        held = Counter(_typed(row[key]) for row in rows if not isinstance(row[key], (dict, list)))
        for (_, value), count in held.most_common(1):
            if count >= _MIN_ROWS_SHARING_A_DEFAULT:
                defaults[key] = value
    return defaults


def _omit_defaults(row: Mapping[str, Any], defaults: Mapping[str, Any]) -> dict[str, Any]:
    return {
        key: value
        for key, value in row.items()
        if key not in defaults or _typed(value) != _typed(defaults[key])
    }


def _compact_subsection(sub: Mapping[str, Any]) -> dict[str, Any]:
    _require_uniform_rows(sub['label'], sub['escalations'])
    table = _EnvelopeTable()
    rows = [_split_card(row, table) for row in sub['escalations']]
    defaults = _row_defaults(rows)
    return {
        **sub,
        'escalations': [_omit_defaults(row, defaults) for row in rows],
        'row_defaults': defaults,
        'card_envelopes': table.envelopes(),
    }


def compact_escalations(escalations: Mapping[str, Any]) -> dict[str, Any]:
    """``redux_api.shape_escalations``' ESCALATIONS block as it crosses the wire; the input is never mutated.

    Each subsection gains two tables of its own. ``row_defaults`` holds, for
    each row key but ``id``, the scalar the most of its rows hold, where at
    least two do; a row omits every key equal to its default. An object never
    becomes a default. ``card_envelopes`` holds each distinct provenance half
    of the rows' ``task`` Datums; a row's ``task`` crosses as ``card``, the
    Datum's value, and ``envelope_ix``, an index into that table. Everything
    else crosses unchanged.

    Raises:
        ValueError: If a row carries no ``task``, or its keys differ from its
            subsection's first row's, so an omitted key would be ambiguous.
    """
    return {**escalations, 'subsections': [_compact_subsection(sub) for sub in escalations['subsections']]}
