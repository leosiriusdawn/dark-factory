"""The /api/v2/dashboard/escalations wire encoding of its ESCALATIONS block; dashboard/src/dashboard/static/redux/escalations_wire.js::expandEscalations is its one inverse."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from dashboard.data.wire_defaults import omit_defaults, shared_scalars

_NEVER_DEFAULTED = 'id'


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


def _compact_subsection(sub: Mapping[str, Any]) -> dict[str, Any]:
    _require_uniform_rows(sub['label'], sub['escalations'])
    table = _EnvelopeTable()
    rows = [_split_card(row, table) for row in sub['escalations']]
    defaultable = [key for key in rows[0] if key != _NEVER_DEFAULTED] if rows else []
    defaults = shared_scalars(rows, defaultable)
    return {
        **sub,
        'escalations': [omit_defaults(row, defaults) for row in rows],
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
