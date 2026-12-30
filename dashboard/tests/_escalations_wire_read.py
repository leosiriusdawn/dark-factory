"""Read a compact ESCALATIONS block the way data.js holds it once decoded.

``static/redux/escalations_wire.js::expandEscalations`` is the one production
decoder, but calling it spawns node, which makes a test ``large`` and takes it
off the merge gate (``docs/test-cost-classes.md``). The gate tests that read
served rows therefore use the Python reader here;
``test_escalations_wire.py`` holds both readers to the same source block.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any


def _held_rows(sub: Mapping[str, Any]) -> list[dict[str, Any]]:
    rows = []
    for wire_row in sub['escalations']:
        row = {**sub['row_defaults'], **wire_row}
        envelope = sub['card_envelopes'][row.pop('envelope_ix')]
        row['task'] = {**envelope, 'value': row.pop('card')}
        rows.append(row)
    return rows


def _held_subsection(sub: Mapping[str, Any]) -> dict[str, Any]:
    kept = {key: value for key, value in sub.items() if key not in ('row_defaults', 'card_envelopes')}
    return {**kept, 'escalations': _held_rows(sub)}


def held_escalations(wire: Mapping[str, Any]) -> dict[str, Any]:
    """The ESCALATIONS block DF_DATA holds, from the compact block *wire*."""
    return {**wire, 'subsections': [_held_subsection(sub) for sub in wire['subsections']]}


def held_row(body: Mapping[str, Any], esc_id: str) -> dict[str, Any]:
    """The one held row with id *esc_id* in the /escalations response *body*, whichever subsection lists it."""
    [row] = [
        row
        for sub in held_escalations(body['ESCALATIONS'])['subsections']
        for row in sub['escalations']
        if row['id'] == esc_id
    ]
    return row
