"""Answer and inspect the hand-written RELATES_TO Cypher of
``fused_memory.maintenance.cross_graph_move`` by column/property NAME, so tests
pin which properties are read and written rather than RETURN-column order.

A ``properties(e)`` column answers the fixture's stored map as FalkorDB would
return it: a null property is absent, and a ``fact_embedding`` arrives as the
client-decoded float list. A write is read as the map bound to an
``r += $<param>`` item, overlaid with any ``r.<prop> = $<param>`` assignment.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any
from unittest.mock import MagicMock

_EDGE_PROPERTY_COLUMN = re.compile(r'e\.(\w+)')
_EDGE_SET_ASSIGNMENT = re.compile(r'\br\.(\w+)\s*=\s*\$(\w+)')
_EDGE_SET_MERGE = re.compile(r'\br\s*\+=\s*\$(\w+)')


@dataclass(frozen=True)
class EdgeFixture:
    """A source-graph RELATES_TO edge: its stored properties plus its true direction."""

    src_uuid: str
    dst_uuid: str
    properties: Mapping[str, Any]


def answer_edge_read(cypher: str, *edges: EdgeFixture) -> MagicMock:
    """One row per edge, each cell answering the column *cypher* RETURNs in that position."""
    columns = [column.strip() for column in cypher.rsplit('RETURN', 1)[-1].split(',')]
    return MagicMock(result_set=[[_cell(edge, column, cypher) for column in columns] for edge in edges])


def _cell(edge: EdgeFixture, column: str, cypher: str) -> Any:
    if column == 's.uuid':
        return edge.src_uuid
    if column == 't.uuid':
        return edge.dst_uuid
    if column == 'properties(e)':
        return {prop: value for prop, value in edge.properties.items() if value is not None}
    match = _EDGE_PROPERTY_COLUMN.fullmatch(column)
    if match is None:
        raise AssertionError(f'answer_edge_read cannot answer column {column!r} of {cypher!r}')
    return edge.properties.get(match.group(1))


def written_edge_properties(cypher: str, params: Mapping[str, Any]) -> dict[str, Any]:
    """The properties *cypher*'s SET writes, resolved to their bound values.

    Starts from each map bound to an ``r += $<param>`` item, then overlays each
    ``r.<prop> = $<param>`` assignment.
    """
    written: dict[str, Any] = {}
    for param in _EDGE_SET_MERGE.findall(cypher):
        written.update(params[param])
    for prop, param in _EDGE_SET_ASSIGNMENT.findall(cypher):
        written[prop] = params[param]
    return written
