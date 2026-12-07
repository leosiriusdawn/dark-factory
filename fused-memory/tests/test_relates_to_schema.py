"""The RELATES_TO stored-meaning seam: one retirement-marker list behind every active-edge test."""

from __future__ import annotations

import contextlib
from types import SimpleNamespace

import pytest
from _fm_falkor_live import FALKOR_HOST, FALKOR_PORT, falkor_skipif, unique_graph_name
from falkordb.asyncio import FalkorDB
from graphiti_core.search.search_filters import ComparisonOperator, SearchFilters

from fused_memory.backends.relates_to_schema import (
    ACTIVE_EDGE_PREDICATE,
    RETIREMENT_MARKERS,
    active_edge_filter,
    edge_is_active,
)

_RETIRED_AT = '2026-01-02T03:04:05Z'


def test_an_expired_edge_whose_invalid_at_is_null_is_active():
    assert edge_is_active(SimpleNamespace(expired_at=_RETIRED_AT, invalid_at=None))


def test_an_edge_with_invalid_at_set_is_not_active():
    assert not edge_is_active(SimpleNamespace(expired_at=None, invalid_at=_RETIRED_AT))


def test_an_edge_carrying_neither_attribute_is_active():
    assert edge_is_active(SimpleNamespace())


@pytest.mark.parametrize('marker', RETIREMENT_MARKERS)
def test_any_one_retirement_marker_makes_an_edge_inactive(marker):
    assert not edge_is_active(SimpleNamespace(**{marker: _RETIRED_AT}))


def test_the_search_filter_is_null_on_exactly_the_retirement_markers():
    search_filter = active_edge_filter()

    for field in SearchFilters.model_fields:
        value = getattr(search_filter, field)
        if field in RETIREMENT_MARKERS:
            [[date_filter]] = value
            assert date_filter.comparison_operator is ComparisonOperator.is_null
        else:
            assert value is None, field


_SEEDED_EDGES = {
    'neither': {},
    'invalid-only': {'invalid_at': _RETIRED_AT},
    'expired-only': {'expired_at': _RETIRED_AT},
    'both': {'invalid_at': _RETIRED_AT, 'expired_at': _RETIRED_AT},
}


@falkor_skipif()
@pytest.mark.integration
@pytest.mark.timeout(15)
@pytest.mark.asyncio
async def test_the_cypher_predicate_selects_exactly_the_edges_edge_is_active_accepts():
    client = FalkorDB(host=FALKOR_HOST, port=FALKOR_PORT)
    graph = client.select_graph(unique_graph_name('9215_active_predicate'))
    try:
        for edge_uuid, markers in _SEEDED_EDGES.items():
            await graph.query(
                'CREATE (:Entity {uuid: $a})-[e:RELATES_TO]->(:Entity {uuid: $b}) '
                'SET e = $stored',
                {'a': f'{edge_uuid}-a', 'b': f'{edge_uuid}-b',
                 'stored': {'uuid': edge_uuid, **markers}},
            )

        selected = await graph.ro_query(
            f'MATCH ()-[e:RELATES_TO]->() WHERE {ACTIVE_EDGE_PREDICATE} RETURN e.uuid'
        )
        stored = await graph.ro_query('MATCH ()-[e:RELATES_TO]->() RETURN properties(e)')
    finally:
        with contextlib.suppress(Exception):
            await graph.delete()
        with contextlib.suppress(Exception):
            await client.aclose()

    accepted = {
        properties['uuid']
        for [properties] in stored.result_set
        if edge_is_active(SimpleNamespace(**properties))
    }
    assert {edge_uuid for [edge_uuid] in selected.result_set} == accepted
    assert 'expired-only' in accepted
