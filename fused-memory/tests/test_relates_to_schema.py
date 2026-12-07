"""The RELATES_TO stored-meaning seam: the active-edge predicate and the relocation rule."""

from __future__ import annotations

import copy
from types import SimpleNamespace

import pytest
from _falkor_index_live import scratch_graphs
from _fm_falkor_live import falkor_skipif
from _relates_to_live import seed_relates_to_edge, stored_property_types
from graphiti_core.search.search_filters import ComparisonOperator, SearchFilters

from fused_memory.backends.relates_to_schema import (
    ACTIVE_EDGE_PREDICATE,
    CROSS_GRAPH_REASSERTED_PROPERTIES,
    RELOCATION_REASSERTED_PROPERTIES,
    RETIREMENT_MARKERS,
    active_edge_filter,
    cross_graph_property_map,
    edge_is_active,
    relocation_set_clause,
    reminted_uuid_overrides,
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
    async with scratch_graphs('9215') as make_graph:
        _name, graph = make_graph('active_predicate')
        for edge_uuid, markers in _SEEDED_EDGES.items():
            await seed_relates_to_edge(
                graph, f'{edge_uuid}-a', f'{edge_uuid}-b', {'uuid': edge_uuid, **markers},
                embedding=None,
            )

        selected = await graph.ro_query(
            f'MATCH ()-[e:RELATES_TO]->() WHERE {ACTIVE_EDGE_PREDICATE} RETURN e.uuid'
        )
        stored = await graph.ro_query('MATCH ()-[e:RELATES_TO]->() RETURN properties(e)')

    accepted = {
        properties['uuid']
        for [properties] in stored.result_set
        if edge_is_active(SimpleNamespace(**properties))
    }
    assert {edge_uuid for [edge_uuid] in selected.result_set} == accepted
    assert 'expired-only' in accepted


@pytest.mark.parametrize('reasserted', RELOCATION_REASSERTED_PROPERTIES)
def test_an_override_may_not_name_an_endpoint_id(reasserted):
    with pytest.raises(ValueError) as excinfo:
        relocation_set_clause(new='new', old='old', overrides={reasserted: '$x'})

    message = str(excinfo.value)
    assert reasserted in message
    assert "relocated edge's own endpoints" in message


def test_the_cross_graph_map_strips_exactly_the_reasserted_properties():
    stored = {
        'uuid': 'e1', 'group_id': 'g', 'episodes': ['ep-1'], 'x_weight': 3,
        'x_tags': ['a', 'b'], 'fact_embedding': [0.5, 0.25],
    }
    before = copy.deepcopy(stored)

    carried = cross_graph_property_map(stored)

    assert 'fact_embedding' not in carried
    assert carried == {
        key: value for key, value in before.items() if key not in CROSS_GRAPH_REASSERTED_PROPERTIES
    }
    assert stored == before


def test_a_map_without_an_embedding_is_carried_unchanged():
    stored = {'uuid': 'e1', 'x_note': 'kept', 'x_tags': ['a']}

    assert cross_graph_property_map(stored) == stored


_RELOCATED_EDGE = {
    'uuid': 'e1', 'fact': 'Alice manages Bob', 'episodes': ['ep-1', 'ep-2'],
    'expired_at': _RETIRED_AT, 'source_uuid': 'A', 'target_uuid': 'B',
    'x_note': 'carried', 'x_weight': 7, 'x_score': 0.12345678901234567, 'x_flag': True,
    'x_tags': ['a', 'b'],
}


async def _relocate_source(
    graph, *, edge_uuid: str, from_node: str, to_node: str, new_uuid: str,
) -> None:
    overrides = {
        'reassigned_from_node_uuid': '$from_uuid',
        **reminted_uuid_overrides(old='old', new_uuid='$new_uuid'),
    }
    await graph.query(
        'MATCH (:Entity)-[old:RELATES_TO {uuid: $edge_uuid}]->(b:Entity) '
        'MATCH (c:Entity {uuid: $to_node}) '
        'CREATE (c)-[new:RELATES_TO]->(b) '
        + relocation_set_clause(new='new', old='old', overrides=overrides)
        + ' DELETE old',
        {'edge_uuid': edge_uuid, 'to_node': to_node, 'new_uuid': new_uuid, 'from_uuid': from_node},
    )


@falkor_skipif()
@pytest.mark.integration
@pytest.mark.timeout(15)
@pytest.mark.asyncio
async def test_the_relocation_rule_carries_every_property_and_reasserts_the_endpoint_ids():
    async with scratch_graphs('9215') as make_graph:
        _name, graph = make_graph('relocation_rule')
        await graph.query("CREATE (:Entity {uuid: 'C'}), (:Entity {uuid: 'D'})")
        await seed_relates_to_edge(graph, 'A', 'B', _RELOCATED_EDGE, embedding=[0.5, 0.25, 0.125])
        before = await stored_property_types(graph, 'e1')

        await _relocate_source(graph, edge_uuid='e1', from_node='A', to_node='C', new_uuid='e2')
        relocated = await stored_property_types(graph, 'e2')
        await _relocate_source(graph, edge_uuid='e2', from_node='C', to_node='D', new_uuid='e3')
        twice_relocated = await stored_property_types(graph, 'e3')

    exceptions = {*RELOCATION_REASSERTED_PROPERTIES, 'uuid', 'superseded_edge_uuid',
                  'reassigned_from_node_uuid'}

    def carried(stored: dict) -> dict:
        return {key: typed for key, typed in stored.items() if key not in exceptions}

    assert carried(relocated) == carried(before)
    assert relocated['fact_embedding'][1] == 'Vectorf32'
    assert relocated['source_uuid'][0] == relocated['source_node_uuid'][0] == 'C'
    assert relocated['target_uuid'][0] == relocated['target_node_uuid'][0] == 'B'
    assert relocated['superseded_edge_uuid'][0] == 'e1'
    assert relocated['reassigned_from_node_uuid'][0] == 'A'
    assert twice_relocated['superseded_edge_uuid'][0] == 'e1'
    assert twice_relocated['source_uuid'][0] == 'D'
