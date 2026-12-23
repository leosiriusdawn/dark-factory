"""Boundary row 17: a relocated RELATES_TO edge keeps every stored property and its type.

Executes each production relocation path against throwaway FalkorDB graphs
carrying a 1536-dim RELATES_TO vector index, rather than pinning Cypher text
(INV-10). The only properties allowed to differ are the named exceptions of
`fused_memory/backends/relates_to_schema.py` plus each site's own overrides.

In-graph rows relocate within one graph, through `GraphitiBackend`. Cross-graph
rows copy between two graphs, through `maintenance/cross_graph_move.py`; their
Float is exact at 15 significant digits, because FalkorDB 4.18 renders a double
at 15 digits in every reply, so no parameter map can carry a longer one.
"""

from __future__ import annotations

import contextlib
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from typing import Any

import pytest
from _falkor_index_live import live_backends, scratch_graphs
from _fm_falkor_live import falkor_skipif
from _graph_access_fake import FakeGraphAccess
from _relates_to_live import (
    compact_embedding_tokens,
    create_fact_embedding_index,
    float32_exact_embedding,
    seed_relates_to_edge,
    stored_property_types,
    vector_index_returns,
)

from fused_memory.backends.graphiti_client import GraphitiBackend
from fused_memory.backends.relates_to_schema import RELOCATION_REASSERTED_PROPERTIES
from fused_memory.maintenance.cross_graph_move import (
    merge_foreign_duplicate,
    move_entity_across_graphs,
)

pytestmark = [falkor_skipif(), pytest.mark.integration, pytest.mark.timeout(30)]

_FULL_PRECISION_SCORE = 0.12345678901234567
_EMBEDDING = float32_exact_embedding(seed=1)

# A graphiti-shaped edge: what graphiti_core's FalkorDB save stores, plus custom
# attributes of every scalar type FalkorDB keeps.
_GRAPHITI_EDGE = {
    'uuid': 'e1', 'name': 'MANAGES', 'fact': 'A manages B', 'group_id': 'g',
    'episodes': ['ep-1', 'ep-2'], 'created_at': '2026-01-01T00:00:00Z',
    'valid_at': '2026-01-02T00:00:00Z', 'expired_at': '2026-03-01T00:00:00Z',
    'source_uuid': 'A', 'target_uuid': 'B',
    'x_note': 'carried', 'x_weight': 7, 'x_score': _FULL_PRECISION_SCORE, 'x_flag': True,
    'x_tags': ['a', 'b'],
}


@dataclass(frozen=True)
class _Relocation:
    """One production relocation of the edge seeded A->B onto node C."""

    run: Callable[[GraphitiBackend, str], Awaitable[Any]]
    relocated_endpoints: tuple[str, str]
    left_endpoint: str
    overridden: tuple[str, ...]

    @property
    def reminted(self) -> bool:
        return 'uuid' in self.overridden


_REASSIGN_OVERRIDES = ('reassigned_from_node_uuid',)
_REDIRECT_OVERRIDES = ('reassigned_from_node_uuid', 'uuid', 'superseded_edge_uuid')

_RELOCATIONS = {
    'reassign-source': _Relocation(
        run=lambda backend, group: backend.reassign_edge(
            'e1', 'C', which_end='source', group_id=group,
        ),
        relocated_endpoints=('C', 'B'), left_endpoint='A', overridden=_REASSIGN_OVERRIDES,
    ),
    'reassign-target': _Relocation(
        run=lambda backend, group: backend.reassign_edge(
            'e1', 'C', which_end='target', group_id=group,
        ),
        relocated_endpoints=('A', 'C'), left_endpoint='B', overridden=_REASSIGN_OVERRIDES,
    ),
    'redirect-outgoing': _Relocation(
        run=lambda backend, group: backend.redirect_node_edges('A', 'C', group_id=group),
        relocated_endpoints=('C', 'B'), left_endpoint='A', overridden=_REDIRECT_OVERRIDES,
    ),
    'redirect-incoming': _Relocation(
        run=lambda backend, group: backend.redirect_node_edges('B', 'C', group_id=group),
        relocated_endpoints=('A', 'C'), left_endpoint='B', overridden=_REDIRECT_OVERRIDES,
    ),
}

every_relocation = pytest.mark.parametrize(
    'relocation', list(_RELOCATIONS.values()), ids=list(_RELOCATIONS),
)


@pytest.fixture
def relocation_graph(mock_config, make_backend):
    """``open()`` -> (graph name, live graph, backend over it); the graph has the vector index and nodes A-D."""

    @contextlib.asynccontextmanager
    async def open_graph() -> AsyncIterator[tuple[str, Any, GraphitiBackend]]:
        async with scratch_graphs('9215') as make_graph:
            name, graph = make_graph('relocation_parity')
            await create_fact_embedding_index(graph)
            await graph.query(
                'UNWIND $nodes AS node CREATE (:Entity {uuid: node, name: node, summary: ""})',
                {'nodes': ['A', 'B', 'C', 'D']},
            )
            yield name, graph, make_backend(
                mock_config, graph_access=FakeGraphAccess({name: graph}),
            )

    return open_graph


async def _sole_edge_uuid(graph, source: str, target: str) -> str:
    reply = await graph.ro_query(
        'MATCH (:Entity {uuid: $s})-[e:RELATES_TO]->(:Entity {uuid: $t}) RETURN e.uuid',
        {'s': source, 't': target},
    )
    [[edge_uuid]] = reply.result_set
    return edge_uuid


def _carried(stored: dict[str, tuple[Any, str]], relocation: _Relocation) -> dict:
    exceptions = {*RELOCATION_REASSERTED_PROPERTIES, *relocation.overridden}
    return {key: typed for key, typed in stored.items() if key not in exceptions}


@every_relocation
@pytest.mark.asyncio
async def test_a_relocation_carries_every_stored_property_and_its_type(
    relocation, relocation_graph,
):
    async with relocation_graph() as (name, graph, backend):
        await seed_relates_to_edge(graph, 'A', 'B', _GRAPHITI_EDGE, embedding=_EMBEDDING)
        before = await stored_property_types(graph, 'e1')
        tokens_before = await compact_embedding_tokens(name, graph, 'e1')

        await relocation.run(backend, name)

        edge_count = await graph.ro_query('MATCH ()-[e:RELATES_TO]->() RETURN count(e)')
        left_behind = await graph.ro_query(
            'MATCH (:Entity {uuid: $uuid})-[e:RELATES_TO]-() RETURN count(e)',
            {'uuid': relocation.left_endpoint},
        )
        new_uuid = await _sole_edge_uuid(graph, *relocation.relocated_endpoints)
        after = await stored_property_types(graph, new_uuid)
        tokens_after = await compact_embedding_tokens(name, graph, new_uuid)
        indexed = await vector_index_returns(graph, new_uuid, _EMBEDDING)
        score_exact = await graph.ro_query(
            f'MATCH ()-[e:RELATES_TO {{uuid: $uuid}}]->() RETURN e.x_score = {_FULL_PRECISION_SCORE!r}',
            {'uuid': new_uuid},
        )

    assert edge_count.result_set == [[1]]
    assert left_behind.result_set == [[0]]
    assert _carried(after, relocation) == _carried(before, relocation)
    assert score_exact.result_set == [[True]]
    source, target = relocation.relocated_endpoints
    assert after['source_uuid'][0] == after['source_node_uuid'][0] == source
    assert after['target_uuid'][0] == after['target_node_uuid'][0] == target
    assert after['reassigned_from_node_uuid'][0] == relocation.left_endpoint
    assert after['fact_embedding'][1] == 'Vectorf32'
    assert tokens_after == tokens_before
    assert indexed
    if relocation.reminted:
        assert uuid.UUID(new_uuid).version == 4
        assert after['superseded_edge_uuid'][0] == 'e1'
    else:
        assert new_uuid == 'e1'
        assert 'superseded_edge_uuid' not in after


@every_relocation
@pytest.mark.asyncio
async def test_an_existing_merge_stamp_survives_every_relocation(relocation, relocation_graph):
    async with relocation_graph() as (name, graph, backend):
        await seed_relates_to_edge(
            graph, 'A', 'B', {**_GRAPHITI_EDGE, 'superseded_edge_uuid': 'pre-merge-edge'},
            embedding=_EMBEDDING,
        )

        await relocation.run(backend, name)

        new_uuid = await _sole_edge_uuid(graph, *relocation.relocated_endpoints)
        after = await stored_property_types(graph, new_uuid)

    assert after['superseded_edge_uuid'][0] == 'pre-merge-edge'


@pytest.mark.asyncio
async def test_a_twice_redirected_edge_keeps_its_original_stamp(relocation_graph):
    async with relocation_graph() as (name, graph, backend):
        await seed_relates_to_edge(graph, 'A', 'B', _GRAPHITI_EDGE, embedding=_EMBEDDING)

        await backend.redirect_node_edges('A', 'C', group_id=name)
        await backend.redirect_node_edges('C', 'D', group_id=name)

        after = await stored_property_types(graph, await _sole_edge_uuid(graph, 'D', 'B'))

    assert after['superseded_edge_uuid'][0] == 'e1'
    assert after['reassigned_from_node_uuid'][0] == 'C'


@every_relocation
@pytest.mark.asyncio
async def test_an_edge_without_an_embedding_relocates_without_one(relocation, relocation_graph):
    async with relocation_graph() as (name, graph, backend):
        await seed_relates_to_edge(graph, 'A', 'B', _GRAPHITI_EDGE, embedding=None)

        await relocation.run(backend, name)

        after = await stored_property_types(
            graph, await _sole_edge_uuid(graph, *relocation.relocated_endpoints),
        )

    assert 'fact_embedding' not in after
    assert after['x_note'] == ('carried', 'String')


@every_relocation
@pytest.mark.asyncio
async def test_a_legacy_list_embedding_stays_a_list(relocation, relocation_graph):
    async with relocation_graph() as (name, graph, backend):
        await seed_relates_to_edge(
            graph, 'A', 'B', _GRAPHITI_EDGE, embedding=[0.5, 0.25], legacy_list_embedding=True,
        )

        await relocation.run(backend, name)

        after = await stored_property_types(
            graph, await _sole_edge_uuid(graph, *relocation.relocated_endpoints),
        )

    assert after['fact_embedding'] == ([0.5, 0.25], 'List')


_CROSS_GRAPH_EDGE = {**_GRAPHITI_EDGE, 'x_score': 2.75}


@dataclass(frozen=True)
class _CrossGraphCopy:
    """One production copy of node A's edge A->B from a source graph into a target graph."""

    run: Callable[[GraphitiBackend, str, str], Awaitable[Any]]
    target_nodes: tuple[str, ...]
    written_group_id: str


_CROSS_GRAPH_COPIES = {
    'move-entity': _CrossGraphCopy(
        run=lambda backend, source, target: move_entity_across_graphs(
            backend, 'A', source, target, rewrite_group_id='g2',
        ),
        target_nodes=('B',), written_group_id='g2',
    ),
    'merge-foreign-duplicate': _CrossGraphCopy(
        run=lambda backend, source, target: merge_foreign_duplicate(backend, 'A', source, target),
        target_nodes=('A', 'B'), written_group_id='g',
    ),
}

every_cross_graph_copy = pytest.mark.parametrize(
    'copy', list(_CROSS_GRAPH_COPIES.values()), ids=list(_CROSS_GRAPH_COPIES),
)

_ENTITY = (
    'UNWIND $nodes AS node CREATE (:Entity {uuid: node, name: node, group_id: "g", '
    'summary: "", created_at: "2026-01-01T00:00:00+00:00"})'
)


@pytest.fixture
def cross_graph_pair(mock_config):
    """``open(copy)`` -> (source name, source, target name, target, backend over a real driver).

    The source holds nodes A and B; the target holds *copy*'s target nodes and
    the vector index.
    """

    @contextlib.asynccontextmanager
    async def open_pair(copy: _CrossGraphCopy) -> AsyncIterator[tuple[str, Any, str, Any, GraphitiBackend]]:
        async with scratch_graphs('9215') as make_graph:
            source_name, source = make_graph('cross_source')
            target_name, target = make_graph('cross_target')
            await create_fact_embedding_index(target)
            await source.query(_ENTITY, {'nodes': ['A', 'B']})
            await target.query(_ENTITY, {'nodes': list(copy.target_nodes)})
            async with live_backends(mock_config) as make_backend:
                yield source_name, source, target_name, target, make_backend(())

    return open_pair


@every_cross_graph_copy
@pytest.mark.asyncio
async def test_a_cross_graph_copy_carries_every_stored_property_and_its_type(
    copy, cross_graph_pair,
):
    async with cross_graph_pair(copy) as (source_name, source, target_name, target, backend):
        await seed_relates_to_edge(source, 'A', 'B', _CROSS_GRAPH_EDGE, embedding=_EMBEDDING)
        before = await stored_property_types(source, 'e1')
        tokens_before = await compact_embedding_tokens(source_name, source, 'e1')

        await copy.run(backend, source_name, target_name)

        after = await stored_property_types(target, await _sole_edge_uuid(target, 'A', 'B'))
        tokens_after = await compact_embedding_tokens(target_name, target, 'e1')
        indexed = await vector_index_returns(target, 'e1', _EMBEDDING)

    assert {**before, 'group_id': (copy.written_group_id, 'String')} == after
    assert after['fact_embedding'][1] == 'Vectorf32'
    assert tokens_after == tokens_before
    assert indexed


@every_cross_graph_copy
@pytest.mark.asyncio
async def test_a_cross_graph_copy_of_an_edge_without_an_embedding_arrives_without_one(
    copy, cross_graph_pair,
):
    async with cross_graph_pair(copy) as (source_name, source, target_name, target, backend):
        await seed_relates_to_edge(source, 'A', 'B', _CROSS_GRAPH_EDGE, embedding=None)

        await copy.run(backend, source_name, target_name)

        after = await stored_property_types(target, await _sole_edge_uuid(target, 'A', 'B'))

    assert 'fact_embedding' not in after
    assert after['x_note'] == ('carried', 'String')


@pytest.mark.asyncio
async def test_a_legacy_list_embedding_is_refused_cross_graph_and_nothing_is_written(
    cross_graph_pair,
):
    copy = _CROSS_GRAPH_COPIES['merge-foreign-duplicate']
    async with cross_graph_pair(copy) as (source_name, source, target_name, target, backend):
        await seed_relates_to_edge(
            source, 'A', 'B', _CROSS_GRAPH_EDGE, embedding=[0.5, 0.25], legacy_list_embedding=True,
        )

        with pytest.raises(ValueError):
            await copy.run(backend, source_name, target_name)

        copies = await target.ro_query('MATCH ()-[e:RELATES_TO]->() RETURN count(e)')

    assert copies.result_set == [[0]]
