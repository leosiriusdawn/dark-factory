"""Every cross-graph RELATES_TO recreate in ``fused_memory.maintenance.cross_graph_move``
carries every stored property of the source edge to the target copy, custom
attributes included, rewriting only ``group_id`` where the site does. Among
them are ``expired_at`` (with ``invalid_at`` NULL) and the merge audit stamps
``superseded_edge_uuid`` / ``reassigned_from_node_uuid``; what ``expired_at``
protects is in ``fused_memory/backends/relates_to_schema.py``. The
``fact_embedding`` is never carried in the property map: the copy re-asserts it
from the byte-exact ``--compact`` reply. The live round trip is
tests/test_relates_to_relocation_parity.py.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest
from _fm_helpers import (
    extract_cypher,
    extract_params,
)
from _graph_access_fake import FakeGraphAccess
from _relates_to_doubles import EdgeFixture, answer_edge_read, written_edge_properties

from fused_memory.maintenance import cross_graph_move
from fused_memory.maintenance.cross_graph_move import (
    merge_foreign_duplicate,
    move_entity_across_graphs,
    recreate_subgraph_relationships,
)

SOURCE_GRAPH = 'carry_source'
TARGET_GRAPH = 'carry_target'
NODE_UUID = 'node-carry-0001'
OTHER_NODE_UUID = 'node-carry-0002'
THIRD_NODE_UUID = 'node-carry-0003'
RESTORED_EDGE_UUID = 'edge-restored-0001'
PLAIN_EDGE_UUID = 'edge-plain-0002'

RESTORED_EXPIRED_AT = '2026-01-02T03:04:05Z'
SUPERSEDED_EDGE_UUID = 'edge-superseded-0001'
REASSIGNED_FROM_NODE_UUID = 'node-reassigned-from-0001'

NODE_ROW = [NODE_UUID, 'Alice', SOURCE_GRAPH, 'Alice is a person.', '2026-01-01T00:00:00+00:00']

RESTORED_EDGE = EdgeFixture(
    src_uuid=NODE_UUID,
    dst_uuid=OTHER_NODE_UUID,
    properties={
        'uuid': RESTORED_EDGE_UUID,
        'name': 'is_related_to',
        'fact': 'Alice is related to Bob.',
        'valid_at': '2026-01-01T00:00:00+00:00',
        'invalid_at': None,
        'expired_at': RESTORED_EXPIRED_AT,
        'created_at': '2026-01-01T00:00:00+00:00',
        'group_id': SOURCE_GRAPH,
        'episodes': ['episode-carry-1'],
        'superseded_edge_uuid': SUPERSEDED_EDGE_UUID,
        'reassigned_from_node_uuid': REASSIGNED_FROM_NODE_UUID,
        'x_weight': 3,
        'x_tags': ['a', 'b'],
        'x_flag': True,
        # As the client decodes a Vectorf32: lossy, so it must never be written.
        'fact_embedding': [0.500000059604645, 0.25],
    },
)

PLAIN_EDGE = EdgeFixture(
    src_uuid=NODE_UUID,
    dst_uuid=THIRD_NODE_UUID,
    properties={
        'uuid': PLAIN_EDGE_UUID,
        'name': 'is_related_to',
        'fact': 'Alice is related to Carol.',
        'valid_at': '2026-01-01T00:00:00+00:00',
        'invalid_at': None,
        'created_at': '2026-01-01T00:00:00+00:00',
        'group_id': SOURCE_GRAPH,
        'episodes': ['episode-carry-2'],
    },
)


@pytest.fixture
def fixed_fact_embedding(monkeypatch, mock_config):
    """Every source vector reads back as one 2-wide embedding, and the configured width is 2."""
    mock_config.embedder.dimensions = 2
    monkeypatch.setattr(
        cross_graph_move, '_read_compact_vector', AsyncMock(return_value='[0.5, 0.25]'),
    )


def _spec(uuid: str, disposition: str) -> dict:
    return {
        'uuid': uuid, 'disposition': disposition,
        'source_graph': SOURCE_GRAPH, 'target_graph': TARGET_GRAPH,
    }


def _relates_to_writes(graph: MagicMock) -> dict[str, tuple[dict, str]]:
    """Each RELATES_TO CREATE on *graph* as (written properties, Cypher), keyed by edge uuid."""
    writes = {}
    for call in graph.query.call_args_list:
        cypher = extract_cypher(call)
        if 'RELATES_TO' in cypher and 'CREATE' in cypher:
            written = written_edge_properties(cypher, extract_params(call))
            writes[written['uuid']] = (written, cypher)
    return writes


def _assert_restored_signature_and_stamps(written: dict) -> None:
    assert written['uuid'] == RESTORED_EDGE_UUID
    assert written.get('expired_at') == RESTORED_EXPIRED_AT
    assert written.get('invalid_at') is None
    assert written.get('superseded_edge_uuid') == SUPERSEDED_EDGE_UUID
    assert written.get('reassigned_from_node_uuid') == REASSIGNED_FROM_NODE_UUID


def _assert_carries_every_stored_property(
    write: tuple[dict, str], edge: EdgeFixture, *, group_id: str,
) -> None:
    """*write* carries *edge*'s stored map verbatim but for *group_id*, and re-asserts the embedding."""
    written, cypher = write
    stored = {prop: value for prop, value in edge.properties.items() if value is not None}
    stored.pop('fact_embedding', None)
    assert 'fact_embedding' not in written
    assert written == {**stored, 'group_id': group_id}
    assert 'r.fact_embedding = vecf32([0.5, 0.25])' in cypher


@pytest.mark.asyncio
async def test_move_entity_across_graphs_carries_restored_signature_and_audit_stamps(
    mock_config, make_backend, make_graph_mock, fixed_fact_embedding,
):
    source = make_graph_mock()

    async def _source_reads(cypher, params=None):
        if 'RELATES_TO' in cypher:
            return answer_edge_read(cypher, RESTORED_EDGE, PLAIN_EDGE)
        if 'MENTIONS' in cypher:
            return MagicMock(result_set=[])
        return MagicMock(result_set=[NODE_ROW])

    source.ro_query = AsyncMock(side_effect=_source_reads)
    target = make_graph_mock()
    backend = make_backend(
        mock_config, graph_access=FakeGraphAccess({SOURCE_GRAPH: source, TARGET_GRAPH: target}),
    )

    await move_entity_across_graphs(backend, NODE_UUID, SOURCE_GRAPH, TARGET_GRAPH)

    writes = _relates_to_writes(target)
    _assert_restored_signature_and_stamps(writes[RESTORED_EDGE_UUID][0])
    _assert_carries_every_stored_property(
        writes[RESTORED_EDGE_UUID], RESTORED_EDGE, group_id=SOURCE_GRAPH,
    )
    plain, _cypher = writes[PLAIN_EDGE_UUID]
    assert plain.get('expired_at') is None
    assert plain.get('superseded_edge_uuid') is None
    assert plain.get('reassigned_from_node_uuid') is None


@pytest.mark.asyncio
async def test_phase_b_move_pass_carries_restored_signature_and_audit_stamps(
    mock_config, make_backend, make_graph_mock, fixed_fact_embedding,
):
    source = make_graph_mock()

    async def _source_reads(cypher, params=None):
        if 'RELATES_TO' in cypher:
            return answer_edge_read(cypher, RESTORED_EDGE)
        return MagicMock(result_set=[])

    source.ro_query = AsyncMock(side_effect=_source_reads)
    target = make_graph_mock()
    target.ro_query = AsyncMock(return_value=MagicMock(result_set=[]))
    target.query = AsyncMock(return_value=MagicMock(relationships_created=1))
    backend = make_backend(
        mock_config, graph_access=FakeGraphAccess({SOURCE_GRAPH: source, TARGET_GRAPH: target}),
    )

    result = await recreate_subgraph_relationships(
        backend, [_spec(NODE_UUID, 'MOVE'), _spec(OTHER_NODE_UUID, 'MOVE')],
    )

    assert result.edges_recreated == 1
    write = _relates_to_writes(target)[RESTORED_EDGE_UUID]
    _assert_restored_signature_and_stamps(write[0])
    _assert_carries_every_stored_property(write, RESTORED_EDGE, group_id=TARGET_GRAPH)


@pytest.mark.asyncio
async def test_phase_b_merge_fold_carries_restored_signature_and_audit_stamps(
    mock_config, make_backend, make_graph_mock, fixed_fact_embedding,
):
    wrong = make_graph_mock()

    async def _wrong_reads(cypher, params=None):
        if 'RELATES_TO' in cypher:
            return answer_edge_read(cypher, RESTORED_EDGE)
        return MagicMock(result_set=[])

    wrong.ro_query = AsyncMock(side_effect=_wrong_reads)
    home = make_graph_mock()
    home.ro_query = AsyncMock(return_value=MagicMock(result_set=[]))
    home.query = AsyncMock(return_value=MagicMock(relationships_created=1))
    backend = make_backend(
        mock_config, graph_access=FakeGraphAccess({SOURCE_GRAPH: wrong, TARGET_GRAPH: home}),
    )

    await recreate_subgraph_relationships(backend, [_spec(NODE_UUID, 'MERGE')])

    write = _relates_to_writes(home)[RESTORED_EDGE_UUID]
    _assert_restored_signature_and_stamps(write[0])
    _assert_carries_every_stored_property(write, RESTORED_EDGE, group_id=SOURCE_GRAPH)


@pytest.mark.asyncio
async def test_merge_foreign_duplicate_carries_restored_signature_and_audit_stamps(
    mock_config, make_backend, make_graph_mock, fixed_fact_embedding,
):
    wrong = make_graph_mock()
    wrong.ro_query = AsyncMock(
        side_effect=lambda cypher, params=None: answer_edge_read(cypher, RESTORED_EDGE),
    )
    home = make_graph_mock()
    home.ro_query = AsyncMock(side_effect=[
        MagicMock(result_set=[]),
        MagicMock(result_set=[[RESTORED_EDGE_UUID]]),
    ])
    backend = make_backend(
        mock_config, graph_access=FakeGraphAccess({SOURCE_GRAPH: wrong, TARGET_GRAPH: home}),
    )

    await merge_foreign_duplicate(backend, NODE_UUID, SOURCE_GRAPH, TARGET_GRAPH)

    write = _relates_to_writes(home)[RESTORED_EDGE_UUID]
    _assert_restored_signature_and_stamps(write[0])
    _assert_carries_every_stored_property(write, RESTORED_EDGE, group_id=SOURCE_GRAPH)


@pytest.mark.parametrize('row', [
    ['edge-x', NODE_UUID, OTHER_NODE_UUID],
    [{'name': 'edge-x'}, NODE_UUID, OTHER_NODE_UUID],
    [{'uuid': 'edge-x'}, NODE_UUID],
], ids=['properties-not-a-mapping', 'properties-without-uuid', 'two-cells'])
@pytest.mark.asyncio
async def test_a_malformed_edge_read_row_fails_loudly_before_any_mutation(
    row, mock_config, make_backend, make_graph_mock, fixed_fact_embedding,
):
    wrong = make_graph_mock()
    wrong.ro_query = AsyncMock(return_value=MagicMock(result_set=[row]))
    home = make_graph_mock()
    backend = make_backend(
        mock_config, graph_access=FakeGraphAccess({SOURCE_GRAPH: wrong, TARGET_GRAPH: home}),
    )

    with pytest.raises(ValueError) as excinfo:
        await merge_foreign_duplicate(backend, NODE_UUID, SOURCE_GRAPH, TARGET_GRAPH)

    assert 'edge-x' in str(excinfo.value)
    home.query.assert_not_awaited()
    wrong.query.assert_not_awaited()
