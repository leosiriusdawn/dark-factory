"""What a live-FalkorDB test needs to seed a RELATES_TO edge and read back exactly what it stores.

Lives outside any test module, imported by name, so test files never import
each other.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from _fm_falkor_live import await_index_operational

PRODUCTION_EMBEDDING_DIM = 1536

# falkordb.query_result.ResultSetScalarTypes.VALUE_VECTORF32, the compact-reply
# tag of a Vectorf32 cell.
_COMPACT_VECTORF32_TAG = 12


def float32_exact_embedding(seed: int, dimension: int = PRODUCTION_EMBEDDING_DIM) -> list[float]:
    """A deterministic, non-zero *dimension*-vector whose every component is exact in float32."""
    return [((index * 37 + seed) % 2001 - 1000) / 1024 for index in range(dimension)]


async def create_fact_embedding_index(graph, dimension: int = PRODUCTION_EMBEDDING_DIM) -> None:
    """Create the RELATES_TO ``fact_embedding`` vector index and wait until FalkorDB has built it."""
    await graph.query(
        'CREATE VECTOR INDEX FOR ()-[e:RELATES_TO]-() ON (e.fact_embedding) '
        f"OPTIONS {{dimension: {dimension}, similarityFunction: 'cosine'}}"
    )
    await await_index_operational(graph)


async def seed_relates_to_edge(
    graph,
    src: str,
    dst: str,
    properties: Mapping[str, Any],
    *,
    embedding: list[float] | None,
    legacy_list_embedding: bool = False,
) -> None:
    """Create ``(src)-[:RELATES_TO]->(dst)`` storing *properties*, MERGEing both endpoints by uuid.

    *embedding* becomes the edge's ``fact_embedding``: a Vectorf32, or a plain
    List when *legacy_list_embedding*, or nothing at all when None.
    """
    embedding_clause = ''
    if embedding is not None:
        stored_embedding = '$embedding' if legacy_list_embedding else 'vecf32($embedding)'
        embedding_clause = f', e.fact_embedding = {stored_embedding}'
    await graph.query(
        'MERGE (a:Entity {uuid: $src}) MERGE (b:Entity {uuid: $dst}) '
        'CREATE (a)-[e:RELATES_TO]->(b) SET e = $stored' + embedding_clause,
        {'src': src, 'dst': dst, 'stored': dict(properties), 'embedding': embedding},
    )


async def stored_property_types(graph, edge_uuid: str) -> dict[str, tuple[Any, str]]:
    """Every property the edge *edge_uuid* stores, as ``{key: (client-decoded value, typeOf)}``."""
    reply = await graph.ro_query(
        'MATCH ()-[e:RELATES_TO {uuid: $uuid}]->() UNWIND keys(e) AS k RETURN k, e[k], typeOf(e[k])',
        {'uuid': edge_uuid},
    )
    return {key: (value, type_name) for key, value, type_name in reply.result_set}


async def compact_embedding_tokens(graph_name: str, graph, edge_uuid: str) -> list[str]:
    """The edge's Vectorf32 ``fact_embedding`` as the exact tokens of a raw ``--compact`` reply.

    Issued straight through ``execute_command``, independent of the transport
    ``maintenance/cross_graph_move.py`` uses, so it can judge that transport.
    """
    reply = await graph.execute_command(
        'GRAPH.RO_QUERY', graph_name,
        f"MATCH ()-[e:RELATES_TO {{uuid: '{edge_uuid}'}}]->() RETURN e.fact_embedding",
        '--compact',
    )
    [[(scalar_type, tokens)]] = reply[1]
    assert scalar_type == _COMPACT_VECTORF32_TAG, f'{edge_uuid} stores no Vectorf32: {reply[1]!r}'
    return [token.decode() if isinstance(token, bytes) else str(token) for token in tokens]


async def vector_index_returns(graph, edge_uuid: str, embedding: list[float]) -> bool:
    """Whether the RELATES_TO vector index finds the edge *edge_uuid* among *embedding*'s neighbours."""
    reply = await graph.ro_query(
        "CALL db.idx.vector.queryRelationships('RELATES_TO', 'fact_embedding', $k, vecf32($q)) "
        'YIELD relationship RETURN relationship.uuid',
        {'k': 10, 'q': embedding},
    )
    return edge_uuid in {found for [found] in reply.result_set}
