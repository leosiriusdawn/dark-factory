"""What a live-FalkorDB test needs to seed a RELATES_TO edge and read back exactly what it stores.

Lives outside any test module, imported by name, so test files never import
each other.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any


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
