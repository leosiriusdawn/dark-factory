"""Bind and read graphiti entity edges with Cypher FalkorDB can plan (tasks 6238, 7714, 6823).

graphiti-core reaches an edge through a labelled-endpoint pattern,
``(n:Entity)-[e:RELATES_TO ...]->(m:Entity)``, which FalkorDB plans as a Node By
Label Scan driving one edge-index scan per Entity node.  Binding the endpoints
from the edge's own topology (``startNode(e)``, ``endNode(e)``) plans no such
scan, while keeping graphiti's ``:Entity`` restriction on both endpoints and the
edge's stored start -> end orientation.  ``bind_entity_endpoints`` builds that
binding for any caller; ``read_entity_edges`` runs it and returns graphiti's own
``EntityEdge`` objects.
"""

from collections.abc import Sequence
from typing import Any

from graphiti_core.driver.driver import GraphDriver
from graphiti_core.edges import EntityEdge, get_entity_edge_from_record

ENTITY_EDGE_RETURN = (
    'e.uuid AS uuid, n.uuid AS source_node_uuid, m.uuid AS target_node_uuid,'
    ' e.group_id AS group_id, e.created_at AS created_at, e.name AS name,'
    ' e.fact AS fact, e.episodes AS episodes, e.expired_at AS expired_at,'
    ' e.valid_at AS valid_at, e.invalid_at AS invalid_at,'
    ' e {.*, fact_embedding: NULL} AS attributes'
)


def bind_entity_endpoints(edges: str, filter_queries: Sequence[str] = ()) -> str:
    """Bind *edges*' ``e`` endpoints from its topology as n (start) -> m (end), both ``:Entity``."""
    return (
        f'{edges} WITH *, startNode(e) AS n, endNode(e) AS m'
        f' WHERE {" AND ".join(["n:Entity", "m:Entity", *filter_queries])}'
    )


async def read_entity_edges(
    driver: GraphDriver,
    edges: str,
    filter_queries: Sequence[str] = (),
    *,
    order_by: str | None = None,
    limit: int | None = None,
    **params: Any,
) -> list[EntityEdge]:
    """Run *edges* (Cypher leaving ``e`` bound, one row per edge) and return the entity edges.

    *filter_queries* are ANDed onto the ``:Entity`` endpoint checks.  Without
    *limit* every row is returned.  The columns and record parsing are
    graphiti's own; the fact embedding is nulled server-side because graphiti
    drops it from the parsed edge anyway.
    """
    ranking = f' ORDER BY {order_by}' if order_by else ''
    cap = ''
    if limit is not None:
        cap = ' LIMIT $limit'
        params['limit'] = limit
    cypher = (
        f'{bind_entity_endpoints(edges, filter_queries)}'
        f' RETURN {ENTITY_EDGE_RETURN}{ranking}{cap}'
    )
    records, _, _ = await driver.execute_query(cypher, routing_='r', **params)
    return [get_entity_edge_from_record(record, driver.provider) for record in records]
