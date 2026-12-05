"""Read graphiti entity nodes from FalkorDB without their name embeddings.

graphiti-core's FalkorDB node projection returns ``properties(n)``, so every
reply carries each node's ``name_embedding``, which falkordb-python parses
float by float and graphiti's record parser then drops.  ``ENTITY_NODE_RETURN``
keeps graphiti's columns and nulls that one property in the reply;
``read_entity_nodes`` runs it and returns graphiti's own ``EntityNode`` objects.
"""

from typing import Any

from graphiti_core.driver.driver import GraphDriver
from graphiti_core.nodes import EntityNode, get_entity_node_from_record

ENTITY_NODE_RETURN = (
    'n.uuid AS uuid, n.name AS name, n.group_id AS group_id,'
    ' n.created_at AS created_at, n.summary AS summary, labels(n) AS labels,'
    ' n {.*, name_embedding: NULL} AS attributes'
)


async def read_entity_nodes(
    driver: GraphDriver,
    nodes: str,
    *,
    order_by: str | None = None,
    limit: int | None = None,
    **params: Any,
) -> list[EntityNode]:
    """Run *nodes* (Cypher leaving ``n`` bound, one row per node) and return the entity nodes.

    Without *limit* every row is returned.  The record parsing is graphiti's own.
    """
    ranking = f' ORDER BY {order_by}' if order_by else ''
    cap = ''
    if limit is not None:
        cap = ' LIMIT $limit'
        params['limit'] = limit
    records, _, _ = await driver.execute_query(
        f'{nodes} RETURN {ENTITY_NODE_RETURN}{ranking}{cap}', routing_='r', **params
    )
    return [get_entity_node_from_record(record, driver.provider) for record in records]
