"""Run one graphiti read under a RETURN projection the caller chose, and parse it with graphiti's own parser.

``falkor_entity_edges.read_entity_edges`` and
``falkor_entity_nodes.read_entity_nodes`` differ only in their match, their
projection and their record parser; the ranking, the cap and the read routing
live here once.
"""

from collections.abc import Callable
from typing import Any, TypeVar

from graphiti_core.driver.driver import GraphDriver, GraphProvider

Parsed = TypeVar('Parsed')


async def read_projected(
    driver: GraphDriver,
    match: str,
    projection: str,
    parse: Callable[[Any, GraphProvider], Parsed],
    *,
    order_by: str | None,
    limit: int | None,
    params: dict[str, Any],
) -> list[Parsed]:
    """``{match} RETURN {projection}``, ranked by *order_by* and capped at *limit* when given, each record parsed."""
    ranking = f' ORDER BY {order_by}' if order_by else ''
    cap = ''
    if limit is not None:
        cap = ' LIMIT $limit'
        params = {**params, 'limit': limit}
    records, _, _ = await driver.execute_query(
        f'{match} RETURN {projection}{ranking}{cap}', routing_='r', **params
    )
    return [parse(record, driver.provider) for record in records]
