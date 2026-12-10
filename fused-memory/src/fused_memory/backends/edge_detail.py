"""One RELATES_TO edge by uuid, active or retired, with its endpoints and validity.

Endpoints come from topology, not the source/target_node_uuid properties,
which a relocated edge can carry stale: see
graphiti_client.py::GraphitiBackend.reassign_edge.
"""

from dataclasses import dataclass
from typing import Any

from graphiti_core.errors import EdgeNotFoundError

from fused_memory.backends.relates_to_schema import ACTIVE_EDGE_PREDICATE

_EDGE_DETAIL_CYPHER = (
    'MATCH ()-[e:RELATES_TO {uuid: $uuid}]->() '
    'WITH e, startNode(e) AS a, endNode(e) AS b '
    'RETURN e.uuid, e.name, e.fact, a.uuid, a.name, b.uuid, b.name, '
    f'e.valid_at, e.invalid_at, {ACTIVE_EDGE_PREDICATE}'
)


class EdgeUuidNotUniqueError(RuntimeError):
    """More than one RELATES_TO edge carries the uuid; edge uuids are unique graph-wide (tasks 2207/2210)."""


@dataclass(frozen=True, kw_only=True)
class EdgeEndpoint:
    uuid: str
    name: str


@dataclass(frozen=True, kw_only=True)
class EdgeDetail:
    uuid: str
    name: str
    fact: str
    source: EdgeEndpoint
    target: EdgeEndpoint
    valid_at: str | None
    invalid_at: str | None
    active: bool


async def read_edge_detail(reader: Any, edge_uuid: str) -> EdgeDetail:
    """The edge *edge_uuid*; ``active`` is the predicate get_entity filters on.

    *reader* is anything with ``ro_query(cypher, params)``, e.g.
    graph_access.OpBoundReader.

    Raises:
        EdgeNotFoundError: no RELATES_TO edge has that uuid.
        EdgeUuidNotUniqueError: more than one does.
    """
    result = await reader.ro_query(_EDGE_DETAIL_CYPHER, {'uuid': edge_uuid})
    rows = result.result_set
    if not rows:
        raise EdgeNotFoundError(edge_uuid)
    if len(rows) > 1:
        raise EdgeUuidNotUniqueError(
            f'RELATES_TO edge uuid {edge_uuid!r} matched {len(rows)} rows; edge uuids '
            f'are unique graph-wide (tasks 2207/2210), so repair the duplicate uuids'
        )
    (uuid, name, fact, source_uuid, source_name, target_uuid, target_name,
     valid_at, invalid_at, active) = rows[0]
    return EdgeDetail(
        uuid=uuid,
        name=name or '',
        fact=fact or '',
        source=EdgeEndpoint(uuid=source_uuid, name=source_name or ''),
        target=EdgeEndpoint(uuid=target_uuid, name=target_name or ''),
        valid_at=valid_at,
        invalid_at=invalid_at,
        active=bool(active),
    )
