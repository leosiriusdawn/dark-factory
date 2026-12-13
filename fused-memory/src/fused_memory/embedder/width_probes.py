"""Read-only store probes for the embedder width guard, and the store reads C0 classifies with.

Every probe answers one of three outcomes: ``ok``, ``mismatch`` or ``unknown``. A container the
store does not hold is ``ok``: it holds no vector of any width. Anything that is not a positive
answer either way (a timeout, a connection error, an unexpected reply) is ``unknown``, never a
mismatch. No probe writes anything.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING

from qdrant_client.models import VectorParams
from redis.exceptions import ResponseError

from fused_memory.backends.graph_access import GraphAccess

if TYPE_CHECKING:
    from qdrant_client import AsyncQdrantClient

PROBE_SERVER_TIMEOUT_MS = 20_000
"""FalkorDB's server-side TIMEOUT for one probe or existence read, below the default 30 s read budget.

Explicit because the module default (1000 ms) has killed whole-graph scans
(plans/local-embedder-cutover-prd.md §2 fact 2 and C2). Measured 2026-12-11 on production
dark_factory (86784 Entity, 119765 RELATES_TO vectors): 4.8 s and 3.4 s for the two typed probes
alone, and a 10 s TIMEOUT expired under load.
"""

VECTOR_DIMENSION_MISMATCH_PREFIX = 'Vector dimension mismatch'
"""How FalkorDB's reply begins when ``vec.euclideanDistance`` meets vectors of two widths (measured 2026-12-11)."""

_PROBE_OP = 'embedder_width_probe'
_INVENTORY_OP = 'embedder_scope_inventory'

_ENTITY_NAME_VECTORS = 'MATCH (n:Entity) WHERE n.name_embedding IS NOT NULL'
_RELATES_TO_FACT_VECTORS = 'MATCH ()-[r:RELATES_TO]->() WHERE r.fact_embedding IS NOT NULL'

_TYPED_PROBES = (
    f'{_ENTITY_NAME_VECTORS} RETURN count(vec.euclideanDistance(n.name_embedding, vecf32($zeros)))',
    f'{_RELATES_TO_FACT_VECTORS} RETURN count(vec.euclideanDistance(r.fact_embedding, vecf32($zeros)))',
)
_VECTOR_EXISTENCE_READS = (
    f'{_ENTITY_NAME_VECTORS} RETURN 1 LIMIT 1',
    f'{_RELATES_TO_FACT_VECTORS} RETURN 1 LIMIT 1',
)


class ProbeOutcome(StrEnum):
    OK = 'ok'
    MISMATCH = 'mismatch'
    UNKNOWN = 'unknown'


@dataclass(frozen=True)
class WidthProbeResult:
    outcome: ProbeOutcome
    live: int | None = None
    cause: str | None = None


def is_vector_dimension_mismatch(exc: BaseException) -> bool:
    """The one parse of FalkorDB's reply text: does this error report vectors of another width."""
    return isinstance(exc, ResponseError) and str(exc).startswith(VECTOR_DIMENSION_MISMATCH_PREFIX)


def _unknown(exc: BaseException) -> WidthProbeResult:
    return WidthProbeResult(ProbeOutcome.UNKNOWN, cause=f'{type(exc).__name__}: {exc}')


async def probe_graph_width(
    graph_access: GraphAccess, name: str, *, width: int, server_timeout_ms: int,
) -> WidthProbeResult:
    """Ask FalkorDB whether every Entity name and RELATES_TO fact vector in graph *name* is *width* wide."""
    try:
        if name not in await graph_access.list_graphs():
            return WidthProbeResult(ProbeOutcome.OK)
        graph = graph_access.graph(name)
        for cypher in _TYPED_PROBES:
            await graph.ro_query(
                cypher, {'zeros': [0.0] * width}, op=_PROBE_OP, server_timeout_ms=server_timeout_ms,
            )
    except Exception as exc:  # every failure is classified, none propagates
        if is_vector_dimension_mismatch(exc):
            return WidthProbeResult(ProbeOutcome.MISMATCH)
        return _unknown(exc)
    return WidthProbeResult(ProbeOutcome.OK)


async def probe_collection_width(client: AsyncQdrantClient, name: str, *, width: int) -> WidthProbeResult:
    """Compare Qdrant collection *name*'s configured vector size with *width*."""
    try:
        if not await client.collection_exists(name):
            return WidthProbeResult(ProbeOutcome.OK)
        vectors = (await client.get_collection(name)).config.params.vectors
    except Exception as exc:  # every failure is classified, none propagates
        return _unknown(exc)
    if not isinstance(vectors, VectorParams) or not isinstance(vectors.size, int):
        return WidthProbeResult(
            ProbeOutcome.UNKNOWN, cause=f'collection {name!r} has no single sized vector config: {vectors!r}',
        )
    if vectors.size == width:
        return WidthProbeResult(ProbeOutcome.OK)
    return WidthProbeResult(ProbeOutcome.MISMATCH, live=vectors.size)


class FalkorQdrantInventory:
    """``embedder/scope.py::StoreInventory`` over a GraphAccess and an async Qdrant client; read-only."""

    def __init__(
        self, graph_access: GraphAccess, qdrant: AsyncQdrantClient, *, server_timeout_ms: int = PROBE_SERVER_TIMEOUT_MS,
    ) -> None:
        self._graph_access = graph_access
        self._qdrant = qdrant
        self._server_timeout_ms = server_timeout_ms

    async def list_graphs(self) -> list[str]:
        return list(await self._graph_access.list_graphs())

    async def graph_has_vectors(self, name: str) -> bool:
        graph = self._graph_access.graph(name)
        for cypher in _VECTOR_EXISTENCE_READS:
            result = await graph.ro_query(
                cypher, op=_INVENTORY_OP, server_timeout_ms=self._server_timeout_ms,
            )
            if result.result_set:
                return True
        return False

    async def list_collections(self) -> list[str]:
        return [collection.name for collection in (await self._qdrant.get_collections()).collections]

    async def collection_point_count(self, name: str) -> int:
        return (await self._qdrant.count(name, exact=False)).count
