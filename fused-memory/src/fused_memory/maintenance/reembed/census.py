"""The read-only census: per in-scope container, and per graph vector property, a width histogram and a count.

A graph property's widths are read probe-first. One sampled vector gives a width W, and one typed
``count(vec.euclideanDistance(v, vecf32(zeros_W)))`` proves every vector is W wide: a single
aggregate row, which no result-set cap can truncate. Only FalkorDB's dimension-mismatch reply
sends the census to page every vector and build the histogram client-side.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from qdrant_client import AsyncQdrantClient
from qdrant_client.models import VectorParams

from fused_memory.backends.graph_access import GraphHandle, paged_ro_query
from fused_memory.backends.graphiti_client import apply_incompleteness_policy
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.embedder.scope import EmbedderScope
from fused_memory.embedder.width import ContainerFamily
from fused_memory.embedder.width_probes import is_vector_dimension_mismatch
from fused_memory.maintenance.reembed.context import EngineStores, read_scope
from fused_memory.maintenance.reembed.derivation import mem0_payload_text
from fused_memory.maintenance.reembed.graph_vectors import (
    DEFAULT_PAGING,
    GRAPH_VECTOR_PROPERTIES,
    SERVER_TIMEOUT_MS,
    GraphPaging,
    GraphVectorProperty,
)
from fused_memory.maintenance.reembed.profiles import ResolvedRegistry

_OP = 'reembed.census'
_SCROLL_PAGE = 1000


class CollectionShapeUnsupported(RuntimeError):
    pass


@dataclass(frozen=True)
class CensusRow:
    family: ContainerFamily
    container: str
    vector_property: GraphVectorProperty | None
    widths: tuple[tuple[int, int], ...]
    count: int
    complete: bool = True
    incomplete_kind: str | None = None
    textless: int | None = None

    def label(self) -> str:
        suffix = '' if self.vector_property is None else f'.{self.vector_property.name}'
        return f'{self.family} {self.container}{suffix}'

    def as_json(self) -> dict[str, Any]:
        return {
            'family': str(self.family),
            'container': self.container,
            'vector_property': None if self.vector_property is None else self.vector_property.name,
            'widths': {str(width): count for width, count in self.widths},
            'count': self.count,
            'complete': self.complete,
            'incomplete_kind': self.incomplete_kind,
            'textless': self.textless,
        }

    def render_text(self) -> str:
        widths = ', '.join(f'{width}: {count}' for width, count in self.widths) or 'none'
        state = 'complete' if self.complete else f'INCOMPLETE ({self.incomplete_kind})'
        textless = '' if self.textless is None else f'; textless {self.textless}'
        return f'{self.label()}: {self.count} vectors, widths {{{widths}}}, {state}{textless}'


@dataclass(frozen=True)
class Census:
    registry: ResolvedRegistry
    scope: EmbedderScope
    rows: tuple[CensusRow, ...]

    @property
    def clean(self) -> bool:
        return all(row.complete for row in self.rows) and not self.scope.unclassified

    def as_json(self) -> dict[str, Any]:
        return {
            'registry': self.registry.as_status(),
            'clean': self.clean,
            'rows': [row.as_json() for row in self.rows],
            'scope': self.scope.as_status(),
        }

    def render_text(self) -> str:
        return '\n'.join([
            self.registry.header(),
            *(row.render_text() for row in self.rows),
            *(f'excluded: {e.container} ({e.store}) by {e.pattern!r}: {e.reason}' for e in self.scope.excluded),
            *(f'unrooted curator: {name}' for name in self.scope.unrooted_curator),
            *(f'UNCLASSIFIED: {u.container} ({u.store}): {u.cause}' for u in self.scope.unclassified),
            f'clean: {"yes" if self.clean else "no"}',
        ])


async def run_census(
    config: FusedMemoryConfig,
    registry: ResolvedRegistry,
    stores: EngineStores,
    *,
    paging: GraphPaging = DEFAULT_PAGING,
) -> Census:
    scope = await read_scope(config, registry, stores)
    rows = [
        *[await _mem0_row(stores.qdrant, name) for name in scope.qdrant_mem0],
        *[
            await _qdrant_row(stores.qdrant, ContainerFamily.QDRANT_CURATOR, curator.collection)
            for curator in scope.qdrant_curator
        ],
    ]
    for graph_name in scope.graphs:
        graph = stores.graph_access.graph(graph_name)
        rows.extend([await _graph_row(graph, prop, paging) for prop in GRAPH_VECTOR_PROPERTIES])
    return Census(registry, scope, tuple(rows))


async def _qdrant_row(qdrant: AsyncQdrantClient, family: ContainerFamily, name: str) -> CensusRow:
    vectors = (await qdrant.get_collection(name)).config.params.vectors
    if not isinstance(vectors, VectorParams):
        raise CollectionShapeUnsupported(f'collection {name!r} has no single vector config: {vectors!r}')
    count = (await qdrant.count(name, exact=True)).count
    return CensusRow(family, name, None, _uniform(vectors.size, count), count)


async def _mem0_row(qdrant: AsyncQdrantClient, name: str) -> CensusRow:
    row = await _qdrant_row(qdrant, ContainerFamily.QDRANT_MEM0, name)
    textless = 0
    offset: Any = None
    while True:
        points, offset = await qdrant.scroll(
            name, limit=_SCROLL_PAGE, offset=offset, with_payload=['data'], with_vectors=False,
        )
        textless += sum(mem0_payload_text(point.payload) is None for point in points)
        if offset is None:
            break
    return CensusRow(row.family, row.container, None, row.widths, row.count, textless=textless)


async def _graph_row(graph: GraphHandle, prop: GraphVectorProperty, paging: GraphPaging) -> CensusRow:
    sample = (await graph.ro_query(prop.sample_cypher, op=_OP, server_timeout_ms=SERVER_TIMEOUT_MS)).result_set
    if not sample:
        return CensusRow(ContainerFamily.GRAPH, graph.name, prop, (), 0)
    width = len(sample[0][0])
    try:
        counted = await graph.ro_query(
            prop.typed_count_cypher, {'zeros': [0.0] * width}, op=_OP, server_timeout_ms=SERVER_TIMEOUT_MS,
        )
    except Exception as exc:
        if not is_vector_dimension_mismatch(exc):
            raise
        return await _paged_graph_row(graph, prop, paging)
    count = int(counted.result_set[0][0])
    return CensusRow(ContainerFamily.GRAPH, graph.name, prop, _uniform(width, count), count)


async def _paged_graph_row(graph: GraphHandle, prop: GraphVectorProperty, paging: GraphPaging) -> CensusRow:
    query = prop.vector_read()
    paged = await paged_ro_query(
        graph, query.page_template, query.census_cypher, op=_OP,
        page_size=paging.page_size, max_pages=paging.max_pages, server_timeout_ms=SERVER_TIMEOUT_MS,
    )
    apply_incompleteness_policy(
        paged, method=_OP, group_id=graph.name, returned_count=len(paged.rows),
        noun=f'{prop.name} vectors', consequence='their width histogram is not a census',
    )
    return CensusRow(
        ContainerFamily.GRAPH, graph.name, prop,
        _histogram(len(row[1]) for row in paged.rows), len(paged.rows),
        complete=paged.complete, incomplete_kind=paged.incomplete_kind,
    )


def _uniform(width: int, count: int) -> tuple[tuple[int, int], ...]:
    return ((width, count),) if count else ()


def _histogram(widths: Iterable[int]) -> tuple[tuple[int, int], ...]:
    return tuple(sorted(Counter(widths).items()))
