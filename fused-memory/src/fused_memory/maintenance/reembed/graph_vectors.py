"""The graph's two vector properties, and how the engine reads each: the one table readers, census and apply share."""

from __future__ import annotations

from dataclasses import dataclass

from fused_memory.backends.falkor_read_only import PagedQuery
from fused_memory.backends.paged_read import DEFAULT_READ_PAGE_SIZE, MAX_READ_PAGES
from fused_memory.embedder.width_probes import PROBE_SERVER_TIMEOUT_MS

SERVER_TIMEOUT_MS = PROBE_SERVER_TIMEOUT_MS
"""FalkorDB's own query TIMEOUT on every engine graph read: the width probes' value, for their reason."""


@dataclass(frozen=True)
class GraphPaging:
    """The page bounds of every multi-row engine graph read."""

    page_size: int = DEFAULT_READ_PAGE_SIZE
    max_pages: int = MAX_READ_PAGES


DEFAULT_PAGING = GraphPaging()


@dataclass(frozen=True)
class GraphVectorProperty:
    """One vector property: the population carrying it, its row variable, and its text and vector expressions.

    ``match`` must yield one row per binding of ``row`` (see ``PagedQuery``).
    """

    name: str
    match: str
    row: str
    text_expr: str
    vector_expr: str

    def text_read(self) -> PagedQuery:
        return PagedQuery(self.match, self.row, (f'{self.row}.uuid', self.text_expr))

    def vector_read(self) -> PagedQuery:
        return PagedQuery(self.match, self.row, (f'{self.row}.uuid', self.vector_expr))

    def backup_read(self) -> PagedQuery:
        return PagedQuery(self.match, self.row, (f'{self.row}.uuid', self.text_expr, self.vector_expr))

    @property
    def sample_cypher(self) -> str:
        return f'{self.match} RETURN {self.vector_expr} LIMIT 1'

    @property
    def typed_count_cypher(self) -> str:
        return f'{self.match} RETURN count(vec.euclideanDistance({self.vector_expr}, vecf32($zeros)))'


ENTITY_NAME = GraphVectorProperty(
    name='name_embedding',
    match='MATCH (n:Entity) WHERE n.name_embedding IS NOT NULL',
    row='n',
    text_expr='n.name',
    vector_expr='n.name_embedding',
)

RELATES_TO_FACT = GraphVectorProperty(
    name='fact_embedding',
    match='MATCH ()-[e:RELATES_TO]->() WHERE e.fact_embedding IS NOT NULL',
    row='e',
    text_expr='e.fact',
    vector_expr='e.fact_embedding',
)

GRAPH_VECTOR_PROPERTIES = (ENTITY_NAME, RELATES_TO_FACT)
