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
    """One vector property: the population carrying it, its row variable, its text and vector expressions,
    and the batched in-place SET that writes it.

    ``match`` must yield one row per binding of ``row`` (see ``PagedQuery``). ``write`` takes
    ``$rows`` of ``{uuid, v}`` and returns how many records it matched; it is a literal so
    tests/test_vector_write_chokepoints.py sees it as a vector write site. It finds each row through
    the uuid range index every live graph carries; on a graph without one, every row scans its
    whole population.
    """

    name: str
    match: str
    row: str
    text_expr: str
    vector_expr: str
    write: str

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
    write=(
        'UNWIND $rows AS row MATCH (n:Entity {uuid: row.uuid}) '
        'SET n.name_embedding = vecf32(row.v) RETURN count(n)'
    ),
)

RELATES_TO_FACT = GraphVectorProperty(
    name='fact_embedding',
    match='MATCH ()-[e:RELATES_TO]->() WHERE e.fact_embedding IS NOT NULL',
    row='e',
    text_expr='e.fact',
    vector_expr='e.fact_embedding',
    write=(
        'UNWIND $rows AS row MATCH ()-[e:RELATES_TO {uuid: row.uuid}]->() '
        'SET e.fact_embedding = vecf32(row.v) RETURN count(e)'
    ),
)

GRAPH_VECTOR_PROPERTIES = (ENTITY_NAME, RELATES_TO_FACT)
