"""The one place the engine writes graph vectors: batched in-place SETs, width-checked, each batch's match count checked."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from fused_memory.backends.graph_access import GraphHandle
from fused_memory.embedder.width import ContainerFamily, require_vector_width
from fused_memory.maintenance.reembed.graph_vectors import SERVER_TIMEOUT_MS, GraphVectorProperty

DEFAULT_WRITE_BATCH = 64
_WRITE_OP = 'reembed.apply'


@dataclass(frozen=True, slots=True)
class VectorRow:
    uuid: str
    vector: Sequence[float]


class GraphWriteShort(RuntimeError):
    """A write batch matched fewer records than it carried: some planned record no longer exists."""

    def __init__(self, *, graph: str, vector_property: str, expected: int, matched: int) -> None:
        self.graph = graph
        self.vector_property = vector_property
        self.expected = expected
        self.matched = matched
        super().__init__(
            f'graph {graph!r}: a {vector_property} write batch of {expected} records matched {matched}; '
            'the graph changed since apply planned it'
        )


async def write_graph_vectors(
    graph: GraphHandle,
    prop: GraphVectorProperty,
    rows: Sequence[VectorRow],
    *,
    width: int,
    batch_size: int = DEFAULT_WRITE_BATCH,
) -> int:
    """SET each row's vector on its record, *batch_size* rows per statement; returns how many were written."""
    for start in range(0, len(rows), batch_size):
        batch = rows[start:start + batch_size]
        for row in batch:
            require_vector_width(len(row.vector), expected=width, family=ContainerFamily.GRAPH, container=graph.name)
        result = await graph.query(
            prop.write,
            {'rows': [{'uuid': row.uuid, 'v': list(row.vector)} for row in batch]},
            op=_WRITE_OP,
            server_timeout_ms=SERVER_TIMEOUT_MS,
        )
        matched = result.result_set[0][0] if result.result_set else 0
        if matched != len(batch):
            raise GraphWriteShort(graph=graph.name, vector_property=prop.name, expected=len(batch), matched=matched)
    return len(rows)
