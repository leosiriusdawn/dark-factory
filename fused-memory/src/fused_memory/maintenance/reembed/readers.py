"""Read each family's in-scope records and derive the text each was embedded from; None marks a textless record."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass

from qdrant_client import AsyncQdrantClient
from qdrant_client.models import Record
from shared.project_layout import tasks_db

from fused_memory.backends.graph_access import GraphAccess, paged_ro_query
from fused_memory.backends.graphiti_client import ReadCompleteness, apply_incompleteness_policy
from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.config.schema import TaskmasterConfig
from fused_memory.maintenance.reembed.derivation import (
    curator_text,
    graph_record_text,
    mem0_payload_text,
)
from fused_memory.maintenance.reembed.graph_vectors import (
    DEFAULT_PAGING,
    SERVER_TIMEOUT_MS,
    GraphPaging,
    GraphVectorProperty,
)
from fused_memory.middleware.task_curator import flatten_task_tree

_SCROLL_PAGE = 1000
_GRAPH_OP = 'reembed.read_texts'


@dataclass(frozen=True)
class RecordText:
    record_id: str
    text: str | None


@dataclass(frozen=True)
class GraphTexts:
    records: tuple[RecordText, ...]
    completeness: ReadCompleteness


class TaskStoreAbsent(RuntimeError):
    def __init__(self, project_root: str) -> None:
        self.project_root = project_root
        super().__init__(f'project root {project_root!r} has no task store at {tasks_db(project_root)}')


async def read_mem0_texts(qdrant: AsyncQdrantClient, collection: str) -> list[RecordText]:
    return [
        RecordText(str(point.id), mem0_payload_text(point.payload))
        async for page in _mem0_pages(qdrant, collection)
        for point in page
    ]


async def count_textless_mem0_points(qdrant: AsyncQdrantClient, collection: str) -> int:
    """How many points carry no derivable text, counted page by page without keeping any text."""
    return sum([
        sum(mem0_payload_text(point.payload) is None for point in page)
        async for page in _mem0_pages(qdrant, collection)
    ])


async def _mem0_pages(qdrant: AsyncQdrantClient, collection: str) -> AsyncIterator[list[Record]]:
    offset = None
    while True:
        points, offset = await qdrant.scroll(
            collection, limit=_SCROLL_PAGE, offset=offset, with_payload=['data'], with_vectors=False,
        )
        yield points
        if offset is None:
            return


async def read_curator_texts(project_root: str) -> list[RecordText]:
    """Every task under every tag of the root's store; never creates a missing store."""
    if not await asyncio.to_thread(tasks_db(project_root).is_file):
        raise TaskStoreAbsent(project_root)
    backend = SqliteTaskBackend(TaskmasterConfig(project_root=project_root))
    await backend.start()
    try:
        tasks = [
            task
            for tag in await backend.list_tags(project_root)
            for task in flatten_task_tree(await backend.get_tasks(project_root, tag=tag))
        ]
    finally:
        await backend.close()
    distinct = dict.fromkeys(RecordText(str(task.get('id', '')), curator_text(task)) for task in tasks)
    return list(distinct)


async def read_graph_texts(
    graph_access: GraphAccess, graph: str, prop: GraphVectorProperty, *, paging: GraphPaging = DEFAULT_PAGING,
) -> GraphTexts:
    query = prop.text_read()
    paged = await paged_ro_query(
        graph_access.graph(graph), query.page_template, query.census_cypher, op=_GRAPH_OP,
        page_size=paging.page_size, max_pages=paging.max_pages, server_timeout_ms=SERVER_TIMEOUT_MS,
    )
    apply_incompleteness_policy(
        paged, method=_GRAPH_OP, group_id=graph, returned_count=len(paged.rows),
        noun=f'{prop.name} texts', consequence='they cannot stand for every vector to re-embed',
    )
    return GraphTexts(
        tuple(RecordText(str(uuid), graph_record_text(text)) for uuid, text in paged.rows),
        ReadCompleteness.of(paged),
    )
