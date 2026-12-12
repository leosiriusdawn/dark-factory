"""Read each family's in-scope records and derive the text each was embedded from; None marks a textless record."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass

from qdrant_client import AsyncQdrantClient
from qdrant_client.models import ExtendedPointId, Record
from shared.project_layout import tasks_db

from fused_memory.backends.graph_access import GraphAccess, paged_ro_query
from fused_memory.backends.graphiti_client import (
    IncompleteEnumerationError,
    ReadCompleteness,
    apply_incompleteness_policy,
)
from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.config.schema import TaskmasterConfig
from fused_memory.maintenance.reembed.backup_store import PointId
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
_RECORDS_OP = 'reembed.read_records'


RecordId = PointId
"""A record's own id: a Qdrant point id unchanged, or a graph uuid, which is a str and so a PointId too."""


@dataclass(frozen=True)
class RecordText:
    record_id: RecordId
    text: str | None


@dataclass(frozen=True)
class GraphRecord:
    record_id: str
    text: str | None
    vector: Sequence[float]


@dataclass(frozen=True)
class GraphTexts:
    records: tuple[RecordText, ...]
    completeness: ReadCompleteness


def qdrant_record_id(point_id: ExtendedPointId) -> RecordId:
    """A Qdrant point id as a record id: an int stays an int, a uuid is its canonical str as Qdrant returns it."""
    return point_id if isinstance(point_id, int | str) else str(point_id)


def graph_uuid(record_id: RecordId) -> str:
    """The graph uuid a record id names at a graph seam; any id that is not a str is a caller's bug."""
    if isinstance(record_id, str):
        return record_id
    raise TypeError(f'record id {record_id!r} is not a graph uuid: graph records are keyed by str uuids')


class TaskStoreAbsent(RuntimeError):
    def __init__(self, project_root: str) -> None:
        self.project_root = project_root
        super().__init__(f'project root {project_root!r} has no task store at {tasks_db(project_root)}')


async def read_mem0_texts(qdrant: AsyncQdrantClient, collection: str) -> list[RecordText]:
    return [
        RecordText(qdrant_record_id(point.id), mem0_payload_text(point.payload))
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


async def read_curator_tasks(project_root: str) -> list[dict]:
    """Every task under every tag of the root's store; never creates a missing store."""
    if not await asyncio.to_thread(tasks_db(project_root).is_file):
        raise TaskStoreAbsent(project_root)
    backend = SqliteTaskBackend(TaskmasterConfig(project_root=project_root))
    await backend.start()
    try:
        return [
            task
            for tag in await backend.list_tags(project_root)
            for task in flatten_task_tree(await backend.get_tasks(project_root, tag=tag))
        ]
    finally:
        await backend.close()


async def read_curator_texts(project_root: str) -> list[RecordText]:
    tasks = await read_curator_tasks(project_root)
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


async def read_graph_records(
    graph_access: GraphAccess, graph: str, prop: GraphVectorProperty, *, paging: GraphPaging = DEFAULT_PAGING,
) -> list[GraphRecord]:
    """Every record carrying *prop*: its uuid, derived text and vector. Any incomplete read raises.

    A short read raises too, unlike ``apply_incompleteness_policy``'s warning: these records are a
    restore point, and a restore point missing records is not one.
    """
    query = prop.backup_read()
    paged = await paged_ro_query(
        graph_access.graph(graph), query.page_template, query.census_cypher, op=_RECORDS_OP,
        page_size=paging.page_size, max_pages=paging.max_pages, server_timeout_ms=SERVER_TIMEOUT_MS,
    )
    consequence = 'they are not every record a backup must hold'
    apply_incompleteness_policy(
        paged, method=_RECORDS_OP, group_id=graph, returned_count=len(paged.rows),
        noun=f'{prop.name} records', consequence=consequence,
    )
    if not paged.complete:
        raise IncompleteEnumerationError(
            f'{_RECORDS_OP}(group_id={graph!r}): the read of {prop.name} records was incomplete '
            f'(incomplete_kind={paged.incomplete_kind!r}), so {consequence}. {paged.reason}'
        )
    return [GraphRecord(str(uuid), graph_record_text(text), vector) for uuid, text, vector in paged.rows]
