"""Builders for the re-embed engine's census and prepare tests (task 6802).

Each store is real where it can be: an in-process ``AsyncQdrantClient(location=':memory:')``, a
task store written through ``SqliteTaskBackend.add_task`` under a tmp project root. FalkorDB is the
exception: ``ScriptedGraph`` is a raw falkordb-shaped graph answering the engine's graph Cypher
from in-memory nodes and edges, wrapped in the production ``BudgetedGraph`` by
``tests/_graph_access_fake.py::FakeGraphAccess``. It records every call with the server TIMEOUT
that reached it, and fails loudly on Cypher it does not recognise. ``FencedQdrant`` is the server
Qdrant client a live test reaches Qdrant through: it sees and writes only its own collections.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import re
import socket
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import yaml
from _graph_access_fake import FakeGraphAccess
from qdrant_client import AsyncQdrantClient
from qdrant_client.models import (
    CollectionConfig,
    CollectionsResponse,
    Distance,
    PointStruct,
    VectorParams,
)
from redis.exceptions import ResponseError

from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.config.embedder_scope import EmbedderScopeConfig, ExcludedContainerPattern
from fused_memory.config.schema import FusedMemoryConfig, TaskmasterConfig
from fused_memory.embedder.scope import ProjectRegistry
from fused_memory.maintenance.reembed.context import EngineStores
from fused_memory.maintenance.reembed.profiles import ResolvedRegistry
from fused_memory.middleware.task_curator import TaskCurator, flatten_task_tree
from fused_memory.models.scope import ORCHESTRATOR_CONFIG_NAME

# --- Qdrant -----------------------------------------------------------------------------------


@dataclass(frozen=True)
class SeededPoint:
    id: int | str
    vector: tuple[float, ...]
    payload: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class SeededCollection:
    name: str
    width: int
    points: tuple[SeededPoint, ...] = ()


def points_of_width(width: int, payloads: Sequence[Mapping[str, Any]], *, first_id: int = 1) -> tuple[SeededPoint, ...]:
    return tuple(
        SeededPoint(first_id + offset, tuple(0.1 * (offset + 1) for _ in range(width)), payload)
        for offset, payload in enumerate(payloads)
    )


async def seeded_qdrant(collections: Iterable[SeededCollection]) -> AsyncQdrantClient:
    client = AsyncQdrantClient(location=':memory:')
    for collection in collections:
        await client.create_collection(
            collection.name, vectors_config=VectorParams(size=collection.width, distance=Distance.COSINE),
        )
        if collection.points:
            await client.upsert(collection.name, points=[
                PointStruct(id=point.id, vector=list(point.vector), payload=dict(point.payload))
                for point in collection.points
            ])
    return client


def collection_config(width: int) -> CollectionConfig:
    """The config Qdrant reports for a fresh Cosine collection of *width*, for building backup containers."""
    async def read() -> CollectionConfig:
        client = AsyncQdrantClient(location=':memory:')
        await client.create_collection('probe', vectors_config=VectorParams(size=width, distance=Distance.COSINE))
        config = (await client.get_collection('probe')).config
        await client.close()
        return config

    return asyncio.run(read())


async def qdrant_snapshot(client: AsyncQdrantClient) -> dict[str, list[tuple[Any, Any, Any]]]:
    """Every collection's points, vectors and payloads, for asserting nothing was written."""
    snapshot: dict[str, list[tuple[Any, Any, Any]]] = {}
    for collection in (await client.get_collections()).collections:
        points, _ = await client.scroll(collection.name, limit=10_000, with_payload=True, with_vectors=True)
        snapshot[collection.name] = sorted(
            (point.id, json.dumps(point.vector), json.dumps(point.payload, sort_keys=True)) for point in points
        )
    return snapshot


class FencedQdrant(AsyncQdrantClient):
    """A server Qdrant client that lists only *allowed* collections and refuses to write any other.

    A live test's C0 then classifies only its own collections, and no run it drives can create,
    drop, index or upsert into a collection the test does not own.
    """

    def __init__(self, *, allowed: Iterable[str], **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.allowed = frozenset(allowed)

    def require_allowed(self, collection_name: str, operation: str) -> None:
        if collection_name not in self.allowed:
            raise AssertionError(
                f'FencedQdrant refuses {operation} on {collection_name!r}; allowed: {sorted(self.allowed)}'
            )

    async def get_collections(self, **kwargs: Any) -> CollectionsResponse:
        listed = await super().get_collections(**kwargs)
        return CollectionsResponse(
            collections=[collection for collection in listed.collections if collection.name in self.allowed],
        )


_FENCED_WRITES = (
    'create_collection', 'recreate_collection', 'delete_collection', 'update_collection',
    'create_payload_index', 'delete_payload_index', 'upsert', 'upload_points', 'upload_collection',
    'delete', 'set_payload', 'overwrite_payload', 'delete_payload', 'clear_payload',
    'update_vectors', 'delete_vectors', 'batch_update_points',
)


def _fenced_write(operation: str) -> Callable[..., Any]:
    async def write(self: FencedQdrant, collection_name: str, *args: Any, **kwargs: Any) -> Any:
        self.require_allowed(collection_name, operation)
        return await getattr(AsyncQdrantClient, operation)(self, collection_name, *args, **kwargs)

    write.__name__ = operation
    return write


for _operation in _FENCED_WRITES:
    setattr(FencedQdrant, _operation, _fenced_write(_operation))


# --- Project roots and task stores --------------------------------------------------------------


def project_root(parent: Path, project_id: str) -> Path:
    root = parent / project_id
    root.mkdir(parents=True)
    (root / ORCHESTRATOR_CONFIG_NAME).write_text(f'project_id: {project_id}\n')
    return root


@dataclass(frozen=True)
class TaskSeed:
    title: str
    description: str = ''
    files: tuple[str, ...] = ()


async def write_task_store(root: Path, tasks_by_tag: Mapping[str, Sequence[TaskSeed]]) -> dict[str, list[str]]:
    """Write each tag's tasks through the real backend; returns each tag's created task ids."""
    backend = SqliteTaskBackend(TaskmasterConfig(project_root=str(root)))
    await backend.start()
    created: dict[str, list[str]] = {}
    try:
        for tag, seeds in tasks_by_tag.items():
            for seed in seeds:
                result = await backend.add_task(
                    str(root),
                    title=seed.title,
                    description=seed.description,
                    metadata=json.dumps({'files': list(seed.files)}) if seed.files else None,
                    tag=tag,
                )
                created.setdefault(tag, []).append(str(result['id']))
    finally:
        await backend.close()
    return created


async def stored_tasks(root: Path) -> list[dict]:
    """Every task under every tag of the root's store, as the curator reads them."""
    backend = SqliteTaskBackend(TaskmasterConfig(project_root=str(root)))
    await backend.start()
    try:
        return [
            task
            for tag in await backend.list_tags(str(root))
            for task in flatten_task_tree(await backend.get_tasks(str(root), tag=tag))
        ]
    finally:
        await backend.close()


def resolved_registry(primary_root: Path | str, *extra_roots: Path | str, source: str = 'test registry') -> ResolvedRegistry:
    return ResolvedRegistry(
        ProjectRegistry(str(primary_root), tuple(str(root) for root in extra_roots)), source,
    )


def backup_census_profile_yaml(
    directory: Path, *, artifacts_dir: Path | str, primary_root: Path | str = '/p', name: str = 'scratch',
) -> Path:
    """A profile file at ``<directory>/<name>.yaml`` with an inline registry; *artifacts_dir* is written verbatim.

    For CLI tests of the commands that require a profile; ``open_context`` is injected there, so no
    store or config it names is ever opened.
    """
    path = directory / f'{name}.yaml'
    path.write_text(yaml.safe_dump({
        'name': name,
        'config_path': 'config.yaml',
        'falkordb_uri': 'redis://localhost:6380',
        'qdrant_url': 'http://localhost:6334',
        'mcp_endpoint': 'http://127.0.0.1:9/mcp',
        'registry': {'source': 'inline', 'primary_root': str(primary_root)},
        'artifacts_dir': str(artifacts_dir),
    }))
    return path


# --- FalkorDB -----------------------------------------------------------------------------------


@dataclass(frozen=True)
class GraphNode:
    uuid: str
    name: Any
    vector: tuple[float, ...] | None


@dataclass(frozen=True)
class GraphEdge:
    uuid: str
    source: str
    target: str
    fact: Any
    vector: tuple[float, ...] | None


@dataclass(frozen=True)
class GraphCall:
    method: str
    cypher: str
    params: Mapping[str, Any] | None
    server_timeout_ms: int | None


_PAGE_BOUNDS = re.compile(r'SKIP (\d+) LIMIT (\d+)')
_VECTOR_WRITE = re.compile(
    r'UNWIND \$rows AS row MATCH (?P<pattern>.+) '
    r'SET (?P<row>\w+)\.(?P<prop>\w+_embedding) = vecf32\(row\.v\) RETURN count\((?P=row)\)'
)
_NODE_WRITE_PATTERN = '(n:Entity {uuid: row.uuid})'
_EDGE_WRITE_PATTERN = '()-[e:RELATES_TO {uuid: row.uuid}]->()'


def mismatch_reply(expected: int, got: int) -> ResponseError:
    return ResponseError(f'Vector dimension mismatch, expected {expected} but got {got}')


class ScriptedGraph:
    """A raw falkordb-shaped graph over in-memory Entity nodes and RELATES_TO edges.

    It answers the shapes the engine issues over a vector population (``... IS NOT NULL``):
    the existence read, the one-vector sample, the typed count (which raises FalkorDB's
    dimension-mismatch reply when any stored vector's width differs from ``$zeros``), the
    ``count(<row>)`` census and the ``ORDER BY <row>.uuid SKIP/LIMIT`` pages, each page row
    projecting the uuid, text and vector columns it names. ``census_extra`` adds rows the census
    counts but no page returns, to make a short read.

    It also answers the batched vector write, ``UNWIND $rows AS row MATCH <pattern> SET
    <row>.<prop> = vecf32(row.v) RETURN count(<row>)``, over a node pattern or a DIRECTED edge
    pattern: it replaces each matched record's vector and returns the matched count.
    ``short_write`` drops each batch's last row, unapplied, from that count.
    """

    def __init__(
        self,
        *,
        nodes: Iterable[GraphNode] = (),
        edges: Iterable[GraphEdge] = (),
        census_extra: Mapping[str, int] | None = None,
        short_write: bool = False,
    ) -> None:
        self._nodes = {node.uuid: node for node in nodes}
        self._edges = {edge.uuid: edge for edge in edges}
        self.census_extra = dict(census_extra or {})
        self.short_write = short_write
        self.calls: list[GraphCall] = []

    @property
    def nodes(self) -> tuple[GraphNode, ...]:
        return tuple(self._nodes.values())

    @property
    def edges(self) -> tuple[GraphEdge, ...]:
        return tuple(self._edges.values())

    def replace_edge(self, uuid: str, **changes: Any) -> None:
        """Change a stored edge in place, as a live writer would between two engine runs."""
        self._edges[uuid] = dataclasses.replace(self._edges[uuid], **changes)

    @property
    def writes(self) -> list[GraphCall]:
        return [call for call in self.calls if call.method != 'ro_query']

    @property
    def reads(self) -> list[GraphCall]:
        return [call for call in self.calls if call.method == 'ro_query']

    async def query(self, q: str, params: dict[str, Any] | None = None, *, timeout: int | None = None) -> Any:
        self.calls.append(GraphCall('query', q, params, timeout))
        return SimpleNamespace(result_set=self._write(q, params or {}))

    async def execute_command(self, *args: Any) -> Any:
        self.calls.append(GraphCall('execute_command', ' '.join(map(str, args)), None, None))
        return []

    async def delete(self) -> None:
        self.calls.append(GraphCall('delete', '', None, None))

    async def ro_query(self, q: str, params: dict[str, Any] | None = None, *, timeout: int | None = None) -> Any:
        self.calls.append(GraphCall('ro_query', q, params, timeout))
        return SimpleNamespace(result_set=self._answer(q, params or {}))

    def _write(self, q: str, params: Mapping[str, Any]) -> list[list[Any]]:
        shape = _VECTOR_WRITE.fullmatch(q)
        if shape is None:
            raise AssertionError(f'ScriptedGraph does not recognise the write {q!r}')
        rows = list(params['rows'])
        if self.short_write:
            rows = rows[:-1]
        match shape['pattern'], shape['prop']:
            case (pattern, 'name_embedding') if pattern == _NODE_WRITE_PATTERN:
                records: dict[str, Any] = self._nodes
            case (pattern, 'fact_embedding') if pattern == _EDGE_WRITE_PATTERN:
                records = self._edges
            case _:
                raise AssertionError(f'ScriptedGraph does not recognise the write pattern of {q!r}')
        matched = [row for row in rows if row['uuid'] in records]
        for row in matched:
            records[row['uuid']] = dataclasses.replace(records[row['uuid']], vector=tuple(row['v']))
        return [[len(matched)]]

    def _population(self, q: str) -> tuple[str, list[tuple[str, Any, tuple[float, ...]]]]:
        if 'RELATES_TO' in q:
            return 'RELATES_TO', [(e.uuid, e.fact, e.vector) for e in self.edges if e.vector is not None]
        if 'Entity' in q:
            return 'Entity', [(n.uuid, n.name, n.vector) for n in self.nodes if n.vector is not None]
        raise AssertionError(f'ScriptedGraph does not recognise the population of {q!r}')

    def _answer(self, q: str, params: Mapping[str, Any]) -> list[list[Any]]:
        label, population = self._population(q)
        returned = q.split(' RETURN ', 1)[1]
        if 'vec.euclideanDistance' in returned:
            width = len(params['zeros'])
            for _uuid, _text, vector in population:
                if len(vector) != width:
                    raise mismatch_reply(width, len(vector))
            return [[len(population)]]
        if returned.startswith('count('):
            return [[len(population) + self.census_extra.get(label, 0)]]
        if returned == '1 LIMIT 1':
            return [[1]] if population else []
        bounds = _PAGE_BOUNDS.search(returned)
        if bounds is not None:
            skip, limit = int(bounds.group(1)), int(bounds.group(2))
            columns = returned.split(' ORDER BY ', 1)[0].split(', ')
            ordered = sorted(population, key=lambda row: row[0])[skip:skip + limit]
            return [[_projected(column, row) for column in columns] for row in ordered]
        if 'embedding' in returned and returned.endswith('LIMIT 1'):
            return [[list(population[0][2])]] if population else []
        raise AssertionError(f'ScriptedGraph does not recognise the read {q!r}')


def _projected(column: str, row: tuple[str, Any, tuple[float, ...]]) -> Any:
    uuid, text, vector = row
    if column.endswith('.uuid'):
        return uuid
    if column.endswith('_embedding'):
        return list(vector)
    return text


def scripted_graph_access(graphs: Mapping[str, ScriptedGraph]) -> FakeGraphAccess:
    return FakeGraphAccess(graphs)


def entity_nodes(names: Sequence[Any], *, width: int, prefix: str = 'n') -> tuple[GraphNode, ...]:
    return tuple(
        GraphNode(f'{prefix}{index:04d}', name, tuple(float(index + 1) for _ in range(width)))
        for index, name in enumerate(names)
    )


def relates_to_edges(
    facts: Sequence[Any], *, width: int, nodes: Sequence[GraphNode], prefix: str = 'e',
) -> tuple[GraphEdge, ...]:
    """One edge per fact, cycling over *nodes* so every node has outgoing and incoming edges."""
    return tuple(
        GraphEdge(
            f'{prefix}{index:04d}',
            nodes[index % len(nodes)].uuid,
            nodes[(index + 1) % len(nodes)].uuid,
            fact,
            tuple(float(index + 1) for _ in range(width)),
        )
        for index, fact in enumerate(facts)
    )


def engine_stores(graphs: Mapping[str, ScriptedGraph], qdrant: AsyncQdrantClient) -> EngineStores:
    return EngineStores(graph_access=scripted_graph_access(graphs), qdrant=qdrant)


# --- The backup and apply scene ------------------------------------------------------------------

SCENE_MODEL = 'source-model'
SCENE_WIDTH = 4
SCENE_PREFIX = '_test_reembed'
SCENE_MEM0 = f'{SCENE_PREFIX}_alpha'
SCENE_CURATOR = 'task_curator_alpha'
SCENE_UNROOTED = 'task_curator_ghost'
SCENE_EXCLUDED = 'evalmem_frozen'
SCENE_GRAPH = '_test_reembed_graph'
SCENE_PROJECT = 'alpha'
SCENE_MEM0_PAYLOADS = ({'data': 'one\ntwo', 'user_id': 'u1'}, {'data': 'three', 'user_id': 'u2'}, {'user_id': 'u3'})
SCENE_TASKS = {
    'master': (TaskSeed('Fix the parser', 'it drops quotes', ('a.py',)), TaskSeed('   '), TaskSeed('Add a cache')),
    'feature': (TaskSeed('Fix the parser', 'it drops quotes', ('a.py',)),),
}
SCENE_STALE_TASK_ID = '999'
SCENE_NAMES = ('alice', 'bob', None)
SCENE_FACTS = ('f1', 'f2 has\na newline', 'f3', 'f4')


@dataclass(frozen=True)
class BackupScene:
    """Step-7's stores: a mem0, a rooted curator, an unrooted curator and an excluded collection, and one graph.

    The rooted curator holds a ``TaskCurator._corpus_point`` per titled task plus one stale point;
    the graph holds a textless node and one edge whose ``fact_embedding`` is NULL. Every stored
    vector is ``SCENE_WIDTH`` wide and the config's embedder is (``SCENE_MODEL``, ``SCENE_WIDTH``).
    """

    config: FusedMemoryConfig
    registry: ResolvedRegistry
    stores: EngineStores
    graph: ScriptedGraph
    alpha: Path
    task_ids: Mapping[str, Sequence[str]]

    @property
    def qdrant(self) -> AsyncQdrantClient:
        return self.stores.qdrant


def _curator_points(task_ids: Iterable[str], *, width: int) -> tuple[SeededPoint, ...]:
    points = []
    for offset, task_id in enumerate(task_ids):
        vector = [0.2 * (offset + 1)] * width
        point = TaskCurator._corpus_point(
            SCENE_PROJECT, task_id, title=f'task {task_id}', description='', files=None, priority=None, vector=vector,
        )
        points.append(SeededPoint(str(point.id), tuple(vector), dict(point.payload or {})))
    return tuple(points)


async def backup_scene(
    parent: Path,
    base_config: FusedMemoryConfig,
    *,
    extra_nodes: Iterable[GraphNode] = (),
    census_extra: Mapping[str, int] | None = None,
    textless: bool = True,
    feature_tasks: Sequence[TaskSeed] = SCENE_TASKS['feature'],
) -> BackupScene:
    """Step-7's scene. ``textless=False`` leaves out the textless mem0 point and node, so a cache of
    every text resolves every record; ``feature_tasks`` replaces the 'feature' tag's tasks."""
    width = SCENE_WIDTH
    alpha = project_root(parent, SCENE_PROJECT)
    task_ids = await write_task_store(alpha, {**SCENE_TASKS, 'feature': tuple(feature_tasks)})
    mem0_payloads = SCENE_MEM0_PAYLOADS if textless else tuple(p for p in SCENE_MEM0_PAYLOADS if p.get('data'))
    names = SCENE_NAMES if textless else tuple(name for name in SCENE_NAMES if name is not None)
    titled = sorted({task_ids['master'][0], task_ids['master'][2]})
    qdrant = await seeded_qdrant([
        SeededCollection(SCENE_MEM0, width, points_of_width(width, mem0_payloads)),
        SeededCollection(SCENE_CURATOR, width, _curator_points([*titled, SCENE_STALE_TASK_ID], width=width)),
        SeededCollection(SCENE_UNROOTED, width, (
            SeededPoint(str(uuid.UUID(int=1)), (0.3,) * width, {'task_id': '1', 'project_id': 'ghost'}),
            SeededPoint(str(uuid.UUID(int=2)), (0.4,) * width, {'task_id': '2', 'project_id': 'ghost'}),
        )),
        SeededCollection(SCENE_EXCLUDED, width, points_of_width(width, [{'data': 'frozen'}])),
    ])
    nodes = entity_nodes(names, width=width)
    edges = relates_to_edges(SCENE_FACTS, width=width, nodes=nodes)
    edges = (*edges[:-1], dataclasses.replace(edges[-1], vector=None))
    graph = ScriptedGraph(nodes=(*nodes, *extra_nodes), edges=edges, census_extra=census_extra)
    config = base_config.model_copy(deep=True)
    config.embedder.model = SCENE_MODEL
    config.embedder.dimensions = width
    config.mem0.collection_prefix = SCENE_PREFIX
    config.embedder_scope = EmbedderScopeConfig(
        extra_projects=[SCENE_GRAPH],
        excluded=[ExcludedContainerPattern(pattern='evalmem_*', reason='frozen eval reference')],
    )
    return BackupScene(
        config, resolved_registry(alpha), engine_stores({SCENE_GRAPH: graph}, qdrant), graph, alpha, task_ids,
    )


# --- The SPEC client's endpoint and injected sleep ---------------------------------------------


def closed_port_url() -> str:
    """An embedder base URL nothing listens on, so every request to it is refused at connect."""
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]
    return f'http://127.0.0.1:{port}/v1'



class RecordingSleep:
    """Returns at once, recording each backoff delay the client asked for."""

    def __init__(self) -> None:
        self.delays: list[float] = []

    async def __call__(self, delay: float) -> None:
        self.delays.append(delay)
