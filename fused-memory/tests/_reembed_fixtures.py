"""Builders for the re-embed engine's census and prepare tests (task 6802).

Each store is real where it can be: an in-process ``AsyncQdrantClient(location=':memory:')``, a
task store written through ``SqliteTaskBackend.add_task`` under a tmp project root. FalkorDB is the
exception: ``ScriptedGraph`` is a raw falkordb-shaped graph answering the engine's graph Cypher
from in-memory nodes and edges, wrapped in the production ``BudgetedGraph`` by
``tests/_graph_access_fake.py::FakeGraphAccess``. It records every call with the server TIMEOUT
that reached it, and fails loudly on Cypher it does not recognise.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from _graph_access_fake import FakeGraphAccess
from qdrant_client import AsyncQdrantClient
from qdrant_client.models import Distance, PointStruct, VectorParams
from redis.exceptions import ResponseError

from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.config.schema import TaskmasterConfig
from fused_memory.embedder.scope import ProjectRegistry
from fused_memory.maintenance.reembed.context import EngineStores
from fused_memory.maintenance.reembed.profiles import ResolvedRegistry
from fused_memory.models.scope import ORCHESTRATOR_CONFIG_NAME

# --- Qdrant -----------------------------------------------------------------------------------


@dataclass(frozen=True)
class SeededPoint:
    id: int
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


async def qdrant_snapshot(client: AsyncQdrantClient) -> dict[str, list[tuple[Any, Any, Any]]]:
    """Every collection's points, vectors and payloads, for asserting nothing was written."""
    snapshot: dict[str, list[tuple[Any, Any, Any]]] = {}
    for collection in (await client.get_collections()).collections:
        points, _ = await client.scroll(collection.name, limit=10_000, with_payload=True, with_vectors=True)
        snapshot[collection.name] = sorted(
            (point.id, json.dumps(point.vector), json.dumps(point.payload, sort_keys=True)) for point in points
        )
    return snapshot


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


def resolved_registry(primary_root: Path | str, *extra_roots: Path | str, source: str = 'test registry') -> ResolvedRegistry:
    return ResolvedRegistry(
        ProjectRegistry(str(primary_root), tuple(str(root) for root in extra_roots)), source,
    )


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


def mismatch_reply(expected: int, got: int) -> ResponseError:
    return ResponseError(f'Vector dimension mismatch, expected {expected} but got {got}')


class ScriptedGraph:
    """A raw falkordb-shaped graph over in-memory Entity nodes and RELATES_TO edges.

    It answers the shapes the engine issues over a vector population (``... IS NOT NULL``):
    the existence read, the one-vector sample, the typed count (which raises FalkorDB's
    dimension-mismatch reply when any stored vector's width differs from ``$zeros``), the
    ``count(<row>)`` census and the ``ORDER BY <row>.uuid SKIP/LIMIT`` pages. ``census_extra``
    adds rows the census counts but no page returns, to make a short read.
    """

    def __init__(
        self,
        *,
        nodes: Iterable[GraphNode] = (),
        edges: Iterable[GraphEdge] = (),
        census_extra: Mapping[str, int] | None = None,
    ) -> None:
        self.nodes = tuple(nodes)
        self.edges = tuple(edges)
        self.census_extra = dict(census_extra or {})
        self.calls: list[GraphCall] = []

    @property
    def writes(self) -> list[GraphCall]:
        return [call for call in self.calls if call.method != 'ro_query']

    @property
    def reads(self) -> list[GraphCall]:
        return [call for call in self.calls if call.method == 'ro_query']

    async def query(self, q: str, params: dict[str, Any] | None = None) -> Any:
        self.calls.append(GraphCall('query', q, params, None))
        return SimpleNamespace(result_set=[])

    async def execute_command(self, *args: Any) -> Any:
        self.calls.append(GraphCall('execute_command', ' '.join(map(str, args)), None, None))
        return []

    async def delete(self) -> None:
        self.calls.append(GraphCall('delete', '', None, None))

    async def ro_query(self, q: str, params: dict[str, Any] | None = None, *, timeout: int | None = None) -> Any:
        self.calls.append(GraphCall('ro_query', q, params, timeout))
        return SimpleNamespace(result_set=self._answer(q, params or {}))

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
            wants_vector = 'embedding' in returned.split(' ORDER BY ', 1)[0]
            ordered = sorted(population, key=lambda row: row[0])[skip:skip + limit]
            return [[uuid, list(vector) if wants_vector else text] for uuid, text, vector in ordered]
        if 'embedding' in returned and returned.endswith('LIMIT 1'):
            return [[list(population[0][2])]] if population else []
        raise AssertionError(f'ScriptedGraph does not recognise the read {q!r}')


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


# --- The SPEC client's injected sleep -------------------------------------------------------------


class RecordingSleep:
    """Returns at once, recording each backoff delay the client asked for."""

    def __init__(self) -> None:
        self.delays: list[float] = []

    async def __call__(self, delay: float) -> None:
        self.delays.append(delay)
