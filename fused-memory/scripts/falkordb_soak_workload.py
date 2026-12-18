"""Time a deterministic graphiti workload against one private soak FalkorDB server (task 12459).

``sample`` reads, read-only, a seeded sample of a loaded graph: Entity names
with their name embeddings and active RELATES_TO facts with their fact
embeddings and endpoints. ``run`` replays one round of a fixed op mix over
that sample through production's own driver class
(graphiti_client._MultiTenantFalkorDriver, with its FalkorEdgeSearch and
FalkorGraphOperations overrides) and GraphitiBackend: searches, entity reads,
RELATES_TO traversals and add_episode's database half (graphiti_core 0.28.2's
dedup reads from resolve_extracted_nodes/resolve_extracted_edges, then
add_nodes_and_edges_bulk). Each op runs one warm-up call with its Cypher
captured, then timed iterations, then a concurrent phase draws a seeded op
mix. Every successful call records its wall time and its server time: the sum
of the server-reported execution time (falkordb QueryResult.run_time_ms) of
every statement the call issued, child tasks included, with the statement
count. Each op's record holds a ``wall`` and a ``server`` latency summary
(null without samples) and names the fused-memory production code that makes
the op's call, or none. Every distinct captured Cypher is EXPLAINed. Each
error type an op raises is counted with its first message.

No LLM is reached: queries embed through the sample's own vectors, and the
LLM and cross-encoder are doubles that refuse every call. Write ids are uuid5
of (round, iteration), so two servers given the same round end up holding
identical graphs.

``summarize`` applies the re-soak PRD's criterion K5 to the run records of a
control and a candidate server: rounds pair by number, must be interleaved,
and each production op's candidate/control ratio of sequential server p95 is
judged. Wall-time and concurrent-phase ratios, and every non-production op,
are reported as context only. It connects to nothing.

Production is refused before any connection is made, by both connecting
subcommands, and both connect through the one injectable client factory.
"""

from __future__ import annotations

import argparse
import asyncio
import contextvars
import json
import os
import random
import sys
import time
import uuid
from collections import Counter
from collections.abc import Awaitable, Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from typing import Any

from falkordb.asyncio import FalkorDB
from falkordb.asyncio.graph import AsyncGraph
from graphiti_core import Graphiti
from graphiti_core.edges import EntityEdge, EpisodicEdge
from graphiti_core.nodes import EntityNode, EpisodeType, EpisodicNode
from graphiti_core.search.search import search as graphiti_search
from graphiti_core.search.search_config_recipes import (
    EDGE_HYBRID_SEARCH_RRF,
    NODE_HYBRID_SEARCH_RRF,
)
from graphiti_core.search.search_filters import SearchFilters
from graphiti_core.search.search_utils import edge_bfs_search
from graphiti_core.utils.bulk_utils import add_nodes_and_edges_bulk
from shared.cli_boundary import LoudArgumentParser, run_cli
from shared.safe_io import atomic_write_text

from fused_memory.backends.falkor_server_identity import read_falkor_server_identity
from fused_memory.backends.graphiti_client import GraphitiBackend
from fused_memory.backends.paged_read import paged_ro_query
from fused_memory.backends.relates_to_schema import ACTIVE_EDGE_PREDICATE, active_edge_filter
from fused_memory.config.falkordb_endpoints import FalkorEndpoint

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _falkordb_soak_common import (
    EXIT_REFUSED,
    REFUSED_TARGETS,
    plan_operators,
    read_server_versions,
    require_soak_endpoint,
)
from _falkordb_soak_sampled_backend import (
    Sample,
    SampledEdge,
    SampledEntity,
    sampled_backend,
)

EXIT_INCOMPLETE_SAMPLE = 3
ROUTING_PARAM = 'routing_'
SEARCH_RESULTS = 10
EPISODE_WINDOW = 10
BFS_DEPTHS = (1, 2, 3)
ENTITIES_PER_WRITE = 3
EDGES_PER_WRITE = ENTITIES_PER_WRITE - 1
WRITE_NAMESPACE = uuid.UUID('6c1b4f0e-12c4-5e59-9a62-0f6a1b2c3d4e')
WRITE_EPOCH = datetime(2026, 12, 2, tzinfo=UTC)
WRITE_EDGE_NAME = 'SOAK_RELATES'
DROPPED_OPS = {
    'add_episode extraction': 'LLM entity/edge extraction, dedup prompts and summaries are excluded by design: '
                              'their latency is the LLM, the same on both versions, and nondeterministic',
}

ENTITY_POPULATION = (
    'MATCH (n:Entity) WHERE n.name_embedding IS NOT NULL '
    'RETURN n.uuid ORDER BY n.uuid SKIP {skip} LIMIT {limit}'
)
ENTITY_CENSUS = 'MATCH (n:Entity) WHERE n.name_embedding IS NOT NULL RETURN count(n)'
EDGE_POPULATION = (
    f'MATCH (:Entity)-[e:RELATES_TO]->(:Entity) WHERE {ACTIVE_EDGE_PREDICATE} AND e.fact_embedding IS NOT NULL '
    'RETURN e.uuid ORDER BY e.uuid SKIP {skip} LIMIT {limit}'
)
EDGE_CENSUS = (
    f'MATCH (:Entity)-[e:RELATES_TO]->(:Entity) WHERE {ACTIVE_EDGE_PREDICATE} AND e.fact_embedding IS NOT NULL '
    'RETURN count(e)'
)
ENTITY_DETAILS = (
    'MATCH (n:Entity) WHERE n.uuid IN $uuids '
    'RETURN n.uuid, n.name, n.name_embedding ORDER BY n.uuid'
)
EDGE_DETAILS = (
    'MATCH (s:Entity)-[e:RELATES_TO]->(t:Entity) WHERE e.uuid IN $uuids '
    'RETURN e.uuid, e.fact, e.fact_embedding, s.uuid, t.uuid ORDER BY e.uuid, s.uuid, t.uuid'
)


@dataclass(frozen=True)
class LatencySummary:
    n: int
    p50_ms: float
    p95_ms: float
    max_ms: float


def latency_summary(samples_ms: Sequence[float], *, op: str) -> LatencySummary:
    if not samples_ms:
        raise ValueError(f'op {op!r} has no latency samples to summarise')
    ordered = sorted(samples_ms)

    def nearest_rank(percent: int) -> float:
        return ordered[-(-percent * len(ordered) // 100) - 1]

    return LatencySummary(len(ordered), nearest_rank(50), nearest_rank(95), ordered[-1])


class OpKind(StrEnum):
    READ = 'read'
    TRAVERSAL = 'traversal'
    WRITE = 'write'


@dataclass(frozen=True)
class ProductionCaller:
    """Where fused-memory production code makes an op's call: a repo-relative path and a dotted symbol."""

    path: str
    symbol: str


MEMORY_READS = 'fused-memory/src/fused_memory/services/memory_reads.py'
GRAPHITI_CLIENT = 'fused-memory/src/fused_memory/backends/graphiti_client.py'


@dataclass(frozen=True)
class Op:
    """One workload operation; ``call(i)`` runs it on the i-th sample item (items cycle).

    ``production_caller`` is None for an op no fused-memory production code makes.
    """

    name: str
    kind: OpKind
    call: Callable[[int], Awaitable[object]]
    production_caller: ProductionCaller | None = None

    @property
    def production(self) -> bool:
        return self.production_caller is not None


@dataclass(frozen=True)
class Failure:
    error_type: str
    message: str


def error_tally(failures: Iterable[Failure]) -> dict[str, dict[str, Any]]:
    """Per error type, how many calls raised it and the first of their messages."""
    tally: dict[str, dict[str, Any]] = {}
    for failure in failures:
        entry = tally.setdefault(failure.error_type, {'count': 0, 'first_message': failure.message})
        entry['count'] += 1
    return tally


class ServerTimeMeter:
    """Collects the server-reported execution time of each statement issued inside an open call.

    The open call's statement list lives in a ContextVar. asyncio tasks copy
    the context they are created in, so the children a call gathers append to
    the call's list, while concurrent workers, each opening its own call in
    its own task, never see one another's.
    """

    def __init__(self) -> None:
        self._open: contextvars.ContextVar[list[float] | None] = contextvars.ContextVar(
            'soak_server_time_call', default=None)

    @contextmanager
    def call(self) -> Iterator[list[float]]:
        statements: list[float] = []
        # Restored with set(), not ContextVar.reset(token): the store-mutation conformance scan reads any
        # `.reset(` call in a fused-memory script as a store reset. A call opens and closes in one task.
        enclosing = self._open.get()
        self._open.set(statements)
        try:
            yield statements
        finally:
            self._open.set(enclosing)

    def note(self, run_time_ms: float) -> None:
        statements = self._open.get()
        if statements is not None:
            statements.append(run_time_ms)


@dataclass(frozen=True)
class CallTiming:
    """One successful call: its wall time, and its statements' summed server time (None if it issued none)."""

    wall_ms: float
    server_ms: float | None
    statements: int


@dataclass(frozen=True)
class OpRun:
    calls: tuple[CallTiming, ...]
    failures: tuple[Failure, ...]

    @property
    def samples_ms(self) -> tuple[float, ...]:
        return tuple(call.wall_ms for call in self.calls)

    @property
    def server_ms(self) -> tuple[float, ...]:
        return tuple(call.server_ms for call in self.calls if call.server_ms is not None)

    @property
    def statements(self) -> int:
        return sum(call.statements for call in self.calls)

    @property
    def errors(self) -> dict[str, dict[str, Any]]:
        return error_tally(self.failures)


async def run_op_iterations(op: Op, n: int, clock: Callable[[], float], *, start: int = 0,
                            meter: ServerTimeMeter | None = None) -> OpRun:
    meter = meter or ServerTimeMeter()
    calls: list[CallTiming] = []
    failures: list[Failure] = []
    for i in range(start, start + n):
        with meter.call() as statements:
            began = clock()
            try:
                await op.call(i)
            except Exception as exc:
                failures.append(Failure(type(exc).__name__, str(exc)))
                continue
            wall_ms = (clock() - began) * 1000.0
        calls.append(CallTiming(wall_ms, sum(statements) if statements else None, len(statements)))
    return OpRun(tuple(calls), tuple(failures))


@dataclass(frozen=True)
class SampleChoice:
    entities: tuple[Mapping[str, Any], ...]
    edges: tuple[Mapping[str, Any], ...]


def select_sample(entity_rows: Iterable[Mapping[str, Any]], edge_rows: Iterable[Mapping[str, Any]],
                  seed: int, size: int) -> SampleChoice:
    rng = random.Random(seed)

    def draw(rows: Iterable[Mapping[str, Any]]) -> tuple[Mapping[str, Any], ...]:
        ordered = sorted(rows, key=lambda row: row['uuid'])
        return tuple(rng.sample(ordered, min(size, len(ordered))))

    return SampleChoice(draw(entity_rows), draw(edge_rows))


@dataclass(frozen=True)
class WriteBatch:
    episode: EpisodicNode
    entities: tuple[EntityNode, ...]
    entity_edges: tuple[EntityEdge, ...]
    mentions: tuple[EpisodicEdge, ...]


def episode_write_batch(sample: Sample, round_no: int, i: int) -> WriteBatch:
    """An episode re-mentioning sampled entities and restating sampled facts, under fresh uuid5 ids."""
    graph = sample.graph

    def mint(part: str) -> str:
        return str(uuid.uuid5(WRITE_NAMESPACE, f'{graph}/round-{round_no}/iteration-{i}/{part}'))

    at = WRITE_EPOCH + timedelta(hours=round_no, seconds=i)
    tag = f'r{round_no} i{i}'
    named = [sample.entities[(ENTITIES_PER_WRITE * i + k) % len(sample.entities)] for k in range(ENTITIES_PER_WRITE)]
    stated = [sample.edges[(EDGES_PER_WRITE * i + k) % len(sample.edges)] for k in range(EDGES_PER_WRITE)]
    entities = tuple(
        EntityNode(uuid=mint(f'entity-{k}'), name=entity.name, group_id=graph, created_at=at,
                   name_embedding=list(entity.name_embedding))
        for k, entity in enumerate(named)
    )
    episode_uuid = mint('episode')
    edges = tuple(
        EntityEdge(uuid=mint(f'edge-{k}'), group_id=graph, source_node_uuid=entities[k].uuid,
                   target_node_uuid=entities[k + 1].uuid, name=WRITE_EDGE_NAME, fact=edge.fact,
                   episodes=[episode_uuid], created_at=at, valid_at=at, fact_embedding=list(edge.fact_embedding))
        for k, edge in enumerate(stated)
    )
    episode = EpisodicNode(uuid=episode_uuid, name=f'soak episode {tag}', group_id=graph, source=EpisodeType.text,
                           source_description='falkordb 6.2.1 soak workload', content=f'soak episode {tag}',
                           valid_at=at, created_at=at, entity_edges=[edge.uuid for edge in edges])
    mentions = tuple(
        EpisodicEdge(uuid=mint(f'mention-{k}'), group_id=graph, source_node_uuid=episode_uuid,
                     target_node_uuid=node.uuid, created_at=at)
        for k, node in enumerate(entities)
    )
    return WriteBatch(episode, entities, edges, mentions)


@dataclass
class CypherRecorder:
    """Captures (op, cypher, params) for every query issued while an op name is set."""

    op: str | None = None
    captured: list[tuple[str, str, dict[str, Any]]] = field(default_factory=list)

    def note(self, cypher: str, params: Mapping[str, Any] | None) -> None:
        if self.op is not None:
            self.captured.append((self.op, cypher, dict(params or {})))

    def captured_for(self, op: str) -> int:
        return sum(captured_op == op for captured_op, _, _ in self.captured)


class RecordingGraph(AsyncGraph):
    def __init__(self, client: Any, name: str, recorder: CypherRecorder, meter: ServerTimeMeter) -> None:
        super().__init__(client, name)
        self._recorder = recorder
        self._meter = meter

    async def _query(self, q: str, params: dict[str, object] | None = None, timeout: int | None = None,
                     read_only: bool = False) -> Any:
        self._recorder.note(q, params)
        result = await super()._query(q, params=params, timeout=timeout, read_only=read_only)
        self._meter.note(result.run_time_ms)
        return result


class RecordingFalkorDB(FalkorDB):
    def __init__(self, *, host: str, port: int, recorder: CypherRecorder, meter: ServerTimeMeter) -> None:
        super().__init__(host=host, port=port)
        self.recorder = recorder
        self.meter = meter

    def select_graph(self, graph_id: str) -> AsyncGraph:
        return RecordingGraph(self, graph_id, self.recorder, self.meter)


ClientFactory = Callable[[FalkorEndpoint, CypherRecorder, ServerTimeMeter], Any]


def recording_client(endpoint: FalkorEndpoint, recorder: CypherRecorder,
                     meter: ServerTimeMeter) -> RecordingFalkorDB:
    return RecordingFalkorDB(host=endpoint.host, port=endpoint.port, recorder=recorder, meter=meter)


class CypherNotCaptured(RuntimeError):
    """A warm-up call succeeded but no Cypher was recorded, so its plans would be silently missing."""


class IncompleteSample(RuntimeError):
    pass


async def read_sample(client: Any, graph_name: str, *, seed: int, size: int) -> tuple[Sample, dict[str, int]]:
    graph = client.select_graph(graph_name)
    populations = {}
    for key, page, census in (('entities', ENTITY_POPULATION, ENTITY_CENSUS), ('edges', EDGE_POPULATION, EDGE_CENSUS)):
        read = await paged_ro_query(graph, page, census)
        if not read.complete:
            raise IncompleteSample(f'{key} population read was incomplete: {read.reason}')
        populations[key] = [{'uuid': row[0]} for row in read.rows]
    choice = select_sample(populations['entities'], populations['edges'], seed=seed, size=size)
    entities = await graph.ro_query(ENTITY_DETAILS, {'uuids': [row['uuid'] for row in choice.entities]})
    edges = await graph.ro_query(EDGE_DETAILS, {'uuids': [row['uuid'] for row in choice.edges]})
    sample = Sample(
        graph=graph_name,
        seed=seed,
        entities=tuple(SampledEntity(u, n, tuple(v)) for u, n, v in _first_per_uuid(entities.result_set)),
        edges=tuple(SampledEdge(u, f, tuple(v), s, t) for u, f, v, s, t in _first_per_uuid(edges.result_set)),
    )
    return sample, {key: len(rows) for key, rows in populations.items()}


def _first_per_uuid(rows: Iterable[Sequence[Any]]) -> list[Sequence[Any]]:
    seen: dict[str, Sequence[Any]] = {}
    for row in rows:
        seen.setdefault(row[0], row)
    return [seen[key] for key in sorted(seen)]


def build_ops(backend: GraphitiBackend, graphiti: Graphiti, sample: Sample, round_no: int) -> tuple[Op, ...]:
    graph = sample.graph
    groups = [graph]
    driver = graphiti.driver
    clients = graphiti.clients
    edges = sample.edges
    entities = sample.entities

    def edge(i: int) -> SampledEdge:
        return edges[i % len(edges)]

    def entity(i: int) -> SampledEntity:
        return entities[i % len(entities)]

    def edge_search(fact: str, search_filter: SearchFilters) -> Awaitable[object]:
        return graphiti_search(clients, fact, groups, EDGE_HYBRID_SEARCH_RRF, search_filter)

    async def episode_write(i: int) -> None:
        """graphiti_core 0.28.2 add_episode's reads and writes, in its order, with every LLM step left out."""
        batch = episode_write_batch(sample, round_no, i)
        await asyncio.gather(*(graphiti_search(clients, node.name, groups, NODE_HYBRID_SEARCH_RRF, SearchFilters())
                               for node in batch.entities))
        between = await asyncio.gather(*(EntityEdge.get_between_nodes(driver, e.source_node_uuid, e.target_node_uuid)
                                         for e in batch.entity_edges))
        await asyncio.gather(*(edge_search(e.fact, SearchFilters(edge_uuids=[x.uuid for x in found]))
                               for e, found in zip(batch.entity_edges, between, strict=True)))
        await asyncio.gather(*(edge_search(e.fact, SearchFilters()) for e in batch.entity_edges))
        await add_nodes_and_edges_bulk(driver, [batch.episode], list(batch.mentions), list(batch.entities),
                                       list(batch.entity_edges), clients.embedder)

    def bfs(depth: int) -> Op:
        return Op(f'edge_bfs_d{depth}', OpKind.TRAVERSAL,
                  lambda i: edge_bfs_search(driver, [edge(i).source_uuid], depth, active_edge_filter(), groups))

    # entity_by_uuid and edges_by_node have no fused-memory production caller; search_centered and the BFS
    # depths are non-production by the re-soak PRD's Background.
    return (
        Op('search_edges', OpKind.READ,
           lambda i: backend.search(edge(i).fact, group_ids=groups, num_results=SEARCH_RESULTS),
           ProductionCaller(MEMORY_READS, 'MemoryReads._search_graphiti')),
        Op('search_nodes', OpKind.READ,
           lambda i: backend.search_nodes(entity(i).name, group_ids=groups, max_nodes=SEARCH_RESULTS),
           ProductionCaller(MEMORY_READS, 'MemoryReads.get_entity')),
        Op('search_centered', OpKind.TRAVERSAL,
           lambda i: backend.search(edge(i).fact, group_ids=groups, num_results=SEARCH_RESULTS,
                                    center_node_uuid=edge(i).source_uuid)),
        Op('retrieve_episodes', OpKind.READ, lambda i: backend.retrieve_episodes(groups, last_n=EPISODE_WINDOW),
           ProductionCaller(MEMORY_READS, 'MemoryReads.get_episodes')),
        Op('entity_by_uuid', OpKind.READ, lambda i: EntityNode.get_by_uuid(driver, entity(i).uuid)),
        Op('valid_edges_for_node', OpKind.TRAVERSAL,
           lambda i: backend.get_valid_edges_for_node(edge(i).source_uuid, group_id=graph),
           ProductionCaller(MEMORY_READS, 'MemoryReads.valid_edges_for_node')),
        Op('connected_entities', OpKind.TRAVERSAL,
           lambda i: backend.get_connected_entity_uuids(edge(i).source_uuid, group_id=graph),
           ProductionCaller(GRAPHITI_CLIENT, 'GraphitiBackend.delete_entity')),
        Op('edges_by_node', OpKind.TRAVERSAL, lambda i: EntityEdge.get_by_node_uuid(driver, edge(i).source_uuid)),
        *(bfs(depth) for depth in BFS_DEPTHS),
        Op('episode_write', OpKind.WRITE, episode_write, ProductionCaller(GRAPHITI_CLIENT, 'GraphitiBackend.add_episode')),
    )


@dataclass(frozen=True)
class WorkloadShape:
    read_iterations: int
    write_iterations: int
    concurrency: int
    concurrent_ops: int

    def iterations(self, op: Op) -> int:
        return self.write_iterations if op.kind is OpKind.WRITE else self.read_iterations


def _optional_summary(samples_ms: Sequence[float], op: str) -> dict[str, Any] | None:
    return asdict(latency_summary(samples_ms, op=op)) if samples_ms else None


def _summary_record(run: OpRun, op: str) -> dict[str, Any]:
    return {'wall': _optional_summary(run.samples_ms, op), 'server': _optional_summary(run.server_ms, op),
            'statements': run.statements, 'errors': run.errors}


async def run_sequential(ops: Sequence[Op], shape: WorkloadShape, recorder: CypherRecorder,
                         clock: Callable[[], float], *, meter: ServerTimeMeter | None = None) -> dict[str, Any]:
    meter = meter or ServerTimeMeter()
    record: dict[str, Any] = {}
    for op in ops:
        recorder.op = op.name
        try:
            warm_up = await run_op_iterations(op, 1, clock, meter=meter)
        finally:
            recorder.op = None
        if not warm_up.failures and not recorder.captured_for(op.name):
            raise CypherNotCaptured(f'op {op.name!r} ran its warm-up call cleanly but no Cypher was recorded: '
                                    'RecordingGraph no longer sees the queries the client issues')
        timed = await run_op_iterations(op, shape.iterations(op), clock, start=1, meter=meter)
        record[op.name] = {'kind': str(op.kind), 'production': op.production,
                           'production_caller': asdict(op.production_caller) if op.production_caller else None,
                           'warm_up_errors': warm_up.errors, **_summary_record(timed, op.name)}
    return record


async def run_concurrent(ops: Sequence[Op], shape: WorkloadShape, seed: str,
                         clock: Callable[[], float], *, meter: ServerTimeMeter | None = None) -> dict[str, Any]:
    meter = meter or ServerTimeMeter()
    rng = random.Random(seed)
    first_index = max(shape.read_iterations, shape.write_iterations) + 1
    queue: asyncio.Queue[tuple[Op, int]] = asyncio.Queue()
    for position in range(shape.concurrent_ops):
        queue.put_nowait((rng.choice(ops), first_index + position))
    calls: dict[str, list[CallTiming]] = {op.name: [] for op in ops}
    failures: dict[str, list[Failure]] = {op.name: [] for op in ops}

    async def worker() -> None:
        while not queue.empty():
            op, i = queue.get_nowait()
            run = await run_op_iterations(op, 1, clock, start=i, meter=meter)
            calls[op.name].extend(run.calls)
            failures[op.name].extend(run.failures)

    began = clock()
    await asyncio.gather(*(worker() for _ in range(shape.concurrency)))
    wall_s = clock() - began
    return {
        'wall_s': wall_s,
        'ops_per_s': shape.concurrent_ops / wall_s if wall_s > 0 else None,
        'ops': {name: _summary_record(OpRun(tuple(calls[name]), tuple(failures[name])), name) for name in calls},
    }


async def explain_captured(client: Any, graph_name: str, captured: Sequence[tuple[str, str, dict[str, Any]]]
                           ) -> list[dict[str, Any]]:
    by_cypher: dict[str, tuple[list[str], dict[str, Any]]] = {}
    for op, cypher, params in captured:
        ops, _ = by_cypher.setdefault(cypher, ([], {k: v for k, v in params.items() if k != ROUTING_PARAM}))
        if op not in ops:
            ops.append(op)
    graph = client.select_graph(graph_name)
    plans = []
    for cypher, (ops, params) in by_cypher.items():
        entry: dict[str, Any] = {'ops': ops, 'cypher': cypher}
        try:
            entry['operators'] = list(plan_operators(await graph.explain(cypher, params)))
        except Exception as exc:
            entry['explain_error'] = f'{type(exc).__name__}: {exc}'
        plans.append(entry)
    return plans


async def read_server(client: Any) -> dict[str, Any]:
    versions = await read_server_versions(client)
    identity = await read_falkor_server_identity(client)
    return {**asdict(versions), 'run_id': identity.run_id}


def _loadavg() -> tuple[float, float, float]:
    return os.getloadavg()


async def run_workload(endpoint: FalkorEndpoint, sample: Sample, *, round_no: int, label: str,
                       shape: WorkloadShape, connect: ClientFactory = recording_client,
                       clock: Callable[[], float] = time.perf_counter) -> dict[str, Any]:
    recorder, meter = CypherRecorder(), ServerTimeMeter()
    client = connect(endpoint, recorder, meter)
    backend, graphiti = sampled_backend(client, sample)
    record: dict[str, Any] = {'label': label, 'round': round_no, 'graph': sample.graph, 'seed': sample.seed,
                              'shape': asdict(shape), 'dropped_ops': DROPPED_OPS}
    try:
        record['server'] = await read_server(client)
        record['loadavg_start'] = _loadavg()
        record['started_at'] = datetime.now(UTC).isoformat(timespec='seconds')
        ops = build_ops(backend, graphiti, sample, round_no)
        record['sequential'] = await run_sequential(ops, shape, recorder, clock, meter=meter)
        record['concurrent'] = await run_concurrent(ops, shape, f'{sample.seed}:{round_no}', clock, meter=meter)
        record['finished_at'] = datetime.now(UTC).isoformat(timespec='seconds')
        record['loadavg_end'] = _loadavg()
        record['plans'] = await explain_captured(client, sample.graph, recorder.captured)
    finally:
        await backend.close()
    return record


async def _sample_and_close(client: Any, args: argparse.Namespace) -> dict[str, Any]:
    try:
        sample, populations = await read_sample(client, args.graph, seed=args.seed, size=args.size)
    finally:
        await client.aclose()
    return {**sample.to_json(), 'populations': populations,
            'read_at': datetime.now(UTC).isoformat(timespec='seconds')}


# Criterion K5 of plans/falkordb-replica-route-resoak-prd.md D2, the criterion's only home: a production op
# fails when the candidate's sequential server p95 exceeds K5_RATIO_BOUND times the control's in every one of
# at least K5_MIN_ROUNDS interleaved rounds.
K5_RATIO_BOUND = 1.5
K5_MIN_ROUNDS = 3
MATCHING_FIELDS = ('graph', 'seed', 'shape')


class Verdict(StrEnum):
    PASS = 'pass'
    FAIL = 'fail'
    NOT_MEASURED = 'not measured'


class RecordsRefused(ValueError):
    """The run records cannot be compared at all: a different graph, seed or shape, or disagreeing op tables."""


@dataclass(frozen=True)
class RoundRatios:
    """Candidate over control p95 for one op in one round; None where either side has no samples."""

    round: int
    server_p95_ratio: float | None
    wall_p95_ratio: float | None
    concurrent_server_p95_ratio: float | None


@dataclass(frozen=True)
class OpJudgement:
    verdict: Verdict
    reason: str | None
    rounds: tuple[RoundRatios, ...]


def _p95_ratio(candidate: Mapping[str, Any] | None, control: Mapping[str, Any] | None) -> float | None:
    if not candidate or not control or control['p95_ms'] <= 0:
        return None
    return candidate['p95_ms'] / control['p95_ms']


def _production_flags(records: Sequence[Mapping[str, Any]], side: str) -> dict[str, bool]:
    flags: dict[str, bool] = {}
    for record in records:
        declared = {op: bool(block['production']) for op, block in record['sequential'].items()}
        if flags and declared != flags:
            raise RecordsRefused(f'{side} round {record["round"]} declares a different op table or production flags')
        flags = declared
    return flags


def _check_comparable(control: Sequence[Mapping[str, Any]], candidate: Sequence[Mapping[str, Any]]) -> dict[str, bool]:
    if not control or not candidate:
        raise RecordsRefused('both --control and --candidate need at least one run record')
    for name in MATCHING_FIELDS:
        values = {json.dumps(record[name], sort_keys=True) for record in (*control, *candidate)}
        if len(values) > 1:
            raise RecordsRefused(f'the records are of different {name}s: {sorted(values)}')
    flags = _production_flags(control, 'control')
    if _production_flags(candidate, 'candidate') != flags:
        raise RecordsRefused('control and candidate declare different ops or different production flags')
    return flags


def _round_problems(control: Sequence[Mapping[str, Any]], candidate: Sequence[Mapping[str, Any]]) -> list[str]:
    problems = []
    for side, records in (('control', control), ('candidate', candidate)):
        repeated = sorted(r for r, n in Counter(record['round'] for record in records).items() if n > 1)
        if repeated:
            problems.append(f'{side} has duplicate rounds {repeated}')
    unpaired = sorted({record['round'] for record in control} ^ {record['round'] for record in candidate})
    if unpaired:
        problems.append(f'rounds {unpaired} are present on one side only')
    timeline = sorted([(datetime.fromisoformat(r['started_at']), 'control') for r in control]
                      + [(datetime.fromisoformat(r['started_at']), 'candidate') for r in candidate])
    if any(first == second for (_, first), (_, second) in zip(timeline, timeline[1:], strict=False)):
        problems.append('the rounds are not interleaved: by started_at, the sides do not alternate')
    paired = len({record['round'] for record in control} & {record['round'] for record in candidate})
    if paired < K5_MIN_ROUNDS:
        problems.append(f'{paired} paired rounds, fewer than the {K5_MIN_ROUNDS} K5 needs')
    return problems


def _ratios(op: str, control: Mapping[str, Any], candidate: Mapping[str, Any]) -> RoundRatios:
    def phase(record: Mapping[str, Any], name: str) -> Mapping[str, Any]:
        return record[name] if name == 'sequential' else record[name]['ops']

    def block(record: Mapping[str, Any], name: str, metric: str) -> Mapping[str, Any] | None:
        return phase(record, name).get(op, {}).get(metric)

    return RoundRatios(
        round=control['round'],
        server_p95_ratio=_p95_ratio(block(candidate, 'sequential', 'server'), block(control, 'sequential', 'server')),
        wall_p95_ratio=_p95_ratio(block(candidate, 'sequential', 'wall'), block(control, 'sequential', 'wall')),
        concurrent_server_p95_ratio=_p95_ratio(block(candidate, 'concurrent', 'server'),
                                               block(control, 'concurrent', 'server')),
    )


def _judge_op(rounds: tuple[RoundRatios, ...], round_problems: Sequence[str]) -> OpJudgement:
    if round_problems:
        return OpJudgement(Verdict.NOT_MEASURED, 'the rounds cannot be judged', rounds)
    unsampled = [r.round for r in rounds if r.server_p95_ratio is None]
    if unsampled:
        return OpJudgement(Verdict.NOT_MEASURED, f'no server samples on a side in rounds {unsampled}', rounds)
    if all(r.server_p95_ratio is not None and r.server_p95_ratio > K5_RATIO_BOUND for r in rounds):
        return OpJudgement(Verdict.FAIL, f'server p95 over {K5_RATIO_BOUND}x the control in all {len(rounds)} rounds',
                           rounds)
    return OpJudgement(Verdict.PASS, None, rounds)


def summarize_k5(control: Sequence[Mapping[str, Any]], candidate: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Apply K5 to run records of the two sides. Raises RecordsRefused when they cannot be compared."""
    production = _check_comparable(control, candidate)
    problems = _round_problems(control, candidate)
    by_round = {record['round']: record for record in candidate}
    pairs = [(record, by_round[record['round']]) for record in sorted(control, key=lambda r: r['round'])
             if record['round'] in by_round]
    judged: dict[str, OpJudgement] = {}
    not_judged: dict[str, dict[str, Any]] = {}
    for op in sorted(production):
        rounds = tuple(_ratios(op, ctrl, cand) for ctrl, cand in pairs)
        if production[op]:
            judged[op] = _judge_op(rounds, problems)
        else:
            not_judged[op] = {'rounds': [asdict(r) for r in rounds]}
    failing = [op for op, j in judged.items() if j.verdict is Verdict.FAIL]
    unmeasured = [op for op, j in judged.items() if j.verdict is Verdict.NOT_MEASURED]
    if failing:
        verdict, reason = Verdict.FAIL, f'over the bound in every round: {failing}'
    elif problems:
        verdict, reason = Verdict.NOT_MEASURED, '; '.join(problems)
    elif not judged:
        verdict, reason = Verdict.NOT_MEASURED, 'the records declare no production op'
    elif unmeasured:
        verdict, reason = Verdict.NOT_MEASURED, f'production ops without server samples: {unmeasured}'
    else:
        verdict, reason = Verdict.PASS, None
    return {
        'criterion': 'K5', 'ratio_bound': K5_RATIO_BOUND, 'min_rounds': K5_MIN_ROUNDS,
        'verdict': str(verdict), 'reason': reason,
        'rounds': sorted({ctrl['round'] for ctrl, _ in pairs}),
        'control_labels': [record.get('label') for record in control],
        'candidate_labels': [record.get('label') for record in candidate],
        'ops': {op: {'verdict': str(j.verdict), 'reason': j.reason, 'rounds': [asdict(r) for r in j.rounds]}
                for op, j in judged.items()},
        'not_judged': not_judged,
    }


def _summarize_command(args: argparse.Namespace) -> int:
    def read(paths: Sequence[Path]) -> list[dict[str, Any]]:
        return [json.loads(path.read_text()) for path in paths]

    try:
        summary = summarize_k5(read(args.control), read(args.candidate))
    except (RecordsRefused, KeyError) as exc:
        print(f'REFUSED: {type(exc).__name__}: {exc}', file=sys.stderr)
        return EXIT_REFUSED
    atomic_write_text(args.out, json.dumps(summary, indent=2) + '\n', mkdir=True)
    print(f'K5 {summary["verdict"]}: written to {args.out}')
    return 0


def _build_parser() -> argparse.ArgumentParser:
    parser = LoudArgumentParser(description='Time a deterministic graphiti workload on a private soak FalkorDB.')
    common = LoudArgumentParser(add_help=False)
    common.add_argument('--host', required=True)
    common.add_argument('--port', type=int, required=True)
    common.add_argument('--graph', required=True)
    common.add_argument('--out', type=Path, required=True)
    commands = parser.add_subparsers(dest='command', required=True)
    sample = commands.add_parser('sample', parents=[common], help='read a seeded sample, read-only')
    sample.add_argument('--seed', type=int, required=True)
    sample.add_argument('--size', type=int, required=True)
    run = commands.add_parser('run', parents=[common], help='time one workload round')
    run.add_argument('--sample', type=Path, required=True)
    run.add_argument('--round', type=int, required=True)
    run.add_argument('--label', required=True)
    run.add_argument('--read-iterations', type=int, required=True)
    run.add_argument('--write-iterations', type=int, required=True)
    run.add_argument('--concurrency', type=int, required=True)
    run.add_argument('--concurrent-ops', type=int, required=True)
    summarize = commands.add_parser('summarize', help='apply criterion K5 to run records; connects to nothing')
    summarize.add_argument('--control', type=Path, nargs='+', required=True)
    summarize.add_argument('--candidate', type=Path, nargs='+', required=True)
    summarize.add_argument('--out', type=Path, required=True)
    return parser


def main(argv: list[str] | None = None, *, connect: ClientFactory = recording_client) -> int:
    args = _build_parser().parse_args(argv)
    if args.command == 'summarize':
        return _summarize_command(args)
    try:
        endpoint = require_soak_endpoint(args.host, args.port)
    except REFUSED_TARGETS as exc:
        print(f'REFUSED: {exc}', file=sys.stderr)
        return EXIT_REFUSED
    if args.command == 'sample':
        try:
            record = asyncio.run(_sample_and_close(connect(endpoint, CypherRecorder(), ServerTimeMeter()), args))
        except IncompleteSample as exc:
            print(f'INCOMPLETE: {exc}', file=sys.stderr)
            return EXIT_INCOMPLETE_SAMPLE
    else:
        sample = Sample.from_json(json.loads(args.sample.read_text()))
        if sample.graph != args.graph:
            print(f'REFUSED: sample is of graph {sample.graph!r}, not {args.graph!r}', file=sys.stderr)
            return EXIT_REFUSED
        os.environ.setdefault('GRAPHITI_TELEMETRY_ENABLED', 'false')
        shape = WorkloadShape(args.read_iterations, args.write_iterations, args.concurrency, args.concurrent_ops)
        record = asyncio.run(run_workload(endpoint, sample, round_no=args.round, label=args.label, shape=shape,
                                          connect=connect))
        record['endpoint'] = endpoint.uri
    atomic_write_text(args.out, json.dumps(record, indent=2) + '\n', mkdir=True)
    print(f'{args.command} on {endpoint.uri}: written to {args.out}')
    return 0


if __name__ == '__main__':
    sys.exit(run_cli(main))
