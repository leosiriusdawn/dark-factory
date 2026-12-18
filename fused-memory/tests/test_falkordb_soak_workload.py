"""fused-memory/scripts/falkordb_soak_workload.py: the deterministic soak workload's decision logic (task 12459).

Unit tests only. The workload's timing loop runs over a fake clock that each
fake op advances itself, so a sample's latency is fixed by the op, not by how
often the loop reads the clock. The sample, the embedder double, the write
batches and the concurrent phase's seeded draw are checked for the determinism
that lets two servers receive identical inputs. Fake ops note their Cypher on
the recorder the way RecordingGraph does, and graph doubles answer the
sample's paged reads and EXPLAIN.
"""

import ast
import asyncio
import json
import random
import re
import uuid
from collections import Counter
from collections.abc import Collection, Mapping
from pathlib import Path
from typing import Any

import pytest
from _falkordb_soak_fixtures import GRAPH, sampled_backend_module
from _falkordb_soak_fixtures import sample as _sample
from _falkordb_soak_fixtures import vector as _vector
from _fm_helpers import load_script_module
from falkordb.asyncio.graph import AsyncGraph
from falkordb.execution_plan import ExecutionPlan
from graphiti_core.edges import EntityEdge, EpisodicEdge
from graphiti_core.nodes import EntityNode, EpisodicNode
from redis.exceptions import ResponseError

# whole_tree_guard: the op-table tests read each op's production caller file
# from the repo root, which no import reaches.
pytestmark = pytest.mark.whole_tree_guard

SCRIPT_PATH = Path(__file__).parent.parent / 'scripts' / 'falkordb_soak_workload.py'
_mod = load_script_module(SCRIPT_PATH, mod_name='falkordb_soak_workload')



class FakeClock:
    def __init__(self) -> None:
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


class TestLatencySummary:
    def test_nearest_rank_percentiles_and_max(self) -> None:
        summary = _mod.latency_summary([5.0, 1.0, 4.0, 2.0, 3.0], op='search_edges')

        assert (summary.n, summary.p50_ms, summary.p95_ms, summary.max_ms) == (5, 3.0, 5.0, 5.0)

    def test_p95_of_twenty_samples_is_the_nineteenth(self) -> None:
        samples = [float(v) for v in random.Random(3).sample(range(1, 21), 20)]

        summary = _mod.latency_summary(samples, op='edge_bfs_d2')

        assert (summary.n, summary.p50_ms, summary.p95_ms, summary.max_ms) == (20, 10.0, 19.0, 20.0)

    def test_an_empty_sample_list_is_refused_naming_the_op(self) -> None:
        with pytest.raises(ValueError, match='connected_entities'):
            _mod.latency_summary([], op='connected_entities')


class TestRunOpIterations:
    @pytest.mark.asyncio
    async def test_one_latency_per_success_and_errors_counted_by_type_with_the_first_message(self) -> None:
        clock = FakeClock()
        calls: list[int] = []

        async def call(i: int) -> None:
            calls.append(i)
            clock.now += 0.001 * (i + 1)
            if i == 1:
                raise ResponseError("'node' not defined")
            if i == 3:
                raise ResponseError('Query timed out')
            if i == 5:
                raise KeyError('gone')

        run = await _mod.run_op_iterations(_mod.Op('flaky', _mod.OpKind.READ, call), 6, clock)

        assert calls == [0, 1, 2, 3, 4, 5]
        assert run.samples_ms == pytest.approx((1.0, 3.0, 5.0))
        assert run.errors == {
            'ResponseError': {'count': 2, 'first_message': "'node' not defined"},
            'KeyError': {'count': 1, 'first_message': "'gone'"},
        }

    @pytest.mark.asyncio
    async def test_a_clean_op_has_no_errors(self) -> None:
        clock = FakeClock()

        async def call(i: int) -> None:
            clock.now += 0.002

        run = await _mod.run_op_iterations(_mod.Op('steady', _mod.OpKind.TRAVERSAL, call), 3, clock)

        assert run.samples_ms == pytest.approx((2.0, 2.0, 2.0))
        assert run.errors == {}


class TestSelectSample:
    ENTITIES = [{'uuid': f'e{n:03d}'} for n in range(40)]
    EDGES = [{'uuid': f'r{n:03d}'} for n in range(60)]

    def test_the_same_seed_selects_the_same_rows(self) -> None:
        first = _mod.select_sample(self.ENTITIES, self.EDGES, seed=12459, size=5)
        second = _mod.select_sample(self.ENTITIES, self.EDGES, seed=12459, size=5)

        assert first == second
        assert len(first.entities) == 5 and len(first.edges) == 5

    def test_row_order_does_not_change_the_selection(self) -> None:
        shuffled_entities = list(self.ENTITIES)
        shuffled_edges = list(self.EDGES)
        random.Random(1).shuffle(shuffled_entities)
        random.Random(2).shuffle(shuffled_edges)

        assert _mod.select_sample(shuffled_entities, shuffled_edges, seed=12459, size=5) == \
            _mod.select_sample(self.ENTITIES, self.EDGES, seed=12459, size=5)

    def test_a_different_seed_selects_different_rows(self) -> None:
        assert _mod.select_sample(self.ENTITIES, self.EDGES, seed=1, size=5) != \
            _mod.select_sample(self.ENTITIES, self.EDGES, seed=2, size=5)

    def test_a_population_smaller_than_size_is_taken_whole(self) -> None:
        choice = _mod.select_sample(self.ENTITIES[:3], self.EDGES[:2], seed=1, size=5)

        assert sorted(row['uuid'] for row in choice.entities) == ['e000', 'e001', 'e002']
        assert sorted(row['uuid'] for row in choice.edges) == ['r000', 'r001']


class TestEpisodeWriteBatch:
    def test_the_batch_has_one_episode_three_entities_two_edges_and_their_mentions(self) -> None:
        batch = _mod.episode_write_batch(_sample(), 1, 0)

        assert isinstance(batch.episode, EpisodicNode)
        assert len(batch.entities) == 3 and all(isinstance(n, EntityNode) for n in batch.entities)
        assert len(batch.entity_edges) == 2 and all(isinstance(e, EntityEdge) for e in batch.entity_edges)
        assert all(isinstance(m, EpisodicEdge) for m in batch.mentions)
        assert {(m.source_node_uuid, m.target_node_uuid) for m in batch.mentions} == {
            (batch.episode.uuid, node.uuid) for node in batch.entities}
        entity_uuids = {node.uuid for node in batch.entities}
        for edge in batch.entity_edges:
            assert {edge.source_node_uuid, edge.target_node_uuid} <= entity_uuids
            assert edge.episodes == [batch.episode.uuid]
        groups = {batch.episode.group_id, *(n.group_id for n in batch.entities),
                  *(e.group_id for e in batch.entity_edges), *(m.group_id for m in batch.mentions)}
        assert groups == {GRAPH}

    def test_every_node_and_edge_carries_a_sampled_embedding(self) -> None:
        sample = _sample()
        sampled_names = {entity.name_embedding for entity in sample.entities}
        sampled_facts = {edge.fact_embedding for edge in sample.edges}

        batch = _mod.episode_write_batch(sample, 2, 5)

        assert all(tuple(node.name_embedding) in sampled_names for node in batch.entities)
        assert all(tuple(edge.fact_embedding) in sampled_facts for edge in batch.entity_edges)

    def test_the_same_round_and_iteration_give_identical_writes(self) -> None:
        def dumped(batch: Any) -> list[dict]:
            return [model.model_dump() for model in (batch.episode, *batch.entities, *batch.entity_edges,
                                                     *batch.mentions)]

        assert dumped(_mod.episode_write_batch(_sample(), 3, 4)) == dumped(_mod.episode_write_batch(_sample(), 3, 4))

    def test_ids_are_uuid5_and_differ_across_rounds_and_iterations(self) -> None:
        def ids(batch: Any) -> set[str]:
            return {batch.episode.uuid, *(n.uuid for n in batch.entities), *(e.uuid for e in batch.entity_edges),
                    *(m.uuid for m in batch.mentions)}

        base = ids(_mod.episode_write_batch(_sample(), 1, 0))

        assert all(uuid.UUID(value).version == 5 for value in base)
        assert len(base) == 1 + 3 + 2 + 3
        assert base.isdisjoint(ids(_mod.episode_write_batch(_sample(), 2, 0)))
        assert base.isdisjoint(ids(_mod.episode_write_batch(_sample(), 1, 1)))


def _recording_op(name: str, recorder: Any, clock: FakeClock, calls: list[tuple[str, int]],
                  kind: Any = None) -> Any:
    """An op that notes one Cypher per call on *recorder*, as RecordingGraph does, and yields once."""

    async def call(i: int) -> None:
        recorder.note(f'MATCH ({name}) RETURN {i}', {'i': i, 'routing_': 'r'})
        calls.append((name, i))
        clock.now += 0.001
        await asyncio.sleep(0)

    return _mod.Op(name, kind or _mod.OpKind.READ, call)


SHAPE = _mod.WorkloadShape(read_iterations=4, write_iterations=2, concurrency=3, concurrent_ops=40)


class TestRunSequential:
    @pytest.mark.asyncio
    async def test_cypher_is_captured_from_the_warm_up_call_only(self) -> None:
        recorder, clock, calls = _mod.CypherRecorder(), FakeClock(), []
        ops = [_recording_op('a', recorder, clock, calls), _recording_op('w', recorder, clock, calls, _mod.OpKind.WRITE)]

        record = await _mod.run_sequential(ops, SHAPE, recorder, clock)

        assert [(op, cypher) for op, cypher, _ in recorder.captured] == [
            ('a', 'MATCH (a) RETURN 0'), ('w', 'MATCH (w) RETURN 0')]
        assert calls == [('a', i) for i in range(5)] + [('w', i) for i in range(3)]
        assert (record['a']['wall']['n'], record['w']['wall']['n']) == (4, 2)
        assert recorder.op is None

    @pytest.mark.asyncio
    async def test_a_clean_warm_up_that_records_no_cypher_fails_the_run(self) -> None:
        recorder, clock = _mod.CypherRecorder(), FakeClock()

        async def unrecorded(i: int) -> None:
            clock.now += 0.001

        with pytest.raises(_mod.CypherNotCaptured, match='edges_by_node'):
            await _mod.run_sequential([_mod.Op('edges_by_node', _mod.OpKind.TRAVERSAL, unrecorded)], SHAPE,
                                      recorder, clock)

    @pytest.mark.asyncio
    async def test_a_warm_up_that_fails_before_any_query_is_recorded_not_raised(self) -> None:
        recorder, clock = _mod.CypherRecorder(), FakeClock()

        async def refused(i: int) -> None:
            raise sampled_backend_module.UnsampledText('no sampled vector for text')

        record = await _mod.run_sequential([_mod.Op('search_nodes', _mod.OpKind.READ, refused)], SHAPE,
                                           recorder, clock)

        assert record['search_nodes']['warm_up_errors'] == {
            'UnsampledText': {'count': 1, 'first_message': 'no sampled vector for text'}}
        assert record['search_nodes']['wall'] is None


REPO_ROOT = Path(__file__).resolve().parents[2]
MEMORY_READS = 'fused-memory/src/fused_memory/services/memory_reads.py'
GRAPHITI_CLIENT = 'fused-memory/src/fused_memory/backends/graphiti_client.py'
EXPECTED_CALLERS = {
    'search_edges': (MEMORY_READS, 'MemoryReads._search_graphiti'),
    'search_nodes': (MEMORY_READS, 'MemoryReads.get_entity'),
    'retrieve_episodes': (MEMORY_READS, 'MemoryReads.get_episodes'),
    'valid_edges_for_node': (MEMORY_READS, 'MemoryReads.valid_edges_for_node'),
    'connected_entities': (GRAPHITI_CLIENT, 'GraphitiBackend.delete_entity'),
    'episode_write': (GRAPHITI_CLIENT, 'GraphitiBackend.add_episode'),
    # No fused-memory production code calls EntityNode.get_by_uuid or EntityEdge.get_by_node_uuid.
    'entity_by_uuid': None,
    'edges_by_node': None,
    # Non-production by the re-soak PRD's Background.
    'search_centered': None,
    'edge_bfs_d1': None,
    'edge_bfs_d2': None,
    'edge_bfs_d3': None,
}


class Unreachable:
    """The client build_ops' closures would query; building them must not touch it."""

    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f'building the ops reached the client ({name})')


def _built_ops() -> dict[str, Any]:
    backend, graphiti = sampled_backend_module.sampled_backend(Unreachable(), _sample())
    return {op.name: op for op in _mod.build_ops(backend, graphiti, _sample(), 1)}


def _defines(path: str, symbol: str) -> bool:
    """Whether *path* defines the dotted *symbol*: a top-level function, or a class then its method."""
    body = ast.parse((REPO_ROOT / path).read_text()).body
    *classes, name = symbol.split('.')
    for class_name in classes:
        found = [node for node in body if isinstance(node, ast.ClassDef) and node.name == class_name]
        if not found:
            return False
        body = found[0].body
    return any(isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and node.name == name for node in body)


class TestProductionCallers:
    def test_the_op_table_names_each_ops_production_caller(self) -> None:
        ops = _built_ops()

        declared = {name: None if op.production_caller is None else
                    (op.production_caller.path, op.production_caller.symbol) for name, op in ops.items()}

        assert declared == EXPECTED_CALLERS

    def test_production_is_true_exactly_for_ops_with_a_caller(self) -> None:
        for name, op in _built_ops().items():
            assert op.production is (EXPECTED_CALLERS[name] is not None), name

    @pytest.mark.parametrize('op_name', sorted(name for name, caller in EXPECTED_CALLERS.items() if caller))
    def test_each_named_caller_is_defined_where_the_table_says(self, op_name: str) -> None:
        caller = _built_ops()[op_name].production_caller

        assert _defines(caller.path, caller.symbol), f'{caller.path} does not define {caller.symbol}'

    def test_a_caller_is_frozen(self) -> None:
        caller = _built_ops()['search_edges'].production_caller

        with pytest.raises(AttributeError):
            caller.path = 'elsewhere.py'

    @pytest.mark.asyncio
    async def test_the_sequential_record_carries_production_and_its_caller(self) -> None:
        recorder, clock, calls = _mod.CypherRecorder(), FakeClock(), []
        caller = _mod.ProductionCaller(MEMORY_READS, 'MemoryReads.get_entity')
        production = _recording_op('p', recorder, clock, calls)
        ops = [_mod.Op('p', _mod.OpKind.READ, production.call, caller), _recording_op('n', recorder, clock, calls)]

        record = await _mod.run_sequential(ops, SHAPE, recorder, clock)

        assert (record['p']['production'], record['p']['production_caller']) == (
            True, {'path': MEMORY_READS, 'symbol': 'MemoryReads.get_entity'})
        assert (record['n']['production'], record['n']['production_caller']) == (False, None)


class TestRunConcurrent:
    @staticmethod
    def _ops(calls: list[tuple[str, int]], recorder: Any = None) -> list[Any]:
        recorder, clock = recorder or _mod.CypherRecorder(), FakeClock()
        return [_recording_op(name, recorder, clock, calls) for name in ('a', 'b', 'c')] + [
            _recording_op('w', recorder, clock, calls, _mod.OpKind.WRITE)]

    @pytest.mark.asyncio
    async def test_the_same_seed_draws_the_same_ops_at_the_same_indices(self) -> None:
        first: list[tuple[str, int]] = []
        second: list[tuple[str, int]] = []
        other: list[tuple[str, int]] = []

        await _mod.run_concurrent(self._ops(first), SHAPE, '7:1', FakeClock())
        await _mod.run_concurrent(self._ops(second), SHAPE, '7:1', FakeClock())
        await _mod.run_concurrent(self._ops(other), SHAPE, '7:2', FakeClock())

        assert len(first) == SHAPE.concurrent_ops
        assert Counter(first) == Counter(second)
        assert Counter(first) != Counter(other)

    @pytest.mark.asyncio
    async def test_concurrent_indices_never_reuse_a_sequential_index(self) -> None:
        calls: list[tuple[str, int]] = []
        recorder = _mod.CypherRecorder()
        ops = self._ops(calls, recorder)

        await _mod.run_sequential(ops, SHAPE, recorder, FakeClock())
        sequential = len(calls)
        await _mod.run_concurrent(ops, SHAPE, '7:1', FakeClock())

        concurrent_indices = [i for _, i in calls[sequential:]]
        assert min(concurrent_indices) > max(i for _, i in calls[:sequential])
        assert len(set(concurrent_indices)) == SHAPE.concurrent_ops
        write_indices = [i for name, i in calls if name == 'w']
        assert len(write_indices) == len(set(write_indices))


def _metered_op(name: str, meter: Any, clock: FakeClock, statement_ms: tuple[float, ...], *,
                log: list[tuple[str, float]] | None = None, fail_on: Collection[int] = ()) -> Any:
    """An op whose call issues one statement per entry of *statement_ms*, noting each on *meter* the way
    RecordingGraph does, awaiting between statements so concurrent calls really interleave."""

    async def call(i: int) -> None:
        clock.now += 0.004
        for ms in statement_ms:
            meter.note(ms)
            if log is not None:
                log.append((name, ms))
            await asyncio.sleep(0)
        if i in fail_on:
            raise ResponseError('Query timed out')

    return _mod.Op(name, _mod.OpKind.READ, call)


class TestServerTime:
    @pytest.mark.asyncio
    async def test_a_call_records_wall_and_the_sum_of_its_statements_server_time(self) -> None:
        meter, clock = _mod.ServerTimeMeter(), FakeClock()
        op = _metered_op('search_edges', meter, clock, (1.5, 2.0, 0.5), fail_on={1})

        run = await _mod.run_op_iterations(op, 3, clock, meter=meter)

        assert run.samples_ms == pytest.approx((4.0, 4.0))
        assert run.server_ms == pytest.approx((4.0, 4.0))
        assert [call.statements for call in run.calls] == [3, 3]
        assert [call.wall_ms for call in run.calls] == pytest.approx([4.0, 4.0])
        assert run.errors == {'ResponseError': {'count': 1, 'first_message': 'Query timed out'}}

    @pytest.mark.asyncio
    async def test_statements_from_gathered_child_tasks_belong_to_the_call(self) -> None:
        meter, clock = _mod.ServerTimeMeter(), FakeClock()

        async def child(ms: float) -> None:
            await asyncio.sleep(0)
            meter.note(ms)

        async def call(i: int) -> None:
            meter.note(1.0)
            await asyncio.gather(child(2.0), child(3.0), asyncio.ensure_future(child(4.0)))
            clock.now += 0.001

        run = await _mod.run_op_iterations(_mod.Op('episode_write', _mod.OpKind.WRITE, call), 2, clock,
                                           meter=meter)

        assert run.server_ms == pytest.approx((10.0, 10.0))
        assert [call.statements for call in run.calls] == [4, 4]

    def test_a_note_outside_any_call_is_dropped(self) -> None:
        meter = _mod.ServerTimeMeter()

        meter.note(9.0)
        with meter.call() as statements:
            meter.note(1.0)
        meter.note(9.0)

        assert statements == [1.0]

    @pytest.mark.asyncio
    async def test_interleaved_concurrent_calls_each_get_only_their_own_statements(self) -> None:
        meter, clock, log = _mod.ServerTimeMeter(), FakeClock(), []
        ops = [_metered_op('x', meter, clock, (1.0, 2.0), log=log),
               _metered_op('y', meter, clock, (10.0, 20.0), log=log)]
        shape = _mod.WorkloadShape(read_iterations=1, write_iterations=1, concurrency=2, concurrent_ops=12)

        record = await _mod.run_concurrent(ops, shape, '7:1', clock, meter=meter)

        assert any(first == third and first != second
                   for (first, _), (second, _), (third, _) in zip(log, log[1:], log[2:], strict=False)), \
            'the two workers never interleaved'
        x, y = record['ops']['x'], record['ops']['y']
        assert (x['server']['p50_ms'], x['server']['max_ms']) == (3.0, 3.0)
        assert (y['server']['p50_ms'], y['server']['max_ms']) == (30.0, 30.0)
        assert x['server']['n'] + y['server']['n'] == 12
        assert x['statements'] == 2 * x['server']['n']

    @pytest.mark.asyncio
    async def test_sequential_records_wall_server_and_statements_per_op(self) -> None:
        meter, recorder, clock, calls = _mod.ServerTimeMeter(), _mod.CypherRecorder(), FakeClock(), []
        metered = _metered_op('m', meter, clock, (2.0, 5.0))

        async def recorded_and_metered(i: int) -> None:
            recorder.note('MATCH (m) RETURN 1', None)
            await metered.call(i)

        ops = [_mod.Op('m', _mod.OpKind.READ, recorded_and_metered), _recording_op('quiet', recorder, clock, calls)]

        record = await _mod.run_sequential(ops, SHAPE, recorder, clock, meter=meter)

        assert record['m']['wall'] == pytest.approx({'n': 4, 'p50_ms': 4.0, 'p95_ms': 4.0, 'max_ms': 4.0})
        assert record['m']['server'] == pytest.approx({'n': 4, 'p50_ms': 7.0, 'p95_ms': 7.0, 'max_ms': 7.0})
        assert record['m']['statements'] == 8
        assert record['quiet']['wall']['n'] == 4
        assert (record['quiet']['server'], record['quiet']['statements']) == (None, 0)

    @pytest.mark.asyncio
    async def test_the_concurrent_record_carries_the_same_blocks(self) -> None:
        meter, clock = _mod.ServerTimeMeter(), FakeClock()
        ops = [_metered_op('x', meter, clock, (1.0,), fail_on=set(range(100)))]
        shape = _mod.WorkloadShape(read_iterations=1, write_iterations=1, concurrency=2, concurrent_ops=3)

        record = await _mod.run_concurrent(ops, shape, '7:1', clock, meter=meter)

        assert {key: record['ops']['x'][key] for key in ('wall', 'server', 'statements')} == {
            'wall': None, 'server': None, 'statements': 0}
        assert record['ops']['x']['errors']['ResponseError']['count'] == 3


class StubClient:
    """All a falkordb Graph's constructor reads from its client."""

    async def execute_command(self, *args: Any) -> Any:
        raise AssertionError('the stubbed _query must not reach the client')


class StubResult:
    def __init__(self, run_time_ms: float) -> None:
        self.run_time_ms = run_time_ms


class TestRecordingGraphServerTime:
    @pytest.mark.asyncio
    async def test_the_query_results_run_time_is_noted_only_inside_a_call(
            self, monkeypatch: pytest.MonkeyPatch) -> None:
        issued: list[str] = []

        async def parent_query(self: Any, q: str, params: Any = None, timeout: Any = None,
                               read_only: bool = False) -> StubResult:
            issued.append(q)
            return StubResult(2.25)

        monkeypatch.setattr(AsyncGraph, '_query', parent_query)
        meter, recorder = _mod.ServerTimeMeter(), _mod.CypherRecorder()
        graph = _mod.RecordingGraph(StubClient(), GRAPH, recorder, meter)

        outside = await graph._query('RETURN 0')
        with meter.call() as statements:
            inside = await graph._query('RETURN 1', read_only=True)
        await graph._query('RETURN 2')

        assert (outside.run_time_ms, inside.run_time_ms) == (2.25, 2.25)
        assert issued == ['RETURN 0', 'RETURN 1', 'RETURN 2']
        assert statements == [2.25]


class ExplainingGraph:
    def __init__(self, refused: set[str]) -> None:
        self.refused = refused
        self.explained: list[tuple[str, dict]] = []

    async def explain(self, cypher: str, params: dict | None = None) -> ExecutionPlan:
        self.explained.append((cypher, dict(params or {})))
        if cypher in self.refused:
            raise ResponseError("'node' not defined")
        return ExecutionPlan(['Results', '    Project'])


class GraphClient:
    def __init__(self, graph: Any) -> None:
        self.graph = graph

    def select_graph(self, name: str) -> Any:
        assert name == GRAPH
        return self.graph


class TestExplainCaptured:
    @pytest.mark.asyncio
    async def test_each_cypher_is_explained_once_without_the_routing_param_naming_every_op(self) -> None:
        graph = ExplainingGraph(refused={'Q2'})
        captured = [
            ('search_edges', 'Q1', {'q': 1, 'routing_': 'r'}),
            ('search_centered', 'Q1', {'q': 2, 'routing_': 'r'}),
            ('search_edges', 'Q1', {'q': 3, 'routing_': 'r'}),
            ('edge_bfs_d1', 'Q2', {'x': 1, 'routing_': 'r'}),
        ]

        plans = await _mod.explain_captured(GraphClient(graph), GRAPH, captured)

        assert graph.explained == [('Q1', {'q': 1}), ('Q2', {'x': 1})]
        assert plans == [
            {'ops': ['search_edges', 'search_centered'], 'cypher': 'Q1', 'operators': ['Results', 'Project']},
            {'ops': ['edge_bfs_d1'], 'cypher': 'Q2', 'explain_error': "ResponseError: 'node' not defined"},
        ]


class ReadResult:
    def __init__(self, rows: list) -> None:
        self.result_set = rows


class SampleSourceGraph:
    """Answers read_sample's census, paged population and detail reads; ``unseen_entities`` are counted but
    never paged, as on a server whose row cap truncated the read."""

    PAGE_BOUNDS = re.compile(r'SKIP (\d+) LIMIT (\d+)')

    def __init__(self, entities: list[list], edge_rows: list[list], *, unseen_entities: int = 0) -> None:
        self.entities = sorted(entities)
        self.edge_rows = sorted(edge_rows, key=lambda row: (row[0], row[3], row[4]))
        self.unseen_entities = unseen_entities

    async def ro_query(self, query: str, params: dict | None = None, timeout: int | None = None) -> ReadResult:
        edge_uuids = sorted({row[0] for row in self.edge_rows})
        if query == _mod.ENTITY_CENSUS:
            return ReadResult([[len(self.entities) + self.unseen_entities]])
        if query == _mod.EDGE_CENSUS:
            return ReadResult([[len(edge_uuids)]])
        if query.startswith(_mod.ENTITY_POPULATION.partition('{skip}')[0]):
            return ReadResult(self._page(query, [[row[0]] for row in self.entities]))
        if query.startswith(_mod.EDGE_POPULATION.partition('{skip}')[0]):
            return ReadResult(self._page(query, [[uuid_] for uuid_ in edge_uuids]))
        assert params is not None
        if query == _mod.ENTITY_DETAILS:
            return ReadResult([row for row in self.entities if row[0] in params['uuids']])
        if query == _mod.EDGE_DETAILS:
            return ReadResult([row for row in self.edge_rows if row[0] in params['uuids']])
        raise AssertionError(f'unexpected read {query!r}')

    def _page(self, query: str, rows: list) -> list:
        bounds = self.PAGE_BOUNDS.search(query)
        assert bounds is not None, query
        skip, limit = int(bounds.group(1)), int(bounds.group(2))
        return rows[skip:skip + limit]


ENTITY_ROWS = [[f'e{n}', f'entity name {n}', list(_vector(n))] for n in range(3)]
EDGE_ROWS = [
    ['r0', 'fact number 0', list(_vector(100)), 'e0', 'e1'],
    ['r1', 'fact number 1', list(_vector(101)), 'e1', 'e2'],
    ['r1', 'fact number 1', list(_vector(101)), 'e2', 'e0'],
]


class TestReadSample:
    @pytest.mark.asyncio
    async def test_a_duplicated_edge_uuid_is_sampled_once_from_its_first_row(self) -> None:
        sample, populations = await _mod.read_sample(GraphClient(SampleSourceGraph(ENTITY_ROWS, EDGE_ROWS)), GRAPH,
                                                     seed=7, size=10)

        assert populations == {'entities': 3, 'edges': 2}
        assert [entity.uuid for entity in sample.entities] == ['e0', 'e1', 'e2']
        assert [(edge.uuid, edge.source_uuid, edge.target_uuid) for edge in sample.edges] == [
            ('r0', 'e0', 'e1'), ('r1', 'e1', 'e2')]
        assert sample.edges[0].fact_embedding == _vector(100)

    @pytest.mark.asyncio
    async def test_a_population_short_of_its_census_is_refused(self) -> None:
        graph = SampleSourceGraph(ENTITY_ROWS, EDGE_ROWS, unseen_entities=2)

        with pytest.raises(_mod.IncompleteSample, match='entities'):
            await _mod.read_sample(GraphClient(graph), GRAPH, seed=7, size=10)


class Reached(Exception):
    pass


def _reach(endpoint: Any, recorder: Any, meter: Any) -> Any:
    raise Reached(endpoint)


class TestEndpointGuard:
    @pytest.fixture
    def commands(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, list[str]]:
        monkeypatch.setenv('GRAPHITI_TELEMETRY_ENABLED', 'false')
        sample_file = tmp_path / 'sample.json'
        sample_file.write_text(json.dumps(_sample().to_json()))
        return {
            'sample': ['sample', '--graph', GRAPH, '--seed', '1', '--size', '5'],
            'run': ['run', '--graph', GRAPH, '--sample', str(sample_file), '--round', '1', '--label', 'v418-r1',
                    '--read-iterations', '2', '--write-iterations', '1', '--concurrency', '2',
                    '--concurrent-ops', '4'],
        }

    @pytest.mark.parametrize('port', ['6379', '6380'])
    @pytest.mark.parametrize('command', ['sample', 'run'])
    def test_production_is_refused_before_connecting(self, command: str, port: str,
                                                     commands: dict[str, list[str]], tmp_path: Path) -> None:
        connected = []
        argv = commands[command]

        rc = _mod.main([argv[0], '--host', '127.0.0.1', '--port', port, *argv[1:], '--out',
                        str(tmp_path / 'r.json')],
                       connect=lambda endpoint, recorder, meter: connected.append(endpoint))

        assert rc != 0
        assert connected == []
        assert not (tmp_path / 'r.json').exists()

    @pytest.mark.parametrize('command', ['sample', 'run'])
    def test_a_private_port_connects_through_the_injected_factory(self, command: str,
                                                                  commands: dict[str, list[str]],
                                                                  tmp_path: Path) -> None:
        argv = commands[command]

        with pytest.raises(Reached) as reached:
            _mod.main([argv[0], '--host', '127.0.0.1', '--port', '32801', *argv[1:], '--out',
                       str(tmp_path / 'r.json')], connect=_reach)

        assert reached.value.args[0].port == 32801


JUDGED_OPS = ('search_edges', 'episode_write')
UNJUDGED_OP = 'edge_bfs_d1'
SUMMARY_SHAPE = {'read_iterations': 20, 'write_iterations': 5, 'concurrency': 4, 'concurrent_ops': 40}


def _latency(p95: float | None) -> dict[str, Any] | None:
    return None if p95 is None else {'n': 20, 'p50_ms': p95 / 2, 'p95_ms': p95, 'max_ms': p95 * 2}


def _op_block(server_p95: float | None, production: bool) -> dict[str, Any]:
    return {'kind': 'read', 'production': production, 'production_caller': None, 'warm_up_errors': {},
            'wall': _latency(None if server_p95 is None else server_p95 * 3), 'server': _latency(server_p95),
            'statements': 0 if server_p95 is None else 20, 'errors': {}}


def _run_record(round_no: int, minute: int, server_p95: Mapping[str, float | None],
                **overrides: Any) -> dict[str, Any]:
    production = overrides.pop('production', {})
    ops = {op: _op_block(p95, production.get(op, op != UNJUDGED_OP)) for op, p95 in server_p95.items()}
    record = {'label': f'r{round_no}', 'round': round_no, 'graph': GRAPH, 'seed': 7, 'shape': dict(SUMMARY_SHAPE),
              'started_at': f'2026-12-18T10:{minute:02d}:00+00:00',
              'sequential': ops,
              'concurrent': {'wall_s': 1.0, 'ops_per_s': 40.0,
                             'ops': {op: _op_block(None if p95 is None else p95 * 4, block['production'])
                                     for (op, p95), block in zip(server_p95.items(), ops.values(), strict=True)}}}
    record.update(overrides)
    return record


BASE_P95 = {'search_edges': 10.0, 'episode_write': 20.0, UNJUDGED_OP: 5.0}


def _scaled(factors: dict[str, float]) -> dict[str, float]:
    return {op: p95 * factors.get(op, 1.0) for op, p95 in BASE_P95.items()}


class TestSummarize:
    @staticmethod
    def _summarize(tmp_path: Path, control: list[dict], candidate: list[dict]) -> tuple[int, Any]:
        def written(side: str, records: list[dict]) -> list[str]:
            paths = []
            for n, record in enumerate(records):
                path = tmp_path / f'{side}-{n}.json'
                path.write_text(json.dumps(record))
                paths.append(str(path))
            return paths

        out = tmp_path / 'k5.json'
        rc = _mod.main(['summarize', '--control', *written('control', control),
                        '--candidate', *written('candidate', candidate), '--out', str(out)], connect=_reach)
        return rc, json.loads(out.read_text()) if out.exists() else None

    @staticmethod
    def _rounds(factors_by_round: list[dict[str, float]], *, candidate_overrides: dict | None = None,
                control_overrides: dict | None = None) -> tuple[list[dict], list[dict]]:
        control = [_run_record(r, 10 * r, dict(BASE_P95), **dict(control_overrides or {}))
                   for r in range(1, len(factors_by_round) + 1)]
        candidate = [_run_record(r, 10 * r + 5, _scaled(f), **dict(candidate_overrides or {}))
                     for r, f in enumerate(factors_by_round, start=1)]
        return control, candidate

    def test_an_op_over_the_bound_in_every_one_of_three_rounds_fails_k5(self, tmp_path: Path) -> None:
        control, candidate = self._rounds([{'search_edges': 1.6}] * 3)

        rc, out = self._summarize(tmp_path, control, candidate)

        assert rc == 0
        assert out['verdict'] == 'fail'
        assert out['ops']['search_edges']['verdict'] == 'fail'
        assert [r['server_p95_ratio'] for r in out['ops']['search_edges']['rounds']] == pytest.approx([1.6] * 3)
        assert out['ops']['episode_write']['verdict'] == 'pass'
        assert out['rounds'] == [1, 2, 3]

    def test_one_round_under_the_bound_passes(self, tmp_path: Path) -> None:
        control, candidate = self._rounds([{'search_edges': 1.6}, {'search_edges': 1.4}, {'search_edges': 1.6}])

        rc, out = self._summarize(tmp_path, control, candidate)

        assert rc == 0
        assert out['ops']['search_edges']['verdict'] == 'pass'
        assert out['verdict'] == 'pass'

    def test_fewer_than_three_rounds_is_not_measured_naming_the_count(self, tmp_path: Path) -> None:
        control, candidate = self._rounds([{'search_edges': 1.6}] * 2)

        _, out = self._summarize(tmp_path, control, candidate)

        assert out['verdict'] == 'not measured'
        assert '2' in out['reason']

    def test_a_duplicate_round_is_not_measured(self, tmp_path: Path) -> None:
        control, candidate = self._rounds([{}] * 3)
        control.append(_run_record(3, 40, dict(BASE_P95)))
        candidate.append(_run_record(4, 45, dict(BASE_P95)))
        control.append(_run_record(4, 50, dict(BASE_P95)))

        _, out = self._summarize(tmp_path, control, candidate)

        assert out['verdict'] == 'not measured'
        assert 'duplicate' in out['reason']

    def test_a_round_on_one_side_only_is_not_measured(self, tmp_path: Path) -> None:
        control, candidate = self._rounds([{}] * 3)
        control.append(_run_record(4, 40, dict(BASE_P95)))

        _, out = self._summarize(tmp_path, control, candidate)

        assert out['verdict'] == 'not measured'
        assert '4' in out['reason']

    def test_a_production_op_with_no_server_samples_in_a_round_is_not_measured(self, tmp_path: Path) -> None:
        control, candidate = self._rounds([{}] * 3)
        unsampled = {**BASE_P95, 'episode_write': None}
        control[1] = _run_record(2, 20, unsampled)
        candidate[1] = _run_record(2, 25, unsampled)

        _, out = self._summarize(tmp_path, control, candidate)

        assert out['ops']['episode_write']['verdict'] == 'not measured'
        assert out['ops']['search_edges']['verdict'] == 'pass'
        assert out['verdict'] == 'not measured'

    def test_rounds_that_do_not_alternate_sides_are_not_measured(self, tmp_path: Path) -> None:
        control = [_run_record(r, r, dict(BASE_P95)) for r in (1, 2, 3)]
        candidate = [_run_record(r, 10 + r, dict(BASE_P95)) for r in (1, 2, 3)]

        _, out = self._summarize(tmp_path, control, candidate)

        assert out['verdict'] == 'not measured'
        assert 'interleaved' in out['reason']

    @pytest.mark.parametrize('field, value', [('graph', 'other_graph'), ('seed', 8),
                                              ('shape', {**SUMMARY_SHAPE, 'concurrency': 8})])
    def test_records_of_a_different_graph_seed_or_shape_are_refused(self, tmp_path: Path, field: str,
                                                                    value: Any) -> None:
        control, candidate = self._rounds([{}] * 3, candidate_overrides={field: value})

        rc, out = self._summarize(tmp_path, control, candidate)

        assert rc != 0
        assert out is None

    def test_a_failing_op_outranks_an_unmeasured_one(self, tmp_path: Path) -> None:
        control, candidate = self._rounds([{'search_edges': 2.0}] * 3)
        for side, minute in ((control, 20), (candidate, 25)):
            side[1] = _run_record(2, minute, {**(_scaled({'search_edges': 2.0}) if side is candidate else BASE_P95),
                                              'episode_write': None})

        _, out = self._summarize(tmp_path, control, candidate)

        assert out['ops']['episode_write']['verdict'] == 'not measured'
        assert out['ops']['search_edges']['verdict'] == 'fail'
        assert out['verdict'] == 'fail'

    def test_non_production_ops_are_reported_but_never_judged(self, tmp_path: Path) -> None:
        control, candidate = self._rounds([{UNJUDGED_OP: 3.0}] * 3)

        _, out = self._summarize(tmp_path, control, candidate)

        assert out['verdict'] == 'pass'
        assert UNJUDGED_OP not in out['ops']
        assert [r['server_p95_ratio'] for r in out['not_judged'][UNJUDGED_OP]['rounds']] == pytest.approx([3.0] * 3)
        assert 'verdict' not in out['not_judged'][UNJUDGED_OP]

    def test_a_production_flag_that_differs_between_sides_is_refused(self, tmp_path: Path) -> None:
        control, candidate = self._rounds([{}] * 3, candidate_overrides={'production': {UNJUDGED_OP: True}})

        rc, out = self._summarize(tmp_path, control, candidate)

        assert rc != 0
        assert out is None

    def test_wall_and_concurrent_server_ratios_are_reported_as_context(self, tmp_path: Path) -> None:
        control, candidate = self._rounds([{'search_edges': 1.2}] * 3)

        _, out = self._summarize(tmp_path, control, candidate)

        first = out['ops']['search_edges']['rounds'][0]
        assert first['round'] == 1
        assert (first['wall_p95_ratio'], first['concurrent_server_p95_ratio']) == pytest.approx((1.2, 1.2))

    def test_the_verdict_vocabulary_is_a_str_enum(self) -> None:
        assert {str(v) for v in _mod.Verdict} == {'pass', 'fail', 'not measured'}
        assert (_mod.K5_RATIO_BOUND, _mod.K5_MIN_ROUNDS) == (1.5, 3)
