"""fused-memory/scripts/falkordb_soak_probes.py: the re-soak's probes against one private server (task 14521).

Unit tests only: a fake async client whose graphs answer ``ro_query`` by query
text. The index catalog comes back in the live ``CALL db.indexes()`` header
shape, built from production's expected index set by the shared
``_falkor_index_doubles`` helpers, so no catalog row is restated here.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest
from _falkor_index_doubles import LIVE_HEADER, rows_for
from _falkordb_soak_fixtures import sample as _sample
from _fm_helpers import load_script_module
from graphiti_core.driver.falkordb import STOPWORDS
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError

from fused_memory.backends.falkor_indices import expected_index_set, plan_index_statements
from fused_memory.maintenance import cross_graph_move

SCRIPT_PATH = Path(__file__).parent.parent / 'scripts' / 'falkordb_soak_probes.py'
_mod = load_script_module(SCRIPT_PATH, mod_name='falkordb_soak_probes')

GRAPH = 'soak_graph'
PRIVATE_PORT = '32801'
STOPWORDS_AT = [name for _, name in LIVE_HEADER].index('stopwords')
FULLTEXT_NODE_LABELS = sorted({label for label, entity_type, _, index_type in expected_index_set()
                               if entity_type == 'NODE' and index_type == 'FULLTEXT'})
ENTITY_FULLTEXT = sorted(field for label, entity_type, field, index_type in expected_index_set()
                         if (label, entity_type, index_type) == ('Entity', 'NODE', 'FULLTEXT'))


def catalog_rows(stopwords: Mapping[str, list[str]]) -> list[list]:
    """Production's expected catalog, each label's stopwords column set from *stopwords* (default none)."""
    rows = rows_for(expected_index_set())
    for row in rows:
        row[STOPWORDS_AT] = list(stopwords.get(row[0], []))
    return rows


class FakeResult:
    def __init__(self, rows: list, header: list | None = None) -> None:
        self.result_set = rows
        self.header = header or []


class ProbeGraph:
    """Answers the catalog, fulltext and token-evidence reads; records every read and refuses every write."""

    def __init__(self, rows: list, *, hits: Mapping[tuple[str, str], int] | None = None,
                 evidence: Mapping[tuple[str, str], int] | None = None,
                 refuse_evidence: Mapping[str, Exception] | None = None) -> None:
        self.rows = rows
        self.hits = dict(hits or {})
        self.evidence = dict(evidence or {})
        self.refuse_evidence = dict(refuse_evidence or {})
        self.reads: list[tuple[str, dict]] = []
        self.timeouts: list[tuple[str, int | None]] = []
        self.writes: list[str] = []

    async def ro_query(self, query: str, params: dict | None = None, timeout: int | None = None) -> FakeResult:
        params = dict(params or {})
        self.reads.append((query, params))
        self.timeouts.append((query, timeout))
        if 'db.indexes' in query:
            return FakeResult(self.rows, LIVE_HEADER)
        if 'CONTAINS' in query and params['padded'].strip() in self.refuse_evidence:
            raise self.refuse_evidence[params['padded'].strip()]
        if 'db.idx.fulltext.queryNodes' in query:
            return FakeResult([[self.hits.get((params['label'], params['word']), 0)]])
        if 'CONTAINS' in query:
            label = next(label for label in FULLTEXT_NODE_LABELS if f'`{label}`' in query)
            return FakeResult([[self.evidence.get((label, params['padded'].strip()), 0)]])
        raise AssertionError(f'unexpected read {query!r}')

    async def query(self, query: str, params: dict | None = None, timeout: int | None = None) -> FakeResult:
        self.writes.append(query)
        raise AssertionError(f'the probe issued a write: {query!r}')


class FakeClient:
    def __init__(self, graphs: Mapping[str, ProbeGraph]) -> None:
        self.graphs = dict(graphs)
        self.closed = False

    async def list_graphs(self) -> list[str]:
        return list(self.graphs)

    def select_graph(self, name: str) -> ProbeGraph:
        return self.graphs[name]

    async def aclose(self) -> None:
        self.closed = True


def _label(states: tuple, label: str) -> Any:
    return next(state for state in states if state.label == label)


class TestStopwordApplication:
    @pytest.mark.asyncio
    async def test_a_stopword_that_finds_hits_means_the_list_is_not_applied(self) -> None:
        graph = ProbeGraph(catalog_rows({'Entity': ['a', 'the']}), hits={('Entity', 'the'): 2},
                           evidence={('Entity', 'the'): 2})

        entity = _label(await _mod.read_stopword_application(graph), 'Entity')

        assert entity.state is _mod.StopwordState.NOT_APPLIED
        assert [(w.word, w.fulltext_hits, w.evidence_nodes) for w in entity.words] == [('a', 0, 0), ('the', 2, 2)]

    @pytest.mark.asyncio
    async def test_no_hits_with_evidence_means_applied(self) -> None:
        graph = ProbeGraph(catalog_rows({'Entity': ['a', 'the']}), evidence={('Entity', 'the'): 3})

        entity = _label(await _mod.read_stopword_application(graph), 'Entity')

        assert entity.state is _mod.StopwordState.APPLIED
        assert entity.reason is None
        assert [(w.word, w.fulltext_hits, w.evidence_nodes) for w in entity.words] == [('a', 0, 0), ('the', 0, 3)]

    @pytest.mark.asyncio
    async def test_no_evidence_is_not_measured(self) -> None:
        graph = ProbeGraph(catalog_rows({'Entity': ['a', 'the']}))

        entity = _label(await _mod.read_stopword_application(graph), 'Entity')

        assert entity.state is _mod.StopwordState.NOT_MEASURED
        assert entity.reason == 'no node holds a stopword as a token'

    @pytest.mark.asyncio
    async def test_a_label_without_a_stopword_list_is_not_measured(self) -> None:
        graph = ProbeGraph(catalog_rows({}))

        entity = _label(await _mod.read_stopword_application(graph), 'Entity')

        assert entity.state is _mod.StopwordState.NOT_MEASURED
        assert entity.reason == 'no stopword list'
        assert entity.words == ()

    @pytest.mark.asyncio
    async def test_every_node_label_with_a_fulltext_index_is_probed_and_no_relationship_is(self) -> None:
        graph = ProbeGraph(catalog_rows({label: ['the'] for label in FULLTEXT_NODE_LABELS}))

        states = await _mod.read_stopword_application(graph)

        assert sorted(state.label for state in states) == FULLTEXT_NODE_LABELS
        assert _label(states, 'Entity').properties == tuple(ENTITY_FULLTEXT)

    @pytest.mark.asyncio
    async def test_the_word_travels_as_a_parameter_over_the_labels_fulltext_properties(self) -> None:
        graph = ProbeGraph(catalog_rows({'Entity': ['the']}))

        await _mod.read_stopword_application(graph)

        fulltext = [(q, p) for q, p in graph.reads if 'queryNodes' in q and p.get('label') == 'Entity']
        evidence = [(q, p) for q, p in graph.reads if 'CONTAINS' in q and '`Entity`' in q]
        assert [p for _, p in fulltext] == [{'label': 'Entity', 'word': 'the'}]
        assert [p for _, p in evidence] == [{'padded': ' the '}]
        query = evidence[0][0]
        assert "'the'" not in query and 'toLower' in query
        assert all(f'n.`{field}`' in query for field in ENTITY_FULLTEXT)

    @pytest.mark.asyncio
    async def test_every_count_read_is_bounded_by_the_count_timeout(self) -> None:
        graph = ProbeGraph(catalog_rows({'Entity': ['a', 'the']}))

        await _mod.read_stopword_application(graph)

        counts = [timeout for query, timeout in graph.timeouts if 'db.indexes' not in query]
        assert counts and set(counts) == {_mod.COUNT_READ_TIMEOUT_MS}

    @pytest.mark.asyncio
    async def test_a_refused_read_leaves_that_label_not_measured_with_the_reply(self) -> None:
        graph = ProbeGraph(catalog_rows({'Entity': ['a', 'the'], 'Episodic': ['the']}),
                           evidence={('Episodic', 'the'): 1},
                           refuse_evidence={'the': ResponseError('Query timed out')})

        states = await _mod.read_stopword_application(graph)

        entity = _label(states, 'Entity')
        assert entity.state is _mod.StopwordState.NOT_MEASURED
        assert "'the'" in entity.reason and 'Query timed out' in entity.reason
        assert [w.word for w in entity.words] == ['a']
        assert _label(states, 'Episodic').state is _mod.StopwordState.NOT_MEASURED

    @pytest.mark.asyncio
    async def test_every_read_is_read_only(self) -> None:
        graph = ProbeGraph(catalog_rows({label: ['a', 'the'] for label in FULLTEXT_NODE_LABELS}),
                           evidence={('Entity', 'the'): 1})

        await _mod.read_stopword_application(graph)

        assert graph.writes == []
        assert graph.reads


class Reached(Exception):
    pass


def _reach(endpoint: Any) -> Any:
    raise Reached(endpoint)


#: Each subcommand that connects, with its arguments after --host/--port. Later steps add theirs.
CONNECTING_COMMANDS: dict[str, list[str]] = {
    'stopwords': ['stopwords'],
    'in-list fresh': ['in-list', '--fresh'],
    'in-list migrated': ['in-list', '--graph', GRAPH],
    'search-results': ['search-results', '--graph', GRAPH, '--sample', '{sample}'],
    'relationship-reads': ['relationship-reads', '--graph', GRAPH, '--sample', '{sample}'],
}


def _argv(command: str, port: str, tmp_path: Path) -> list[str]:
    """*command*'s argv on 127.0.0.1:*port*, with a written sample file standing in for ``{sample}``."""
    sample_file = tmp_path / 'sample.json'
    sample_file.write_text(json.dumps(_sample().to_json()))
    name, *rest = CONNECTING_COMMANDS[command]
    rest = [str(sample_file) if arg == '{sample}' else arg for arg in rest]
    return [name, '--host', '127.0.0.1', '--port', port, *rest, '--out', str(tmp_path / 'p.json')]


class TestEndpointGuard:
    @pytest.mark.parametrize('port', ['6379', '6380'])
    @pytest.mark.parametrize('command', sorted(CONNECTING_COMMANDS))
    def test_production_and_shared_scratch_are_refused_before_connecting(self, command: str, port: str,
                                                                          tmp_path: Path) -> None:
        connected: list[Any] = []

        rc = _mod.main(_argv(command, port, tmp_path), connect=connected.append)

        assert rc != 0
        assert connected == []
        assert not (tmp_path / 'p.json').exists()

    @pytest.mark.parametrize('command', sorted(CONNECTING_COMMANDS))
    def test_a_private_port_connects_through_the_injected_factory(self, command: str, tmp_path: Path) -> None:
        with pytest.raises(Reached) as reached:
            _mod.main(_argv(command, PRIVATE_PORT, tmp_path), connect=_reach)

        assert reached.value.args[0].port == int(PRIVATE_PORT)


class TestStopwordsCommand:
    def test_the_record_names_the_endpoint_the_graphs_and_a_state_per_label(self, tmp_path: Path) -> None:
        graphs = {GRAPH: ProbeGraph(catalog_rows({'Entity': ['the']}), evidence={('Entity', 'the'): 1}),
                  'other': ProbeGraph(catalog_rows({}))}
        client = FakeClient(graphs)
        out = tmp_path / 'stopwords.json'

        rc = _mod.main(['stopwords', '--host', '127.0.0.1', '--port', PRIVATE_PORT, '--out', str(out)],
                       connect=lambda endpoint: client)

        record = json.loads(out.read_text())
        assert rc == 0
        assert record['endpoint'] == f'redis://127.0.0.1:{PRIVATE_PORT}'
        assert sorted(record['graphs']) == ['other', GRAPH]
        entity = next(label for label in record['graphs'][GRAPH] if label['label'] == 'Entity')
        assert entity['state'] == 'applied'
        assert entity['words'] == [{'word': 'the', 'fulltext_hits': 0, 'evidence_nodes': 1}]
        assert {label['state'] for label in record['graphs']['other']} == {'not measured'}
        assert {str(state) for state in _mod.StopwordState} == {'applied', 'not applied', 'not measured'}
        assert client.closed
        assert all(graph.writes == [] for graph in graphs.values())

    def test_graph_restricts_the_probe_to_the_named_graphs(self, tmp_path: Path) -> None:
        graphs = {GRAPH: ProbeGraph(catalog_rows({})), 'other': ProbeGraph(catalog_rows({}))}
        out = tmp_path / 'stopwords.json'

        _mod.main(['stopwords', '--host', '127.0.0.1', '--port', PRIVATE_PORT, '--graph', GRAPH, '--out', str(out)],
                  connect=lambda endpoint: FakeClient(graphs))

        assert list(json.loads(out.read_text())['graphs']) == [GRAPH]
        assert graphs['other'].reads == []


PLANNED_STATEMENTS = [statement for statement, _ in plan_index_statements(expected_index_set())]
APPLIED = {'Entity': list(STOPWORDS)}


class InListGraph(ProbeGraph):
    """A graph the in-list probe provisions and queries: index statements and the insert go through query(),
    the control and the IN-list read through ro_query(); ``in_list`` is the IN-list's count or its exception."""

    def __init__(self, *, stopwords: Mapping[str, list[str]] = APPLIED, refuse: str | None = None,
                 control: int | Exception = 0, in_list: int | Exception = 1,
                 evidence: Mapping[tuple[str, str], int] | None = None, insert: Exception | None = None) -> None:
        super().__init__(catalog_rows(stopwords), evidence={('Entity', 'the'): 1} if evidence is None else evidence)
        self.refuse = refuse
        self.insert = insert
        self.control = control
        self.in_list = in_list
        self.written: list[tuple[str, dict]] = []
        self.deleted = False

    async def query(self, query: str, params: dict | None = None, timeout: int | None = None) -> FakeResult:
        self.written.append((query, dict(params or {})))
        if query == self.refuse:
            raise ResponseError('Attribute uuid is already indexed')
        if query == _mod.INLIST_INSERT and self.insert is not None:
            raise self.insert
        return FakeResult([])

    async def ro_query(self, query: str, params: dict | None = None, timeout: int | None = None) -> FakeResult:
        if 'WHERE n.uuid IN' not in query:
            return await super().ro_query(query, params, timeout)
        self.reads.append((query, dict(params or {})))
        answer = self.in_list if f"['{STOPWORDS[0]}'," in query else self.control
        if isinstance(answer, Exception):
            raise answer
        return FakeResult([[answer]])

    async def delete(self) -> None:
        self.deleted = True

    def in_list_reads(self) -> list[str]:
        return [query for query, _ in self.reads if 'WHERE n.uuid IN' in query]


class FakeConnection:
    def __init__(self, ping: Exception | None) -> None:
        self.ping_error = ping
        self.pings = 0

    async def ping(self) -> bool:
        self.pings += 1
        if self.ping_error is not None:
            raise self.ping_error
        return True


class InListClient:
    def __init__(self, graph: InListGraph, *, listed: list[str] | None = None, ping: Exception | None = None) -> None:
        self.graph = graph
        self.listed = listed or []
        self.selected: list[str] = []
        self.connection = FakeConnection(ping)
        self.closed = False

    async def list_graphs(self) -> list[str]:
        return list(self.listed)

    def select_graph(self, name: str) -> InListGraph:
        self.selected.append(name)
        return self.graph

    async def aclose(self) -> None:
        self.closed = True


def _in_list(tmp_path: Path, client: InListClient, *mode: str) -> tuple[int, Any]:
    out = tmp_path / 'in-list.json'
    rc = _mod.main(['in-list', '--host', '127.0.0.1', '--port', PRIVATE_PORT, *(mode or ('--fresh',)),
                    '--out', str(out)], connect=lambda endpoint: client)
    return rc, json.loads(out.read_text()) if out.exists() else None


class TestInListFresh:
    def test_an_existing_scratch_graph_name_is_refused_before_any_write(self, tmp_path: Path) -> None:
        graph = InListGraph()
        client = InListClient(graph, listed=[_mod.INLIST_GRAPH])

        rc, record = _in_list(tmp_path, client)

        assert rc != 0
        assert record is None
        assert graph.written == [] and not graph.deleted

    def test_the_graph_is_provisioned_with_productions_own_index_statements_then_one_entity(
            self, tmp_path: Path) -> None:
        graph = InListGraph()
        client = InListClient(graph)

        _in_list(tmp_path, client)

        statements = [query for query, _ in graph.written]
        assert statements[:len(PLANNED_STATEMENTS)] == PLANNED_STATEMENTS
        entity_fulltext = next(i for i, s in enumerate(PLANNED_STATEMENTS)
                               if s.startswith('CREATE FULLTEXT INDEX FOR (n:Entity)'))
        entity_uuid_range = next(i for i, s in enumerate(PLANNED_STATEMENTS)
                                 if s.startswith('CREATE INDEX') and ':Entity)' in s and '.uuid' in s)
        assert 'stopwords' in PLANNED_STATEMENTS[entity_fulltext] and entity_fulltext < entity_uuid_range
        inserts = graph.written[len(PLANNED_STATEMENTS):]
        assert len(inserts) == 1
        assert ':Entity' in inserts[0][0] and inserts[0][1]['name'] == 'the zebra'
        assert set(client.selected) == {_mod.INLIST_GRAPH}

    def test_the_answered_in_list_is_recorded_with_its_count_after_the_control(self, tmp_path: Path) -> None:
        graph = InListGraph(control=1, in_list=1)

        rc, record = _in_list(tmp_path, InListClient(graph))

        assert rc == 0
        assert (record['outcome'], record['count']) == ('answered', 1)
        control, in_list = graph.in_list_reads()
        assert f"['{STOPWORDS[0]}'," not in control
        assert in_list.startswith('MATCH (n:Entity) WHERE n.uuid IN') and in_list.endswith('RETURN count(n)')
        assert in_list.index(f"'{STOPWORDS[0]}'") < in_list.index(f"'{_mod.INLIST_ENTITY_UUID}'")
        assert record['stopwords']['state'] == 'applied'

    def test_an_error_reply_is_recorded_with_the_server_message(self, tmp_path: Path) -> None:
        graph = InListGraph(in_list=ResponseError('Invalid input'))

        rc, record = _in_list(tmp_path, InListClient(graph))

        assert rc == 0
        assert (record['outcome'], record['message']) == ('error reply', 'Invalid input')
        assert record['deleted'] is True and graph.deleted

    def test_a_dropped_connection_with_a_failing_ping_is_server_lost_as_a_result(self, tmp_path: Path) -> None:
        graph = InListGraph(in_list=RedisConnectionError('Connection closed by server.'))
        client = InListClient(graph, ping=RedisConnectionError('Connection refused'))

        rc, record = _in_list(tmp_path, client)

        assert rc == 0
        assert record['outcome'] == 'server lost'
        assert client.connection.pings == 1
        assert record['deleted'] is False and not graph.deleted

    def test_a_dropped_connection_while_ping_answers_is_not_measured(self, tmp_path: Path) -> None:
        graph = InListGraph(in_list=RedisConnectionError('Connection reset by peer'))

        rc, record = _in_list(tmp_path, InListClient(graph))

        assert rc == 0
        assert record['outcome'] == 'not measured'
        assert 'PING' in record['reason']
        assert graph.deleted

    def test_a_refused_index_statement_is_not_measured_naming_it_and_the_reply(self, tmp_path: Path) -> None:
        refused = PLANNED_STATEMENTS[-1]
        graph = InListGraph(refuse=refused)

        _, record = _in_list(tmp_path, InListClient(graph))

        assert record['outcome'] == 'not measured'
        assert refused in record['reason'] and 'already indexed' in record['reason']
        assert graph.in_list_reads() == []

    def test_stopwords_not_applied_on_the_fresh_graph_is_not_measured(self, tmp_path: Path) -> None:
        graph = InListGraph(stopwords={})

        _, record = _in_list(tmp_path, InListClient(graph))

        assert record['outcome'] == 'not measured'
        assert 'stopword' in record['reason']
        assert graph.in_list_reads() == []
        assert graph.deleted

    @pytest.mark.parametrize(('ping', 'deleted'), [(None, True), (RedisConnectionError('Connection refused'), False)])
    def test_a_lost_connection_while_provisioning_is_recorded_and_deletes_only_on_an_answering_server(
            self, tmp_path: Path, ping: Exception | None, deleted: bool) -> None:
        graph = InListGraph(insert=RedisConnectionError('Connection closed by server.'))

        rc, record = _in_list(tmp_path, InListClient(graph, ping=ping))

        assert rc == 0
        assert record['outcome'] == 'not measured'
        assert 'RedisConnectionError' not in record['reason'] and 'Connection closed by server.' in record['reason']
        assert graph.in_list_reads() == []
        assert record['deleted'] is deleted and graph.deleted is deleted

    def test_a_refused_insert_is_not_measured_and_the_graph_deleted(self, tmp_path: Path) -> None:
        graph = InListGraph(insert=ResponseError('Out of memory'))

        rc, record = _in_list(tmp_path, InListClient(graph))

        assert rc == 0
        assert record['outcome'] == 'not measured' and 'Out of memory' in record['reason']
        assert record['deleted'] is True and graph.deleted

    def test_a_failed_control_is_not_measured_and_the_in_list_never_runs(self, tmp_path: Path) -> None:
        graph = InListGraph(control=ResponseError('Query timed out'))

        _, record = _in_list(tmp_path, InListClient(graph))

        assert record['outcome'] == 'not measured'
        assert 'control' in record['reason']
        assert len(graph.in_list_reads()) == 1

    def test_any_other_exception_is_a_tool_error(self, tmp_path: Path) -> None:
        graph = InListGraph(in_list=ValueError('not a redis error'))

        with pytest.raises(ValueError, match='not a redis error'):
            _in_list(tmp_path, InListClient(graph))

    def test_the_outcomes_are_a_str_enum(self) -> None:
        assert {str(o) for o in _mod.InListOutcome} == {'answered', 'error reply', 'server lost', 'not measured'}

    def test_the_modes_are_a_str_enum(self) -> None:
        assert {str(m) for m in _mod.InListMode} == {'fresh', 'migrated'}


class TestInListMigrated:
    def test_a_named_graph_gets_no_write_and_runs_control_then_in_list(self, tmp_path: Path) -> None:
        graph = InListGraph(in_list=ResponseError('Invalid input'))
        client = InListClient(graph, listed=[GRAPH])

        rc, record = _in_list(tmp_path, client, '--graph', GRAPH)

        assert rc == 0
        assert graph.written == [] and not graph.deleted
        assert client.selected == [GRAPH]
        assert [f"['{STOPWORDS[0]}'," in q for q in graph.in_list_reads()] == [False, True]
        assert (record['graph'], record['mode'], record['outcome']) == (GRAPH, 'migrated', 'error reply')
        assert record['deleted'] is None

    def test_an_empty_graph_name_is_rejected_before_connecting_and_nothing_is_written(self, tmp_path: Path) -> None:
        with pytest.raises(SystemExit) as exited:
            _in_list(tmp_path, InListClient(InListGraph()), '--graph', '')

        assert exited.value.code == 2
        assert not (tmp_path / 'in-list.json').exists()


class Found:
    def __init__(self, uuid: str) -> None:
        self.uuid = uuid


class FakeSearchBackend:
    """Answers each query with the uuids in *answers*, or raises the exception stored there."""

    def __init__(self, answers: Mapping[str, list[str] | Exception]) -> None:
        self.answers = dict(answers)
        self.calls: list[tuple[str, str, dict]] = []
        self.closed = False

    def _answer(self, kind: str, query: str, **kwargs: Any) -> list[Found]:
        self.calls.append((kind, query, kwargs))
        answer = self.answers.get(query, [])
        if isinstance(answer, Exception):
            raise answer
        return [Found(uuid) for uuid in answer]

    async def search(self, query: str, **kwargs: Any) -> list[Found]:
        return self._answer('search', query, **kwargs)

    async def search_nodes(self, query: str, **kwargs: Any) -> list[Found]:
        return self._answer('search_nodes', query, **kwargs)

    async def close(self) -> None:
        self.closed = True


class TestSearchResults:
    def _run(self, tmp_path: Path, backend: FakeSearchBackend, *, graph: str = GRAPH) -> tuple[int, Any, list]:
        sample_file = tmp_path / 'sample.json'
        sample_file.write_text(json.dumps(_sample().to_json()))
        out = tmp_path / 'search.json'
        built: list[tuple[Any, Any]] = []
        client = object()

        def factory(client_: Any, sample: Any) -> FakeSearchBackend:
            built.append((client_, sample))
            return backend

        rc = _mod.main(['search-results', '--host', '127.0.0.1', '--port', PRIVATE_PORT, '--graph', graph,
                        '--sample', str(sample_file), '--out', str(out)],
                       connect=lambda endpoint: client, backend_factory=factory)
        assert all(client_ is client for client_, _ in built)
        return rc, json.loads(out.read_text()) if out.exists() else None, built

    def test_every_sampled_edge_and_entity_records_its_result_uuids_in_order(self, tmp_path: Path) -> None:
        backend = FakeSearchBackend({'fact number 0': ['edge-2', 'edge-0'], 'entity name 1': ['ent-1', 'ent-3']})

        rc, record, built = self._run(tmp_path, backend)

        assert rc == 0 and len(built) == 1 and backend.closed
        assert (record['graph'], record['seed'], record['top_n']) == (GRAPH, 7, 10)
        assert [item['uuid'] for item in record['search']] == ['edge-0', 'edge-1', 'edge-2', 'edge-3']
        assert [item['uuid'] for item in record['search_nodes']] == ['ent-0', 'ent-1', 'ent-2', 'ent-3']
        assert record['search'][0] == {'uuid': 'edge-0', 'results': ['edge-2', 'edge-0'], 'error': None}
        assert record['search_nodes'][1]['results'] == ['ent-1', 'ent-3']
        assert ('search', 'fact number 0', {'group_ids': [GRAPH], 'num_results': 10}) in backend.calls
        assert ('search_nodes', 'entity name 1', {'group_ids': [GRAPH], 'max_nodes': 10}) in backend.calls

    def test_a_failed_call_is_recorded_on_its_item(self, tmp_path: Path) -> None:
        backend = FakeSearchBackend({'fact number 2': ResponseError('Query timed out')})

        rc, record, _ = self._run(tmp_path, backend)

        assert rc == 0
        assert record['search'][2] == {'uuid': 'edge-2', 'results': None,
                                       'error': {'type': 'ResponseError', 'message': 'Query timed out'}}
        assert len(record['search']) == 4

    @pytest.mark.parametrize('error', [TypeError("search() got an unexpected keyword argument 'num_results'"),
                                       LookupError('no sampled vector')])
    def test_a_tool_defect_fails_the_command_rather_than_being_recorded(self, tmp_path: Path,
                                                                        error: Exception) -> None:
        backend = FakeSearchBackend({'fact number 1': error})

        with pytest.raises(type(error)):
            self._run(tmp_path, backend)

        assert not (tmp_path / 'search.json').exists()

    def test_a_sample_of_another_graph_is_refused(self, tmp_path: Path) -> None:
        backend = FakeSearchBackend({})

        rc, record, built = self._run(tmp_path, backend, graph='other_graph')

        assert rc != 0 and record is None and built == []


def _search_file(tmp_path: Path, name: str, search: list[list[str] | None],
                 search_nodes: list[list[str] | None] | None = None, **overrides: Any) -> str:
    def items(prefix: str, results: list[list[str] | None]) -> list[dict]:
        return [{'uuid': f'{prefix}-{n}', 'results': r,
                 'error': None if r is not None else {'type': 'ResponseError', 'message': 'boom'}}
                for n, r in enumerate(results)]

    record = {'graph': GRAPH, 'seed': 7, 'top_n': 10, 'search': items('edge', search),
              'search_nodes': items('ent', search_nodes if search_nodes is not None else [['x']])}
    record.update(overrides)
    path = tmp_path / f'{name}.json'
    path.write_text(json.dumps(record))
    return str(path)


class TestOverlap:
    def _overlap(self, tmp_path: Path, control: str, candidate: str) -> tuple[int, Any]:
        out = tmp_path / 'overlap.json'
        rc = _mod.main(['overlap', control, candidate, '--out', str(out)], connect=_reach)
        return rc, json.loads(out.read_text()) if out.exists() else None

    def test_per_item_intersection_union_and_jaccard(self, tmp_path: Path) -> None:
        control = _search_file(tmp_path, 'c', [['a', 'b', 'c'], ['a', 'b'], ['p']])
        candidate = _search_file(tmp_path, 'k', [['a', 'b', 'd'], ['b', 'a'], ['p']])

        rc, out = self._overlap(tmp_path, control, candidate)

        search = out['kinds']['search']
        assert rc == 0
        assert [(i['uuid'], i['intersection'], i['union'], i['jaccard']) for i in search['items']] == [
            ('edge-0', 2, 4, 0.5), ('edge-1', 2, 2, 1.0), ('edge-2', 1, 1, 1.0)]
        assert search['mean_jaccard'] == pytest.approx(2.5 / 3)
        assert search['min_jaccard'] == 0.5
        assert search['identical'] == 1
        assert search['top_changed'] == 1
        assert out['kinds']['search_nodes']['identical'] == 1

    def test_an_item_errored_on_either_side_is_counted_not_scored(self, tmp_path: Path) -> None:
        control = _search_file(tmp_path, 'c', [None, ['a'], ['b']])
        candidate = _search_file(tmp_path, 'k', [['a'], ['a'], None])

        _, out = self._overlap(tmp_path, control, candidate)

        search = out['kinds']['search']
        assert [i['uuid'] for i in search['items']] == ['edge-1']
        assert search['errored'] == ['edge-0', 'edge-2']
        assert (search['mean_jaccard'], search['min_jaccard']) == (1.0, 1.0)

    @pytest.mark.parametrize('overrides', [{'graph': 'other_graph'}, {'seed': 8}])
    def test_files_of_a_different_graph_or_seed_are_refused(self, tmp_path: Path, overrides: dict) -> None:
        control = _search_file(tmp_path, 'c', [['a']])
        candidate = _search_file(tmp_path, 'k', [['a']], **overrides)

        rc, out = self._overlap(tmp_path, control, candidate)

        assert rc != 0 and out is None

    def test_files_of_a_different_item_set_are_refused(self, tmp_path: Path) -> None:
        control = _search_file(tmp_path, 'c', [['a'], ['b']])
        candidate = _search_file(tmp_path, 'k', [['a']])

        rc, out = self._overlap(tmp_path, control, candidate)

        assert rc != 0 and out is None


VECTORF32, VALUE_NULL = 12, 1


class CypherCapture:
    """A GraphHandle that records the Cypher production's two reads issue, answering each with an empty shape."""

    def __init__(self) -> None:
        self.compact: list[str] = []
        self.ro: list[tuple[str, dict]] = []

    @property
    def name(self) -> str:
        return GRAPH

    async def query(self, cypher: str, params: dict[str, Any] | None = None, *, op: str,
                    server_timeout_ms: int | None = None) -> Any:
        raise AssertionError('a read issued a write')

    async def ro_query(self, cypher: str, params: dict[str, Any] | None = None, *, op: str,
                       server_timeout_ms: int | None = None) -> Any:
        self.ro.append((cypher, dict(params or {})))
        return FakeResult([])

    async def ro_query_compact(self, cypher: str, *, op: str) -> Any:
        self.compact.append(cypher)
        return [[], [[[VALUE_NULL, None]]], []]

    async def delete(self, *, op: str) -> None:
        raise AssertionError('a read deleted the graph')


async def _production_cypher(edge_uuid: str) -> tuple[str, tuple[str, dict]]:
    capture = CypherCapture()
    await cross_graph_move._read_edge_fact_embedding(capture, edge_uuid, op='test')
    await cross_graph_move._relates_to_edge_already_in_target(capture, edge_uuid, op='test')
    return capture.compact[0], capture.ro[0]


class RawGraph:
    """A raw falkordb graph: compact reads through execute_command, the presence probe through ro_query.

    ``embeddings`` maps an edge uuid to its vector tokens, None for a stored null, or an exception;
    a uuid absent from it answers zero rows. ``present`` lists the uuids the presence probe finds.
    """

    def __init__(self, embeddings: Mapping[str, list[bytes] | None | Exception], present: set[str]) -> None:
        self.embeddings = dict(embeddings)
        self.present = present
        self.commands: list[tuple] = []
        self.ro: list[tuple[str, dict]] = []
        self.writes: list[str] = []

    async def execute_command(self, *args: Any) -> list:
        self.commands.append(args)
        uuid = next((u for u in self.embeddings if f"'{u}'" in args[2]), None)
        if uuid is None:
            return [[], [], []]
        answer = self.embeddings[uuid]
        if isinstance(answer, Exception):
            raise answer
        return [[], [[[VALUE_NULL, None] if answer is None else [VECTORF32, answer]]], []]

    async def ro_query(self, cypher: str, params: dict | None = None, timeout: int | None = None) -> FakeResult:
        self.ro.append((cypher, dict(params or {})))
        uuid = (params or {}).get('uuid')
        return FakeResult([[uuid]] if uuid in self.present else [])

    async def query(self, cypher: str, params: dict | None = None, timeout: int | None = None) -> FakeResult:
        self.writes.append(cypher)
        raise AssertionError('relationship-reads issued a write')


class RawClient:
    def __init__(self, graph: RawGraph) -> None:
        self.graph = graph
        self.selected: list[str] = []
        self.closed = False

    def select_graph(self, name: str) -> RawGraph:
        self.selected.append(name)
        return self.graph

    async def aclose(self) -> None:
        self.closed = True


TOKENS = [b'0.1', b'0.25', b'-3.5']


class TestRelationshipReads:
    def _run(self, tmp_path: Path, raw: RawGraph) -> tuple[int, Any, RawClient]:
        sample_file = tmp_path / 'sample.json'
        sample_file.write_text(json.dumps(_sample().to_json()))
        client, out = RawClient(raw), tmp_path / 'reads.json'
        rc = _mod.main(['relationship-reads', '--host', '127.0.0.1', '--port', PRIVATE_PORT, '--graph', GRAPH,
                        '--sample', str(sample_file), '--out', str(out)], connect=lambda endpoint: client)
        return rc, json.loads(out.read_text()) if out.exists() else None, client

    def test_the_issued_cypher_is_production_own(self, tmp_path: Path) -> None:
        raw = RawGraph({'edge-0': TOKENS}, {'edge-0'})

        self._run(tmp_path, raw)

        compact, presence = asyncio.run(_production_cypher('edge-0'))
        assert ('GRAPH.RO_QUERY', GRAPH, compact, '--compact') == raw.commands[0]
        assert presence == raw.ro[0]
        assert len(raw.commands) == len(raw.ro) == 4

    def test_each_uuid_records_presence_and_the_embedding_digest_not_its_text(self, tmp_path: Path) -> None:
        raw = RawGraph({'edge-0': TOKENS, 'edge-1': None}, {'edge-0', 'edge-1'})

        rc, record, client = self._run(tmp_path, raw)

        assert rc == 0 and client.closed and client.selected == [GRAPH]
        assert (record['graph'], record['seed']) == (GRAPH, 7)
        reply = '[0.1, 0.25, -3.5]'
        first, second = record['edges'][0], record['edges'][1]
        assert first == {'uuid': 'edge-0', 'edge_present': True, 'embedding_present': True,
                         'embedding_length': len(reply), 'embedding_width': 3,
                         'embedding_sha256': hashlib.sha256(reply.encode()).hexdigest(), 'errors': []}
        assert (second['edge_present'], second['embedding_present'], second['embedding_sha256']) == (True, False, None)
        assert '0.25' not in json.dumps(record)
        assert raw.writes == []

    def test_a_read_error_is_recorded_on_its_uuid(self, tmp_path: Path) -> None:
        raw = RawGraph({'edge-0': ResponseError('Query timed out')}, {'edge-0'})

        _, record, _ = self._run(tmp_path, raw)

        first, absent = record['edges'][0], record['edges'][2]
        assert first['errors'] == [{'read': 'fact_embedding', 'type': 'ResponseError', 'message': 'Query timed out'}]
        assert (first['edge_present'], first['embedding_present']) == (True, None)
        assert [e['read'] for e in absent['errors']] == ['fact_embedding'] and absent['edge_present'] is False

    def test_a_budget_timeout_is_recorded_on_its_uuid(self, tmp_path: Path) -> None:
        raw = RawGraph({'edge-1': TimeoutError('falkordb soak_relationship_reads timed out after 300.0s')}, set())

        _, record, _ = self._run(tmp_path, raw)

        assert [e['type'] for e in record['edges'][1]['errors']] == ['TimeoutError']

    def test_a_tool_defect_fails_the_command_rather_than_being_recorded(self, tmp_path: Path) -> None:
        raw = RawGraph({'edge-0': AttributeError("'NoneType' object has no attribute 'decode'")}, set())

        with pytest.raises(AttributeError):
            self._run(tmp_path, raw)

        assert not (tmp_path / 'reads.json').exists()


def _reads_file(tmp_path: Path, name: str, edges: list[dict], **overrides: Any) -> str:
    base = {'edge_present': True, 'embedding_present': True, 'embedding_length': 10, 'embedding_width': 3,
            'embedding_sha256': 'aa', 'errors': []}
    record = {'graph': GRAPH, 'seed': 7,
              'edges': [{'uuid': f'edge-{n}', **base, **edge} for n, edge in enumerate(edges)]}
    record.update(overrides)
    path = tmp_path / f'{name}.json'
    path.write_text(json.dumps(record))
    return str(path)


class TestCompareReads:
    def _compare(self, tmp_path: Path, control: str, candidate: str) -> tuple[int, Any]:
        out = tmp_path / 'compare.json'
        rc = _mod.main(['compare-reads', control, candidate, '--out', str(out)], connect=_reach)
        return rc, json.loads(out.read_text()) if out.exists() else None

    def test_differing_presence_digest_or_error_is_listed_and_equal_ones_counted(self, tmp_path: Path) -> None:
        error = [{'read': 'presence', 'type': 'ResponseError', 'message': 'x'}]
        control = _reads_file(tmp_path, 'c', [{}, {}, {}, {}, {}])
        candidate = _reads_file(tmp_path, 'k', [{}, {'edge_present': False}, {'embedding_sha256': 'bb'},
                                                {'errors': error}, {'embedding_length': 10}])

        rc, out = self._compare(tmp_path, control, candidate)

        assert rc == 0
        assert [d['uuid'] for d in out['differing']] == ['edge-1', 'edge-2', 'edge-3']
        assert out['differing'][0]['fields'] == ['edge_present']
        assert out['equal'] == 2

    @pytest.mark.parametrize('overrides', [{'graph': 'other_graph'}, {'seed': 8}])
    def test_files_of_a_different_sample_are_refused(self, tmp_path: Path, overrides: dict) -> None:
        rc, out = self._compare(tmp_path, _reads_file(tmp_path, 'c', [{}]), _reads_file(tmp_path, 'k', [{}], **overrides))

        assert rc != 0 and out is None

    def test_files_of_a_different_uuid_set_are_refused(self, tmp_path: Path) -> None:
        rc, out = self._compare(tmp_path, _reads_file(tmp_path, 'c', [{}, {}]), _reads_file(tmp_path, 'k', [{}]))

        assert rc != 0 and out is None
