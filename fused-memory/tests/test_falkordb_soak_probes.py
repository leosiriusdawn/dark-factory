"""fused-memory/scripts/falkordb_soak_probes.py: the re-soak's probes against one private server (task 14521).

Unit tests only: a fake async client whose graphs answer ``ro_query`` by query
text. The index catalog comes back in the live ``CALL db.indexes()`` header
shape, built from production's expected index set by the shared
``_falkor_index_doubles`` helpers, so no catalog row is restated here.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest
from _falkor_index_doubles import LIVE_HEADER, rows_for
from _fm_helpers import load_script_module
from graphiti_core.driver.falkordb import STOPWORDS
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError

from fused_memory.backends.falkor_indices import expected_index_set, plan_index_statements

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
                 evidence: Mapping[tuple[str, str], int] | None = None) -> None:
        self.rows = rows
        self.hits = dict(hits or {})
        self.evidence = dict(evidence or {})
        self.reads: list[tuple[str, dict]] = []
        self.writes: list[str] = []

    async def ro_query(self, query: str, params: dict | None = None, timeout: int | None = None) -> FakeResult:
        params = dict(params or {})
        self.reads.append((query, params))
        if 'db.indexes' in query:
            return FakeResult(self.rows, LIVE_HEADER)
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
}


class TestEndpointGuard:
    @pytest.mark.parametrize('port', ['6379', '6380'])
    @pytest.mark.parametrize('command', sorted(CONNECTING_COMMANDS))
    def test_production_and_shared_scratch_are_refused_before_connecting(self, command: str, port: str,
                                                                          tmp_path: Path) -> None:
        connected: list[Any] = []
        name, *rest = CONNECTING_COMMANDS[command]

        rc = _mod.main([name, '--host', '127.0.0.1', '--port', port, *rest, '--out', str(tmp_path / 'p.json')],
                       connect=connected.append)

        assert rc != 0
        assert connected == []
        assert not (tmp_path / 'p.json').exists()

    @pytest.mark.parametrize('command', sorted(CONNECTING_COMMANDS))
    def test_a_private_port_connects_through_the_injected_factory(self, command: str, tmp_path: Path) -> None:
        name, *rest = CONNECTING_COMMANDS[command]

        with pytest.raises(Reached) as reached:
            _mod.main([name, '--host', '127.0.0.1', '--port', PRIVATE_PORT, *rest, '--out',
                       str(tmp_path / 'p.json')], connect=_reach)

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
                 evidence: Mapping[tuple[str, str], int] | None = None) -> None:
        super().__init__(catalog_rows(stopwords), evidence={('Entity', 'the'): 1} if evidence is None else evidence)
        self.refuse = refuse
        self.control = control
        self.in_list = in_list
        self.written: list[tuple[str, dict]] = []
        self.deleted = False

    async def query(self, query: str, params: dict | None = None, timeout: int | None = None) -> FakeResult:
        self.written.append((query, dict(params or {})))
        if query == self.refuse:
            raise ResponseError('Attribute uuid is already indexed')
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
