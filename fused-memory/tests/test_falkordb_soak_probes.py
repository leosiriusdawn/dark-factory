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

from fused_memory.backends.falkor_indices import expected_index_set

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
