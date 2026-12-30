"""Tests for scripts/census_lost_episode_edges.py (task 15661).

The census answers one question: which edges listed in an Episodic node's
``entity_edges`` no longer exist, and which of those did the episode dedup
pass delete by mistake (before the fix in task 15596)?
"""

from __future__ import annotations

import contextlib
import csv
import json
import sqlite3
import uuid
from collections.abc import AsyncIterator, Sequence
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _fm_falkor_live import FALKOR_HOST, FALKOR_PORT, falkor_skipif, unique_graph_name
from _fm_helpers import load_script_module
from falkordb.asyncio import FalkorDB

from fused_memory.backends.falkor_read_only import PagedQuery
from fused_memory.backends.paged_read import INCOMPLETE_SHORT_READ, PagedRead
from fused_memory.config.falkordb_endpoints import FalkorEndpoint
from fused_memory.services.write_journal import WriteJournal

SCRIPT_PATH = Path(__file__).parent.parent / 'scripts' / 'census_lost_episode_edges.py'

_mod = load_script_module(SCRIPT_PATH, mod_name='census_lost_episode_edges')
EdgeFate = _mod.EdgeFate
EpisodeListing = _mod.EpisodeListing
GraphSnapshot = _mod.GraphSnapshot
MissingEdge = _mod.MissingEdge
GraphTally = _mod.GraphTally
classify_missing_edges = _mod.classify_missing_edges
requested_deletions = _mod.requested_deletions
tally_graph = _mod.tally_graph

EDGE_READ = _mod.EDGE_READ
EPISODE_READ = _mod.EPISODE_READ
FalkorGraphServer = _mod.FalkorGraphServer
build_parser = _mod.build_parser
run = _mod.run

GRAPH = 'dark_factory'


def _episode(uuid: str, day: int, *edge_uuids: str, chars: int = 10) -> EpisodeListing:
    return EpisodeListing(
        uuid=uuid, created_at=f'2026-05-{day:02d}T00:00:00+00:00', content_chars=chars, edge_uuids=edge_uuids,
    )


def _snapshot(
    *episodes: EpisodeListing, stored: frozenset[str] = frozenset(), superseded: frozenset[str] = frozenset(),
) -> GraphSnapshot:
    return GraphSnapshot(graph=GRAPH, edge_uuids=stored, superseded_uuids=superseded, episodes=episodes)


def _classify(
    snapshot: GraphSnapshot, *,
    living_elsewhere: frozenset[str] = frozenset(), deleted_on_request: frozenset[str] = frozenset(),
) -> tuple[MissingEdge, ...]:
    return classify_missing_edges(
        snapshot, living_elsewhere=living_elsewhere, deleted_on_request=deleted_on_request,
    )


class TestClassifyMissingEdges:
    @pytest.mark.parametrize('listing', [('e1',), ('e1', 'e1')])
    def test_a_stored_edge_is_not_missing(self, listing):
        assert _classify(_snapshot(_episode('a', 1, *listing), stored=frozenset({'e1'}))) == ()

    @pytest.mark.parametrize('listing', [('e1',), ('e1', 'e1')])
    def test_an_edge_kept_as_a_superseded_stamp_is_not_missing(self, listing):
        assert _classify(_snapshot(_episode('a', 1, *listing), superseded=frozenset({'e1'}))) == ()

    def test_an_edge_one_episode_lists_twice_is_lost_to_dedup(self):
        snapshot = _snapshot(
            _episode('late', 9, 'e1', 'e2', 'e1'), _episode('mint', 1, 'e1'), _episode('mid', 5, 'e1'),
            stored=frozenset({'e2'}),
        )
        assert _classify(snapshot) == (
            MissingEdge(
                uuid='e1', fate=EdgeFate.LOST_TO_DEDUP, carriers=('mint', 'mid', 'late'),
                minting_episode='mint', deleting_episode='late',
            ),
        )

    def test_the_deleting_episode_is_the_latest_that_lists_the_edge_twice(self):
        snapshot = _snapshot(_episode('a', 1, 'e1', 'e1'), _episode('b', 2, 'e1', 'e1'), _episode('c', 3, 'e1'))
        (missing,) = _classify(snapshot)
        assert missing.deleting_episode == 'b'

    def test_a_sole_carrier_listing_the_edge_twice_both_minted_and_deleted_it(self):
        (missing,) = _classify(_snapshot(_episode('a', 1, 'e1', 'e1')))
        assert (missing.minting_episode, missing.deleting_episode) == ('a', 'a')
        assert missing.carriers == ('a',)

    def test_an_edge_listed_once_by_each_of_two_episodes_is_unattributed(self):
        assert _classify(_snapshot(_episode('b', 2, 'e1'), _episode('a', 1, 'e1'))) == (
            MissingEdge(
                uuid='e1', fate=EdgeFate.UNATTRIBUTED, carriers=('a', 'b'),
                minting_episode='a', deleting_episode=None,
            ),
        )

    @pytest.mark.parametrize('listing', [('e1',), ('e1', 'e1')])
    def test_an_edge_living_in_another_graph_is_relocated(self, listing):
        (missing,) = _classify(_snapshot(_episode('a', 1, *listing)), living_elsewhere=frozenset({'e1'}))
        assert (missing.fate, missing.deleting_episode) == (EdgeFate.RELOCATED, None)

    @pytest.mark.parametrize('listing', [('e1',), ('e1', 'e1')])
    def test_an_edge_a_caller_deleted_is_deleted_on_request(self, listing):
        (missing,) = _classify(_snapshot(_episode('a', 1, *listing)), deleted_on_request=frozenset({'e1'}))
        assert (missing.fate, missing.deleting_episode) == (EdgeFate.DELETED_ON_REQUEST, None)

    def test_relocated_wins_over_deleted_on_request(self):
        (missing,) = _classify(
            _snapshot(_episode('a', 1, 'e1')),
            living_elsewhere=frozenset({'e1'}), deleted_on_request=frozenset({'e1'}),
        )
        assert missing.fate is EdgeFate.RELOCATED

    @pytest.mark.parametrize('entity_edges', [None, []])
    def test_an_episode_listing_no_edge_contributes_nothing(self, entity_edges):
        listing = EpisodeListing.from_row(['a', '2026-05-01T00:00:00+00:00', 10, entity_edges])
        assert _classify(_snapshot(listing)) == ()

    def test_results_are_ordered_by_edge_uuid(self):
        missing = _classify(_snapshot(_episode('a', 1, 'e3', 'e1'), _episode('b', 2, 'e2')))
        assert [edge.uuid for edge in missing] == ['e1', 'e2', 'e3']


class TestTallyGraph:
    def test_it_counts_populations_fates_and_the_reingest_unit(self):
        snapshot = _snapshot(
            _episode('mint', 1, 'lost1', 'lost2', 'gone', chars=100),
            _episode('drop', 2, 'lost1', 'lost1', 'lost2', 'lost2', 'kept', 'kept', chars=7),
            _episode('solo', 3, 'lost3', 'lost3', 'moved', 'asked', chars=20),
            stored=frozenset({'kept', 'unlisted'}),
        )
        missing = _classify(
            snapshot, living_elsewhere=frozenset({'moved'}), deleted_on_request=frozenset({'asked'}),
        )
        assert tally_graph(snapshot, missing, held_by_older=frozenset({'lost1', 'gone', 'kept'})) == GraphTally(
            graph=GRAPH, episodes=3, stored_edges=2, listed_uuids=7, relocated=1, deleted_on_request=1,
            lost_to_dedup=3, unattributed=1, listed_twice_present=1, lost_held_by_older=1,
            minting_episodes=2, minting_content_chars=120,
        )

    def test_a_graph_with_nothing_missing_tallies_no_loss(self):
        snapshot = _snapshot(_episode('a', 1, 'e1'), stored=frozenset({'e1'}))
        assert tally_graph(snapshot, (), held_by_older=frozenset({'e1'})) == GraphTally(
            graph=GRAPH, episodes=1, stored_edges=1, listed_uuids=1, relocated=0, deleted_on_request=0,
            lost_to_dedup=0, unattributed=0, listed_twice_present=0, lost_held_by_older=0,
            minting_episodes=0, minting_content_chars=0,
        )

    def test_without_an_older_copy_what_it_holds_is_unknown(self):
        snapshot = _snapshot(_episode('a', 1, 'e1', 'e1'))
        assert tally_graph(snapshot, _classify(snapshot), held_by_older=None).lost_held_by_older is None


async def _write_journal(data_dir: Path, *ops: dict[str, Any]) -> Path:
    """A real journal file holding *ops*, each the arguments of one ``log_write_op``."""
    journal = WriteJournal(data_dir)
    await journal.initialize()
    try:
        for op in ops:
            await journal.log_write_op(write_op_id=str(uuid.uuid4()), **op)
    finally:
        await journal.close()
    (path,) = data_dir.glob('*.db')
    return path


def _delete_memory(memory_id: str, *, store: str, success: bool = True) -> dict[str, Any]:
    return {'operation': 'delete_memory', 'params': {'memory_id': memory_id, 'store': store}, 'success': success}


class TestRequestedDeletions:
    @pytest.mark.asyncio
    async def test_it_returns_the_edges_callers_deleted(self, tmp_path):
        path = await _write_journal(
            tmp_path / 'journal',
            _delete_memory('edge-1', store='graphiti'),
            _delete_memory('vector-1', store='mem0'),
            _delete_memory('edge-failed', store='graphiti', success=False),
            {'operation': 'remove_edges', 'params': {'uuids': ['edge-2', 'edge-3'], 'reason': 'stale'}},
            {'operation': 'remove_edges', 'params': {'uuids': ['edge-kept'], 'reason': 'stale'}, 'success': False},
            {'operation': 'add_memory', 'params': {'memory_id': 'edge-added', 'store': 'graphiti'}},
        )
        assert requested_deletions(path) == frozenset({'edge-1', 'edge-2', 'edge-3'})

    def test_a_missing_journal_raises_and_is_not_created(self, tmp_path):
        path = tmp_path / 'write_journal.db'
        with pytest.raises(sqlite3.OperationalError):
            requested_deletions(path)
        assert not path.exists()


DAY_1, DAY_2, DAY_3 = (f'2026-05-0{day}T00:00:00+00:00' for day in (1, 2, 3))


class _FakeReader:
    """Stands in for ReadOnlyGraphReader: edges are (uuid, superseded_edge_uuid) rows."""

    def __init__(
        self, *, edges: Sequence[list] = (), episodes: Sequence[list] = (),
        incomplete: PagedQuery | None = None, unavailable: PagedQuery | None = None,
    ) -> None:
        self.rows = {EDGE_READ: list(edges), EPISODE_READ: list(episodes)}
        self.incomplete = incomplete
        self.unavailable = unavailable
        self.opened = 0
        self.closed = 0

    async def read_paged(self, query: PagedQuery) -> PagedRead:
        if query == self.unavailable:
            raise OSError('connection refused')
        rows = self.rows[query]
        if query == self.incomplete:
            return PagedRead(
                rows=rows, complete=False, rows_seen=len(rows), expected_rows=len(rows) + 1,
                reason='test double: short read', incomplete_kind=INCOMPLETE_SHORT_READ,
            )
        return PagedRead(rows=rows, complete=True, rows_seen=len(rows), expected_rows=len(rows), reason=None)

    async def aclose(self) -> None:
        self.closed += 1


class _FakeServer:
    def __init__(self, **readers: _FakeReader) -> None:
        self.readers = readers

    async def graph_names(self) -> list[str]:
        return list(self.readers)

    def reader(self, graph: str) -> _FakeReader:
        reader = self.readers[graph]
        reader.opened += 1
        return reader


class _UnavailableServer(_FakeServer):
    async def graph_names(self) -> list[str]:
        raise OSError('connection refused')


SNAPSHOT_PORT, OLDER_PORT = 6391, 6392


async def _run(out_dir: Path, *argv: str, snapshot: _FakeServer, older: _FakeServer | None = None) -> int:
    servers = {
        FalkorEndpoint('127.0.0.1', SNAPSHOT_PORT): snapshot, FalkorEndpoint('127.0.0.1', OLDER_PORT): older,
    }
    args = build_parser().parse_args(['--port', str(SNAPSHOT_PORT), '--out-dir', str(out_dir), *argv])
    return await run(args, servers.__getitem__)


def _summary(out_dir: Path) -> dict[str, Any]:
    return json.loads((out_dir / 'summary.json').read_text())


def _tsv(path: Path) -> list[dict[str, str]]:
    with path.open(newline='') as handle:
        return list(csv.DictReader(handle, dialect='excel-tab'))


def _two_graphs() -> _FakeServer:
    """alpha lost e-lost to dedup and e-gone to an unknown cause; e-moved now lives in beta."""
    return _FakeServer(
        alpha=_FakeReader(
            edges=[['e-kept', None], ['e-new', 'e-stamped']],
            episodes=[
                ['ep2', DAY_2, 5, ['e-lost', 'e-kept', 'e-lost']],
                ['ep1', DAY_1, 7, ['e-lost', 'e-stamped', 'e-moved', 'e-gone']],
                ['ep3', DAY_3, 9, None],
            ],
        ),
        beta=_FakeReader(edges=[['e-moved', None]], episodes=[['ep9', DAY_1, 3, ['e-moved']]]),
    )


class TestCopyOnly:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('ports', [('6379', '6392'), ('6391', '6379')])
    async def test_the_production_port_is_refused_before_anything_is_opened(self, tmp_path, ports):
        port, older_port = ports
        args = build_parser().parse_args(['--port', port, '--older-port', older_port, '--out-dir', str(tmp_path)])

        def _never(endpoint: FalkorEndpoint):
            raise AssertionError(f'opened {endpoint}')

        assert await run(args, _never) == 2
        assert list(tmp_path.iterdir()) == []

    def test_the_port_is_required_and_no_environment_supplies_it(self, tmp_path, monkeypatch, capsys):
        monkeypatch.setenv('FALKORDB_URI', 'redis://127.0.0.1:6391')
        with pytest.raises(SystemExit) as raised:
            build_parser().parse_args(['--out-dir', str(tmp_path)])
        assert raised.value.code == 2
        assert '--port' in capsys.readouterr().err

    @pytest.mark.asyncio
    async def test_the_named_port_is_read_whatever_the_environment_says(self, tmp_path, monkeypatch):
        monkeypatch.setenv('FALKORDB_URI', 'redis://127.0.0.1:6379')
        assert await _run(tmp_path, snapshot=_two_graphs()) == 0
        assert _summary(tmp_path)['snapshot'] == 'redis://127.0.0.1:6391'


class TestRun:
    @pytest.mark.asyncio
    async def test_a_run_reads_every_graph_and_writes_the_summary(self, tmp_path):
        assert await _run(tmp_path, snapshot=_two_graphs()) == 0
        summary = _summary(tmp_path)
        alpha = {
            'episodes': 3, 'stored_edges': 2, 'listed_uuids': 5, 'relocated': 1, 'deleted_on_request': 0,
            'lost_to_dedup': 1, 'unattributed': 1, 'listed_twice_present': 0, 'lost_held_by_older': None,
            'minting_episodes': 1, 'minting_content_chars': 7,
        }
        beta = {
            'episodes': 1, 'stored_edges': 1, 'listed_uuids': 1, 'relocated': 0, 'deleted_on_request': 0,
            'lost_to_dedup': 0, 'unattributed': 0, 'listed_twice_present': 0, 'lost_held_by_older': None,
            'minting_episodes': 0, 'minting_content_chars': 0,
        }
        totals = {key: None if alpha[key] is None else alpha[key] + beta[key] for key in alpha}
        assert summary == {
            'snapshot': 'redis://127.0.0.1:6391',
            'older': None,
            'write_journal': None,
            'graphs': {'alpha': alpha, 'beta': beta},
            'totals': totals,
            'read_population': {
                'alpha': {
                    'edges': {'rows_seen': 2, 'complete': True}, 'episodes': {'rows_seen': 3, 'complete': True},
                },
                'beta': {
                    'edges': {'rows_seen': 1, 'complete': True}, 'episodes': {'rows_seen': 1, 'complete': True},
                },
            },
            'older_read_population': None,
        }

    @pytest.mark.asyncio
    async def test_each_graph_with_an_unexplained_loss_gets_a_tsv(self, tmp_path):
        await _run(tmp_path, snapshot=_two_graphs())
        assert sorted(path.name for path in tmp_path.iterdir()) == ['alpha.tsv', 'summary.json']
        assert _tsv(tmp_path / 'alpha.tsv') == [
            {
                'edge_uuid': 'e-gone', 'fate': 'unattributed', 'minting_episode': 'ep1',
                'deleting_episode': '', 'carriers': 'ep1',
            },
            {
                'edge_uuid': 'e-lost', 'fate': 'lost_to_dedup', 'minting_episode': 'ep1',
                'deleting_episode': 'ep2', 'carriers': 'ep1 ep2',
            },
        ]

    @pytest.mark.asyncio
    async def test_graph_restricts_the_census_but_not_where_a_relocated_edge_may_live(self, tmp_path):
        server = _two_graphs()
        server.readers['gamma'] = _FakeReader(edges=[['e-gone', None]])
        assert await _run(tmp_path, '--graph', 'alpha', '--graph', 'gamma', snapshot=server) == 0
        summary = _summary(tmp_path)
        assert list(summary['graphs']) == ['alpha', 'gamma']
        assert summary['graphs']['alpha']['relocated'] == 2

    @pytest.mark.asyncio
    async def test_a_graph_the_server_does_not_hold_returns_1(self, tmp_path):
        assert await _run(tmp_path, '--graph', 'typo', snapshot=_two_graphs()) == 1
        assert list(tmp_path.iterdir()) == []

    @pytest.mark.asyncio
    async def test_the_older_copy_fills_what_it_still_holds(self, tmp_path):
        older = _FakeServer(alpha=_FakeReader(edges=[['e-lost', None], ['e-gone', None]]))
        assert await _run(tmp_path, '--older-port', str(OLDER_PORT), snapshot=_two_graphs(), older=older) == 0
        summary = _summary(tmp_path)
        assert summary['older'] == 'redis://127.0.0.1:6392'
        assert summary['older_read_population'] == {'alpha': {'edges': {'rows_seen': 2, 'complete': True}}}
        assert summary['graphs']['alpha']['lost_held_by_older'] == 1
        assert summary['totals']['lost_held_by_older'] == 1

    @pytest.mark.asyncio
    async def test_the_write_journal_explains_requested_deletions(self, tmp_path):
        journal = await _write_journal(tmp_path / 'journal', _delete_memory('e-gone', store='graphiti'))
        out_dir = tmp_path / 'out'
        assert await _run(out_dir, '--write-journal', str(journal), snapshot=_two_graphs()) == 0
        summary = _summary(out_dir)
        assert summary['write_journal'] == str(journal)
        assert summary['graphs']['alpha']['deleted_on_request'] == 1
        assert [row['edge_uuid'] for row in _tsv(out_dir / 'alpha.tsv')] == ['e-lost']


class TestNothingIsWrittenFromAPartialCensus:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('query', [EDGE_READ, EPISODE_READ])
    @pytest.mark.parametrize('failure', ['incomplete', 'unavailable'])
    async def test_a_failed_read_returns_1_and_closes_every_reader(self, tmp_path, failure, query):
        server = _two_graphs()
        setattr(server.readers['beta'], failure, query)
        assert await _run(tmp_path, snapshot=server) == 1
        assert list(tmp_path.iterdir()) == []
        assert all(reader.closed == reader.opened > 0 for reader in server.readers.values())

    @pytest.mark.asyncio
    async def test_an_incomplete_read_of_the_older_copy_returns_1(self, tmp_path):
        older = _FakeServer(alpha=_FakeReader(incomplete=EDGE_READ))
        assert await _run(tmp_path, '--older-port', str(OLDER_PORT), snapshot=_two_graphs(), older=older) == 1
        assert list(tmp_path.iterdir()) == []

    @pytest.mark.asyncio
    async def test_an_unavailable_server_returns_1(self, tmp_path):
        assert await _run(tmp_path, snapshot=_UnavailableServer()) == 1
        assert list(tmp_path.iterdir()) == []

    @pytest.mark.asyncio
    async def test_a_missing_journal_returns_1(self, tmp_path):
        out_dir = tmp_path / 'out'
        code = await _run(out_dir, '--write-journal', str(tmp_path / 'absent.db'), snapshot=_two_graphs())
        assert code == 1
        assert list(tmp_path.iterdir()) == []


class TestTheOutputDirectoryHoldsOneCensus:
    @pytest.mark.asyncio
    async def test_a_tsv_this_run_would_not_replace_is_refused_by_name(self, tmp_path, caplog):
        assert await _run(tmp_path, snapshot=_two_graphs()) == 0
        before = {path.name: path.read_text() for path in tmp_path.iterdir()}
        assert await _run(tmp_path, '--graph', 'beta', snapshot=_two_graphs()) == 1
        assert {path.name: path.read_text() for path in tmp_path.iterdir()} == before
        assert 'alpha.tsv' in caplog.text

    @pytest.mark.asyncio
    async def test_a_rerun_replaces_its_own_files(self, tmp_path):
        assert await _run(tmp_path, snapshot=_two_graphs()) == 0
        (tmp_path / 'alpha.tsv').write_text('older run')
        assert await _run(tmp_path, snapshot=_two_graphs()) == 0
        assert [row['edge_uuid'] for row in _tsv(tmp_path / 'alpha.tsv')] == ['e-gone', 'e-lost']

    @pytest.mark.asyncio
    async def test_a_failed_write_is_not_reported_as_nothing_written(self, tmp_path, caplog):
        (tmp_path / 'alpha.tsv').mkdir()
        assert await _run(tmp_path, snapshot=_two_graphs()) == 3
        assert (tmp_path / 'summary.json').exists()
        assert 'nothing written' not in caplog.text
        assert str(tmp_path) in caplog.text


class _OneScratchGraph(FalkorGraphServer):
    """The scratch server narrowed to one graph, since concurrent tests create and drop the others."""

    def __init__(self, graph: str) -> None:
        super().__init__(FalkorEndpoint(FALKOR_HOST, FALKOR_PORT))
        self._graph = graph

    async def graph_names(self) -> list[str]:
        return [name for name in await super().graph_names() if name == self._graph]


@pytest_asyncio.fixture
async def graph_with_losses() -> AsyncIterator[str]:
    name = unique_graph_name('15661_lost_edges')
    client = FalkorDB(host=FALKOR_HOST, port=FALKOR_PORT)
    graph = client.select_graph(name)
    try:
        await graph.query(
            'CREATE (a:Entity {uuid: "a"})-[:RELATES_TO {uuid: "e-kept"}]->(b:Entity {uuid: "b"}), '
            '(b)-[:RELATES_TO {uuid: "e-new", superseded_edge_uuid: "e-stamped"}]->(a), '
            '(:Episodic {uuid: "ep1", created_at: $day_1, content: "seven c", '
            'entity_edges: ["e-lost", "e-stamped", "e-gone"]}), '
            '(:Episodic {uuid: "ep2", created_at: $day_2, content: "later", '
            'entity_edges: ["e-lost", "e-kept", "e-lost"]}), '
            '(:Episodic {uuid: "ep3", created_at: $day_3})',
            {'day_1': DAY_1, 'day_2': DAY_2, 'day_3': DAY_3},
        )
        yield name
    finally:
        with contextlib.suppress(Exception):
            await graph.delete()
        await client.aclose()


@falkor_skipif()
@pytest.mark.integration
@pytest.mark.timeout(60)
class TestLiveFalkorDB:
    @pytest.mark.asyncio
    async def test_the_census_reads_a_real_graph(self, tmp_path, graph_with_losses):
        server = _OneScratchGraph(graph_with_losses)
        assert await _run(tmp_path, '--graph', graph_with_losses, snapshot=server) == 0
        assert _summary(tmp_path)['graphs'] == {
            graph_with_losses: {
                'episodes': 3, 'stored_edges': 2, 'listed_uuids': 4, 'relocated': 0, 'deleted_on_request': 0,
                'lost_to_dedup': 1, 'unattributed': 1, 'listed_twice_present': 0, 'lost_held_by_older': None,
                'minting_episodes': 1, 'minting_content_chars': 7,
            },
        }
        assert [(row['edge_uuid'], row['deleting_episode']) for row in _tsv(tmp_path / f'{graph_with_losses}.tsv')] == [
            ('e-gone', ''), ('e-lost', 'ep2'),
        ]
