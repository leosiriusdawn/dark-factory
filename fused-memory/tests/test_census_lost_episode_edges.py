"""Tests for scripts/census_lost_episode_edges.py (task 15661).

The census answers one question: which edges listed in an Episodic node's
``entity_edges`` no longer exist, and which of those did the episode dedup
pass delete by mistake (before the fix in task 15596)?
"""

from __future__ import annotations

import sqlite3
import uuid
from pathlib import Path
from typing import Any

import pytest
from _fm_helpers import load_script_module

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
