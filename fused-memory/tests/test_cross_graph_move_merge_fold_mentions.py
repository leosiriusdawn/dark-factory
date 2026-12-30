"""The MERGE fold of ``recreate_subgraph_relationships`` carries a wrong copy's
incoming MENTIONS link onto the home copy when the mentioning episode is
already in the home graph, and censuses only the links whose episode is not.

A MERGE spec's wrong copy and home copy share one entity uuid, and a co-moved
episode keeps its uuid, so a carried link joins the same (episode, entity)
pair in home. The unit tests drive Phase B over doubles that model each
graph's state. The live round trips run it on throwaway FalkorDB graphs.
"""

from __future__ import annotations

import contextlib
import logging
from collections import defaultdict
from collections.abc import AsyncIterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _falkor_index_live import live_backends, scratch_graphs
from _fm_falkor_live import falkor_skipif
from _graph_access_fake import FakeGraphAccess
from _relates_to_doubles import EdgeFixture, answer_edge_read
from falkordb.query_result import ResultSetScalarTypes

from fused_memory.maintenance.cross_graph_move import (
    SubgraphEdgeResult,
    recreate_subgraph_relationships,
)

WRONG_GRAPH = 'fold_wrong'
HOME_GRAPH = 'fold_home'
ENTITY_UUID = 'entity-fold-0001'
OTHER_ENTITY_UUID = 'entity-fold-0002'
CO_MOVED_EPISODE = 'episode-co-moved-0001'
SECOND_CO_MOVED_EPISODE = 'episode-co-moved-0003'
ABSENT_EPISODE = 'episode-absent-0002'
LINK_UUID = 'mention-fold-0001'
SECOND_LINK_UUID = 'mention-fold-0002'
EDGE_UUID = 'edge-fold-0001'
CREATED_AT = '2026-01-01T00:00:00+00:00'
_LOGGER = 'fused_memory.maintenance.cross_graph_move'

STAMPED_LINK = {
    'uuid': LINK_UUID,
    'group_id': WRONG_GRAPH,
    'created_at': CREATED_AT,
    'reassigned_from_node_uuid': 'entity-redirected-earlier-0003',
}

UNIQUE_WRONG_EDGE = EdgeFixture(
    src_uuid=ENTITY_UUID,
    dst_uuid=OTHER_ENTITY_UUID,
    properties={
        'uuid': EDGE_UUID,
        'name': 'is_related_to',
        'fact': 'The entity is related to the other.',
        'created_at': CREATED_AT,
        'group_id': WRONG_GRAPH,
        'episodes': [CO_MOVED_EPISODE],
    },
)


def _link(uuid: str) -> dict[str, Any]:
    return {'uuid': uuid, 'group_id': WRONG_GRAPH, 'created_at': CREATED_AT}


def _merge_spec(uuid: str, wrong_graph: str, home_graph: str) -> dict:
    return {'uuid': uuid, 'disposition': 'MERGE', 'source_graph': wrong_graph, 'target_graph': home_graph}


_ABSENT_EMBEDDING_COMPACT_REPLY = [[], [[[ResultSetScalarTypes.VALUE_NULL.value, None]]], []]


class _WrongGraph:
    """The wrong graph: Entity ENTITY_UUID with its incoming MENTIONS links and RELATES_TO edges.

    *mentions* are (stored link properties, mentioning episode uuid) pairs,
    answered as ``mention_rows``. The edges store no ``fact_embedding``, so a
    fold would copy them without one.
    """

    def __init__(
        self,
        mentions: Sequence[tuple[Mapping[str, Any], str | None]],
        edges: Sequence[EdgeFixture] = (),
    ) -> None:
        self.mention_rows: list[list[Any]] = [[dict(props), episode] for props, episode in mentions]
        self.edges = tuple(edges)
        self.ro_query = AsyncMock(side_effect=self._ro_query)
        self.query = AsyncMock()

    async def _ro_query(self, cypher: str, params: dict | None = None, *args: Any, **kwargs: Any) -> MagicMock:
        if '-[r]-' in cypher:
            return MagicMock(result_set=[[0]] if 'count(' in cypher else [])
        if 'RELATES_TO' in cypher:
            return answer_edge_read(cypher, *self.edges)
        if 'MENTIONS' in cypher:
            return MagicMock(result_set=self.mention_rows)
        raise AssertionError(f'the wrong-graph double cannot answer {cypher!r}')

    async def execute_command(self, *args: Any) -> list[Any]:
        return _ABSENT_EMBEDDING_COMPACT_REPLY


@dataclass(frozen=True)
class _MentionWrite:
    episode_uuid: str
    entity_uuid: str
    props: dict[str, Any]


class _HomeGraph:
    """The home graph: Entity ENTITY_UUID, the *episodes* it holds, and those already *linked* to it.

    A MENTIONS CREATE links an episode it holds, unless *create_matches* is
    False (the episode vanished between read and write, so the MATCH finds
    nothing) or *create_errors* names an error to raise for that episode.
    The MENTIONS read raises *mention_read_error* when one is given.
    """

    def __init__(
        self,
        episodes: Sequence[str] = (),
        *,
        linked: Sequence[str] = (),
        relates_to_uuids: Sequence[str] = (),
        create_matches: bool = True,
        create_errors: Mapping[str, Exception] | None = None,
        mention_read_error: Exception | None = None,
    ) -> None:
        self.episodes = set(episodes)
        self.linked = set(linked)
        self.relates_to_uuids = list(relates_to_uuids)
        self.create_matches = create_matches
        self.create_errors = dict(create_errors or {})
        self.mention_read_error = mention_read_error
        self.mention_writes: list[_MentionWrite] = []
        self.ro_query = AsyncMock(side_effect=self._ro_query)
        self.query = AsyncMock(side_effect=self._query)

    async def _ro_query(self, cypher: str, params: dict | None = None, *args: Any, **kwargs: Any) -> MagicMock:
        params = params or {}
        if 'MENTIONS' in cypher:
            if self.mention_read_error is not None:
                raise self.mention_read_error
            linked = self.linked if params.get('entity_uuid') == ENTITY_UUID else set()
            return MagicMock(result_set=[
                [episode, int(episode in linked)]
                for episode in params.get('episode_uuids', ()) if episode in self.episodes
            ])
        if 'RELATES_TO' in cypher:
            return MagicMock(result_set=[[uuid] for uuid in self.relates_to_uuids])
        raise AssertionError(f'the home double cannot answer {cypher!r}')

    async def _query(self, cypher: str, params: dict | None = None, *args: Any, **kwargs: Any) -> MagicMock:
        params = params or {}
        if 'CREATE' in cypher and 'MENTIONS' in cypher:
            return self._create_mention(params)
        raise AssertionError(f'the home double accepts no write {cypher!r}')

    def _create_mention(self, params: dict) -> MagicMock:
        episode_uuid, entity_uuid = params['episode_uuid'], params['entity_uuid']
        if episode_uuid in self.create_errors:
            raise self.create_errors[episode_uuid]
        if not (self.create_matches and episode_uuid in self.episodes and entity_uuid == ENTITY_UUID):
            return MagicMock(relationships_created=0)
        self.mention_writes.append(_MentionWrite(episode_uuid, entity_uuid, dict(params['props'])))
        self.linked.add(episode_uuid)
        return MagicMock(relationships_created=1)


@pytest.fixture
def merge_phase_b(mock_config, make_backend):
    """``run(wrong, home) -> SubgraphEdgeResult``: Phase B on the one MERGE spec over the two doubles."""

    async def run(wrong: _WrongGraph, home: _HomeGraph) -> SubgraphEdgeResult:
        backend = make_backend(
            mock_config, graph_access=FakeGraphAccess({WRONG_GRAPH: wrong, HOME_GRAPH: home}),
        )
        return await recreate_subgraph_relationships(
            backend, [_merge_spec(ENTITY_UUID, WRONG_GRAPH, HOME_GRAPH)],
        )

    return run


def _fold_messages(caplog, level: int) -> list[str]:
    return [
        record.getMessage() for record in caplog.records
        if record.levelno == level and 'MERGE fold' in record.getMessage()
    ]


@pytest.mark.asyncio
async def test_a_link_whose_episode_is_in_home_is_carried_with_its_stored_map_verbatim(merge_phase_b):
    home = _HomeGraph(episodes=[CO_MOVED_EPISODE])

    result = await merge_phase_b(_WrongGraph([(STAMPED_LINK, CO_MOVED_EPISODE)]), home)

    assert home.mention_writes == [_MentionWrite(CO_MOVED_EPISODE, ENTITY_UUID, STAMPED_LINK)]
    assert result.mentions_recreated == 1
    assert result.merge_mentions_dropped == 0
    assert result.merge_mentions_dropped_uuids == []
    assert result.blocked == []


@pytest.mark.asyncio
async def test_only_the_link_whose_episode_is_absent_from_home_is_censused(merge_phase_b, caplog):
    home = _HomeGraph(episodes=[CO_MOVED_EPISODE])
    wrong = _WrongGraph([
        (_link(LINK_UUID), CO_MOVED_EPISODE),
        (_link(SECOND_LINK_UUID), ABSENT_EPISODE),
    ])

    with caplog.at_level(logging.WARNING, logger=_LOGGER):
        result = await merge_phase_b(wrong, home)

    assert [write.props['uuid'] for write in home.mention_writes] == [LINK_UUID]
    assert result.mentions_recreated == 1
    assert result.merge_mentions_dropped == 1
    assert result.merge_mentions_dropped_uuids == [ABSENT_EPISODE]
    [warning] = _fold_messages(caplog, logging.WARNING)
    assert ABSENT_EPISODE in warning
    assert CO_MOVED_EPISODE not in warning


@pytest.mark.asyncio
async def test_an_episode_already_mentioning_the_home_copy_gets_no_second_link(merge_phase_b, caplog):
    home = _HomeGraph(episodes=[CO_MOVED_EPISODE], linked=[CO_MOVED_EPISODE])

    with caplog.at_level(logging.INFO, logger=_LOGGER):
        result = await merge_phase_b(_WrongGraph([(_link(LINK_UUID), CO_MOVED_EPISODE)]), home)

    assert home.mention_writes == []
    assert result.mentions_recreated == 0
    assert result.merge_mentions_dropped == 0
    assert result.merge_mentions_dropped_uuids == []
    [already_carried] = _fold_messages(caplog, logging.INFO)
    assert LINK_UUID in already_carried


@pytest.mark.asyncio
async def test_two_links_from_one_episode_collapse_to_one_home_link(merge_phase_b, caplog):
    home = _HomeGraph(episodes=[CO_MOVED_EPISODE])
    wrong = _WrongGraph([
        (_link(LINK_UUID), CO_MOVED_EPISODE),
        (_link(SECOND_LINK_UUID), CO_MOVED_EPISODE),
    ])

    with caplog.at_level(logging.INFO, logger=_LOGGER):
        result = await merge_phase_b(wrong, home)

    assert [write.props['uuid'] for write in home.mention_writes] == [LINK_UUID]
    assert result.mentions_recreated == 1
    assert result.merge_mentions_dropped == 0
    [already_carried] = _fold_messages(caplog, logging.INFO)
    assert SECOND_LINK_UUID in already_carried
    assert LINK_UUID not in already_carried


@pytest.mark.asyncio
async def test_a_failing_link_create_is_blocked_and_the_next_link_still_lands(merge_phase_b):
    home = _HomeGraph(
        episodes=[CO_MOVED_EPISODE, SECOND_CO_MOVED_EPISODE],
        create_errors={CO_MOVED_EPISODE: RuntimeError('home write refused')},
    )
    wrong = _WrongGraph([
        (_link(LINK_UUID), CO_MOVED_EPISODE),
        (_link(SECOND_LINK_UUID), SECOND_CO_MOVED_EPISODE),
    ])

    result = await merge_phase_b(wrong, home)

    [blocked] = result.blocked
    assert {key: value for key, value in blocked.items() if key != 'reason'} == {
        'kind': 'mention',
        'uuid': LINK_UUID,
        'node_uuids': [ENTITY_UUID],
        'episode_uuid': CO_MOVED_EPISODE,
    }
    assert 'home write refused' in blocked['reason']
    assert home.mention_writes == [
        _MentionWrite(SECOND_CO_MOVED_EPISODE, ENTITY_UUID, _link(SECOND_LINK_UUID)),
    ]
    assert result.mentions_recreated == 1


@pytest.mark.asyncio
async def test_a_link_create_that_matches_nothing_counts_as_skipped(merge_phase_b):
    home = _HomeGraph(episodes=[CO_MOVED_EPISODE], create_matches=False)

    result = await merge_phase_b(_WrongGraph([(_link(LINK_UUID), CO_MOVED_EPISODE)]), home)

    assert result.mentions_skipped == 1
    assert result.mentions_recreated == 0
    assert result.blocked == []


@pytest.mark.asyncio
async def test_a_link_with_a_null_episode_uuid_is_censused_as_unknown(merge_phase_b):
    home = _HomeGraph(episodes=[CO_MOVED_EPISODE])

    result = await merge_phase_b(_WrongGraph([(_link(LINK_UUID), None)]), home)

    assert home.mention_writes == []
    assert result.merge_mentions_dropped == 1
    assert result.merge_mentions_dropped_uuids == ['<unknown>']


@pytest.mark.asyncio
async def test_a_malformed_link_read_row_fails_loudly_before_any_mutation(merge_phase_b):
    home = _HomeGraph(episodes=[CO_MOVED_EPISODE])
    wrong = _WrongGraph([], edges=[UNIQUE_WRONG_EDGE])
    wrong.mention_rows = [[LINK_UUID, CO_MOVED_EPISODE]]

    with pytest.raises(ValueError, match=LINK_UUID):
        await merge_phase_b(wrong, home)

    home.query.assert_not_awaited()
    wrong.query.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_failing_home_link_read_raises_with_the_partial_result_before_any_mutation(merge_phase_b):
    home = _HomeGraph(episodes=[CO_MOVED_EPISODE], mention_read_error=RuntimeError('home read refused'))
    wrong = _WrongGraph([(_link(LINK_UUID), CO_MOVED_EPISODE)], edges=[UNIQUE_WRONG_EDGE])

    with pytest.raises(RuntimeError, match='home read refused') as excinfo:
        await merge_phase_b(wrong, home)

    partial = getattr(excinfo.value, 'partial_result', None)
    assert isinstance(partial, SubgraphEdgeResult)
    assert (partial.edges_recreated, partial.mentions_recreated, partial.blocked) == (0, 0, [])
    home.query.assert_not_awaited()
    wrong.query.assert_not_awaited()


# ---------------------------------------------------------------------------
# Live round trips on throwaway FalkorDB graphs.
# ---------------------------------------------------------------------------

_LIVE_ENTITY = 'U'
_LIVE_E1 = 'E1'
_LIVE_E2 = 'E2'


@dataclass(frozen=True)
class _FoldGraphs:
    wrong_name: str
    wrong: Any
    home_name: str
    home: Any
    backend: Any

    async def phase_b(self) -> SubgraphEdgeResult:
        return await recreate_subgraph_relationships(
            self.backend, [_merge_spec(_LIVE_ENTITY, self.wrong_name, self.home_name)],
        )


async def _seed_nodes(graph, group_id: str, episodes: Sequence[str]) -> None:
    await graph.query(
        'CREATE (:Entity {uuid: $entity, name: $entity, group_id: $group_id, summary: "", '
        'created_at: $created_at})',
        {'entity': _LIVE_ENTITY, 'group_id': group_id, 'created_at': CREATED_AT},
    )
    await graph.query(
        'UNWIND $episodes AS episode '
        'CREATE (:Episodic {uuid: episode, name: episode, group_id: $group_id, content: ""})',
        {'episodes': list(episodes), 'group_id': group_id},
    )


async def _seed_mention(graph, episode: str, stored: Mapping[str, Any]) -> None:
    await graph.query(
        'MATCH (ep:Episodic {uuid: $episode}), (n:Entity {uuid: $entity}) '
        'CREATE (ep)-[m:MENTIONS]->(n) SET m = $stored',
        {'episode': episode, 'entity': _LIVE_ENTITY, 'stored': dict(stored)},
    )


async def _typed_links(graph, episode: str) -> list[dict[str, tuple[Any, str]]]:
    """Each MENTIONS link *episode* -> the live entity, as ``{key: (value, typeOf)}``."""
    reply = await graph.ro_query(
        'MATCH (:Episodic {uuid: $episode})-[m:MENTIONS]->(:Entity {uuid: $entity}) '
        'UNWIND keys(m) AS k RETURN id(m), k, m[k], typeOf(m[k])',
        {'episode': episode, 'entity': _LIVE_ENTITY},
    )
    links: dict[int, dict[str, tuple[Any, str]]] = defaultdict(dict)
    for link_id, key, value, type_name in reply.result_set:
        links[link_id][key] = (value, type_name)
    return list(links.values())


@pytest.fixture
def fold_graphs(mock_config):
    """``open()`` -> _FoldGraphs: wrong holds U, E1, E2 and both links; home holds U and E1 only."""

    @contextlib.asynccontextmanager
    async def open_graphs() -> AsyncIterator[_FoldGraphs]:
        async with scratch_graphs('7152') as make_graph:
            wrong_name, wrong = make_graph('fold_wrong')
            home_name, home = make_graph('fold_home')
            await _seed_nodes(wrong, wrong_name, [_LIVE_E1, _LIVE_E2])
            await _seed_mention(wrong, _LIVE_E1, {
                'uuid': 'm-e1', 'group_id': wrong_name, 'created_at': CREATED_AT,
                'x_note': 'carried', 'x_weight': 7,
            })
            await _seed_mention(wrong, _LIVE_E2, {
                'uuid': 'm-e2', 'group_id': wrong_name, 'created_at': CREATED_AT,
            })
            await _seed_nodes(home, home_name, [_LIVE_E1])
            async with live_backends(mock_config) as make_backend:
                yield _FoldGraphs(wrong_name, wrong, home_name, home, make_backend(()))

    return open_graphs


@falkor_skipif()
@pytest.mark.integration
@pytest.mark.timeout(30)
@pytest.mark.asyncio
async def test_live_a_co_moved_link_lands_once_with_every_stored_property_and_type(fold_graphs):
    async with fold_graphs() as graphs:
        result = await graphs.phase_b()

        home_links = await _typed_links(graphs.home, _LIVE_E1)
        wrong_links = await _typed_links(graphs.wrong, _LIVE_E1)

    assert len(home_links) == 1
    assert home_links == wrong_links
    assert result.mentions_recreated == 1
    assert result.merge_mentions_dropped_uuids == [_LIVE_E2]


@falkor_skipif()
@pytest.mark.integration
@pytest.mark.timeout(30)
@pytest.mark.asyncio
async def test_live_a_rerun_lands_no_second_link(fold_graphs):
    async with fold_graphs() as graphs:
        await graphs.phase_b()
        rerun = await graphs.phase_b()

        home_links = await _typed_links(graphs.home, _LIVE_E1)

    assert len(home_links) == 1
    assert rerun.mentions_recreated == 0


@falkor_skipif()
@pytest.mark.integration
@pytest.mark.timeout(30)
@pytest.mark.asyncio
async def test_live_a_home_link_under_another_uuid_is_left_as_the_only_link(fold_graphs):
    async with fold_graphs() as graphs:
        await _seed_mention(graphs.home, _LIVE_E1, {
            'uuid': 'm-home-own', 'group_id': graphs.home_name, 'created_at': CREATED_AT,
        })
        before = await _typed_links(graphs.home, _LIVE_E1)

        await graphs.phase_b()

        after = await _typed_links(graphs.home, _LIVE_E1)

    assert len(before) == 1
    assert after == before
