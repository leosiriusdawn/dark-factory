"""Search hits carry the task links their writers declared (plans/fused-recall-relations-and-routes-prd.md C3).

A note hit reads its own stored declaration; a graph hit reads the declared
link registry, once per search, over every surviving edge's provenance
episodes. Driven through ``MemoryReads.search`` with a real
``DeclaredLinkRegistry`` over ``tmp_path``.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping, Sequence
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from _fm_helpers import MockEdge
from _memory_mutations_fixtures import mem0_double
from _memory_reads_fixtures import build_memory_reads
from _topic_anchor_payloads import TOPIC, canonical_payload

from fused_memory.memory_metadata import declaration, stamp_declaration
from fused_memory.models.enums import SourceStore
from fused_memory.models.memory import MemoryResult
from fused_memory.services import memory_reads
from fused_memory.services.declared_link_registry import DeclaredLinkRegistry
from fused_memory.services.memory_reads import DeclaredLinksNotOpen
from fused_memory.services.topic_anchor import apply_topic_anchor
from fused_memory.utils.canonical_labels import Referent
from fused_memory.utils.referent_resolution import Declaration, DeclaredLink, Relation

PROJECT = 'proj'
UNREADABLE = 'declared link registry could not be read: '


def _link(number: str, relation: Relation | None = None) -> DeclaredLink:
    return DeclaredLink(Referent(number=number, project_id=PROJECT), relation)


def _stamped(*links: DeclaredLink, **metadata: object) -> dict:
    meta = dict(metadata)
    stamp_declaration(meta, Declaration(task_links=links), project_id=PROJECT)
    return meta


@pytest_asyncio.fixture
async def registry(tmp_path):
    opened = DeclaredLinkRegistry(data_dir=tmp_path)
    await opened.initialize()
    yield opened
    await opened.close()


class CountingReads:
    """The registry's batched read, recording every episode list it was asked for."""

    def __init__(self, registry: DeclaredLinkRegistry) -> None:
        self._registry = registry
        self.asked: list[list[str]] = []

    async def __call__(self, episode_uuids: Sequence[str]) -> Mapping[str, tuple[DeclaredLink, ...]]:
        self.asked.append(list(episode_uuids))
        return await self._registry.links_for_episodes(episode_uuids)


def _graph(*edges: MockEdge) -> MagicMock:
    graphiti = MagicMock()
    graphiti.search = AsyncMock(return_value=list(edges))
    graphiti.get_node_names_by_uuids = AsyncMock(return_value={'n-task': 'Task 9', 'n-redis': 'Redis'})
    return graphiti


def _edge(uuid: str, *episodes: str) -> MockEdge:
    return MockEdge(
        fact=f'fact {uuid}', uuid=uuid, source_node_uuid='n-task', target_node_uuid='n-redis',
        episodes=list(episodes), group_id=PROJECT,
    )


async def _search(mock_config, *, graphiti=None, mem0=None, declared_links=None, stores=('graphiti',)):
    reads = build_memory_reads(
        mock_config, graphiti=graphiti or _graph(), mem0=mem0 or mem0_double(), declared_links=declared_links,
    )
    return await reads.search('fact', project_id=PROJECT, stores=list(stores), anchor_topics=False)


def _by_id(results: Sequence[MemoryResult]) -> dict[str, MemoryResult]:
    return {result.id: result for result in results}


class TestNoteHits:
    @pytest.mark.asyncio
    async def test_a_note_hit_carries_its_stored_declaration(self, mock_config):
        meta = _stamped(_link('9', Relation.FIX), _link('12'), category='observations_and_summaries')
        mem0 = mem0_double()
        mem0.search = AsyncMock(return_value={'results': [
            {'id': 'm1', 'memory': 'The lane stays parked.', 'score': 0.9, 'metadata': meta},
        ]})

        [hit] = await _search(mock_config, mem0=mem0, stores=('mem0',))

        assert hit.declared_links == declaration(meta).task_links
        assert hit.declared_links == (_link('9', Relation.FIX), _link('12'))


class TestGraphHits:
    @pytest.mark.asyncio
    async def test_a_graph_hit_carries_the_union_of_its_episodes_links(self, mock_config, registry):
        await registry.record('ep1', [_link('9', Relation.FIX), _link('10', Relation.CAUSE)], project_id=PROJECT)
        await registry.record('ep2', [_link('9', Relation.BLOCKER), _link('10', Relation.CAUSE)], project_id=PROJECT)
        await registry.record('ep3', [_link('11', Relation.RELEVANT)], project_id=PROJECT)

        results = await _search(
            mock_config, graphiti=_graph(_edge('e1', 'ep1', 'ep2'), _edge('e2', 'ep3'), _edge('e3')),
            declared_links=registry.links_for_episodes,
        )

        hits = _by_id(results)
        assert hits['e1'].declared_links == (_link('9'), _link('10', Relation.CAUSE))
        assert hits['e2'].declared_links == (_link('11', Relation.RELEVANT),)
        assert hits['e3'].declared_links == ()
        assert results.declared_links_unavailable is None

    @pytest.mark.asyncio
    async def test_the_registry_is_read_once_with_every_survivors_episodes(self, mock_config, registry):
        counting = CountingReads(registry)

        await _search(
            mock_config, graphiti=_graph(_edge('e1', 'ep1', 'ep2'), _edge('e2', 'ep2', 'ep3')),
            declared_links=counting,
        )

        assert counting.asked == [['ep1', 'ep2', 'ep3']]

    @pytest.mark.asyncio
    async def test_no_provenance_means_no_registry_read(self, mock_config, registry):
        counting = CountingReads(registry)

        results = await _search(mock_config, graphiti=_graph(_edge('e1')), declared_links=counting)

        assert counting.asked == []
        assert results.declared_links_unavailable is None

    @pytest.mark.asyncio
    async def test_a_closed_registry_leaves_the_hits_and_names_the_fault(self, mock_config, registry):
        await registry.close()

        results = await _search(
            mock_config, graphiti=_graph(_edge('e1', 'ep1')), declared_links=registry.links_for_episodes,
        )

        [hit] = results
        assert hit.declared_links == ()
        assert hit.entities == ['Task 9', 'Redis']
        assert not results.degraded
        reason = results.declared_links_unavailable
        assert reason is not None and reason.startswith(UNREADABLE), reason

    @pytest.mark.asyncio
    async def test_a_corrupt_registry_file_leaves_the_hits_and_names_the_fault(self, mock_config, tmp_path):
        corrupt_dir = tmp_path / 'corrupt'
        corrupt_dir.mkdir()
        (corrupt_dir / 'declared_links.db').write_bytes(b'not a database' * 512)
        corrupt = await DeclaredLinkRegistry.open_read_only(corrupt_dir)
        try:
            results = await _search(
                mock_config, graphiti=_graph(_edge('e1', 'ep1')), declared_links=corrupt.links_for_episodes,
            )
        finally:
            await corrupt.close()

        [hit] = results
        assert (hit.declared_links, hit.entities) == ((), ['Task 9', 'Redis'])
        reason = results.declared_links_unavailable
        assert reason is not None and reason.startswith(UNREADABLE), reason

    @pytest.mark.asyncio
    async def test_a_real_read_failure_is_logged_with_its_traceback(self, mock_config, registry, caplog):
        await registry.close()

        with caplog.at_level(logging.DEBUG, logger=memory_reads.__name__):
            await _search(mock_config, graphiti=_graph(_edge('e1', 'ep1')), declared_links=registry.links_for_episodes)

        [record] = [r for r in caplog.records if r.getMessage().startswith(f'search: {UNREADABLE}')]
        assert (record.levelno, record.exc_info is not None) == (logging.WARNING, True)

    @pytest.mark.asyncio
    async def test_no_open_registry_is_named_in_the_reply_but_not_warned_per_search(self, mock_config, caplog):
        async def not_open(episode_uuids: Sequence[str]) -> Mapping[str, tuple[DeclaredLink, ...]]:
            raise DeclaredLinksNotOpen('declared link registry not open')

        with caplog.at_level(logging.DEBUG, logger=memory_reads.__name__):
            results = await _search(mock_config, graphiti=_graph(_edge('e1', 'ep1')), declared_links=not_open)

        assert results.declared_links_unavailable == f'{UNREADABLE}declared link registry not open'
        [record] = [r for r in caplog.records if r.getMessage().startswith(f'search: {UNREADABLE}')]
        assert (record.levelno, record.exc_info) == (logging.DEBUG, None)

    @pytest.mark.asyncio
    async def test_the_registry_read_overlaps_the_endpoint_name_read(self, mock_config, registry):
        await registry.record('ep1', [_link('9', Relation.FIX)], project_id=PROJECT)
        registry_asked = asyncio.Event()
        names_asked = asyncio.Event()
        graphiti = _graph(_edge('e1', 'ep1'))
        names = graphiti.get_node_names_by_uuids.return_value

        async def names_after_the_registry_is_asked(*args: object, **kwargs: object) -> dict[str, str]:
            names_asked.set()
            await registry_asked.wait()
            return names

        async def registry_after_the_names_are_asked(
            episode_uuids: Sequence[str],
        ) -> Mapping[str, tuple[DeclaredLink, ...]]:
            registry_asked.set()
            await names_asked.wait()
            return await registry.links_for_episodes(episode_uuids)

        graphiti.get_node_names_by_uuids = AsyncMock(side_effect=names_after_the_registry_is_asked)

        results = await _search(mock_config, graphiti=graphiti, declared_links=registry_after_the_names_are_asked)

        [hit] = results
        assert hit.entities == ['Task 9', 'Redis']
        assert hit.declared_links == (_link('9', Relation.FIX),)
        assert results.declared_links_unavailable is None

    @pytest.mark.asyncio
    async def test_declared_links_never_reach_a_results_wire_shape(self, mock_config, registry):
        await registry.record('ep1', [_link('9', Relation.FIX)], project_id=PROJECT)

        [hit] = await _search(mock_config, graphiti=_graph(_edge('e1', 'ep1')), declared_links=registry.links_for_episodes)

        assert hit.declared_links == (_link('9', Relation.FIX),)
        assert 'declared_links' not in hit.model_dump()


class TestOtherNoteBuilders:
    @pytest.mark.asyncio
    async def test_a_topic_anchored_pin_carries_its_declaration(self):
        meta = _stamped(_link('9', Relation.BLOCKER))
        sibling = MemoryResult(
            id='sibling-1', content='a narrow sibling', source_store=SourceStore.mem0,
            metadata={'topic': TOPIC, 'store_rank': 1, 'store_score': 0.8},
        )

        async def lookup(filters: dict, *, limit: int) -> list[dict]:
            return [canonical_payload(**meta)]

        window = await apply_topic_anchor(
            [sibling], limit=5, lookup=lookup, include_planned=False, categories=None,
        )

        [pin] = [result for result in window if result.topic_anchored]
        assert pin.declared_links == (_link('9', Relation.BLOCKER),)
