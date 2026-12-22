"""Builders for driving services/memory_reads.py::MemoryReads directly."""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

from _fm_helpers import MockEdge
from _memory_mutations_fixtures import mem0_double

from fused_memory.backends.graphiti_client import GraphitiBackend
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.routing.router import ReadRouter
from fused_memory.services.memory_reads import MemoryReads
from fused_memory.services.write_journal import WriteJournal
from fused_memory.utils.referent_resolution import DeclaredLink
from fused_memory.utils.validation import canonicalize_project_id

#: A name get_nodes_by_exact_name resolves; any other name falls to the fuzzy branch.
EXACT_NAME_PREFIX = 'Task '


async def _no_planned_uuids(group_id: str) -> set[str]:
    return set()


async def _no_declared_links(episode_uuids: Sequence[str]) -> Mapping[str, tuple[DeclaredLink, ...]]:
    return {uuid: () for uuid in episode_uuids}


def build_memory_reads(
    config: FusedMemoryConfig,
    *,
    graphiti: Any,
    mem0: Any,
    router: ReadRouter | None = None,
    write_journal: Any = None,
    planned_uuids: Callable[[str], Awaitable[set[str]]] | None = None,
    recon_ledger: Any = None,
    recon_journal: Any = None,
    declared_links: Callable[[Sequence[str]], Awaitable[Mapping[str, tuple[DeclaredLink, ...]]]] | None = None,
) -> MemoryReads:
    """MemoryReads over *graphiti* and *mem0*; the router defaults to one over *config*, the journal to a spec'd AsyncMock,
    the planned set to empty, and every episode's declared links to none."""
    return MemoryReads(
        graphiti=graphiti,
        mem0=mem0,
        router=ReadRouter(config) if router is None else router,
        config=config,
        write_journal=AsyncMock(spec=WriteJournal) if write_journal is None else write_journal,
        recon_ledger=recon_ledger,
        recon_journal=recon_journal,
        planned_uuids=_no_planned_uuids if planned_uuids is None else planned_uuids,
        declared_links=_no_declared_links if declared_links is None else declared_links,
    )


def _echo(read: str) -> AsyncMock:
    """A store read answering with its own name and the arguments it was given."""
    async def answer(*args: Any, **kwargs: Any) -> dict[str, Any]:
        return {'read': read, 'args': list(args), 'kwargs': kwargs}
    return AsyncMock(side_effect=answer)


def _answering(answer: Callable[..., Any]) -> AsyncMock:
    async def read(*args: Any, **kwargs: Any) -> Any:
        return answer(*args, **kwargs)
    return AsyncMock(side_effect=read)


def seeded_graphiti() -> MagicMock:
    """A GraphitiBackend double whose every read answers from its own name and arguments."""
    graphiti = MagicMock(spec=GraphitiBackend)
    for read in (
        'get_edge_detail',
        'scan_episode_toolcall_leaks',
        'enumerate_all_valid_edges',
        'enumerate_valid_edges_mentioning',
        'find_duplicate_entity_nodes',
        'list_indices',
    ):
        setattr(graphiti, read, _echo(read))
    graphiti.get_node_text = _answering(
        lambda uuid, *, group_id: (f'name of {uuid}', f'summary in {group_id}'),
    )
    graphiti.get_edge_text = _answering(
        lambda uuid, *, group_id: (f'edge {uuid}', f'fact of {uuid} in {group_id}'),
    )
    graphiti.retrieve_episodes = _answering(lambda *, group_ids, last_n: [
        SimpleNamespace(
            uuid=f'ep-{n}', name=f'episode {n}', content=f'body {n}',
            created_at=None, source='text', group_id=group_ids[0],
        )
        for n in range(last_n)
    ])
    # The real read canonicalizes group_id (_canonicalize_group_args) and a
    # stored node carries the canonical one, so a 'proj-a' read answers 'proj_a'.
    graphiti.get_episode_by_uuid = _answering(
        lambda uuid, *, group_id: SimpleNamespace(
            uuid=uuid, name=f'episode {uuid}', content=f'body of {uuid} in {group_id}',
            created_at=None, source='text', group_id=canonicalize_project_id(group_id),
        ),
    )
    graphiti.get_valid_edges_for_node = _answering(lambda uuid, *, group_id: [
        {'uuid': f'edge-of-{uuid}', 'fact': f'fact in {group_id}', 'name': 'RELATES_TO',
         'valid_at': None, 'invalid_at': None},
    ])
    graphiti.list_graphs = AsyncMock(return_value=['graph-a', 'graph-b'])
    graphiti.get_nodes_by_exact_name = _answering(lambda name, *, group_id: [
        {'uuid': f'node-{name}', 'name': name, 'summary': f'in {group_id}', 'labels': ['Entity']},
    ] if name.startswith(EXACT_NAME_PREFIX) else [])
    graphiti.search_nodes = _answering(lambda *, query, group_ids, max_nodes: [
        SimpleNamespace(uuid=f'{query}-node-{n}', name=f'{query} {n}', summary=group_ids[0], labels=[])
        for n in range(max_nodes)
    ])
    graphiti.search = _answering(lambda *, query, group_ids, num_results: [
        MockEdge(
            fact=f'{query} fact {n}', uuid=f'{query}-edge-{n}',
            source_node_uuid=f'{query}-node-{n}', group_id=group_ids[0],
        )
        for n in range(num_results)
    ])
    graphiti.get_node_names_by_uuids = _answering(
        lambda uuids, *, group_id: {uuid: f'name of {uuid}' for uuid in uuids},
    )
    graphiti.entity_uuids_with_prefix = AsyncMock(return_value=[])
    graphiti.edge_uuids_with_prefix = AsyncMock(return_value=[])
    return graphiti


async def _no_points(*_args: Any, **_kwargs: Any) -> AsyncIterator[Any]:
    for point in ():
        yield point


def seeded_mem0() -> MagicMock:
    """mem0_double() with every read the reader makes answering from its own name and arguments."""
    mem0 = mem0_double()
    for read in ('get_all', 'scan_payload_text', 'cosine_to_points'):
        setattr(mem0, read, _echo(read))
    mem0.get = _answering(lambda memory_id, scope: {
        'id': memory_id,
        'metadata': {'category': f'category of {memory_id}'},
        'agent_id': f'agent in {scope.project_id}',
        'created_at': '2026-12-01T00:00:00+00:00',
    })
    mem0.count_by_metadata = _answering(
        lambda scope, filters: 100 * len(filters) + len(scope.project_id),
    )
    mem0.scroll_by_metadata = _answering(lambda scope, filters, limit: [
        {'id': f'{scope.project_id}-{n}', 'created_at': None, 'metadata': dict(filters)}
        for n in range(limit)
    ])
    mem0.get_point_by_id = _answering(
        lambda memory_id, scope: {'data': f'content of {memory_id}', 'user_id': scope.project_id},
    )
    mem0.list_projects = AsyncMock(return_value=[('proj-a', 'coll_proj-a'), ('proj-b', 'coll_proj-b')])
    mem0.scroll_collection_pages = _no_points
    mem0.get_points_by_ids = AsyncMock(return_value={})
    return mem0
