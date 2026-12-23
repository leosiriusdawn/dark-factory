"""Builders for driving services/graph_mutations.py::GraphMutations directly."""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from typing import Any
from unittest.mock import AsyncMock, MagicMock

from _edge_detail_builder import edge_detail
from _fm_helpers import install_identity_mocks

from fused_memory.backends.graphiti_client import ReadCompleteness, StaleSummaryResult
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.services.graph_mutations import GraphMutations
from fused_memory.services.journaled_ops import EventSink
from fused_memory.services.write_journal import WriteJournal

_COMPLETE = ReadCompleteness(complete=True, incomplete_kind=None)


def graph_double(config: FusedMemoryConfig | None = None) -> MagicMock:
    """A Graphiti double holding a real identity lock, with a canned answer for every call a mutator awaits.

    Pass *config* when the test tunes its identity-lock bounds, so the double
    reads them as the backend reads the shared config in production.
    """
    graphiti = MagicMock()
    install_identity_mocks(graphiti, config=config)
    graphiti.update_edge = AsyncMock(
        return_value={'uuid': 'test-uuid', 'fact': 'updated', 'refreshed_nodes': []}
    )
    graphiti.get_edge_text = AsyncMock(return_value=('edge-name', 'updated'))
    graphiti.get_edge_invalid_at = AsyncMock(return_value=None)
    graphiti.reassign_edge = AsyncMock(return_value={
        'uuid': 'edge-uuid',
        'which_end': 'source',
        'old_endpoint_uuid': 'old-uuid',
        'new_endpoint_uuid': 'new-uuid',
        'unchanged_endpoint_uuid': 'unchanged-uuid',
        'moved': True,
        'refreshed_nodes': ['old-uuid', 'new-uuid'],
    })
    graphiti.get_edge_detail = AsyncMock(return_value=edge_detail())
    graphiti.get_nodes_by_exact_name = AsyncMock(return_value=[])
    graphiti._mint_entity_node = AsyncMock(return_value='uuid-new')
    graphiti.remove_episode = AsyncMock(return_value=None)
    graphiti.remove_edge = AsyncMock(return_value=None)
    graphiti.redact_episode_content = AsyncMock(return_value={
        'uuid': 'ep-1', 'old_content': 'leaked', 'new_content': 'clean',
    })
    graphiti.resolve_entity_by_name = AsyncMock(return_value='n-resolved')
    graphiti.refresh_entity_summary = AsyncMock(return_value={
        'uuid': 'n-1', 'name': 'Alice', 'old_summary': 'old', 'new_summary': 'new', 'edge_count': 2,
    })
    graphiti.set_entity_summary = AsyncMock(return_value={
        'uuid': 'n-1', 'name': 'Alice', 'old_summary': 'old', 'new_summary': 'set',
    })
    graphiti.rename_entity_node = AsyncMock(return_value={
        'uuid': 'n-1', 'old_name': 'task 1', 'new_name': 'Task 1',
    })
    graphiti.merge_entities = AsyncMock(return_value={
        'surviving_uuid': 'n-survivor', 'deprecated_uuid': 'n-deprecated', 'edges_redirected': 2,
    })
    graphiti.delete_entity = AsyncMock(return_value={
        'deleted_uuid': 'n-1', 'deleted_name': 'Alice', 'active_edge_count': 0,
        'forced': False, 'connected_refreshed': [],
    })
    graphiti.bulk_remove_edges = AsyncMock(return_value=1)
    graphiti.detect_stale_with_edges = AsyncMock(return_value=StaleSummaryResult(
        stale=[], all_edges={}, total_count=0,
        entities_completeness=_COMPLETE, edges_completeness=_COMPLETE,
    ))
    graphiti.rebuild_entity_from_edges = AsyncMock()
    return graphiti


def build_graph_mutations(
    config: FusedMemoryConfig,
    graphiti: Any,
    *,
    write_journal: Any = None,
    known_projects: Mapping[str, str] | None = None,
    recon_ledger: Any = None,
    events: EventSink | None = None,
    mint_storm_clock: Callable[[], float] = time.time,
) -> GraphMutations:
    """GraphMutations over *graphiti*; the journal defaults to a spec'd AsyncMock, the projects to {}, the sink to an unwired one."""
    return GraphMutations(
        graphiti=graphiti,
        write_journal=AsyncMock(spec=WriteJournal) if write_journal is None else write_journal,
        config=config,
        known_projects={} if known_projects is None else known_projects,
        events=EventSink() if events is None else events,
        recon_ledger=recon_ledger,
        mint_storm_clock=mint_storm_clock,
    )
