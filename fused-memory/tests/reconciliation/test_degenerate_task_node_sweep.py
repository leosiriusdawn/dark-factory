"""Tests for the degenerate "tasks N" placeholder Graphiti node sweep (task 2107).

Stage 1 (MemoryConsolidator) has no deterministic sweep that keeps "tasks N"
placeholder entity nodes in sync for terminal tasks — those nodes are an
unintended byproduct of graphiti-core's LLM entity extraction. This module
adds a small deterministic post-processor that DELETES degenerate ("tasks
{id}" nodes with zero valid edges) placeholder nodes for terminal (done AND
cancelled) tasks.

Covers:
- extract_terminal_task_ids: pure helper that reads FilteredTaskTree.done_tasks
  + cancelled_tasks (never active_tasks) and returns deduped str task ids.
- sweep_degenerate_task_nodes: async helper that finds exact-name "tasks {id}"
  nodes via MemoryService.find_duplicate_entity_nodes and deletes only the
  ones with edge_count == 0 through MemoryService.delete_entity, best-effort
  (task 9203: the journaled, identity-locked service path).
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from _falkor_index_live import scratch_graphs
from _fm_falkor_live import falkor_skipif
from _fm_helpers import identity_lock_held_by_another_task
from _graph_access_fake import FakeGraphAccess
from falkordb.asyncio.graph import AsyncGraph

from fused_memory.backends.graphiti_client import (
    ActiveEdgesError,
    GraphitiBackend,
    NodeNotFoundError,
)
from fused_memory.backends.identity_lock import IdentityLockBusy
from fused_memory.reconciliation.degenerate_task_node_sweep import (
    extract_terminal_task_ids,
    sweep_degenerate_task_nodes,
)
from fused_memory.reconciliation.task_filter import FilteredTaskTree
from fused_memory.services.write_journal import WriteJournal

_PROJECT = 'reify'


def _make_memory_service() -> MagicMock:
    """A memory_service double whose find/delete surface is AsyncMocks."""
    memory_service = MagicMock()
    memory_service.find_duplicate_entity_nodes = AsyncMock(return_value=[])
    memory_service.delete_entity = AsyncMock()
    return memory_service


def _stats(**counts: int) -> dict[str, int]:
    return {
        'scanned': 0, 'degenerate': 0, 'deleted': 0, 'errors': 0,
        'lock_busy_skipped': 0, 'refused': 0, **counts,
    }


class TestExtractTerminalTaskIds:
    """extract_terminal_task_ids(tree) combines done_tasks + cancelled_tasks ids.

    active_tasks is never a source (only terminal tasks are swept); ids are
    deduped preserving first-seen order; non-dict elements and dicts missing
    an 'id' key are silently skipped.
    """

    def test_combines_done_and_cancelled_ids_excludes_active(self):
        """Result is done_tasks ids followed by cancelled_tasks ids; active_tasks excluded."""
        tree = FilteredTaskTree(
            active_tasks=[{'id': 999, 'status': 'pending'}],
            done_tasks=[{'id': 148, 'status': 'done'}],
            cancelled_tasks=[{'id': 142, 'status': 'cancelled'}, {'id': 144, 'status': 'cancelled'}],
        )

        result = extract_terminal_task_ids(tree)

        assert result == ['148', '142', '144'], (
            f'Expected done_tasks ids before cancelled_tasks ids, got {result!r}'
        )
        assert '999' not in result, 'active_tasks must never contribute to terminal ids'

    def test_dedups_repeated_ids_preserving_first_seen_order(self):
        """An id appearing in both done_tasks and cancelled_tasks is deduped to its first occurrence."""
        tree = FilteredTaskTree(
            done_tasks=[{'id': 148}],
            cancelled_tasks=[{'id': 148}, {'id': 144}],
        )

        result = extract_terminal_task_ids(tree)

        assert result == ['148', '144'], f'Expected dedup preserving first-seen order, got {result!r}'

    def test_skips_non_dict_elements(self):
        """Non-dict elements in done_tasks/cancelled_tasks are silently skipped."""
        tree = FilteredTaskTree(
            done_tasks=[{'id': 148}, 'not-a-dict', None],  # type: ignore[list-item]
            cancelled_tasks=[142, {'id': 144}],  # type: ignore[list-item]
        )

        result = extract_terminal_task_ids(tree)

        assert result == ['148', '144'], f'Expected non-dict elements skipped, got {result!r}'

    def test_skips_tasks_missing_id_key(self):
        """A dict lacking an 'id' key is skipped — never defaulted to a spurious '0'."""
        tree = FilteredTaskTree(
            done_tasks=[{'id': 148}, {'status': 'done'}],
            cancelled_tasks=[{'title': 'no id here'}, {'id': 144}],
        )

        result = extract_terminal_task_ids(tree)

        assert result == ['148', '144'], f'Expected id-less dicts skipped, got {result!r}'
        assert '0' not in result, "A missing 'id' key must never be coerced to '0'"

    def test_skips_unparseable_id(self):
        """An 'id' value that cannot be coerced to int is skipped (mirrors id_key parse/skip)."""
        tree = FilteredTaskTree(
            done_tasks=[{'id': 148}, {'id': 'abc'}],
            cancelled_tasks=[{'id': None}, {'id': 144}],
        )

        result = extract_terminal_task_ids(tree)

        assert result == ['148', '144'], f'Expected unparseable ids skipped, got {result!r}'

    def test_returns_empty_list_when_tree_is_none(self):
        """A None tree (e.g. harness didn't set filtered_task_tree) returns []."""
        assert extract_terminal_task_ids(None) == []

    def test_returns_empty_list_when_no_done_or_cancelled_tasks(self):
        """A tree with only active_tasks (no done/cancelled) returns []."""
        tree = FilteredTaskTree(active_tasks=[{'id': 1, 'status': 'pending'}])

        assert extract_terminal_task_ids(tree) == []


# --------------------------------------------------------------------------- #
# sweep_degenerate_task_nodes — core behavior
# --------------------------------------------------------------------------- #


class TestSweepDegenerateTaskNodesCore:
    """sweep_degenerate_task_nodes finds exact-name 'tasks {id}' nodes per task id
    and deletes ONLY the ones with edge_count == 0 — a node with >= 1 valid edge
    is never touched (safety invariant)."""

    @pytest.mark.asyncio
    async def test_deletes_only_the_degenerate_node_never_the_healthy_one(self):
        """One degenerate (edge_count=0) + one healthy (edge_count=3) node.

        delete_entity must be awaited exactly once, for the degenerate
        node's uuid with project_id, and never for the healthy node.
        """
        memory_service = _make_memory_service()

        async def fake_find(name, *, project_id):
            if name == 'tasks 142':
                return [{'uuid': 'node-142', 'created_at': 100, 'edge_count': 0}]
            if name == 'tasks 148':
                return [{'uuid': 'node-148', 'created_at': 100, 'edge_count': 3}]
            return []

        memory_service.find_duplicate_entity_nodes = AsyncMock(side_effect=fake_find)

        stats = await sweep_degenerate_task_nodes(memory_service, 'test_project', ['142', '148'])

        memory_service.delete_entity.assert_awaited_once_with(
            'node-142', project_id='test_project', _source='reconciliation',
        )
        deleted_uuids = [c.args[0] for c in memory_service.delete_entity.await_args_list]
        assert 'node-148' not in deleted_uuids, 'A node with edge_count > 0 must never be deleted'
        assert stats == _stats(scanned=2, degenerate=1, deleted=1), (
            f'Expected exactly the degenerate node counted+deleted, got stats={stats!r}'
        )


# --------------------------------------------------------------------------- #
# sweep_degenerate_task_nodes — best-effort resilience / edge cases
# --------------------------------------------------------------------------- #


class TestSweepDegenerateTaskNodesBestEffort:
    """A transient backend error scanning or deleting one task id/name must not
    abort the sweep for the remaining ids — it is tallied into stats['errors']
    and the loop continues (mirrors EpisodeIdentityReconciler._dedup_episode_nodes)."""

    @pytest.mark.asyncio
    async def test_delete_failure_is_swallowed_and_second_delete_still_attempted(self):
        """delete_entity raises for the first degenerate node; the second
        degenerate node's delete is still attempted; both count as scanned+degenerate,
        but only the successful one counts as deleted, and the failure counts as an error."""
        memory_service = _make_memory_service()

        async def fake_find(name, *, project_id):
            if name == 'tasks 142':
                return [{'uuid': 'node-142', 'created_at': 100, 'edge_count': 0}]
            if name == 'tasks 144':
                return [{'uuid': 'node-144', 'created_at': 100, 'edge_count': 0}]
            return []

        memory_service.find_duplicate_entity_nodes = AsyncMock(side_effect=fake_find)
        memory_service.delete_entity = AsyncMock(
            side_effect=[RuntimeError('lock contention'), None],
        )

        stats = await sweep_degenerate_task_nodes(memory_service, 'test_project', ['142', '144'])

        assert memory_service.delete_entity.await_count == 2, (
            'The second degenerate node must still be attempted after the first delete fails'
        )
        assert stats == _stats(scanned=2, degenerate=2, deleted=1, errors=1), (
            f'Expected the failed delete tallied as an error without blocking the second, got {stats!r}'
        )

    @pytest.mark.asyncio
    async def test_find_failure_for_one_task_id_does_not_block_next_task_id(self):
        """find_duplicate_entity_nodes raises for the first task id; the second
        task id is still looked up and its degenerate node still deleted."""
        memory_service = _make_memory_service()

        async def fake_find(name, *, project_id):
            if name == 'tasks 142':
                raise RuntimeError('transient read timeout')
            if name == 'tasks 148':
                return [{'uuid': 'node-148', 'created_at': 100, 'edge_count': 0}]
            return []

        memory_service.find_duplicate_entity_nodes = AsyncMock(side_effect=fake_find)

        stats = await sweep_degenerate_task_nodes(memory_service, 'test_project', ['142', '148'])

        assert memory_service.find_duplicate_entity_nodes.await_count == 2, (
            'Both task ids must be looked up even though the first raised'
        )
        memory_service.delete_entity.assert_awaited_once_with(
            'node-148', project_id='test_project', _source='reconciliation',
        )
        assert stats == _stats(scanned=1, degenerate=1, deleted=1, errors=1), (
            f'Expected the find failure tallied as an error and the second id still processed, got {stats!r}'
        )

    @pytest.mark.asyncio
    async def test_empty_task_ids_yields_all_zero_stats_with_no_store_calls(self):
        """Empty task_ids -> all-zero stats; neither service method is awaited."""
        memory_service = _make_memory_service()

        stats = await sweep_degenerate_task_nodes(memory_service, 'test_project', [])

        assert stats == _stats()
        memory_service.find_duplicate_entity_nodes.assert_not_awaited()
        memory_service.delete_entity.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_no_matches_and_all_healthy_matches_both_yield_zero_deletions(self):
        """A name with no matches and a name with only healthy (edge_count>0)
        matches both contribute zero degenerate/deleted counts."""
        memory_service = _make_memory_service()

        async def fake_find(name, *, project_id):
            if name == 'tasks 150':
                return []
            if name == 'tasks 160':
                return [{'uuid': 'node-160', 'created_at': 100, 'edge_count': 5}]
            return []

        memory_service.find_duplicate_entity_nodes = AsyncMock(side_effect=fake_find)

        stats = await sweep_degenerate_task_nodes(memory_service, 'test_project', ['150', '160'])

        memory_service.delete_entity.assert_not_awaited()
        assert stats == _stats(scanned=1), (
            f'Expected only the healthy node scanned and nothing deleted, got {stats!r}'
        )

    @pytest.mark.asyncio
    async def test_malformed_edge_count_is_tallied_as_error_never_deleted(self):
        """A match with a missing or None edge_count is uncertain, not degenerate:
        it must be tallied into stats['errors'] (never assumed to be 0) and never
        deleted, while the sweep still proceeds to a later, well-formed match."""
        memory_service = _make_memory_service()

        async def fake_find(name, *, project_id):
            if name == 'tasks 142':
                return [{'uuid': 'node-142-missing-key', 'created_at': 100}]  # no edge_count key
            if name == 'tasks 144':
                return [{'uuid': 'node-144-none', 'created_at': 100, 'edge_count': None}]
            if name == 'tasks 148':
                return [{'uuid': 'node-148', 'created_at': 100, 'edge_count': 0}]
            return []

        memory_service.find_duplicate_entity_nodes = AsyncMock(side_effect=fake_find)

        stats = await sweep_degenerate_task_nodes(
            memory_service, 'test_project', ['142', '144', '148'],
        )

        memory_service.delete_entity.assert_awaited_once_with(
            'node-148', project_id='test_project', _source='reconciliation',
        )
        assert stats == _stats(scanned=3, degenerate=1, deleted=1, errors=2), (
            'Expected both the missing-key and None edge_count matches tallied as '
            f'errors (never deleted) and the well-formed match still processed, got {stats!r}'
        )


# --------------------------------------------------------------------------- #
# sweep_degenerate_task_nodes — name_templates parameterization
# --------------------------------------------------------------------------- #


class TestSweepDegenerateTaskNodesNameTemplates:
    """name_templates is the module's stated extension point for future
    casings/singular forms — every template must be queried per task id, and
    counts must aggregate across templates."""

    @pytest.mark.asyncio
    async def test_multiple_name_templates_are_all_queried_and_aggregated(self):
        """With 2 name_templates, both are queried for the task id and
        scanned/degenerate/deleted counts aggregate across both."""
        memory_service = _make_memory_service()

        async def fake_find(name, *, project_id):
            if name == 'tasks 142':
                return [{'uuid': 'node-lower-142', 'created_at': 100, 'edge_count': 0}]
            if name == 'Task 142':
                return [{'uuid': 'node-title-142', 'created_at': 100, 'edge_count': 0}]
            return []

        memory_service.find_duplicate_entity_nodes = AsyncMock(side_effect=fake_find)

        stats = await sweep_degenerate_task_nodes(
            memory_service,
            'test_project',
            ['142'],
            name_templates=('tasks {id}', 'Task {id}'),
        )

        called_names = [
            c.args[0] for c in memory_service.find_duplicate_entity_nodes.await_args_list
        ]
        assert called_names == ['tasks 142', 'Task 142'], (
            f'Expected both templates queried (in order) for the task id, got {called_names!r}'
        )
        deleted_uuids = {c.args[0] for c in memory_service.delete_entity.await_args_list}
        assert deleted_uuids == {'node-lower-142', 'node-title-142'}, (
            f'Expected the degenerate node from each template deleted, got {deleted_uuids!r}'
        )
        assert stats == _stats(scanned=2, degenerate=2, deleted=2), (
            f'Expected counts aggregated across both templates, got {stats!r}'
        )

    @pytest.mark.asyncio
    async def test_second_template_still_queried_when_first_has_no_matches(self):
        """A break/continue regression in the per-template loop would stop after
        the first template's empty result; this pins that the second is still
        queried and its degenerate node still deleted."""
        memory_service = _make_memory_service()

        async def fake_find(name, *, project_id):
            if name == 'tasks 148':
                return []
            if name == 'Task 148':
                return [{'uuid': 'node-title-148', 'created_at': 100, 'edge_count': 0}]
            return []

        memory_service.find_duplicate_entity_nodes = AsyncMock(side_effect=fake_find)

        stats = await sweep_degenerate_task_nodes(
            memory_service,
            'test_project',
            ['148'],
            name_templates=('tasks {id}', 'Task {id}'),
        )

        assert memory_service.find_duplicate_entity_nodes.await_count == 2, (
            'Expected both templates queried even though the first returned no matches'
        )
        memory_service.delete_entity.assert_awaited_once_with(
            'node-title-148', project_id='test_project', _source='reconciliation',
        )
        assert stats == _stats(scanned=1, degenerate=1, deleted=1), (
            f'Expected only the second template contributing counts, got {stats!r}'
        )


# --------------------------------------------------------------------------- #
# sweep_degenerate_task_nodes — refused deletes
# --------------------------------------------------------------------------- #


class TestSweepDegenerateTaskNodesRefused:
    """delete_entity's own corroboration refusing a node is not an error."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize('refusal', [
        ActiveEdgesError('Entity node-142 has 1 valid active edge(s)'),
        NodeNotFoundError('Entity node not found: node-142'),
    ], ids=['active_edges', 'node_not_found'])
    async def test_a_refused_delete_counts_as_refused_not_error(self, refusal):
        memory_service = _make_memory_service()
        memory_service.find_duplicate_entity_nodes = AsyncMock(
            return_value=[{'uuid': 'node-142', 'created_at': 100, 'edge_count': 0}],
        )
        memory_service.delete_entity = AsyncMock(side_effect=refusal)

        stats = await sweep_degenerate_task_nodes(memory_service, 'test_project', ['142'])

        assert stats == _stats(scanned=1, degenerate=1, refused=1)


class TestSweepDegenerateTaskNodesLockBusy:
    """One busy identity lock skips the project's remaining nodes without waiting again."""

    @pytest.mark.asyncio
    async def test_the_first_busy_lock_skips_the_rest_without_another_delete(self):
        memory_service = _make_memory_service()
        memory_service.find_duplicate_entity_nodes = AsyncMock(side_effect=[
            [{'uuid': 'node-1', 'created_at': 100, 'edge_count': 0}],
            [{'uuid': 'node-2', 'created_at': 100, 'edge_count': 0}],
        ])
        memory_service.delete_entity = AsyncMock(
            side_effect=IdentityLockBusy('test_project', 5.0, holder_pid=4242),
        )

        stats = await sweep_degenerate_task_nodes(
            memory_service, 'test_project', ['1', '2'], name_templates=('tasks {id}',),
        )

        assert stats == _stats(scanned=2, degenerate=2, lock_busy_skipped=2)
        memory_service.delete_entity.assert_awaited_once()


# --------------------------------------------------------------------------- #
# Through a real MemoryService: journaled and identity-locked (rows 15 / 15b)
# --------------------------------------------------------------------------- #


def _edgeless_graph() -> MagicMock:
    """A raw graph whose node pre-check finds the node and whose write accepts the delete."""
    raw = MagicMock()
    raw.ro_query = AsyncMock(return_value=MagicMock(result_set=[['tasks 42', '']]))
    raw.query = AsyncMock(return_value=MagicMock(result_set=[]))
    return raw


def _edgeless_backend(make_backend, config, raw):
    backend = make_backend(config, graph_access=FakeGraphAccess({_PROJECT: raw}))
    backend.find_duplicate_entity_nodes = AsyncMock(
        return_value=[{'uuid': 'node-42', 'created_at': 100, 'edge_count': 0}],
    )
    backend.get_node_text = AsyncMock(return_value=('tasks 42', ''))
    backend.get_valid_edges_for_node = AsyncMock(return_value=[])
    backend.get_connected_entity_uuids = AsyncMock(return_value=[])
    return backend


def _detach_deletes(raw: MagicMock) -> list[str]:
    return [c.args[0] for c in raw.query.await_args_list if 'DETACH DELETE' in c.args[0]]


@pytest_asyncio.fixture
async def journal(tmp_path):
    j = WriteJournal(tmp_path / 'wj_degenerate_sweep')
    await j.initialize()
    yield j
    await j.close()


async def _delete_entity_rows(journal: WriteJournal) -> list[dict]:
    rows = await journal.get_stored_ops_since('2000-01-01T00:00:00')
    return [r for r in rows if r['operation'] == 'delete_entity']


class TestSweepThroughTheService:
    @pytest.mark.asyncio
    async def test_row_15_an_edgeless_node_is_deleted_through_the_journaled_service_path(
        self, mock_config, make_backend, build_memory_service, journal,
    ):
        raw = _edgeless_graph()
        backend = _edgeless_backend(make_backend, mock_config, raw)
        service = build_memory_service(mock_config, graphiti=backend, write_journal=journal)

        stats = await sweep_degenerate_task_nodes(service, _PROJECT, ['42'])

        assert stats['deleted'] == 1
        assert len(_detach_deletes(raw)) == 1
        rows = await _delete_entity_rows(journal)
        assert [(r['success'], r['source'], r['project_id']) for r in rows] == [
            (1, 'reconciliation', _PROJECT),
        ]

    @pytest.mark.asyncio
    async def test_row_15b_a_held_identity_lock_skips_the_node_until_released(
        self, mock_config, make_backend, build_memory_service, journal,
    ):
        config = mock_config.model_copy(update={
            'identity_lock': mock_config.identity_lock.model_copy(
                update={'acquire_timeout_seconds': 0.01},
            ),
        })
        raw = _edgeless_graph()
        backend = _edgeless_backend(make_backend, config, raw)
        service = build_memory_service(config, graphiti=backend, write_journal=journal)

        async with identity_lock_held_by_another_task(backend, _PROJECT):
            busy = await sweep_degenerate_task_nodes(service, _PROJECT, ['42'])
        assert busy == _stats(scanned=1, degenerate=1, lock_busy_skipped=1)
        assert _detach_deletes(raw) == []

        after = await sweep_degenerate_task_nodes(service, _PROJECT, ['42'])
        assert after == _stats(scanned=1, degenerate=1, deleted=1)
        assert len(_detach_deletes(raw)) == 1


@contextlib.asynccontextmanager
async def _live_task_nodes_graph(
    make_backend, config,
) -> AsyncIterator[tuple[str, AsyncGraph, GraphitiBackend]]:
    async with scratch_graphs('9203') as make_graph:
        name, graph = make_graph('degenerate_sweep')
        await graph.query(
            "CREATE (:Entity {uuid: 'n42', name: 'tasks 42', summary: '', group_id: $group}), "
            "(:Entity {uuid: 'n43', name: 'tasks 43', summary: '', group_id: $group})"
            "-[:RELATES_TO {uuid: 'e43', name: 'DESCRIBES', fact: 'tasks 43 is done', "
            "group_id: $group, created_at: '2026-01-01T00:00:00Z', episodes: []}]->"
            "(:Entity {uuid: 'other', name: 'other', summary: '', group_id: $group})",
            {'group': name},
        )
        yield name, graph, make_backend(config, graph_access=FakeGraphAccess({name: graph}))


@falkor_skipif()
@pytest.mark.integration
@pytest.mark.timeout(30)
@pytest.mark.asyncio
async def test_live_only_the_edgeless_task_node_is_deleted_and_journaled(
    mock_config, make_backend, build_memory_service, journal,
):
    async with _live_task_nodes_graph(make_backend, mock_config) as (name, graph, backend):
        service = build_memory_service(mock_config, graphiti=backend, write_journal=journal)

        stats = await sweep_degenerate_task_nodes(service, name, ['42', '43'])

        remaining = await graph.ro_query('MATCH (n:Entity) RETURN n.uuid ORDER BY n.uuid')
        assert [row[0] for row in remaining.result_set] == ['n43', 'other']
        assert stats['deleted'] == 1
        assert [r['success'] for r in await _delete_entity_rows(journal)] == [1]
