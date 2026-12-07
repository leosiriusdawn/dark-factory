"""Tests for cleanup_stale_edges maintenance: GraphitiBackend time-range queries and CleanupManager."""
from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from _fm_helpers import extract_params, pydantic_spec
from _graph_access_fake import FakeGraphAccess
from _journal_rows import journal_rows

from fused_memory.backends.graphiti_client import GraphitiBackend
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.maintenance.cleanup_stale_edges import (
    CleanupManager,
    CleanupResult,
    EdgeOutsideWindowError,
    run_cleanup,
)
from fused_memory.services.write_journal import WriteJournal


@pytest_asyncio.fixture
async def journal(tmp_path):
    j = WriteJournal(tmp_path / 'wj_cleanup_stale_edges')
    await j.initialize()
    yield j
    await j.close()


@pytest.fixture
def service_over(build_memory_service, mock_config, journal):
    """callable(backend) -> a real MemoryService over *backend*, journaling to *journal*."""
    def _factory(backend):
        return build_memory_service(mock_config, graphiti=backend, write_journal=journal)

    return _factory

# ---------------------------------------------------------------------------
# step-1: GraphitiBackend.query_edges_by_time_range
# ---------------------------------------------------------------------------

class TestQueryEdgesByTimeRange:
    """GraphitiBackend.query_edges_by_time_range(start, end) returns matching edges."""

    @pytest.mark.asyncio
    async def test_returns_matching_edges(self, mock_config, make_backend, make_graph_mock):
        rows = [
            ['uuid-1', 'Alice is related to Bob', 'is_related', '2026-03-22T17:51:00', '2026-03-22T18:00:00'],
            ['uuid-2', 'Bob knows Carol', 'knows', '2026-03-22T18:00:00', None],
        ]
        graph = make_graph_mock(rows)
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph}))
        result = await backend.query_edges_by_time_range(
            start='2026-03-22T17:50:00',
            end='2026-03-22T18:15:00',
            group_id='test',
        )
        assert len(result) == 2
        assert result[0]['uuid'] == 'uuid-1'
        assert result[0]['fact'] == 'Alice is related to Bob'
        assert result[0]['name'] == 'is_related'
        assert result[0]['valid_at'] == '2026-03-22T17:51:00'
        assert result[0]['invalid_at'] == '2026-03-22T18:00:00'
        assert result[1]['uuid'] == 'uuid-2'

    @pytest.mark.asyncio
    async def test_returns_empty_when_no_matches(self, mock_config, make_backend, make_graph_mock):
        graph = make_graph_mock([])
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph}))
        result = await backend.query_edges_by_time_range(
            start='2026-03-22T17:50:00',
            end='2026-03-22T18:15:00',
            group_id='test',
        )
        assert result == []

    @pytest.mark.asyncio
    async def test_raises_when_not_initialized(self, mock_config):
        backend = GraphitiBackend(mock_config)  # client is None
        with pytest.raises(RuntimeError, match='not initialized'):
            await backend.query_edges_by_time_range(
                start='2026-03-22T17:50:00',
                end='2026-03-22T18:15:00',
                group_id='test',
            )

    @pytest.mark.asyncio
    async def test_passes_time_params_to_query(self, mock_config, make_backend, make_graph_mock):
        graph = make_graph_mock([])
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph}))
        start = '2026-03-22T17:50:00'
        end = '2026-03-22T18:15:00'
        await backend.query_edges_by_time_range(start=start, end=end, group_id='test')
        call_args = graph.ro_query.call_args
        assert call_args is not None
        cypher_params = extract_params(call_args)
        assert cypher_params.get('start') == start
        assert cypher_params.get('end') == end

    @pytest.mark.asyncio
    async def test_uses_ro_query_not_query(self, mock_config, make_backend, make_graph_mock):
        """query_edges_by_time_range uses ro_query (read-only path) and never calls graph.query."""
        graph = make_graph_mock([])
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph}))
        await backend.query_edges_by_time_range(
            start='2026-03-22T17:50:00',
            end='2026-03-22T18:15:00',
            group_id='test',
        )
        graph.ro_query.assert_awaited()
        graph.query.assert_not_awaited()


# ---------------------------------------------------------------------------
# step-3: GraphitiBackend.bulk_remove_edges
# ---------------------------------------------------------------------------

class TestBulkRemoveEdges:
    """GraphitiBackend.bulk_remove_edges(uuids) deletes edges and returns count."""

    @pytest.mark.asyncio
    async def test_deletes_matching_edges(self, mock_config, make_backend):
        # Two calls: pre-count returns [[3]], DELETE returns empty
        pre_count_result = MagicMock()
        pre_count_result.result_set = [[3]]
        delete_result = MagicMock()
        delete_result.result_set = []
        graph_mock = MagicMock()
        graph_mock.query = AsyncMock(side_effect=[pre_count_result, delete_result])
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph_mock}))
        uuids = ['uuid-1', 'uuid-2', 'uuid-3']
        count = await backend.bulk_remove_edges(uuids, group_id='test')
        assert count == 3
        assert graph_mock.query.await_count == 2

    @pytest.mark.asyncio
    async def test_handles_empty_uuid_list(self, mock_config, make_backend, make_graph_mock):
        graph = make_graph_mock([])
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph}))
        count = await backend.bulk_remove_edges([], group_id='test')
        assert count == 0
        # Should not query at all for empty list
        graph.query.assert_not_called()

    @pytest.mark.asyncio
    async def test_raises_when_not_initialized(self, mock_config):
        backend = GraphitiBackend(mock_config)  # client is None
        with pytest.raises(RuntimeError, match='not initialized'):
            await backend.bulk_remove_edges(['uuid-1'], group_id='test')

    @pytest.mark.asyncio
    async def test_passes_uuid_list_to_query(self, mock_config, make_backend):
        # Two calls: pre-count then DELETE
        pre_count_result = MagicMock()
        pre_count_result.result_set = [[2]]
        delete_result = MagicMock()
        delete_result.result_set = []
        graph_mock = MagicMock()
        graph_mock.query = AsyncMock(side_effect=[pre_count_result, delete_result])
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph_mock}))
        uuids = ['uuid-a', 'uuid-b']
        await backend.bulk_remove_edges(uuids, group_id='test')
        # Verify the DELETE call (second call) passes uuids as params
        all_calls = graph_mock.query.call_args_list
        assert len(all_calls) == 2
        delete_call_args = all_calls[1]
        cypher_params = extract_params(delete_call_args)
        assert cypher_params.get('uuids') == uuids

    @pytest.mark.asyncio
    async def test_returns_actual_deletion_count_not_input_length(self, mock_config, make_backend):
        """bulk_remove_edges returns the actual count of matched edges, not len(uuids).

        Pass 3 UUIDs but simulate only 2 existing in FalkorDB via pre-count query.
        The return value must be 2, not 3.
        """

        # Pre-count result: 2 of 3 UUIDs exist as edges
        pre_count_result = MagicMock()
        pre_count_result.result_set = [[2]]

        # DELETE result: empty (no RETURN clause)
        delete_result = MagicMock()
        delete_result.result_set = []

        graph_mock = MagicMock()
        graph_mock.query = AsyncMock(side_effect=[pre_count_result, delete_result])
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph_mock}))

        uuids = ['uuid-1', 'uuid-2', 'uuid-3']
        count = await backend.bulk_remove_edges(uuids, group_id='test')

        # Must return 2 (actual matched count), not 3 (input length)
        assert count == 2
        assert graph_mock.query.await_count == 2


# ---------------------------------------------------------------------------
# step-5: CleanupManager and CleanupResult
# ---------------------------------------------------------------------------

class TestCleanupManager:
    """CleanupManager orchestrates find_stale_edges + bulk_remove_edges."""

    @pytest.mark.asyncio
    async def test_find_stale_edges_delegates_to_backend(self, mock_config, make_backend, service_over):

        backend = make_backend(mock_config)
        backend.query_edges_by_time_range = AsyncMock(return_value=[
            {'uuid': 'u1', 'fact': 'f1', 'name': 'n1', 'valid_at': '2026-03-22T17:51:00', 'invalid_at': None},
        ])
        manager = CleanupManager(backend, group_id='test', memory_service=service_over(backend))
        result = await manager.find_stale_edges(
            start='2026-03-22T17:50:00', end='2026-03-22T18:15:00'
        )
        backend.query_edges_by_time_range.assert_awaited_once_with(
            start='2026-03-22T17:50:00', end='2026-03-22T18:15:00',
            group_id='test',
        )
        assert len(result) == 1
        assert result[0]['uuid'] == 'u1'

    @pytest.mark.asyncio
    async def test_cleanup_queries_and_deletes(self, mock_config, make_backend, service_over):

        edge_details = [
            {'uuid': 'u1', 'fact': 'f1', 'name': 'n1', 'valid_at': '2026-03-22T17:51:00', 'invalid_at': None},
            {'uuid': 'u2', 'fact': 'f2', 'name': 'n2', 'valid_at': '2026-03-22T18:00:00', 'invalid_at': None},
        ]
        backend = make_backend(mock_config)
        backend.query_edges_by_time_range = AsyncMock(return_value=edge_details)
        backend.bulk_remove_edges = AsyncMock(return_value=2)
        manager = CleanupManager(backend, group_id='test', memory_service=service_over(backend))
        result = await manager.cleanup(
            start='2026-03-22T17:50:00', end='2026-03-22T18:15:00'
        )
        assert isinstance(result, CleanupResult)
        assert result.edges_found == 2
        assert result.edges_deleted == 2
        backend.bulk_remove_edges.assert_awaited_once_with(['u1', 'u2'], group_id='test')

    @pytest.mark.asyncio
    async def test_dry_run_queries_but_does_not_delete(self, mock_config, make_backend, service_over):

        edge_details = [
            {'uuid': 'u1', 'fact': 'f1', 'name': 'n1', 'valid_at': '2026-03-22T17:51:00', 'invalid_at': None},
        ]
        backend = make_backend(mock_config)
        backend.query_edges_by_time_range = AsyncMock(return_value=edge_details)
        backend.bulk_remove_edges = AsyncMock(return_value=0)
        manager = CleanupManager(backend, group_id='test', memory_service=service_over(backend))
        result = await manager.cleanup(
            start='2026-03-22T17:50:00', end='2026-03-22T18:15:00', dry_run=True
        )
        assert isinstance(result, CleanupResult)
        assert result.edges_found == 1
        assert result.edges_deleted == 0
        backend.bulk_remove_edges.assert_not_called()

    @pytest.mark.asyncio
    async def test_cleanup_empty_result(self, mock_config, make_backend, service_over):

        backend = make_backend(mock_config)
        backend.query_edges_by_time_range = AsyncMock(return_value=[])
        backend.bulk_remove_edges = AsyncMock(return_value=0)
        manager = CleanupManager(backend, group_id='test', memory_service=service_over(backend))
        result = await manager.cleanup(
            start='2026-03-22T17:50:00', end='2026-03-22T18:15:00'
        )
        assert isinstance(result, CleanupResult)
        assert result.edges_found == 0
        assert result.edges_deleted == 0
        backend.bulk_remove_edges.assert_not_called()


_START = '2026-03-22T17:50:00'
_END = '2026-03-22T18:15:00'


def _edge(edge_uuid: str, valid_at: str | None) -> dict:
    return {'uuid': edge_uuid, 'fact': 'f', 'name': 'n', 'valid_at': valid_at, 'invalid_at': None}


def _manager_over(backend, edges: list[dict], service_over) -> CleanupManager:
    backend.query_edges_by_time_range = AsyncMock(return_value=edges)
    backend.bulk_remove_edges = AsyncMock(return_value=len(edges))
    return CleanupManager(backend, group_id='test', memory_service=service_over(backend))


class TestCleanupRefusesEdgesOutsideTheWindow:
    """Every returned uuid is deleted, so a read that strays outside the window is refused (task 7543)."""

    @pytest.mark.asyncio
    async def test_cleanup_deletes_nothing_when_the_read_returns_an_edge_after_the_window(
        self, mock_config, make_backend, service_over,
    ):
        backend = make_backend(mock_config)
        manager = _manager_over(backend, [
            _edge('u1', '2026-03-22T17:51:00'),
            _edge('u9', '2026-03-22T19:00:00'),
        ], service_over)

        with pytest.raises(EdgeOutsideWindowError) as excinfo:
            await manager.cleanup(start=_START, end=_END)

        backend.bulk_remove_edges.assert_not_awaited()
        message = str(excinfo.value)
        for expected in ('u9', '2026-03-22T19:00:00', _START, _END, 'test'):
            assert expected in message

    @pytest.mark.asyncio
    async def test_dry_run_refuses_too(self, mock_config, make_backend, service_over):
        backend = make_backend(mock_config)
        manager = _manager_over(backend, [
            _edge('u1', '2026-03-22T17:51:00'),
            _edge('u9', '2026-03-22T19:00:00'),
        ], service_over)

        with pytest.raises(EdgeOutsideWindowError):
            await manager.cleanup(start=_START, end=_END, dry_run=True)

    @pytest.mark.parametrize('valid_at', ['2026-03-22T17:49:59', None])
    @pytest.mark.asyncio
    async def test_an_edge_before_start_or_without_valid_at_is_refused(
        self, valid_at, mock_config, make_backend, service_over,
    ):
        backend = make_backend(mock_config)
        manager = _manager_over(backend, [
            _edge('u1', '2026-03-22T17:51:00'),
            _edge('u0', valid_at),
        ], service_over)

        with pytest.raises(EdgeOutsideWindowError):
            await manager.cleanup(start=_START, end=_END)

        backend.bulk_remove_edges.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_edges_on_either_bound_are_deleted(self, mock_config, make_backend, service_over):
        backend = make_backend(mock_config)
        manager = _manager_over(backend, [_edge('u-start', _START), _edge('u-end', _END)], service_over)

        result = await manager.cleanup(start=_START, end=_END)

        backend.bulk_remove_edges.assert_awaited_once_with(['u-start', 'u-end'], group_id='test')
        assert result.edges_deleted == 2


class TestCleanupDeletesThroughTheService:
    """The delete is MemoryService.remove_edges: one journaled row carrying the reason."""

    @pytest.mark.asyncio
    async def test_a_delete_journals_one_remove_edges_row_with_its_reason(
        self, mock_config, make_backend, service_over, journal,
    ):
        backend = make_backend(mock_config)
        manager = _manager_over(
            backend, [_edge('u1', _START), _edge('u2', _END)], service_over,
        )

        result = await manager.cleanup(start=_START, end=_END)

        assert result.edges_deleted == 2
        (row,) = await journal_rows(journal, 'remove_edges')
        assert row['success'] == 1
        assert row['project_id'] == 'test'
        assert row['params'] == {'uuids': ['u1', 'u2'], 'reason': 'cleanup_stale_edges'}

    @pytest.mark.asyncio
    async def test_a_dry_run_journals_nothing(
        self, mock_config, make_backend, service_over, journal,
    ):
        backend = make_backend(mock_config)
        manager = _manager_over(backend, [_edge('u1', _START)], service_over)

        await manager.cleanup(start=_START, end=_END, dry_run=True)

        assert await journal_rows(journal, 'remove_edges') == []
        backend.bulk_remove_edges.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_removed_counts_what_the_graph_actually_removed(
        self, mock_config, make_backend, service_over, journal,
    ):
        backend = make_backend(mock_config)
        manager = _manager_over(backend, [_edge('u1', _START), _edge('u2', _END)], service_over)
        backend.bulk_remove_edges = AsyncMock(return_value=1)

        result = await manager.cleanup(start=_START, end=_END)

        assert result.edges_found == 2
        assert result.edges_deleted == 1


# ---------------------------------------------------------------------------
# step-7: run_cleanup async entrypoint
# ---------------------------------------------------------------------------

class TestRunCleanup:
    """run_cleanup() delegates service lifecycle to maintenance_stores(), runs cleanup.

    Lifecycle behaviour (initialize, close, CONFIG_PATH management) is fully
    covered by TestMaintenanceService in test_maintenance_utils.py.
    """

    @pytest.mark.asyncio
    async def test_calls_cleanup_with_correct_args(self, make_fake_maintenance_stores):
        """run_cleanup() constructs CleanupManager and calls cleanup with correct args."""
        mock_cfg = MagicMock(spec_set=pydantic_spec(FusedMemoryConfig))
        mock_service = AsyncMock()
        mock_result = CleanupResult(edges_found=2, edges_deleted=2)

        fake_stores = make_fake_maintenance_stores(mock_cfg, mock_service)
        with (
            patch(
                'fused_memory.maintenance.cleanup_stale_edges.maintenance_stores',
                side_effect=fake_stores,
            ),
            patch('fused_memory.maintenance.cleanup_stale_edges.CleanupManager') as mock_mgr_cls,
        ):
            mock_mgr = MagicMock()
            mock_mgr.cleanup = AsyncMock(return_value=mock_result)
            mock_mgr_cls.return_value = mock_mgr

            result = await run_cleanup(
                start='2026-03-22T17:50:00',
                end='2026-03-22T18:15:00',
            )

        mock_mgr_cls.assert_called_once_with(
            backend=fake_stores.stores.graphiti, memory_service=mock_service,
        )
        mock_mgr.cleanup.assert_awaited_once_with(
            start='2026-03-22T17:50:00',
            end='2026-03-22T18:15:00',
            dry_run=False,
        )
        assert result == mock_result

    @pytest.mark.asyncio
    async def test_passes_dry_run_flag(self, make_fake_maintenance_stores):
        """run_cleanup(dry_run=True) passes dry_run=True to CleanupManager.cleanup()."""
        mock_cfg = MagicMock(spec_set=pydantic_spec(FusedMemoryConfig))
        mock_service = AsyncMock()
        mock_result = CleanupResult(edges_found=3, edges_deleted=0)

        fake_stores = make_fake_maintenance_stores(mock_cfg, mock_service)
        with (
            patch(
                'fused_memory.maintenance.cleanup_stale_edges.maintenance_stores',
                side_effect=fake_stores,
            ),
            patch('fused_memory.maintenance.cleanup_stale_edges.CleanupManager') as mock_mgr_cls,
        ):
            mock_mgr = MagicMock()
            mock_mgr.cleanup = AsyncMock(return_value=mock_result)
            mock_mgr_cls.return_value = mock_mgr

            await run_cleanup(dry_run=True)

        _, kwargs = mock_mgr.cleanup.call_args
        assert kwargs.get('dry_run') is True


# ---------------------------------------------------------------------------
# step-5: run_cleanup() env-var / close() edge cases
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# step-3: run_cleanup delegates to maintenance_stores
# ---------------------------------------------------------------------------

class TestRunCleanupDelegation:
    """run_cleanup() delegates service lifecycle to maintenance_stores().

    (Replaces TestRunCleanupEdgeCases — lifecycle behaviour is fully covered
    by TestMaintenanceService in test_maintenance_utils.py.)
    """

    @pytest.mark.asyncio
    async def test_delegates_to_maintenance_stores(self, make_fake_maintenance_stores):
        """run_cleanup() calls maintenance_stores(config_path) and uses the yielded graphiti and service."""
        mock_cfg = MagicMock(spec_set=pydantic_spec(FusedMemoryConfig))
        mock_service = AsyncMock()
        mock_result = CleanupResult(edges_found=1, edges_deleted=1)

        fake_stores = make_fake_maintenance_stores(mock_cfg, mock_service)
        with (
            patch(
                'fused_memory.maintenance.cleanup_stale_edges.maintenance_stores',
                side_effect=fake_stores,
            ),
            patch('fused_memory.maintenance.cleanup_stale_edges.CleanupManager') as mock_mgr_cls,
        ):
            mock_mgr = MagicMock()
            mock_mgr.cleanup = AsyncMock(return_value=mock_result)
            mock_mgr_cls.return_value = mock_mgr

            result = await run_cleanup(
                start='2026-03-22T17:50:00',
                end='2026-03-22T18:15:00',
                config_path='/tmp/config.yaml',
            )

        mock_mgr_cls.assert_called_once_with(
            backend=fake_stores.stores.graphiti, memory_service=mock_service,
        )
        assert result is mock_result
