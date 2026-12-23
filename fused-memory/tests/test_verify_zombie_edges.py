"""Tests for verify_zombie_edges maintenance: run_verify_zombie_edges() delegation tests."""
from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from _fm_helpers import pydantic_spec
from _graph_access_fake import FakeGraphAccess
from _journal_rows import journal_rows
from _maintenance_stores_over import maintenance_stores_over

from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.maintenance.verify_zombie_edges import (
    VerifyResult,
    ZombieEdgeVerifier,
    run_verify_zombie_edges,
)
from fused_memory.services.write_journal import WriteJournal


@pytest_asyncio.fixture
async def journal(tmp_path):
    j = WriteJournal(tmp_path / 'wj_verify_zombie_edges')
    await j.initialize()
    yield j
    await j.close()


def _edge_row(edge_uuid: str) -> list:
    return [edge_uuid, 'fact', 'a', 'b', [], True]


@pytest.fixture
def backend(make_backend, mock_config):
    """A graph backend whose real edge read finds u1 and u2 in group 'test', and not u3."""
    raw = MagicMock()
    raw.ro_query = AsyncMock(return_value=MagicMock(result_set=[_edge_row('u1'), _edge_row('u2')]))
    backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': raw}))
    backend.bulk_remove_edges = AsyncMock(return_value=2)
    return backend


@pytest.fixture
def verifier(build_memory_service, mock_config, backend, journal):
    service = build_memory_service(mock_config, graphiti=backend, write_journal=journal)
    return ZombieEdgeVerifier(maintenance_stores_over(mock_config, service, journal), group_id='test')


class TestZombieEdgeVerifierDeletesThroughTheService:
    """The delete is MemoryService.remove_edges: one journaled row carrying the reason."""

    @pytest.mark.asyncio
    async def test_found_edges_are_removed_with_one_journaled_row(
        self, verifier, backend, journal,
    ):
        result = await verifier.cleanup(['u1', 'u2', 'u3'])

        assert result == VerifyResult(found=['u1', 'u2'], missing=['u3'], deleted=2)
        backend.bulk_remove_edges.assert_awaited_once_with(['u1', 'u2'], group_id='test')
        (row,) = await journal_rows(journal, 'remove_edges')
        assert row['success'] == 1
        assert row['project_id'] == 'test'
        assert row['params'] == {'uuids': ['u1', 'u2'], 'reason': 'verify_zombie_edges'}

    @pytest.mark.asyncio
    async def test_a_dry_run_journals_nothing(self, verifier, backend, journal):
        result = await verifier.cleanup(['u1', 'u2', 'u3'], dry_run=True)

        assert result.deleted == 0
        backend.bulk_remove_edges.assert_not_awaited()
        assert await journal_rows(journal, 'remove_edges') == []

    @pytest.mark.asyncio
    async def test_deleted_counts_what_the_graph_actually_removed(self, verifier, backend):
        backend.bulk_remove_edges = AsyncMock(return_value=1)

        result = await verifier.cleanup(['u1', 'u2'])

        assert result.deleted == 1

# ---------------------------------------------------------------------------
# step-5: run_verify_zombie_edges delegates to maintenance_stores
# ---------------------------------------------------------------------------

class TestRunVerifyZombieEdgesDelegation:
    """run_verify_zombie_edges() delegates service lifecycle to maintenance_stores()."""

    @pytest.mark.asyncio
    async def test_delegates_to_maintenance_stores(self, make_fake_maintenance_stores):
        """run_verify_zombie_edges() calls maintenance_stores(config_path) and uses the yielded graphiti and service."""
        mock_cfg = MagicMock(spec_set=pydantic_spec(FusedMemoryConfig))
        mock_service = AsyncMock()
        mock_result = VerifyResult(found=['u1'], missing=[], deleted=0)

        fake_stores = make_fake_maintenance_stores(mock_cfg, mock_service)
        with (
            patch(
                'fused_memory.maintenance.verify_zombie_edges.maintenance_stores',
                side_effect=fake_stores,
            ),
            patch('fused_memory.maintenance.verify_zombie_edges.ZombieEdgeVerifier') as mock_verifier_cls,
        ):
            mock_verifier = MagicMock()
            mock_verifier.cleanup = AsyncMock(return_value=mock_result)
            mock_verifier_cls.return_value = mock_verifier

            result = await run_verify_zombie_edges(
                uuids=['u1'],
                config_path='/tmp/config.yaml',
            )

        mock_verifier_cls.assert_called_once_with(fake_stores.stores)
        assert result is mock_result
