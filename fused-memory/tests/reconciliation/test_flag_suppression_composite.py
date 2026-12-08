"""Recon flag suppression over composite task ids (task 9733, S13 β; boundary tests B3/B4).

A ``stage1_flag_suppression`` row and a flag both carry a task_id that may be
composite (``'3105,4223'``).  Suppression drops a flag when any of its
components is suppressed for its flag_type, and records on the row each drop
that left a component uncovered.  Rows are written only through the
operator's public writer, :func:`write_suppression_record`.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio

from fused_memory.models.memory import AddMemoryResponse
from fused_memory.recon_state.recon_ledger import ReconLedgerStore
from fused_memory.reconciliation.flag_dedup import filter_suppressed, write_suppression_record

PROJECT = 'p'


@pytest_asyncio.fixture
async def service(tmp_path):
    ledger = ReconLedgerStore(tmp_path / 'reconciliation.db')
    await ledger.initialize()
    memory_service = AsyncMock()
    memory_service.recon_ledger = ledger
    memory_service.add_memory = AsyncMock(return_value=AddMemoryResponse(memory_ids=['mirror-id']))
    try:
        yield memory_service
    finally:
        await ledger.close()


def _flag(task_id: object, flag_type: str = 'task_memory_mismatch') -> dict[str, Any]:
    return {'task_id': task_id, 'flag_type': flag_type, 'description': f'finding for {task_id!r}'}


async def _kept_task_ids(service: Any, flags: list[dict[str, Any]]) -> list[object]:
    outcome = await filter_suppressed(service, PROJECT, flags, run_id='run-1')
    return [f['task_id'] for f in outcome.kept_flags]


class TestCompositeDrop:
    @pytest.mark.asyncio
    async def test_wildcard_row_drops_every_flag_naming_its_task(self, service):
        await write_suppression_record(service, project_id=PROJECT, task_id=3105)

        kept = await _kept_task_ids(
            service,
            [
                _flag('3105'),
                _flag(3105),
                _flag('3105,4223'),
                _flag('3105, 4223'),
                _flag('4223,3105'),
                _flag('4223'),
                _flag('9999,4223'),
            ],
        )

        assert kept == ['4223', '9999,4223']

    @pytest.mark.asyncio
    async def test_composite_row_drops_the_identical_composite_flag(self, service):
        await write_suppression_record(service, project_id=PROJECT, task_id='3105,4223')

        assert await _kept_task_ids(service, [_flag('3105,4223')]) == []

    @pytest.mark.asyncio
    async def test_scoped_row_drops_a_composite_flag_of_its_family_only(self, service):
        await write_suppression_record(
            service, project_id=PROJECT, task_id=3105, flag_types=['missing_deliverable']
        )
        family_variant = _flag('3105,4223', 'deliverable_missing')
        unrelated = _flag('3105,4223', 'stale_status')

        outcome = await filter_suppressed(
            service, PROJECT, [family_variant, unrelated], run_id='run-1'
        )

        assert outcome.kept_flags == [unrelated]

    @pytest.mark.asyncio
    async def test_flags_without_components_are_kept(self, service):
        await write_suppression_record(service, project_id=PROJECT, task_id=3105)
        componentless: list[object] = [None, '', ',', True, 3105.5]

        assert await _kept_task_ids(service, [_flag(t) for t in componentless]) == componentless
