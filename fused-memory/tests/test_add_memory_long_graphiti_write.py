"""Reify item 55091 replayed through MemoryService.add_memory (task 12974).

Its Graphiti extraction needed more than the queue's 120 s attempt budget on
every one of 12 attempts, so it dead-lettered while the queue otherwise
drained. Here a Graphiti double needs 1.5x the first-attempt budget on every
call: with an escalating budget the write lands, and without one it
dead-letters naming the budget it overran.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
import pytest_asyncio
from _fm_helpers import mock_memory_backends
from _fm_polling import poll_until

from fused_memory.models.enums import SourceStore

pytestmark = [
    pytest.mark.medium,
    pytest.mark.timing(
        reason='the queue attempt budget versus a Graphiti pipeline slower than it '
        'is the behaviour under test',
    ),
]

_BUDGET_S = 0.2
CONTENT = (
    Path(__file__).parent / 'fixtures' / 'reify_dead_letter_55091_content.txt'
).read_text(encoding='utf-8')


async def _slower_than_the_first_attempt_budget(*args, **kwargs):
    await asyncio.sleep(1.5 * _BUDGET_S)


@pytest_asyncio.fixture
async def make_service(mock_config, build_memory_service):
    """Build, start and finally close a service over a real queue capped at *max_s*."""
    services = []

    async def make(max_s: float):
        queue = mock_config.queue
        queue.write_timeout_seconds = _BUDGET_S
        queue.write_timeout_max_seconds = max_s
        queue.retry_base_seconds = 0.01
        queue.retry_max_delay_seconds = 0.05
        queue.max_attempts = 2
        queue.transient_max_attempts = 4
        queue.workers_per_group = 1
        backends = mock_memory_backends()
        backends['graphiti'].add_episode.side_effect = _slower_than_the_first_attempt_budget
        svc = build_memory_service(mock_config, **backends)
        services.append(svc)
        await svc.initialize()
        await svc.start()
        # Queue commits skip fsync, as test_e2e_durable_queue.py's
        # integrated_service does, so drains are not bounded by disk latency.
        async with svc.durable_queue._require_access().write() as db:
            await db.execute('PRAGMA synchronous=OFF')
        return svc, backends['graphiti']

    yield make

    for svc in services:
        await svc.close()


async def _add_55091(svc):
    return await svc.add_memory(
        content=CONTENT,
        category='decisions_and_rationale',
        project_id='reify',
        agent_id='orchestrator-task-10977',
    )


async def _settled(svc, status: str):
    stats = await svc.durable_queue.get_stats()
    return stats if stats['counts'].get(status) else None


@pytest.mark.asyncio
async def test_the_55091_shaped_memory_lands_when_its_pipeline_outlasts_the_first_attempt_budget(
    make_service,
):
    svc, graphiti = await make_service(max_s=8 * _BUDGET_S)

    response = await _add_55091(svc)
    stats = await poll_until(lambda: _settled(svc, 'completed'), timeout=20.0)

    assert response.stores_queued == [SourceStore.graphiti]
    assert stats['counts'] == {'completed': 1}
    assert graphiti.add_episode.await_count >= 2
    landed = graphiti.add_episode.await_args
    assert landed.kwargs['content'] == CONTENT
    assert landed.kwargs['extraction_category'] is not None


@pytest.mark.asyncio
async def test_without_escalation_the_same_memory_dead_letters_loudly_naming_the_budget(
    make_service,
):
    svc, _ = await make_service(max_s=_BUDGET_S)

    await _add_55091(svc)
    stats = await poll_until(lambda: _settled(svc, 'dead'), timeout=20.0)

    assert stats['counts'] == {'dead': 1}
    [dead] = await svc.durable_queue.get_dead_items()
    assert dead['error'].startswith('AttemptBudgetOverrun: ')
    assert f'{_BUDGET_S}s' in dead['error']
    assert 'add_memory_graphiti' in dead['error']
