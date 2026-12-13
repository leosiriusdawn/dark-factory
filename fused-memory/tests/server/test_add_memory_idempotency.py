"""The add_memory tool does not write twice for an identical retry (task 4872).

A client that times out gets no reply while the server keeps writing, so its
retry used to meet its own landed copy: the near-duplicate guard rejected it
(esc-3128-4), or write triage stored it as a sighting child of itself. These
tests drive the tool through ``create_mcp_server`` with a real ``WriteJournal``
on ``tmp_path``.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio

from fused_memory.models.enums import MemoryCategory, SourceStore
from fused_memory.models.memory import AddMemoryResponse
from fused_memory.server.add_memory_replay import AddMemoryReplay
from fused_memory.server.tools import create_mcp_server
from server.add_memory_replay_harness import ONE_HOUR, open_journal, patient_replay
from server.write_triage_harness import (
    T_HIGH,
    configure_reject_guard_config,
    configure_triage_config,
    search_candidate,
)

_PROJECT_ID = 'dark_factory'
_AGENT_ID = 'claude-task-4872'
_OBSERVATION = 'The replayed add_memory acks its first write rather than writing again.'
_PROCEDURE = (
    'Re-issue a timed-out add_memory with identical arguments: the server answers '
    'it from the first write instead of storing a second copy.'
)


def _landed(category: MemoryCategory = MemoryCategory.procedural_knowledge) -> AddMemoryResponse:
    return AddMemoryResponse(
        memory_ids=['m-1'], stores_written=[SourceStore.mem0], category=category,
    )


@pytest_asyncio.fixture
async def journal(tmp_path):
    async with open_journal(tmp_path / 'idempotency_wj') as j:
        yield j


class GatedMem0:
    """Mem0 at the backend seam: ``add`` waits on ``gate``; points serve a payload-filter scroll."""

    def __init__(self) -> None:
        self.points: dict[str, dict[str, Any]] = {}
        self.adds = 0
        self.entered = asyncio.Event()
        self.gate = asyncio.Event()

    async def add(self, content: str, scope: Any, metadata: dict[str, Any] | None = None) -> dict:
        self.adds += 1
        self.entered.set()
        await self.gate.wait()
        memory_id = str(uuid.uuid4())
        self.points[memory_id] = {
            **(metadata or {}),
            'project_id': scope.project_id,
            'data': content,
            'created_at': datetime.now(UTC).isoformat(),
        }
        return {'results': [{'id': memory_id, 'memory': content, 'event': 'ADD'}]}

    async def scroll_by_metadata(
        self, scope: Any, filters: dict[str, Any], limit: int = 1000, *, with_vectors: bool = False,
    ) -> list[dict[str, Any]]:
        rows = [
            {'id': memory_id, 'created_at': payload['created_at'], 'metadata': dict(payload)}
            for memory_id, payload in self.points.items()
            if payload['project_id'] == scope.project_id
            and all(payload.get(key) == value for key, value in filters.items())
        ]
        return rows[:limit]


async def _add_memory(server, content: str, category: str, *, agent_id: str = _AGENT_ID) -> dict:
    return await server._tool_manager.call_tool(
        'add_memory',
        {
            'content': content,
            'category': category,
            'agent_id': agent_id,
            'project_id': _PROJECT_ID,
            'metadata': {'source': 'test'},
        },
    )


async def _stored_observations(server) -> list[dict]:
    result = await server._tool_manager.call_tool(
        'get_memories_by_metadata',
        {'project_id': _PROJECT_ID, 'filters': {'category': 'observations_and_summaries'}},
    )
    return result['memories']


def _server(service, journal):
    return create_mcp_server(
        service, write_journal=journal, add_memory_replay=patient_replay(journal),
    )


@pytest.fixture
def real_service_server(mock_config, build_memory_service, journal):
    mem0 = GatedMem0()
    service = build_memory_service(mock_config, mem0=mem0, write_journal=journal)
    replay = patient_replay(journal)
    server = create_mcp_server(service, write_journal=journal, add_memory_replay=replay)
    return server, mem0, replay


class TestTheCallerGivesUpMidWrite:
    @pytest.mark.asyncio
    async def test_the_retry_returns_the_one_stored_record(self, real_service_server):
        server, mem0, replay = real_service_server

        first = asyncio.create_task(_add_memory(server, _OBSERVATION, 'observations_and_summaries'))
        await mem0.entered.wait()
        first.cancel()
        mem0.gate.set()
        await replay.wait_idle()
        retry = await _add_memory(server, _OBSERVATION, 'observations_and_summaries')

        stored = await _stored_observations(server)
        assert first.cancelled()
        assert [record['id'] for record in stored] == retry['memory_ids']
        assert len(stored) == 1
        assert retry['write_outcome'] == 'replayed'
        assert mem0.adds == 1

    @pytest.mark.asyncio
    async def test_a_retry_while_the_write_is_in_flight_joins_it(self, real_service_server):
        server, mem0, _replay = real_service_server

        first = asyncio.create_task(_add_memory(server, _OBSERVATION, 'observations_and_summaries'))
        await mem0.entered.wait()
        second = asyncio.create_task(_add_memory(server, _OBSERVATION, 'observations_and_summaries'))
        mem0.gate.set()
        first_ack, second_ack = await asyncio.gather(first, second)

        stored = await _stored_observations(server)
        assert len(stored) == 1
        assert first_ack['memory_ids'] == second_ack['memory_ids'] == [stored[0]['id']]
        assert second_ack['replay_source'] == 'in_flight'
        assert mem0.adds == 1


def _guarded_service(search_results: list) -> AsyncMock:
    service = AsyncMock()
    service.add_memory.return_value = _landed()
    configure_reject_guard_config(service, near_dup_guard_enabled=True, near_dup_threshold=0.90)
    service.search.side_effect = search_results
    return service


class TestTheRetryNeverMeetsItsOwnCopy:
    @pytest.mark.asyncio
    async def test_the_near_duplicate_guard_does_not_reject_the_retry(self, journal):
        started = datetime.now(UTC) - timedelta(seconds=1)
        service = _guarded_service([[], [search_candidate(id_='m-1', score=0.99, content=_PROCEDURE)]])
        server = _server(service, journal)

        await _add_memory(server, _PROCEDURE, 'procedural_knowledge')
        retry = await _add_memory(server, _PROCEDURE, 'procedural_knowledge')

        assert retry.get('error_type') != 'ProceduralKnowledgeNearDuplicateWriteRejected'
        assert retry['write_outcome'] == 'replayed'
        assert retry['memory_ids'] == ['m-1']
        service.add_memory.assert_awaited_once()
        service.search.assert_awaited_once()
        assert await journal.get_rejected_writes(since=started) == []

    @pytest.mark.asyncio
    async def test_write_triage_does_not_store_the_retry_as_a_sighting(self, journal):
        service = AsyncMock()
        service.add_memory.return_value = _landed()
        configure_triage_config(service, enabled=True)
        service.search.side_effect = [
            [],
            [search_candidate(id_='m-1', score=T_HIGH + 0.05, content=_PROCEDURE)],
        ]
        server = _server(service, journal)

        await _add_memory(server, _PROCEDURE, 'procedural_knowledge')
        retry = await _add_memory(server, _PROCEDURE, 'procedural_knowledge')

        assert retry['write_outcome'] == 'replayed'
        assert retry.get('routed') != 'restated'
        service.add_memory.assert_awaited_once()


class TestWhatIsWrittenAgain:
    @pytest.mark.asyncio
    async def test_a_rejected_write_is_not_replayed(self, journal):
        started = datetime.now(UTC) - timedelta(seconds=1)
        duplicate = search_candidate(id_='m-0', score=0.99, content=_PROCEDURE)
        service = _guarded_service([[duplicate], [duplicate]])
        server = _server(service, journal)

        first = await _add_memory(server, _PROCEDURE, 'procedural_knowledge')
        second = await _add_memory(server, _PROCEDURE, 'procedural_knowledge')

        assert first['error_type'] == second['error_type'] == (
            'ProceduralKnowledgeNearDuplicateWriteRejected'
        )
        assert service.search.await_count == 2
        service.add_memory.assert_not_awaited()
        assert len(await journal.get_rejected_writes(since=started)) == 2

    @pytest.mark.asyncio
    async def test_another_agent_writing_the_same_content_writes_again(self, journal):
        service = AsyncMock()
        service.add_memory.return_value = _landed(MemoryCategory.observations_and_summaries)
        configure_reject_guard_config(service, near_dup_guard_enabled=False, near_dup_threshold=0.90)
        server = _server(service, journal)

        first = await _add_memory(server, _OBSERVATION, 'observations_and_summaries')
        second = await _add_memory(
            server, _OBSERVATION, 'observations_and_summaries', agent_id='claude-task-4873',
        )

        assert service.add_memory.await_count == 2
        assert 'write_outcome' not in first
        assert 'write_outcome' not in second

    @pytest.mark.asyncio
    async def test_a_write_that_reached_no_store_is_written_again(self, journal):
        service = AsyncMock()
        service.add_memory.return_value = AddMemoryResponse(
            category=MemoryCategory.observations_and_summaries,
            store_errors={SourceStore.mem0: 'qdrant unreachable'},
        )
        configure_reject_guard_config(service, near_dup_guard_enabled=False, near_dup_threshold=0.90)
        server = _server(service, journal)

        first = await _add_memory(server, _OBSERVATION, 'observations_and_summaries')
        second = await _add_memory(server, _OBSERVATION, 'observations_and_summaries')

        assert service.add_memory.await_count == 2
        assert first['memory_ids'] == second['memory_ids'] == []
        assert 'write_outcome' not in second


class TestAnUnresolvedWrite:
    @pytest.mark.asyncio
    async def test_a_write_past_the_deadline_is_reported_and_its_retry_replayed(self, journal):
        entered, gate = asyncio.Event(), asyncio.Event()

        async def slow_write(**_kwargs: Any) -> AddMemoryResponse:
            entered.set()
            await gate.wait()
            return AddMemoryResponse(memory_ids=['m-slow'], stores_written=[SourceStore.mem0])

        service = AsyncMock()
        configure_reject_guard_config(service, near_dup_guard_enabled=False, near_dup_threshold=0.90)
        service.add_memory.side_effect = slow_write
        impatient_replay = AddMemoryReplay(journal, window=ONE_HOUR, deadline_seconds=0)
        impatient = create_mcp_server(
            service, write_journal=journal, add_memory_replay=impatient_replay,
        )

        unresolved = await _add_memory(impatient, _OBSERVATION, 'observations_and_summaries')
        await entered.wait()
        gate.set()
        await impatient_replay.wait_idle()
        # A zero deadline expires before any journal read can answer, so the
        # retry reaches a server over the same journal whose deadline it beats.
        patient = _server(service, journal)
        retry = await _add_memory(patient, _OBSERVATION, 'observations_and_summaries')

        assert unresolved['write_outcome'] == 'unresolved'
        assert unresolved['write_key']
        assert 'error' not in unresolved
        assert retry['write_outcome'] == 'replayed'
        assert retry['memory_ids'] == ['m-slow']
        service.add_memory.assert_awaited_once()
