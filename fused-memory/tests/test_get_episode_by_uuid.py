"""The get_episode_by_uuid MCP tool over a real MemoryService (task 4119).

A read-only lookup of ONE Graphiti episode by uuid, whatever its age. It is
the pre-read a redaction takes: get_episodes is a recency read and cannot
reach an aged episode, so the reconciliation redaction norm had no way to
copy forward an old episode's current text.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from _graph_access_fake import FakeGraphAccess
from _injected_backends import injected_backends

from fused_memory.backends.graphiti_client import NodeNotFoundError
from fused_memory.server.tools import create_mcp_server
from fused_memory.services.write_journal import WriteJournal
from fused_memory.utils.validation import canonicalize_project_id

EPISODE_UUID = '3f2b8c1e-5d4a-4e7b-9c06-1a2b3c4d5e6f'
PROJECT = 'dark_factory'


def _node(*, group_id: str = PROJECT) -> SimpleNamespace:
    return SimpleNamespace(
        uuid=EPISODE_UUID,
        name='an aged episode',
        content='the current text of the episode',
        created_at=datetime(2026, 3, 1, 14, 30, tzinfo=timezone(timedelta(hours=2))),
        source='text',
        group_id=group_id,
    )


@pytest.fixture
def service(mock_config, build_memory_service):
    svc = build_memory_service(mock_config, graphiti=MagicMock())
    backend = injected_backends(svc).graphiti
    # As the real read answers: its decorator canonicalizes group_id, and a
    # stored node carries the canonical one.
    backend.get_episode_by_uuid = AsyncMock(
        side_effect=lambda uuid, *, group_id: _node(group_id=canonicalize_project_id(group_id)),
    )
    backend.retrieve_episodes = AsyncMock(return_value=[])
    return svc


def _backend_read(svc) -> AsyncMock:
    return injected_backends(svc).graphiti.get_episode_by_uuid


async def _call(
    svc, episode_uuid: str, project_id: str = PROJECT, *, write_journal: WriteJournal | None = None,
) -> dict:
    return await create_mcp_server(svc, write_journal=write_journal)._tool_manager.call_tool(
        'get_episode_by_uuid', {'episode_uuid': episode_uuid, 'project_id': project_id},
    )


async def _redaction_miss(make_backend, config, project_id: str = PROJECT) -> NodeNotFoundError:
    """What redact_episode_content raises for EPISODE_UUID absent from *project_id*'s graph."""
    graph = MagicMock()
    graph.ro_query = AsyncMock(return_value=MagicMock(result_set=[]))
    graph.query = AsyncMock()
    backend = make_backend(
        config, graph_access=FakeGraphAccess({canonicalize_project_id(project_id): graph}),
    )
    with pytest.raises(NodeNotFoundError) as caught:
        await backend.redact_episode_content(EPISODE_UUID, group_id=project_id, new_content='clean')
    return caught.value


async def _miss(make_backend, config, project_id: str = PROJECT) -> dict:
    """The tool's miss reply: redaction's own miss, as get_edge_by_uuid replies with its miss."""
    miss = await _redaction_miss(make_backend, config, project_id)
    return {'error': str(miss), 'error_type': type(miss).__name__}


class TestGetEpisodeByUuid:
    @pytest.mark.asyncio
    async def test_a_hit_replies_with_the_episode_record_whatever_its_age(self, service):
        result = await _call(service, EPISODE_UUID)

        record = {key: result[key] for key in ('uuid', 'name', 'content', 'created_at', 'source', 'group_id')}
        assert record == {
            'uuid': EPISODE_UUID,
            'name': 'an aged episode',
            'content': 'the current text of the episode',
            'created_at': '2026-03-01T12:30:00+00:00',
            'source': 'text',
            'group_id': PROJECT,
        }
        _backend_read(service).assert_awaited_once_with(EPISODE_UUID, group_id=PROJECT)
        injected_backends(service).graphiti.retrieve_episodes.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_the_read_is_scoped_to_the_callers_project(self, service):
        result = await _call(service, EPISODE_UUID, project_id='solar_challenge')

        _backend_read(service).assert_awaited_once_with(EPISODE_UUID, group_id='solar_challenge')
        assert result['group_id'] == 'solar_challenge'

    @pytest.mark.asyncio
    async def test_a_miss_replies_with_the_redaction_miss(self, service, make_backend, mock_config):
        _backend_read(service).side_effect = None
        _backend_read(service).return_value = None

        result = await _call(service, EPISODE_UUID)

        assert result == await _miss(make_backend, mock_config)

    @pytest.mark.asyncio
    async def test_an_episode_of_another_project_is_a_miss(self, service, make_backend, mock_config):
        """redact_episode_content matches uuid AND group_id: the read must not offer what the write cannot reach."""
        _backend_read(service).side_effect = None
        _backend_read(service).return_value = _node(group_id='autopilot_video')

        result = await _call(service, EPISODE_UUID)

        assert result == await _miss(make_backend, mock_config)

    @pytest.mark.asyncio
    async def test_a_backend_timeout_is_an_error_never_a_miss(self, service):
        _backend_read(service).side_effect = TimeoutError('FalkorDB query timed out')

        result = await _call(service, EPISODE_UUID)

        assert result['error_type'] == 'TimeoutError'

    @pytest.mark.asyncio
    @pytest.mark.parametrize('blank', ['', '   '], ids=['empty', 'whitespace'])
    async def test_a_blank_uuid_is_refused_before_any_read(self, service, blank):
        result = await _call(service, blank)

        assert result['error_type'] == 'ValidationError'
        _backend_read(service).assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_backend_failure_is_journalled_as_a_failed_read(self, service, tmp_path):
        """Only failed reads are stored as rows; a successful one is counted (write_journal.py::WriteJournal.log_write_op)."""
        failure = TimeoutError('FalkorDB query timed out')
        _backend_read(service).side_effect = failure
        journal = WriteJournal(tmp_path / 'wj')
        await journal.initialize()
        try:
            await _call(service, EPISODE_UUID, write_journal=journal)
            rows = await journal.get_stored_ops_since('', kind='read')
        finally:
            await journal.close()

        (row,) = [row for row in rows if row['operation'] == 'get_episode_by_uuid']
        assert row['success'] == 0
        assert row['error'] == str(failure)


class TestServiceSeam:
    """MemoryService.get_episode: the scope the tool relies on, without the tool's own canonicalization."""

    @pytest.mark.asyncio
    async def test_a_non_canonical_project_id_reaches_the_canonical_graphs_episode(self, service):
        """The backend canonicalizes its group_id, so the scope check must too, or redact reaches what the read misses."""
        record = await service.get_episode(EPISODE_UUID, 'dark-factory')

        assert (record['uuid'], record['group_id']) == (EPISODE_UUID, 'dark_factory')
        _backend_read(service).assert_awaited_once_with(EPISODE_UUID, group_id='dark_factory')

    @pytest.mark.asyncio
    async def test_a_miss_raises_what_redaction_raises(self, service, make_backend, mock_config):
        _backend_read(service).side_effect = None
        _backend_read(service).return_value = None

        with pytest.raises(NodeNotFoundError) as caught:
            await service.get_episode(EPISODE_UUID, 'dark-factory')

        assert str(caught.value) == str(await _redaction_miss(make_backend, mock_config, 'dark-factory'))
