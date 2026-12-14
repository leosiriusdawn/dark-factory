"""The get_referent_source_counts MCP tool (task 3674, PRD leaf iota).

Driven against a real journal seeded through ``WriteJournal.log_backend_op``;
the window logic itself is pinned by tests/test_referent_telemetry.py.
"""

from __future__ import annotations

import pytest
import pytest_asyncio

from fused_memory.server.tools import create_mcp_server
from fused_memory.services.write_journal import WriteJournal
from fused_memory.utils.referent_resolution import REFERENT_SOURCES


@pytest_asyncio.fixture
async def journal(tmp_path):
    j = WriteJournal(tmp_path / 'wj')
    await j.initialize()
    yield j
    await j.close()


async def _seed(journal, *, write_op_id, group_id, source):
    await journal.log_backend_op(
        write_op_id=write_op_id, backend='graphiti', operation='add_episode',
        payload={'group_id': group_id, 'referent_source': source, 'referent_count': 0},
    )


async def _call(server, arguments):
    return await server._tool_manager.call_tool('get_referent_source_counts', arguments)


@pytest.fixture
def server_over(mock_config, build_memory_service):
    def _build(journal):
        return create_mcp_server(build_memory_service(mock_config), write_journal=journal)
    return _build


class TestGetReferentSourceCounts:
    @pytest.mark.asyncio
    async def test_the_default_call_returns_the_last_week_per_project(self, journal, server_over):
        await _seed(journal, write_op_id='w1', group_id='dark_factory', source='declared')
        await _seed(journal, write_op_id='w2', group_id='reify', source='none')

        result = await _call(server_over(journal), {})

        assert 'error' not in result, result
        assert result['unit'] == 'writes'
        assert result['sources'] == list(REFERENT_SOURCES)
        projects = {p['project_id']: p for p in result['projects']}
        assert projects['dark_factory']['writes']['declared'] == 1
        assert projects['reify']['writes']['none'] == 1
        assert projects['reify']['none_fraction'] == 1.0

    @pytest.mark.asyncio
    async def test_the_project_id_is_canonicalized(self, journal, server_over):
        await _seed(journal, write_op_id='w1', group_id='dark_factory', source='derived')
        await _seed(journal, write_op_id='w2', group_id='reify', source='none')

        result = await _call(server_over(journal), {'project_id': 'Dark-Factory'})

        assert [p['project_id'] for p in result['projects']] == ['dark_factory']
        assert result['projects'][0]['writes']['derived'] == 1

    @pytest.mark.asyncio
    async def test_a_path_shaped_project_id_is_a_structured_error(self, journal, server_over):
        result = await _call(server_over(journal), {'project_id': '-home-leo-src-x'})

        assert result['error_type'] == 'PathShapedProjectIdError'
        assert 'error' in result

    @pytest.mark.asyncio
    async def test_an_out_of_bounds_window_is_a_structured_error(self, journal, server_over):
        result = await _call(server_over(journal), {'hours': 0})

        assert set(result) >= {'error', 'error_type'}
        assert '744' in result['error']

    @pytest.mark.asyncio
    async def test_no_journal_is_an_error_never_empty_counts(self, server_over):
        result = await _call(server_over(None), {})

        assert result['error_type'] == 'WriteJournalUnavailable'
        assert 'journal' in result['error']
        assert 'projects' not in result
