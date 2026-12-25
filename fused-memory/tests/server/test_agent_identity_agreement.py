"""B7: every recon gate agrees on who a recon stage is (S14 μ).

Contract: ``plans/review-all-s14-shared-leaves-prd.md`` boundary row B7 and
invariant I5. The two recon-stage spellings, ``recon-stage-<stage>`` and
``reconciliation-stage-<stage>``, are one caller kind
(``shared.agent_identity.AgentKind.RECON_STAGE``) to every gate. These tests
drive the real MCP tools over the five B7 inputs and assert that each gate
refuses (or admits) exactly the two recon spellings.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _hermetic_task_stack import HermeticTaskStack, hermetic_task_stack
from shared.task_transitions import ActorClass

from fused_memory.server.tools import create_mcp_server

# The recon write policy's live-workflow probe reads git for a recon caller.
pytestmark = pytest.mark.medium

_PROJECT_ID = 'dark_factory'

# A was-X-now-Y temporal fact: the shape the recon mixed-framing gate refuses.
_MIXED_FRAMING_CONTENT = (
    'LedgerService.post_entry previously wrote rows to the legacy ledger table; '
    'it now writes them to the partitioned ledger_entries table'
)

_RECON_SPELLINGS = ('recon-stage-2', 'reconciliation-stage-2')
_B7_INPUTS: tuple[str | None, ...] = (
    'recon-stage-2',
    'reconciliation-stage-2',
    'orchestrator-deterministic-x',
    'claude-task-9',
    None,
)


def _with_agent(arguments: dict[str, Any], agent_id: str | None) -> dict[str, Any]:
    if agent_id is not None:
        arguments = {**arguments, 'agent_id': agent_id}
    return arguments


def _memory_service() -> AsyncMock:
    service = AsyncMock()
    stored = MagicMock()
    stored.model_dump.return_value = {'id': 'stored'}
    service.add_memory.return_value = stored
    service.add_system_record.return_value = stored
    service.add_episode.return_value = stored
    return service


class TestMemoryToolAgreement:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('agent_id', _B7_INPUTS)
    async def test_add_memory_mixed_framing_refused_for_recon_spellings_only(self, agent_id):
        server = create_mcp_server(_memory_service())
        result = await server._tool_manager.call_tool(
            'add_memory',
            _with_agent(
                {
                    'content': _MIXED_FRAMING_CONTENT,
                    'category': 'temporal_facts',
                    'project_id': _PROJECT_ID,
                },
                agent_id,
            ),
        )
        refused = isinstance(result, dict) and result.get('error_type') == 'ReconMixedFramingWriteRejected'
        assert refused is (agent_id in _RECON_SPELLINGS), result

    @pytest.mark.asyncio
    @pytest.mark.parametrize('agent_id', _B7_INPUTS)
    async def test_add_system_record_admits_recon_spellings_only(self, agent_id):
        server = create_mcp_server(_memory_service())
        result = await server._tool_manager.call_tool(
            'add_system_record',
            _with_agent(
                {
                    'content': 'cycle summary: 3 entries consolidated',
                    'category': 'observations_and_summaries',
                    'project_id': _PROJECT_ID,
                },
                agent_id,
            ),
        )
        refused = isinstance(result, dict) and result.get('error_type') == 'DedupExemptNotPermitted'
        assert refused is (agent_id not in _RECON_SPELLINGS), result


    @pytest.mark.asyncio
    @pytest.mark.parametrize('agent_id', _B7_INPUTS)
    async def test_add_episode_mixed_framing_refused_for_recon_spellings_only(self, agent_id):
        server = create_mcp_server(_memory_service())
        result = await server._tool_manager.call_tool(
            'add_episode',
            _with_agent({'content': _MIXED_FRAMING_CONTENT, 'project_id': _PROJECT_ID}, agent_id),
        )
        refused = isinstance(result, dict) and result.get('error_type') == 'ReconMixedFramingWriteRejected'
        assert refused is (agent_id in _RECON_SPELLINGS), result

    @pytest.mark.asyncio
    @pytest.mark.parametrize('agent_id', _B7_INPUTS)
    async def test_write_journal_source_is_full_recon_for_recon_spellings_only(self, agent_id):
        # The source a write tool hands the service is what the write journal
        # records the op under; the stats verifier and recon replay read it.
        service = _memory_service()
        server = create_mcp_server(service)
        await server._tool_manager.call_tool(
            'add_episode',
            _with_agent(
                {'content': 'cycle summary: 3 entries consolidated', 'project_id': _PROJECT_ID},
                agent_id,
            ),
        )
        service.add_episode.assert_awaited_once()
        source = service.add_episode.await_args.kwargs['_source']
        assert source == ('full_recon' if agent_id in _RECON_SPELLINGS else 'mcp_tool')


async def _task_in(stack: HermeticTaskStack, status: str) -> str:
    task_id = await stack.file_task('B7 agreement probe')
    if status != 'pending':
        await stack.backend.set_task_status(task_id, status, stack.root, actor=ActorClass.HUMAN)
    return task_id


class TestTaskToolAgreement:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('agent_id', _B7_INPUTS)
    async def test_operational_close_refused_for_recon_spellings_only(self, tmp_path: Path, agent_id):
        async with hermetic_task_stack(tmp_path) as stack:
            task_id = await _task_in(stack, 'pending')
            result = await stack.call(
                'set_task_status',
                _with_agent(
                    {
                        'id': task_id,
                        'project_root': stack.root,
                        'status': 'done',
                        'done_provenance': {
                            'kind': 'operational-verified',
                            'escalation_id': 'esc-1',
                            'note': 'n',
                        },
                    },
                    agent_id,
                ),
            )
        refused = result.get('error') == 'done_provenance_invalid' and 'recon-stage caller' in str(
            result.get('reason', '')
        )
        assert refused is (agent_id in _RECON_SPELLINGS), result

    @pytest.mark.asyncio
    @pytest.mark.parametrize('agent_id', _B7_INPUTS)
    async def test_in_progress_exit_refused_for_recon_spellings_only(self, tmp_path: Path, agent_id):
        async with hermetic_task_stack(tmp_path) as stack:
            task_id = await _task_in(stack, 'in-progress')
            result = await stack.call(
                'set_task_status',
                _with_agent({'id': task_id, 'project_root': stack.root, 'status': 'pending'}, agent_id),
            )
            task = await stack.call('get_task', {'id': task_id, 'project_root': stack.root})
        refused = result.get('error') == 'illegal_transition'
        assert refused is (agent_id in _RECON_SPELLINGS), result
        if refused:
            assert task['status'] == 'in-progress', task

    @pytest.mark.asyncio
    @pytest.mark.parametrize('agent_id', _B7_INPUTS)
    async def test_terminal_update_refused_for_recon_spellings_only(self, tmp_path: Path, agent_id):
        async with hermetic_task_stack(tmp_path) as stack:
            task_id = await _task_in(stack, 'done')
            result = await stack.call(
                'update_task',
                _with_agent(
                    {'id': task_id, 'project_root': stack.root, 'metadata': {'probe_note': 'b7'}, 'metadata_mode': 'merge'},
                    agent_id,
                ),
            )
        refused = result.get('error_type') == 'ReconTerminalWriteRejected'
        assert refused is (agent_id in _RECON_SPELLINGS), result
