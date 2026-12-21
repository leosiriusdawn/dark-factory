"""B7: every recon gate agrees on who a recon stage is (S14 μ).

Contract: ``plans/review-all-s14-shared-leaves-prd.md`` boundary row B7 and
invariant I5. The two recon-stage spellings, ``recon-stage-<stage>`` and
``reconciliation-stage-<stage>``, are one caller kind
(``shared.agent_identity.AgentKind.RECON_STAGE``) to every gate. These tests
drive the real MCP tools over the five B7 inputs and assert that each gate
refuses (or admits) exactly the two recon spellings.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from fused_memory.server.tools import create_mcp_server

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
