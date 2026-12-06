"""Recon prompt guidance for the memory-level shared-citation guard (task 5151).

Pins WIRING and WIRE IDENTIFIERS only, never prose: SHARED_CITATION_GUARD_BLOCK
is one constant interpolated into exactly the stages that hold
``delete_memory``, and every error_type and argument name it tells an agent
about is one the tool really emits or accepts.

The block is imported LOCALLY in each test, the pattern
``test_recon_report_stage_gated_tool_advertisement.py::TestStageGatedToolBlocksAreWiredNotRePasted``
documents, so its absence fails only the tests that need it.
"""

from __future__ import annotations

import json
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _fused_memory_tool_surface import (
    denied_fused_memory_tool_names,
    fused_memory_tool_names_mentioned,
)

from fused_memory.reconciliation.cli_stage_runner import STAGE1_DISALLOWED, STAGE2_DISALLOWED
from fused_memory.reconciliation.journal import ReconciliationJournal
from fused_memory.reconciliation.prompts.stage1 import STAGE1_SYSTEM_PROMPT
from fused_memory.reconciliation.prompts.stage2 import STAGE2_SYSTEM_PROMPT
from fused_memory.reconciliation.prompts.stage3 import STAGE3_SYSTEM_PROMPT
from fused_memory.server.tools import create_mcp_server

DOOMED = '2531b4d8-1111-4aaa-8bbb-000000000001'
FINDING_ID = '15327e28-aaaa-4bbb-8ccc-000000000031'
KNOWN_PROJECTS = {'dark_factory': '/tmp/root'}


def _journal(*, side_effect: BaseException | None = None) -> MagicMock:
    row = {
        'id': 'run-a',
        'project_id': 'reify',
        'status': 'completed',
        'stage_reports': json.dumps({
            'integrity_check': {
                'stage': 'integrity_check',
                'items_flagged': [{
                    'finding_id': FINDING_ID,
                    'flag_type': 'stale_memory',
                    'suggested_action': f'Delete {DOOMED}',
                    'cited_memories': [{'memory_id': DOOMED, 'store': 'mem0'}],
                }],
            },
        }),
    }
    journal = MagicMock(spec=ReconciliationJournal)
    journal.find_runs_citing_memory = AsyncMock(
        return_value=[row], side_effect=side_effect,
    )
    return journal


async def _refusal_error_type(journal: MagicMock) -> str:
    server = create_mcp_server(
        AsyncMock(), known_projects=KNOWN_PROJECTS, recon_journal=journal,
    )
    result: Any = await server._tool_manager.call_tool(
        'delete_memory',
        {'memory_id': DOOMED, 'store': 'mem0', 'project_id': 'dark_factory'},
    )
    if isinstance(result, list):
        result = json.loads(result[0].text)
    return result['error_type']


class TestSharedCitationGuardBlockIsWired:
    def test_embedded_exactly_once_in_stage1_prompt(self):
        from fused_memory.reconciliation.prompts import SHARED_CITATION_GUARD_BLOCK

        assert STAGE1_SYSTEM_PROMPT.count(SHARED_CITATION_GUARD_BLOCK) == 1

    def test_embedded_exactly_once_in_stage2_prompt(self):
        from fused_memory.reconciliation.prompts import SHARED_CITATION_GUARD_BLOCK

        assert STAGE2_SYSTEM_PROMPT.count(SHARED_CITATION_GUARD_BLOCK) == 1

    def test_absent_from_stage3_prompt(self):
        """Stage 3 is denied every memory write
        (``cli_stage_runner.DISALLOW_MEMORY_WRITES``), so it retires nothing."""
        from fused_memory.reconciliation.prompts import SHARED_CITATION_GUARD_BLOCK

        assert SHARED_CITATION_GUARD_BLOCK not in STAGE3_SYSTEM_PROMPT


class TestSharedCitationGuardBlockNamesWireIdentifiers:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('side_effect', 'expected'),
        [
            (None, 'SharedFindingCitationBlocked'),
            (RuntimeError('database is locked'), 'SharedCitationScanFailed'),
        ],
        ids=['blocked', 'scan-failed'],
    )
    async def test_block_names_each_error_type_the_tool_emits(self, side_effect, expected):
        from fused_memory.reconciliation.prompts import SHARED_CITATION_GUARD_BLOCK

        error_type = await _refusal_error_type(_journal(side_effect=side_effect))

        assert error_type == expected
        assert error_type in SHARED_CITATION_GUARD_BLOCK

    @pytest.mark.asyncio
    async def test_block_remedy_argument_is_accepted_by_both_retiring_tools(self):
        from fused_memory.reconciliation.prompts import SHARED_CITATION_GUARD_BLOCK

        tools = {tool.name: tool for tool in await create_mcp_server(AsyncMock()).list_tools()}

        for name in ('delete_memory', 'consolidate_memories'):
            assert 'motivating_finding_ids' in tools[name].inputSchema['properties'], name
        assert 'motivating_finding_ids' in SHARED_CITATION_GUARD_BLOCK

    def test_block_names_no_tool_either_holding_stage_is_denied(self):
        """Both stages are denied ``consolidate_memories`` (task 5239), so the
        shared block may name ``delete_memory`` only; same rule as
        ``test_stage1_consolidation_guidance.py::TestTheSharedNorm``."""
        from fused_memory.reconciliation.prompts import SHARED_CITATION_GUARD_BLOCK

        named = fused_memory_tool_names_mentioned(SHARED_CITATION_GUARD_BLOCK)
        denied = denied_fused_memory_tool_names(STAGE1_DISALLOWED, STAGE2_DISALLOWED)

        assert 'delete_memory' in named
        assert not named & denied
