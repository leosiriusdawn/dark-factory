"""consolidate_memories against the memory-level shared-citation guard (task 5151).

A supersede id a live reconciliation finding still cites cannot be folded:
minting a canonical repoints task metadata, never a finding. So the pre-flight
refuses the WHOLE op before anything is written, and the (3b) per-id re-check
suppresses just the id a citer appeared on after the pre-flight.

Harness: ``test_consolidate_memories_tool.py``'s ``make_service`` (REAL
``Mem0UpdateConfig`` leaves) and ``make_interceptor``, plus a journal fake whose
``find_runs_citing_memory`` is an explicitly declared ``AsyncMock``.
"""

from __future__ import annotations

import json
from collections import Counter
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from test_consolidate_memories_tool import (
    AGENT,
    CONTENT,
    KNOWN_PROJECTS,
    PROJECT_ID,
    RUN_ID,
    S1,
    S2,
    S3,
    SUPERSEDES,
    TOPIC,
    _parse_result,
    _task,
    call_consolidate,
    make_interceptor,
    make_service,
)

from fused_memory.reconciliation.journal import ReconciliationJournal
from fused_memory.server.tools import create_mcp_server


def _citing_row(memory_id: str) -> dict[str, Any]:
    finding = {
        'finding_id': f'f-{memory_id[:4]}',
        'flag_type': 'stale_memory',
        'cited_memories': [{'memory_id': memory_id, 'store': 'mem0'}],
    }
    return {
        'id': f'run-{memory_id[:4]}',
        'project_id': 'reify',
        'status': 'completed',
        'stage_reports': json.dumps(
            {'memory_consolidator': {'stage': 'memory_consolidator', 'items_flagged': [finding]}}
        ),
    }


def _make_journal(
    *, cited=(), late_cited=(), error: BaseException | None = None
) -> MagicMock:
    """*cited* ids are cited on every read; *late_cited* only from their 2nd read."""
    reads: Counter[str] = Counter()

    async def _find(memory_id):
        reads[memory_id] += 1
        if error is not None:
            raise error
        if memory_id in cited or (memory_id in late_cited and reads[memory_id] > 1):
            return [_citing_row(memory_id)]
        return []

    journal = MagicMock(spec=ReconciliationJournal)
    journal.find_runs_citing_memory = AsyncMock(side_effect=_find)
    return journal


async def _consolidate(svc, *, journal, task_interceptor=None):
    server = create_mcp_server(
        svc,
        task_interceptor=task_interceptor,
        known_projects=KNOWN_PROJECTS,
        recon_journal=journal,
    )
    args = {
        'canonical_content': CONTENT,
        'topic': TOPIC,
        'project_id': PROJECT_ID,
        'supersedes': list(SUPERSEDES),
        'run_id': RUN_ID,
        'agent_id': AGENT,
    }
    return _parse_result(await server._tool_manager.call_tool('consolidate_memories', args))


class TestConsolidateSharedCitationGuard:
    @pytest.mark.asyncio
    async def test_finding_cited_supersede_refuses_the_whole_op(self):
        svc = make_service()

        result = await _consolidate(
            svc, journal=_make_journal(cited={S2}), task_interceptor=make_interceptor([]),
        )

        assert result['error_type'] == 'ConsolidationCitationGateRejected'
        assert [(b['error_type'], b['memory_id']) for b in result['blocked']] == [
            ('SharedFindingCitationBlocked', S2),
        ]
        assert [c['finding_id'] for c in result['blocked'][0]['citing_findings']] == ['f-2222']
        svc.add_memory.assert_not_awaited()
        svc.update_memory.assert_not_awaited()
        svc.delete_memory.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_finding_refusal_is_not_deferred_like_a_task_citation(self):
        svc = make_service()
        interceptor = make_interceptor([_task('502', 'pending', {'mem0_canonical_entry': S2})])

        result = await _consolidate(
            svc, journal=_make_journal(cited={S1}), task_interceptor=interceptor,
        )

        assert result['error_type'] == 'ConsolidationCitationGateRejected'
        assert [(b['error_type'], b['memory_id']) for b in result['blocked']] == [
            ('SharedFindingCitationBlocked', S1),
        ]
        svc.add_memory.assert_not_awaited()
        interceptor.update_task.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_late_finding_citer_suppresses_only_its_own_delete(self):
        svc = make_service(gone=[S1, S3])
        interceptor = make_interceptor([
            _task('501', 'pending', {'mem0_canonical_entry': S1}),
            _task('502', 'pending', {'mem0_canonical_entry': S2}),
        ])

        result = await _consolidate(
            svc, journal=_make_journal(late_cited={S2}), task_interceptor=interceptor,
        )

        assert result['status'] == 'partial'
        assert [(f['id'], f['error_type']) for f in result['failed_deletes']] == [
            (S2, 'SharedFindingCitationBlocked'),
        ]
        assert S2 in result['survivors']
        assert result['deleted'] == [S1, S3]
        attempted = [c.kwargs['memory_id'] for c in svc.delete_memory.await_args_list]
        assert attempted == [S1, S3]
        repointed = [c.kwargs['task_id'] for c in interceptor.update_task.await_args_list]
        assert repointed == ['501']

    @pytest.mark.asyncio
    async def test_unreadable_journal_refuses_the_whole_op(self):
        svc = make_service()

        result = await _consolidate(
            svc, journal=_make_journal(error=RuntimeError('database is locked')),
        )

        assert result['error_type'] == 'ConsolidationCitationGateRejected'
        assert [b['error_type'] for b in result['blocked']] == ['SharedCitationScanFailed'] * 3
        assert [b['memory_id'] for b in result['blocked']] == SUPERSEDES
        svc.add_memory.assert_not_awaited()
        svc.update_memory.assert_not_awaited()
        svc.delete_memory.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_unwired_journal_leaves_the_result_unchanged(self):
        wired_off = await _consolidate(make_service(), journal=None)
        baseline = await call_consolidate(make_service(), known_projects=KNOWN_PROJECTS)

        assert wired_off['status'] == 'consolidated'
        assert wired_off == baseline
