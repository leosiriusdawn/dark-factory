"""Tests for delete_memory's memory-level shared-citation guard (task 5151).

esc-3796-1 clause (e): retire a memory only when no other live FINDING cites
it. This is a different level from ``test_delete_memory_citation_guard.py``'s
task-metadata gate, which the ruling says is not the hazard; the two are
wired side by side and each is tested on its own account.

Harness follows ``test_delete_memory_citation_guard.py``, plus a journal fake
whose ``find_runs_citing_memory`` is an explicitly declared ``AsyncMock``.
"""
from __future__ import annotations

import json
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from fused_memory.memory_metadata import ParentHasChildrenError
from fused_memory.reconciliation.journal import ReconciliationJournal
from fused_memory.server.tools import create_mcp_server
from fused_memory.services.memory_service import DescendantScan

DOOMED = '2531b4d8-1111-4aaa-8bbb-000000000001'
SURVIVOR = '9f3ac071-3333-4eee-8fff-000000000003'
CHILD = '7a4e15c2-4444-4bbb-8ccc-000000000004'
GRANDCHILD = 'c0ffee11-5555-4ddd-8eee-000000000005'

RECON_AGENT = 'recon-stage-memory_consolidator'
PROJECT_ROOT = '/tmp/root'
KNOWN_PROJECTS = {'dark_factory': PROJECT_ROOT}

CITER_KEYS = {'run_id', 'project_id', 'run_status', 'stage', 'finding_id', 'flag_type'}


def _parse_result(result):
    if isinstance(result, list):
        content = result[0].text if hasattr(result[0], 'text') else str(result[0])
        return json.loads(content)
    return result


def _task(task_id, status, metadata):
    return {'id': task_id, 'status': status, 'title': f'task {task_id}', 'metadata': metadata}


def _make_service(resolvable=(SURVIVOR,), descendants=(), children=()):
    svc = AsyncMock()
    svc.delete_memory = AsyncMock(
        return_value={'status': 'deleted', 'store': 'mem0', 'id': DOOMED},
    )

    async def _get(project_id, memory_id):
        if memory_id in resolvable:
            return {'id': memory_id, 'content': 'surviving canonical advice', 'metadata': {}}
        return None

    async def _refuse_if_children(memory_id, *, project_id):
        if children:
            raise ParentHasChildrenError(parent_id=memory_id, child_ids=list(children))

    svc.get_memory_by_id = AsyncMock(side_effect=_get)
    svc.list_descendant_ids = AsyncMock(
        return_value=DescendantScan(ids=list(descendants), truncated=False),
    )
    svc.refuse_if_children = AsyncMock(side_effect=_refuse_if_children)
    return svc


def _make_interceptor(tasks):
    interceptor = MagicMock()
    interceptor.get_tasks = AsyncMock(return_value={'tasks': tasks})
    interceptor.update_task = AsyncMock(return_value={'success': True})
    return interceptor


def _finding(memory_id: str, finding_id: str = 'f-1', **extra) -> dict[str, Any]:
    return {
        'finding_id': finding_id,
        'flag_type': 'stale_memory',
        'description': 'a finding',
        'cited_memories': [{'memory_id': memory_id, 'store': 'mem0'}],
        **extra,
    }


def _run_row(
    run_id: str,
    findings: list[dict[str, Any]],
    *,
    project_id: str = 'reify',
    status: str = 'completed',
    stage: str = 'memory_consolidator',
) -> dict[str, Any]:
    return {
        'id': run_id,
        'project_id': project_id,
        'status': status,
        'stage_reports': json.dumps({stage: {'stage': stage, 'items_flagged': findings}}),
    }


def _make_journal(
    rows_by_id: dict[str, list[dict[str, Any]]] | None = None,
    *,
    side_effect: BaseException | None = None,
) -> MagicMock:
    """Journal fake answering ``find_runs_citing_memory`` per queried id."""
    rows_by_id = rows_by_id or {}

    async def _find(memory_id):
        if side_effect is not None:
            raise side_effect
        return rows_by_id.get(memory_id, [])

    journal = MagicMock(spec=ReconciliationJournal)
    journal.find_runs_citing_memory = AsyncMock(side_effect=_find)
    return journal


def _cited(memory_id: str, *runs: tuple[str, str]) -> dict[str, list[dict[str, Any]]]:
    """``memory_id`` cited by one live finding in each ``(run_id, project_id)``."""
    return {
        memory_id: [
            _run_row(run_id, [_finding(memory_id, finding_id=f'{run_id}-f')], project_id=project_id)
            for run_id, project_id in runs
        ]
    }


async def _call_delete(mcp_server, **overrides):
    args = {
        'memory_id': DOOMED,
        'store': 'mem0',
        'project_id': 'dark_factory',
        'agent_id': RECON_AGENT,
    }
    args.update(overrides)
    return _parse_result(
        await mcp_server._tool_manager.call_tool('delete_memory', args),
    )


class TestSharedFindingCitationBlocked:
    """A memory a live finding still cites is not deleted."""

    @pytest.mark.asyncio
    async def test_live_finding_citer_refuses_the_delete(self):
        service = _make_service()
        journal = _make_journal(_cited(DOOMED, ('run-a', 'reify'), ('run-b', 'dark_factory')))
        mcp_server = create_mcp_server(
            service,
            task_interceptor=_make_interceptor([]),
            known_projects=KNOWN_PROJECTS,
            recon_journal=journal,
        )

        result = await _call_delete(mcp_server)

        assert result['error_type'] == 'SharedFindingCitationBlocked'
        service.delete_memory.assert_not_awaited()
        assert result['memory_id'] == DOOMED
        assert result['citing_finding_count'] == 2
        assert result['citing_findings'] == [
            {
                'run_id': 'run-a',
                'project_id': 'reify',
                'run_status': 'completed',
                'stage': 'memory_consolidator',
                'finding_id': 'run-a-f',
                'flag_type': 'stale_memory',
            },
            {
                'run_id': 'run-b',
                'project_id': 'dark_factory',
                'run_status': 'completed',
                'stage': 'memory_consolidator',
                'finding_id': 'run-b-f',
                'flag_type': 'stale_memory',
            },
        ]
        assert all(set(c) == CITER_KEYS for c in result['citing_findings'])

    @pytest.mark.asyncio
    async def test_hint_names_the_override_and_never_a_re_derive(self):
        mcp_server = create_mcp_server(
            _make_service(),
            task_interceptor=_make_interceptor([]),
            known_projects=KNOWN_PROJECTS,
            recon_journal=_make_journal(_cited(DOOMED, ('run-a', 'reify'))),
        )

        result = await _call_delete(mcp_server)

        assert "metadata={'allow_dangling_citations': True}" in result['hint']
        assert 'search(' not in result['hint']

    @pytest.mark.asyncio
    async def test_superseded_finding_citer_does_not_block(self):
        service = _make_service()
        rows = {DOOMED: [_run_row('run-a', [_finding(DOOMED, superseded_by='f-9')])]}
        mcp_server = create_mcp_server(
            service,
            task_interceptor=_make_interceptor([]),
            known_projects=KNOWN_PROJECTS,
            recon_journal=_make_journal(rows),
        )

        result = await _call_delete(mcp_server)

        assert result == {'status': 'deleted', 'store': 'mem0', 'id': DOOMED}
        service.delete_memory.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_refusal_precedes_any_task_repoint(self):
        service = _make_service()
        interceptor = _make_interceptor([
            _task('101', 'pending', {'mem0_canonical_entry': DOOMED}),
        ])
        mcp_server = create_mcp_server(
            service,
            task_interceptor=interceptor,
            known_projects=KNOWN_PROJECTS,
            recon_journal=_make_journal(_cited(DOOMED, ('run-a', 'reify'))),
        )

        result = await _call_delete(mcp_server, replacement_memory_id=SURVIVOR)

        assert result['error_type'] == 'SharedFindingCitationBlocked'
        interceptor.update_task.assert_not_awaited()
        service.delete_memory.assert_not_awaited()


class TestSharedCitationGuardScopingAndFailures:
    """Inert when unwired, mem0-only, fail-closed, and keyed on the record."""

    @pytest.mark.asyncio
    async def test_inert_when_journal_is_not_wired(self):
        service = _make_service()
        mcp_server = create_mcp_server(
            service,
            task_interceptor=_make_interceptor([]),
            known_projects=KNOWN_PROJECTS,
        )

        result = await _call_delete(mcp_server)

        assert result == {'status': 'deleted', 'store': 'mem0', 'id': DOOMED}
        service.delete_memory.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_graphiti_store_never_consults_the_journal(self):
        journal = _make_journal(_cited(DOOMED, ('run-a', 'reify')))
        service = _make_service()
        mcp_server = create_mcp_server(
            service,
            task_interceptor=_make_interceptor([]),
            known_projects=KNOWN_PROJECTS,
            recon_journal=journal,
        )

        await _call_delete(mcp_server, store='graphiti')

        journal.find_runs_citing_memory.assert_not_awaited()
        service.delete_memory.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_unreadable_journal_fails_closed(self):
        service = _make_service()
        mcp_server = create_mcp_server(
            service,
            task_interceptor=_make_interceptor([]),
            known_projects=KNOWN_PROJECTS,
            recon_journal=_make_journal(side_effect=RuntimeError('database is locked')),
        )

        result = await _call_delete(mcp_server)

        assert result['error_type'] == 'SharedCitationScanFailed'
        service.delete_memory.assert_not_awaited()
        assert result['memory_id'] == DOOMED
        assert result['scan_error'] == 'database is locked'
        assert result['scan_error_type'] == 'RuntimeError'
        assert result['hint']

    @pytest.mark.asyncio
    async def test_refusal_is_identical_for_every_caller(self):
        results = []
        for agent_id in (None, 'claude-interactive', RECON_AGENT):
            service = _make_service()
            mcp_server = create_mcp_server(
                service,
                task_interceptor=_make_interceptor([]),
                known_projects=KNOWN_PROJECTS,
                recon_journal=_make_journal(_cited(DOOMED, ('run-a', 'reify'))),
            )
            results.append(await _call_delete(mcp_server, agent_id=agent_id))
            service.delete_memory.assert_not_awaited()

        assert [r['error_type'] for r in results] == ['SharedFindingCitationBlocked'] * 3
        assert results[0] == results[1] == results[2]

    @pytest.mark.asyncio
    async def test_does_not_inherit_the_task_gate_preconditions(self):
        service = _make_service()
        mcp_server = create_mcp_server(
            service,
            task_interceptor=None,
            known_projects=KNOWN_PROJECTS,
            recon_journal=_make_journal(_cited(DOOMED, ('run-a', 'reify'))),
        )

        result = await _call_delete(mcp_server)

        assert result['error_type'] == 'SharedFindingCitationBlocked'
        service.delete_memory.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_uncited_memory_deletes_with_no_new_keys(self):
        service = _make_service()
        journal = _make_journal(_cited(SURVIVOR, ('run-a', 'reify')))
        mcp_server = create_mcp_server(
            service,
            task_interceptor=_make_interceptor([]),
            known_projects=KNOWN_PROJECTS,
            recon_journal=journal,
        )

        result = await _call_delete(mcp_server)

        assert result == {'status': 'deleted', 'store': 'mem0', 'id': DOOMED}
        journal.find_runs_citing_memory.assert_awaited_once_with(DOOMED)
