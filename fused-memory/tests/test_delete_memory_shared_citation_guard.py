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

pytestmark = [pytest.mark.whole_tree_guard]

DOOMED ='2531b4d8-1111-4aaa-8bbb-000000000001'
SURVIVOR = '9f3ac071-3333-4eee-8fff-000000000003'
CHILD = '7a4e15c2-4444-4bbb-8ccc-000000000004'
GRANDCHILD = 'c0ffee11-5555-4ddd-8eee-000000000005'

RECON_AGENT = 'recon-stage-memory_consolidator'
PROJECT_ROOT = '/tmp/root'
KNOWN_PROJECTS = {'dark_factory': PROJECT_ROOT}

CITER_KEYS = {
    'run_id',
    'project_id',
    'run_status',
    'stage',
    'finding_id',
    'flag_type',
    'suggested_action',
}

# A confirmed mem0 delete with nothing cited: the service's answer plus the
# tombstone report every such delete carries (task 4861).
PLAIN_DELETE = {
    'status': 'deleted',
    'store': 'mem0',
    'id': DOOMED,
    'tombstones_written': 1,
    'tombstones_expected': 1,
}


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
                'suggested_action': None,
            },
            {
                'run_id': 'run-b',
                'project_id': 'dark_factory',
                'run_status': 'completed',
                'stage': 'memory_consolidator',
                'finding_id': 'run-b-f',
                'flag_type': 'stale_memory',
                'suggested_action': None,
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

        assert result == PLAIN_DELETE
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

        assert result == PLAIN_DELETE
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

        assert result == PLAIN_DELETE
        journal.find_runs_citing_memory.assert_awaited_once_with(DOOMED)


def _fm_warnings(caplog) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.levelname == 'WARNING' and r.name.startswith('fused_memory')
    ]


OVERRIDE = {'allow_dangling_citations': True}


class TestAllowDanglingFindingCitations:
    """The existing override dangles finding citers knowingly, loudly, once."""

    @staticmethod
    def _server(service, *, tasks=(), journal=None, interceptor=True):
        return create_mcp_server(
            service,
            task_interceptor=_make_interceptor(list(tasks)) if interceptor else None,
            known_projects=KNOWN_PROJECTS,
            recon_journal=journal
            or _make_journal(_cited(DOOMED, ('run-a', 'reify'), ('run-b', 'dark_factory'))),
        )

    @pytest.mark.asyncio
    async def test_override_proceeds_and_reports_to_the_caller(self, caplog):
        service = _make_service()

        with caplog.at_level('WARNING'):
            result = await _call_delete(
                self._server(service), agent_id='claude-interactive', metadata=OVERRIDE,
            )

        service.delete_memory.assert_awaited_once()
        assert result['status'] == 'deleted'
        assert result['dangled_finding_citation_count'] == 2
        assert [c['finding_id'] for c in result['dangled_finding_citations']] == [
            'run-a-f',
            'run-b-f',
        ]
        assert all(set(c) == CITER_KEYS for c in result['dangled_finding_citations'])
        assert 'dangled_citations' not in result
        warnings = _fm_warnings(caplog)
        assert len(warnings) == 1
        for needle in ('claude-interactive', DOOMED, 'run-a-f', 'run-b-f'):
            assert needle in warnings[0]

    @pytest.mark.asyncio
    async def test_task_and_finding_dangles_are_reported_side_by_side(self):
        service = _make_service()
        tasks = [_task('101', 'pending', {'mem0_canonical_entry': DOOMED})]

        result = await _call_delete(self._server(service, tasks=tasks), metadata=OVERRIDE)

        service.delete_memory.assert_awaited_once()
        assert result['dangled_citation_count'] == 1
        assert [c['task_id'] for c in result['dangled_citations']] == ['101']
        assert result['dangled_finding_citation_count'] == 2
        assert len(result['dangled_finding_citations']) == 2

    @pytest.mark.asyncio
    async def test_non_boolean_override_is_ignored_and_named(self):
        service = _make_service()

        result = await _call_delete(
            self._server(service), metadata={'allow_dangling_citations': 'true'},
        )

        assert result['error_type'] == 'SharedFindingCitationBlocked'
        service.delete_memory.assert_not_awaited()
        assert result['ignored_override'] == {
            'allow_dangling_citations': 'true', 'is_remedy': True,
        }
        assert 'literal boolean True' in result['hint']

    @pytest.mark.asyncio
    async def test_override_does_not_unlock_a_failed_scan(self):
        service = _make_service()
        journal = _make_journal(side_effect=RuntimeError('database is locked'))

        result = await _call_delete(self._server(service, journal=journal), metadata=OVERRIDE)

        assert result['error_type'] == 'SharedCitationScanFailed'
        service.delete_memory.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('interceptor', [True, False], ids=['task-gate', 'no-task-gate'])
    async def test_no_warning_or_stats_when_a_later_refusal_wins(self, caplog, interceptor):
        service = _make_service(children=(CHILD,))

        with caplog.at_level('WARNING'):
            result = await _call_delete(
                self._server(service, interceptor=interceptor), metadata=OVERRIDE,
            )

        assert result['error_type'] == 'ParentHasChildrenError'
        service.delete_memory.assert_not_awaited()
        assert 'dangled_finding_citations' not in result
        assert not [w for w in _fm_warnings(caplog) if DOOMED in w and 'dangl' in w]

    @pytest.mark.asyncio
    @pytest.mark.parametrize('metadata', [None, OVERRIDE], ids=['plain', 'override'])
    async def test_a_missing_finding_cited_target_answers_memory_not_found(
        self, caplog, metadata,
    ):
        """The finding refusal offers the override, and the override retries
        into ``MemoryNotFound``; so that is the refusal given, with no dangle
        claimed for a delete that cannot run."""
        service = _make_service()
        service.memory_exists = AsyncMock(return_value=False)
        extra = {} if metadata is None else {'metadata': metadata}

        with caplog.at_level('WARNING'):
            result = await _call_delete(self._server(service), **extra)

        assert result['error_type'] == 'MemoryNotFound'
        assert 'citing_findings' not in result
        assert 'dangled_finding_citations' not in result
        service.delete_memory.assert_not_awaited()
        assert not [w for w in _fm_warnings(caplog) if DOOMED in w and 'dangl' in w]


def _finding_dangle_warnings(caplog) -> list[str]:
    return [w for w in _fm_warnings(caplog) if 'live finding citation' in w]


class TestCascadeSharedCitationPreflight:
    """Every record a cascade destroys clears the guard on its own account."""

    @staticmethod
    def _server(service, *, tasks=(), journal=None, interceptor=True):
        return create_mcp_server(
            service,
            task_interceptor=_make_interceptor(list(tasks)) if interceptor else None,
            known_projects=KNOWN_PROJECTS,
            recon_journal=journal,
        )

    @pytest.mark.asyncio
    async def test_finding_cited_descendant_refuses_the_whole_cascade(self):
        service = _make_service(descendants=[CHILD])
        journal = _make_journal(_cited(CHILD, ('run-a', 'reify')))

        result = await _call_delete(self._server(service, journal=journal), cascade=True)

        assert result['error_type'] == 'CascadeCitationGateRejected'
        service.delete_memory.assert_not_awaited()
        assert [b['memory_id'] for b in result['blocked']] == [CHILD]
        assert result['blocked'][0]['error_type'] == 'SharedFindingCitationBlocked'
        assert [c['finding_id'] for c in result['blocked'][0]['citing_findings']] == ['run-a-f']

    @pytest.mark.asyncio
    async def test_preflight_refusal_repoints_nothing(self):
        service = _make_service(descendants=[CHILD])
        tasks = [_task('101', 'pending', {'mem0_canonical_entry': DOOMED})]
        interceptor = _make_interceptor(tasks)
        mcp_server = create_mcp_server(
            service,
            task_interceptor=interceptor,
            known_projects=KNOWN_PROJECTS,
            recon_journal=_make_journal(_cited(CHILD, ('run-a', 'reify'))),
        )

        result = await _call_delete(
            mcp_server, cascade=True, replacement_memory_id=SURVIVOR,
        )

        assert result['error_type'] == 'CascadeCitationGateRejected'
        interceptor.update_task.assert_not_awaited()
        service.delete_memory.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_clear_set_proceeds(self):
        service = _make_service(descendants=[CHILD, GRANDCHILD])
        journal = _make_journal(_cited(SURVIVOR, ('run-a', 'reify')))

        result = await _call_delete(self._server(service, journal=journal), cascade=True)

        assert result['status'] == 'deleted'
        service.delete_memory.assert_awaited_once()
        assert journal.find_runs_citing_memory.await_count == 3

    @pytest.mark.asyncio
    async def test_finding_gate_alone_still_enumerates_the_cascade(self):
        service = _make_service(descendants=[CHILD])
        journal = _make_journal(_cited(CHILD, ('run-a', 'reify')))

        result = await _call_delete(
            self._server(service, journal=journal, interceptor=False), cascade=True,
        )

        service.list_descendant_ids.assert_awaited_once()
        assert result['error_type'] == 'CascadeCitationGateRejected'
        assert result['blocked'][0]['error_type'] == 'SharedFindingCitationBlocked'
        service.delete_memory.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_no_enumeration_when_both_gates_are_inactive(self):
        service = _make_service(descendants=[CHILD])

        result = await _call_delete(self._server(service, interceptor=False), cascade=True)

        assert result['status'] == 'deleted'
        service.list_descendant_ids.assert_not_awaited()
        service.delete_memory.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_override_reports_finding_dangles_per_record(self, caplog):
        service = _make_service(descendants=[CHILD])
        tasks = [_task('101', 'pending', {'mem0_canonical_entry': CHILD})]
        journal = _make_journal({
            **_cited(CHILD, ('run-a', 'reify')),
            **_cited(DOOMED, ('run-b', 'dark_factory')),
        })

        with caplog.at_level('WARNING'):
            result = await _call_delete(
                self._server(service, tasks=tasks, journal=journal),
                cascade=True,
                metadata=OVERRIDE,
            )

        service.delete_memory.assert_awaited_once()
        dangled = result['cascade_dangled_finding_citations']
        assert set(dangled) == {CHILD, DOOMED}
        assert dangled[CHILD]['dangled_finding_citation_count'] == 1
        assert [c['finding_id'] for c in dangled[CHILD]['dangled_finding_citations']] == ['run-a-f']
        assert [c['finding_id'] for c in dangled[DOOMED]['dangled_finding_citations']] == ['run-b-f']
        assert 'dangled_finding_citations' not in result
        warnings = _finding_dangle_warnings(caplog)
        assert len(warnings) == 2
        assert sum(CHILD in w for w in warnings) == 1
        assert sum(DOOMED in w for w in warnings) == 1
        repoint = result['cascade_citation_repoint']
        assert set(repoint) == {CHILD}
        assert repoint[CHILD]['outcome'] == 'dangled'
        assert 'dangled_finding_citations' not in repoint[CHILD]
