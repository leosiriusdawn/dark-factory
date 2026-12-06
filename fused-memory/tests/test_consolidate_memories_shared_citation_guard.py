"""consolidate_memories against the memory-level shared-citation guard (task 5151).

A supersede id a live reconciliation finding still cites cannot be folded:
minting a canonical repoints task metadata, never a finding. So the pre-flight
refuses the WHOLE op before anything is written, and the (3b) per-id re-check
suppresses just the id a citer appeared on after the pre-flight.

Harness: ``test_consolidate_memories_tool.py``'s public ``make_service`` (REAL
``Mem0UpdateConfig`` leaves) and ``make_interceptor``, ``_citation_gate_harness``'s
``task_record``, plus a journal fake whose corpus reads are explicitly
declared ``AsyncMock``s.
"""

from __future__ import annotations

import json
from collections import Counter
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _citation_gate_harness import task_record
from _fastmcp_tool_result import tool_result_dict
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

    return _journal_reading_per_id(_find)


def _journal_reading_per_id(find) -> MagicMock:
    """A journal whose batched read is *find* applied to each id, each run once.

    So a batched read counts as one read of every id it names, exactly as the
    per-id read does.
    """

    async def _find_any(memory_ids):
        rows = {row['id']: row for memory_id in memory_ids for row in await find(memory_id)}
        return list(rows.values())

    journal = MagicMock(spec=ReconciliationJournal)
    journal.find_runs_citing_memory = AsyncMock(side_effect=find)
    journal.find_runs_citing_any = AsyncMock(side_effect=_find_any)
    return journal


_OMITTED: Any = object()


async def _consolidate(
    svc,
    *,
    journal,
    task_interceptor=None,
    supersedes=SUPERSEDES,
    retain=None,
    motivating_finding_ids=_OMITTED,
):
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
        'supersedes': list(supersedes),
        'run_id': RUN_ID,
        'agent_id': AGENT,
    }
    if retain is not None:
        args['retain'] = list(retain)
    if motivating_finding_ids is not _OMITTED:
        args['motivating_finding_ids'] = motivating_finding_ids
    return tool_result_dict(await server._tool_manager.call_tool('consolidate_memories', args))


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
    async def test_preflight_reads_the_corpus_once_and_3b_rereads_per_id(self):
        svc = make_service()
        journal = _make_journal()

        result = await _consolidate(svc, journal=journal, task_interceptor=make_interceptor([]))

        assert result['status'] == 'consolidated'
        journal.find_runs_citing_any.assert_awaited_once_with(SUPERSEDES)
        assert [call.args[0] for call in journal.find_runs_citing_memory.await_args_list] == (
            SUPERSEDES
        )

    @pytest.mark.asyncio
    async def test_finding_refusal_is_not_deferred_like_a_task_citation(self):
        svc = make_service()
        interceptor = make_interceptor([task_record('502', 'pending', {'mem0_canonical_entry': S2})])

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
            task_record('501', 'pending', {'mem0_canonical_entry': S1}),
            task_record('502', 'pending', {'mem0_canonical_entry': S2}),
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


F_MOTIVATING = 'f4e9a7ca-aaaa-4bbb-8ccc-000000000021'
G_OTHER = '6b1d2e3f-dddd-4eee-8fff-000000000022'


def _motivating_finding(memory_id: str, keep: str) -> dict[str, Any]:
    return {
        'finding_id': F_MOTIVATING,
        'flag_type': 'memory_duplicate',
        'description': f'{memory_id} duplicates {keep}',
        'suggested_action': f'Delete {memory_id} as a duplicate. Keep {keep}.',
        'cited_memories': [{'memory_id': memory_id, 'store': 'mem0'}],
    }


def _other_finding(memory_id: str) -> dict[str, Any]:
    return {
        'finding_id': G_OTHER,
        'flag_type': 'contradiction',
        'description': f'{memory_id} is evidence for a contradiction',
        'suggested_action': 'Resolve the contradiction',
        'cited_memories': [{'memory_id': memory_id, 'store': 'mem0'}],
    }


def _row(run_id: str, project_id: str, stage: str, finding: dict[str, Any]) -> dict[str, Any]:
    return {
        'id': run_id,
        'project_id': project_id,
        'status': 'completed',
        'stage_reports': json.dumps({stage: {'stage': stage, 'items_flagged': [finding]}}),
    }


def _motivating_row(memory_id: str, keep: str = S1) -> dict[str, Any]:
    return _row('run-n', PROJECT_ID, 'task_knowledge_sync', _motivating_finding(memory_id, keep))


def _other_row(memory_id: str) -> dict[str, Any]:
    return _row('run-m', 'reify', 'integrity_check', _other_finding(memory_id))


def _phased_journal(
    *,
    preflight: dict[str, list[dict[str, Any]]] | None = None,
    late: dict[str, list[dict[str, Any]]] | None = None,
) -> MagicMock:
    """Answer an id's FIRST read from *preflight* and every later one from *late*.

    An id absent from *late* keeps its *preflight* answer on later reads.
    """
    preflight = preflight or {}
    late = late or {}
    reads: Counter[str] = Counter()

    async def _find(memory_id):
        reads[memory_id] += 1
        if reads[memory_id] > 1 and memory_id in late:
            return late[memory_id]
        return preflight.get(memory_id, [])

    return _journal_reading_per_id(_find)


def _finding_ids(citers: list[dict[str, Any]]) -> list[str | None]:
    return [c['finding_id'] for c in citers]


class TestConsolidateMotivatingFindingIds:
    """A fold names the finding it carries out; only OTHER findings block it."""

    @pytest.mark.asyncio
    async def test_naming_the_duplicate_finding_folds_its_own_target(self):
        svc = make_service()
        rows = [_motivating_row(S2, keep=S1)]
        journal = _phased_journal(preflight={S2: rows})

        result = await _consolidate(
            svc,
            journal=journal,
            supersedes=[S2],
            retain=[S1],
            motivating_finding_ids=[F_MOTIVATING],
        )

        assert 'error_type' not in result
        assert result['deleted'] == [S2]
        assert result['motivating_finding_citations'] == {
            S2: [
                {
                    'run_id': 'run-n',
                    'project_id': PROJECT_ID,
                    'run_status': 'completed',
                    'stage': 'task_knowledge_sync',
                    'finding_id': F_MOTIVATING,
                    'flag_type': 'memory_duplicate',
                    'suggested_action': f'Delete {S2} as a duplicate. Keep {S1}.',
                }
            ]
        }

    @pytest.mark.asyncio
    async def test_without_the_name_the_whole_op_refuses_and_says_how(self):
        svc = make_service()
        journal = _phased_journal(preflight={S2: [_motivating_row(S2)]})

        result = await _consolidate(svc, journal=journal, supersedes=[S2], retain=[S1])

        assert result['error_type'] == 'ConsolidationCitationGateRejected'
        (entry,) = result['blocked']
        assert entry['error_type'] == 'SharedFindingCitationBlocked'
        assert _finding_ids(entry['citing_findings']) == [F_MOTIVATING]
        assert entry['citing_findings'][0]['suggested_action'] == (
            f'Delete {S2} as a duplicate. Keep {S1}.'
        )
        assert 'motivating_finding_ids' in result['hint']
        svc.add_memory.assert_not_awaited()
        svc.update_memory.assert_not_awaited()
        svc.delete_memory.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_an_unnamed_other_citer_refuses_the_whole_op(self):
        svc = make_service()
        journal = _phased_journal(preflight={S2: [_motivating_row(S2), _other_row(S2)]})

        result = await _consolidate(
            svc, journal=journal, motivating_finding_ids=[F_MOTIVATING],
        )

        assert result['error_type'] == 'ConsolidationCitationGateRejected'
        (entry,) = result['blocked']
        assert entry['memory_id'] == S2
        assert _finding_ids(entry['citing_findings']) == [G_OTHER]
        assert _finding_ids(entry['motivating_findings']) == [F_MOTIVATING]
        svc.add_memory.assert_not_awaited()
        svc.update_memory.assert_not_awaited()
        svc.delete_memory.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_late_named_citer_still_folds_and_is_reported(self):
        svc = make_service()
        journal = _phased_journal(late={S2: [_motivating_row(S2)]})

        result = await _consolidate(
            svc, journal=journal, motivating_finding_ids=[F_MOTIVATING],
        )

        assert result['status'] == 'consolidated'
        assert result['deleted'] == SUPERSEDES
        assert set(result['motivating_finding_citations']) == {S2}
        assert _finding_ids(result['motivating_finding_citations'][S2]) == [F_MOTIVATING]

    @pytest.mark.asyncio
    async def test_late_other_citer_suppresses_its_id_and_reports_no_exemption(self):
        svc = make_service(gone=[S1, S3])
        journal = _phased_journal(
            late={
                S1: [_motivating_row(S1)],
                S2: [_motivating_row(S2), _other_row(S2)],
            },
        )

        result = await _consolidate(
            svc, journal=journal, motivating_finding_ids=[F_MOTIVATING],
        )

        assert result['status'] == 'partial'
        assert [(f['id'], f['error_type']) for f in result['failed_deletes']] == [
            (S2, 'SharedFindingCitationBlocked'),
        ]
        assert S2 in result['survivors']
        assert result['deleted'] == [S1, S3]
        assert set(result['motivating_finding_citations']) == {S1}

    @pytest.mark.asyncio
    async def test_exemption_is_reported_only_for_ids_actually_deleted(self):
        svc = make_service(gone=[S1, S3], delete_errors={S2: RuntimeError('qdrant timeout')})
        journal = _phased_journal(
            preflight={S1: [_motivating_row(S1)], S2: [_motivating_row(S2)]},
        )

        result = await _consolidate(
            svc, journal=journal, motivating_finding_ids=[F_MOTIVATING],
        )

        assert S2 not in result['deleted']
        assert set(result['motivating_finding_citations']) == {S1}

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'value',
        [F_MOTIVATING, [42], ['f4e9a7ca']],
        ids=['bare-string', 'int', 'truncated'],
    )
    async def test_malformed_names_refuse_before_any_read_or_write(self, value):
        svc = make_service()
        journal = _phased_journal(preflight={S2: [_motivating_row(S2)]})

        result = await _consolidate(svc, journal=journal, motivating_finding_ids=value)

        assert result['error_type'] == 'ValidationError'
        assert 'motivating_finding_ids' in result['error']
        journal.find_runs_citing_memory.assert_not_awaited()
        journal.find_runs_citing_any.assert_not_awaited()
        svc.add_memory.assert_not_awaited()
        svc.update_memory.assert_not_awaited()
        svc.delete_memory.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'names', [_OMITTED, None, [], [F_MOTIVATING]], ids=['omitted', 'none', 'empty', 'unmatched'],
    )
    async def test_results_without_an_exemption_are_unchanged(self, names):
        given = await _consolidate(
            make_service(), journal=_phased_journal(), motivating_finding_ids=names,
        )
        baseline = await call_consolidate(make_service(), known_projects=KNOWN_PROJECTS)

        assert 'motivating_finding_citations' not in given
        assert given == baseline
