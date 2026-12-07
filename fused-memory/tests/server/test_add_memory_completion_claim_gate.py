"""The completion-claim gate wired into the `add_memory` tool (task 4715).

`test_completion_claim_gate_ingestion.py` pins the same gate on `add_episode`;
this pins that `add_memory` runs it too: a contradicted or unconfirmable claim
naming concrete work is INGESTED and TAGGED (never rejected), the tag reaches
the service at both of the tool's call sites, the flag is echoed on the
response, and one operator escalation is filed per ref, only once the service
has accepted the write.

The emitter is NOT monkeypatched. Every server registers `dark_factory` at
`tmp_path`, so the real `emit_unverified_claim_escalation` files into
`tmp_path/data/escalations` and each assertion about escalations reads the
queue through its own API.

The plumbing tests carry a claim about a ticket the registry stub says does not
exist. A claim about a task is not judged at all (task 12460);
`TestTaskClaimsAreNotJudged` pins that through the tool, over a real task store
and a real git repository.
"""

from __future__ import annotations

import logging
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
from _distinct_git_repo import init_distinct_git_repo
from _task_facts_rows import task_facts_rows
from _task_facts_store import TaskFactsStore
from escalation.queue import EscalationQueue  # type: ignore[import-untyped]

from fused_memory.memory_metadata import MemoryMetadataValidationError, MetadataViolation
from fused_memory.server.tools import create_mcp_server
from server.pre_write_reads import reads_before
from server.task_facts_harness import served, task_facts_store_fixture

# The shared write-triage harness (tests/server/write_triage_harness.py),
# imported rather than re-derived: reaching add_memory's C1 fallback call site
# needs triage enabled with a calibrated candidate.
from server.write_triage_harness import (
    configure_pass_through_add_memory,
    configure_triage_config,
    search_candidate,
)

_PROJECT_ID = 'dark_factory'
_TICKET_ID ='tkt_0RRRC5AASJ9Z630VP4PCN9H376'
_CLAIM_CONTENT = f'the follow-up was filed as ticket {_TICKET_ID}'
_NO_SUCH_TICKET = f'no ticket {_TICKET_ID} exists in the registry'
_NO_CLAIM_CONTENT = 'renamed the helper for clarity'
# A well-formed sha that no throwaway repo will contain.
_ABSENT_SHA = 'deadbee' + 'f' * 33

store = task_facts_store_fixture(_PROJECT_ID)


def _mock_service(**config_overrides) -> AsyncMock:
    mock_service = AsyncMock()
    configure_pass_through_add_memory(mock_service)
    configure_triage_config(
        mock_service,
        **{'enabled': False, 'near_dup_guard_enabled': False, **config_overrides},
    )
    return mock_service


def _server(mock_service, root: Path, *, ticket_row: dict | None = None):
    task_interceptor = MagicMock()
    task_interceptor.get_task_facts = AsyncMock(return_value=task_facts_rows({}))
    task_interceptor.get_ticket_row = AsyncMock(return_value=ticket_row)
    server = create_mcp_server(
        mock_service,
        task_interceptor=task_interceptor,
        known_projects={_PROJECT_ID: str(root)},
    )
    return server, task_interceptor


async def _call(server, **overrides) -> dict:
    args = {
        'content': _CLAIM_CONTENT,
        'category': 'decisions_and_rationale',
        'agent_id': 'claude-interactive',
        'project_id': _PROJECT_ID,
    }
    args.update(overrides)
    return await server._tool_manager.call_tool('add_memory', args)


def _pending_escalations(root: Path) -> list:
    queue_dir = root / 'data' / 'escalations'
    if not queue_dir.exists():
        return []
    return EscalationQueue(queue_dir).get_pending()


def _gate_warnings(caplog) -> list[str]:
    return [
        r.getMessage() for r in caplog.records
        if r.getMessage().startswith('completion_claim_gate.unverified')
    ]


class TestContradictedClaimsAreTagged:

    @pytest.mark.asyncio
    async def test_contradicted_claim_on_a_graph_write_is_ingested_and_tagged(self, tmp_path):
        mock_service = _mock_service()
        server, _ = _server(mock_service, tmp_path)

        result = await _call(server)

        assert 'error' not in result, f'the gate must tag, never reject: {result!r}'
        mock_service.add_memory.assert_awaited_once()
        assert mock_service.add_memory.call_args.kwargs.get('unverified_claim') is True
        flag = result.get('unverified_claim')
        assert isinstance(flag, dict), f'no structured flag on the response: {result!r}'
        assert flag.get('tag') == 'unverified_claim'
        claims = flag.get('claims')
        assert isinstance(claims, list) and len(claims) == 1, f'{flag!r}'
        entry = claims[0]
        assert entry.get('ref') == _TICKET_ID, f'{entry!r}'
        assert entry.get('subject') == 'ticket', f'{entry!r}'
        assert entry.get('status') == 'mismatch', f'{entry!r}'
        assert entry.get('observed') == _NO_SUCH_TICKET, f'{entry!r}'

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'category', ['decisions_and_rationale', 'procedural_knowledge', None],
    )
    async def test_gate_is_category_independent(self, tmp_path, category):
        mock_service = _mock_service()
        server, _ = _server(mock_service, tmp_path)

        result = await _call(server, category=category)

        assert 'error' not in result, f'category={category!r}: {result!r}'
        assert mock_service.add_memory.call_args.kwargs.get('unverified_claim') is True, (
            f'category={category!r} was not tagged'
        )
        assert result.get('unverified_claim', {}).get('claims'), (
            f'category={category!r}: no flag on the response: {result!r}'
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'agent_id',
        [
            'recon-stage-task_knowledge_sync',
            'claude-task-5422-implementer',
            'claude-interactive',
            None,
        ],
    )
    async def test_gate_is_not_recon_stage_scoped(self, tmp_path, agent_id):
        mock_service = _mock_service()
        server, _ = _server(mock_service, tmp_path)

        result = await _call(server, agent_id=agent_id)

        assert 'error' not in result, f'agent_id={agent_id!r} was rejected: {result!r}'
        mock_service.add_memory.assert_awaited_once()
        assert mock_service.add_memory.call_args.kwargs.get('unverified_claim') is True, (
            f'agent_id={agent_id!r} was not tagged'
        )
        assert result.get('unverified_claim', {}).get('claims'), (
            f'agent_id={agent_id!r}: no flag on the response: {result!r}'
        )


class TestInertPaths:

    @pytest.mark.asyncio
    async def test_no_claim_write_is_untouched(self, tmp_path):
        mock_service = _mock_service()
        server, task_interceptor = _server(mock_service, tmp_path)

        result = await _call(server, content=_NO_CLAIM_CONTENT)

        task_interceptor.get_task_facts.assert_not_awaited()
        task_interceptor.get_ticket_row.assert_not_awaited()
        assert 'unverified_claim' not in mock_service.add_memory.call_args.kwargs
        assert 'unverified_claim' not in result
        assert _pending_escalations(tmp_path) == []

    @pytest.mark.asyncio
    async def test_verified_claim_is_inert(self, tmp_path):
        mock_service = _mock_service()
        server, _ = _server(
            mock_service, tmp_path,
            ticket_row={'ticket_id': _TICKET_ID, 'project_id': _PROJECT_ID, 'status': 'resolved'},
        )

        result = await _call(server)

        assert 'unverified_claim' not in mock_service.add_memory.call_args.kwargs
        assert 'unverified_claim' not in result
        assert _pending_escalations(tmp_path) == []


class TestOperatorEscalation:

    @pytest.mark.asyncio
    async def test_tagged_write_files_one_operator_escalation(self, tmp_path):
        mock_service = _mock_service()
        server, _ = _server(mock_service, tmp_path)

        result = await _call(server)

        pending = _pending_escalations(tmp_path)
        assert len(pending) == 1, f'{pending!r}'
        esc = pending[0]
        assert esc.category == 'unverified_completion_claim'
        assert esc.task_id == f'unverified-claim-{_TICKET_ID}'
        assert result['unverified_claim'].get('escalation_id') == esc.id

        await _call(server)

        assert [e.id for e in _pending_escalations(tmp_path)] == [esc.id], (
            'a repeated claim about the same ref must fold onto the open escalation'
        )


class TestGateOrdering:

    @pytest.mark.asyncio
    async def test_a_rejected_write_consults_no_authority_and_files_nothing(self, tmp_path):
        mock_service = _mock_service(near_dup_guard_enabled=True)
        mock_service.search.return_value = [search_candidate('m1', 0.97, content=_CLAIM_CONTENT)]
        server, task_interceptor = _server(mock_service, tmp_path)

        result = await _call(server, category='procedural_knowledge')

        assert result.get('error_type') == 'ProceduralKnowledgeNearDuplicateWriteRejected', (
            f'{result!r}'
        )
        mock_service.add_memory.assert_not_awaited()
        task_interceptor.get_task_facts.assert_not_awaited()
        task_interceptor.get_ticket_row.assert_not_awaited()
        assert _pending_escalations(tmp_path) == []

    @pytest.mark.asyncio
    async def test_a_service_level_metadata_reject_reports_nothing(self, tmp_path, caplog):
        # What MemoryService.add_memory raises under memory_metadata.enforce
        # when a violation is fatal; the claim was checked, the write never landed.
        mock_service = _mock_service()
        mock_service.add_memory.side_effect = MemoryMetadataValidationError([
            MetadataViolation(
                key='topic', code='invalid_topic_slug',
                message='topic is malformed', fatal=True,
            ),
        ])
        server, _ = _server(mock_service, tmp_path)

        with caplog.at_level(logging.DEBUG):
            result = await _call(server)

        assert result.get('error_type') == 'MemoryMetadataValidationError', f'{result!r}'
        assert mock_service.add_memory.call_args.kwargs.get('unverified_claim') is True
        assert _pending_escalations(tmp_path) == [], (
            'an escalation saying the write was ingested was filed for a write '
            'the service rejected'
        )
        assert _gate_warnings(caplog) == [], (
            f'the INGESTED-and-tagged line was logged for a rejected write: '
            f'{_gate_warnings(caplog)!r}'
        )


class TestBothServiceCallSitesCarryTheTag:

    @pytest.mark.asyncio
    async def test_write_triage_fallback_retry_carries_the_tag(self, tmp_path):
        mock_service = _mock_service(enabled=True)
        mem_result = MagicMock()
        mem_result.model_dump.return_value = {'id': 'fallback-id'}
        mock_service.add_memory.side_effect = [
            RuntimeError('parent_id rejected by the write seam'),
            mem_result,
        ]
        mock_service.search.return_value = [search_candidate('m1', 0.97, content=_CLAIM_CONTENT)]
        server, _ = _server(mock_service, tmp_path)

        result = await _call(server, category='procedural_knowledge')

        assert 'error' not in result, f'the write was blocked: {result!r}'
        assert mock_service.add_memory.await_count == 2, (
            f'expected attach then fallback: {mock_service.add_memory.await_args_list!r}'
        )
        for label, call in zip(
            ('attach', 'fallback'), mock_service.add_memory.await_args_list, strict=True,
        ):
            assert call.kwargs.get('unverified_claim') is True, (
                f'the {label} call dropped the tag: {call.kwargs!r}'
            )
        assert result.get('unverified_claim', {}).get('claims'), f'{result!r}'


@pytest.mark.medium
class TestTaskClaimsAreNotJudged:
    """B16 and B17 of plans/fused-recall-relations-and-routes-prd.md (C8).

    A claim about a task is stored as written, and the reply's task_facts
    reports the task's live status. The same sentence naming an absent commit
    is still tagged and escalated, and so is that commit claim when it shares
    the write with a task claim.
    """

    @staticmethod
    def _service() -> AsyncMock:
        service = AsyncMock()
        configure_pass_through_add_memory(service, dump={'memory_ids': ['mem-1'], 'message': 'stored'})
        configure_triage_config(service, enabled=False, near_dup_guard_enabled=False)
        return service

    @pytest.mark.asyncio
    async def test_b16_a_claim_about_a_pending_task_is_not_judged(
        self, store: TaskFactsStore, caplog,
    ):
        init_distinct_git_repo(Path(store.root))
        task_id = await store.add('Fix the flake')
        service = self._service()
        server, interceptor = served(store, service)
        gate_reads = reads_before(service.add_memory, interceptor.get_task_facts)

        with caplog.at_level(logging.DEBUG):
            reply = await _call(server, content=f"task {task_id}'s fix has been applied")

        assert 'error' not in reply, f'{reply!r}'
        service.add_memory.assert_awaited_once()
        assert 'unverified_claim' not in service.add_memory.call_args.kwargs
        assert 'unverified_claim' not in reply, f'{reply!r}'
        assert gate_reads == [], f'the gate read task facts for a task claim: {gate_reads!r}'
        assert _pending_escalations(Path(store.root)) == []
        assert _gate_warnings(caplog) == [], f'{_gate_warnings(caplog)!r}'
        facts = {entry['ref']: entry for entry in reply['task_facts']['tasks']}
        entry = facts[f'{_PROJECT_ID}:{task_id}']
        assert (entry['lookup'], entry['status']) == ('found', 'pending'), entry

    @pytest.mark.asyncio
    async def test_b17_a_claim_about_an_absent_commit_is_tagged_and_escalated(
        self, store: TaskFactsStore,
    ):
        init_distinct_git_repo(Path(store.root))
        service = self._service()
        server, _ = served(store, service)

        reply = await _call(server, content=f"commit {_ABSENT_SHA}'s fix has been applied")

        assert 'error' not in reply, f'{reply!r}'
        assert service.add_memory.call_args.kwargs.get('unverified_claim') is True
        [entry] = reply['unverified_claim']['claims']
        assert (entry['subject'], entry['ref'], entry['status']) == (
            'commit', _ABSENT_SHA, 'mismatch',
        ), entry
        assert _ABSENT_SHA in entry['observed'], entry
        [esc] = _pending_escalations(Path(store.root))
        assert esc.task_id == f'unverified-claim-{_ABSENT_SHA}'

    @pytest.mark.asyncio
    async def test_a_task_claim_beside_an_absent_commit_claim_leaves_the_commit_judged(
        self, store: TaskFactsStore,
    ):
        init_distinct_git_repo(Path(store.root))
        task_id = await store.add('Fix the flake')
        service = self._service()
        server, _ = served(store, service)

        reply = await _call(
            server,
            content=(
                f"task {task_id}'s fix has been applied. "
                f'the fix landed in commit {_ABSENT_SHA}'
            ),
        )

        assert 'error' not in reply, f'{reply!r}'
        assert service.add_memory.call_args.kwargs.get('unverified_claim') is True
        [entry] = reply['unverified_claim']['claims']
        assert (entry['subject'], entry['ref'], entry['status']) == (
            'commit', _ABSENT_SHA, 'mismatch',
        ), entry
        [esc] = _pending_escalations(Path(store.root))
        assert esc.task_id == f'unverified-claim-{_ABSENT_SHA}'
