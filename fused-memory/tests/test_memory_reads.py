"""MemoryReads: the read queries MemoryService delegates to.

The parity tests call each delegated read through the service and through a
directly built MemoryReads, with the same non-default arguments, over
identically seeded doubles, and require the same answer. Every seeded store
read answers from its own name and the arguments it received, and the
answers of different delegated reads are pairwise distinct. So a delegate
that forwards to the wrong reader method, or drops an argument a seeded
answer depends on, fails. One presence read is past the retention window, so
a dropped ``now`` reads ``missing`` where the reader reads ``expired``.
store_inventory's ``timeout_seconds`` is the one argument no seeded answer
depends on: the doubles answer at once.
search is compared on its results and on the rows two real write journals
record; the tombstone and presence reads over one real ledger and one real
recon journal.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from _fm_helpers import MockEdge
from _journal_rows import comparable_journal_rows
from _memory_reads_fixtures import build_memory_reads, seeded_graphiti, seeded_mem0

from fused_memory.models.reconciliation import (
    ReconciliationRun,
    RunStatus,
    RunType,
    StageId,
    StageReport,
)
from fused_memory.recon_state.journal import ReconciliationJournal
from fused_memory.recon_state.recon_ledger import ReconLedgerRecord, ReconLedgerStore
from fused_memory.recon_state.recon_pool_map import CYCLE_SUMMARY_TTL_DAYS
from fused_memory.reconciliation.mem0_tombstone import record_mem0_deletion_tombstones
from fused_memory.services.memory_reads import SearchResults
from fused_memory.services.planned_episode_registry import PlannedEpisodeRegistry
from fused_memory.services.write_journal import WriteJournal

pytestmark = pytest.mark.medium

_PROJECT = 'proj-a'
_PLANNED_EPISODE = 'ep-planned'
_STAGE = 'task_knowledge_sync'
_TOMBSTONED = 'bff81530-0000-4000-8000-00000000000a'

#: (read, args, kwargs): one call per delegated read, every argument non-default.
_READS: list[tuple[str, tuple, dict[str, Any]]] = [
    ('get_entity', ('Task 1',), {'project_id': _PROJECT, 'edge_limit': 3}),
    ('get_entity', ('auth service',), {'project_id': _PROJECT, 'edge_limit': 3}),
    ('get_edge', ('edge-1', _PROJECT), {}),
    ('get_entity_by_uuid', ('node-1', _PROJECT), {}),
    ('get_memory', ('mem-1', 'mem0', _PROJECT), {}),
    ('get_memory', ('edge-2', 'graphiti', _PROJECT), {}),
    ('get_episodes', (), {'project_id': _PROJECT, 'last_n': 3}),
    ('get_episode_content', ('ep-1', _PROJECT), {}),
    ('get_episode', ('ep-1', _PROJECT), {}),
    ('count_memories_by_metadata', (_PROJECT, {'kind': 'marker', 'task_id': 7}), {}),
    ('get_memories_by_metadata', (_PROJECT, {'kind': 'marker'}), {'limit': 2}),
    ('get_memory_by_id', (_PROJECT, 'mem-1'), {}),
    ('scan_memory_content', (_PROJECT, ['needle']),
     {'filters': {'task_id': 7}, 'exhaustive': True, 'limit': 5}),
    ('scan_episode_toolcall_leaks', (_PROJECT,), {}),
    ('cosine_to_memories', (), {'query': 'q', 'memory_ids': ['m-1', 'm-2'], 'project_id': _PROJECT}),
    ('valid_edges_for_node', ('node-1',), {'project_id': _PROJECT}),
    ('enumerate_valid_edges', (), {'project_id': _PROJECT}),
    ('enumerate_valid_edges_mentioning', ('needle',), {'project_id': _PROJECT}),
    ('find_duplicate_entity_nodes', ('Task 1',), {'project_id': _PROJECT}),
    ('list_memories', (), {'project_id': _PROJECT, 'limit': 4}),
    ('list_graph_indices', (), {'project_id': _PROJECT}),
    ('list_graph_ids', (), {}),
    ('store_inventory', (), {'timeout_seconds': 5.0}),
]


def _case_id(case: tuple[str, tuple, dict[str, Any]]) -> str:
    read, args, kwargs = case
    return '-'.join([read, *(str(a) for a in args if isinstance(a, str))][:3]) + ('-kw' if kwargs else '')


@pytest_asyncio.fixture
async def open_journal(tmp_path):
    """Factory: a real WriteJournal under *tmp_path*/<name>, closed at teardown."""
    opened: list[WriteJournal] = []

    async def _open(name: str) -> WriteJournal:
        journal = WriteJournal(tmp_path / name)
        await journal.initialize()
        opened.append(journal)
        return journal

    yield _open
    for journal in opened:
        await journal.close()


@pytest_asyncio.fixture
async def recon_stores(tmp_path):
    """A real ReconLedgerStore and ReconciliationJournal on one SQLite file, closed at teardown."""
    ledger = ReconLedgerStore(tmp_path / 'reconciliation.db')
    await ledger.initialize()
    journal = ReconciliationJournal(tmp_path)
    await journal.initialize()
    yield ledger, journal
    await ledger.close()
    await journal.close()


class TestDelegatesAnswerAsTheReaderDoes:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('case', _READS, ids=[_case_id(c) for c in _READS])
    async def test_the_delegate_answers_as_the_reader_does(self, mock_config, build_memory_service, case):
        read, args, kwargs = case
        service = build_memory_service(mock_config, graphiti=seeded_graphiti(), mem0=seeded_mem0())
        reads = build_memory_reads(mock_config, graphiti=seeded_graphiti(), mem0=seeded_mem0())

        via_service = await getattr(service, read)(*args, **kwargs)
        via_reader = await getattr(reads, read)(*args, **kwargs)

        assert via_service == via_reader

    @pytest.mark.asyncio
    async def test_the_seeded_answers_are_pairwise_distinct(self, mock_config):
        reads = build_memory_reads(mock_config, graphiti=seeded_graphiti(), mem0=seeded_mem0())

        answers = [await getattr(reads, read)(*args, **kwargs) for read, args, kwargs in _READS]

        clashes = [
            (_case_id(_READS[i]), _case_id(_READS[j]))
            for i in range(len(answers)) for j in range(i + 1, len(answers))
            if answers[i] == answers[j]
        ]
        assert clashes == []


class TestSearchParity:
    @pytest.mark.asyncio
    async def test_search_is_the_readers_search(self, mock_config, build_memory_service, open_journal):
        def graphiti() -> MagicMock:
            double = seeded_graphiti()
            double.search = AsyncMock(return_value=[
                MockEdge(fact='planned fact', uuid='edge-planned', episodes=[_PLANNED_EPISODE]),
                MockEdge(fact='observed fact', uuid='edge-observed', episodes=['ep-observed']),
            ])
            return double

        def mem0() -> MagicMock:
            double = seeded_mem0()
            double.search = AsyncMock(return_value={'results': [{
                'id': 'm-1', 'memory': 'a convention', 'score': 0.8,
                'metadata': {'category': 'procedural_knowledge'},
            }]})
            return double

        registry = MagicMock(spec=PlannedEpisodeRegistry)
        registry.get_planned_uuids = AsyncMock(return_value={_PLANNED_EPISODE})

        async def planned_uuids(group_id: str) -> set[str]:
            return {_PLANNED_EPISODE}

        service_journal = await open_journal('service')
        reader_journal = await open_journal('reader')
        service = build_memory_service(
            mock_config, graphiti=graphiti(), mem0=mem0(),
            write_journal=service_journal, planned_registry=registry,
        )
        reads = build_memory_reads(
            mock_config, graphiti=graphiti(), mem0=mem0(),
            write_journal=reader_journal, planned_uuids=planned_uuids,
        )
        arguments: dict[str, Any] = dict(
            project_id=_PROJECT,
            categories=['decisions_and_rationale', 'procedural_knowledge'],
            stores=['graphiti', 'mem0'],
            limit=4,
            agent_id='agent-a',
            session_id='session-a',
            causation_id='cause-1',
            include_planned=True,
            anchor_topics=False,
        )

        via_service = await service.search('which fact', **arguments)
        via_reader = await reads.search('which fact', **arguments)

        assert list(via_service) == list(via_reader)
        by_id = {r.id: r for r in via_reader}
        assert set(by_id) == {'edge-planned', 'edge-observed', 'm-1'}
        assert by_id['edge-planned'].metadata['planned'] is True
        assert isinstance(via_reader, SearchResults)
        assert (via_service.degraded, via_service.failed_stores) == (False, [])
        assert (via_reader.degraded, via_reader.failed_stores) == (False, [])
        service_rows = await comparable_journal_rows(service_journal, 'search')
        assert len(service_rows[0]) == 1
        assert service_rows == await comparable_journal_rows(reader_journal, 'search')


async def _seed_tombstone(service) -> None:
    written = await record_mem0_deletion_tombstones(
        service,
        _PROJECT,
        [{'id': _TOMBSTONED, 'metadata': {'kind': 'cycle_summary', 'run_id': 'run-victim'}, 'created_at': None}],
        deleter='stage1_cycle_summary_trim',
        deleting_run_id='run-deleter',
    )
    assert written == 1


async def _seed_presence(ledger: ReconLedgerStore, journal: ReconciliationJournal) -> None:
    now = datetime.now(UTC)
    await ledger.upsert(ReconLedgerRecord(
        project_id=_PROJECT,
        record_kind='cycle_summary',
        payload_json=json.dumps({'remediation': True}),
        state='active',
        created_at=now.isoformat(),
        flag_type=_STAGE,
        run_id='run-present',
    ))
    lost_write_run = ReconciliationRun(
        id='run-lost-write',
        project_id=_PROJECT,
        run_type=RunType.full,
        trigger_reason='test',
        started_at=now,
        status=RunStatus.running,
    )
    await journal.start_run(lost_write_run)
    lost_write_run.stage_reports[StageId(_STAGE)] = StageReport(
        stage=StageId.task_knowledge_sync, started_at=now, completed_at=now,
    )
    await journal.update_run_stage_reports(lost_write_run)
    await journal.complete_run('run-lost-write', 'completed')


class TestReconReadsComeFromTheConstructorStores:
    @pytest.mark.asyncio
    async def test_tombstones_and_presence_come_from_the_constructor_ledger(
        self, mock_config, build_memory_service, recon_stores,
    ):
        ledger, journal = recon_stores
        service = build_memory_service(
            mock_config, graphiti=seeded_graphiti(), mem0=seeded_mem0(),
            recon_ledger=ledger, recon_journal=journal,
        )
        reads = build_memory_reads(
            mock_config, graphiti=seeded_graphiti(), mem0=seeded_mem0(),
            recon_ledger=ledger, recon_journal=journal,
        )
        await _seed_tombstone(service)
        await _seed_presence(ledger, journal)
        now = datetime.now(UTC)
        after_retention = now + timedelta(days=CYCLE_SUMMARY_TTL_DAYS + 1)
        presence_reads = (
            ('run-present', now),
            ('run-lost-write', now),
            ('run-never-seen', now),
            ('run-lost-write', after_retention),
        )

        answers = []
        for path in (service, reads):
            resolver = path.id_resolver()
            resolution = await resolver.resolve_prefix(_PROJECT, _TOMBSTONED[:8])
            answers.append({
                'tombstone': await path.get_mem0_deletion_tombstone(_PROJECT, _TOMBSTONED),
                'listing': await path.find_mem0_deletion_tombstones(_PROJECT, _TOMBSTONED[:8]),
                'presence': [
                    await path.get_cycle_summary_presence(_PROJECT, run_id, _STAGE, now=at)
                    for run_id, at in presence_reads
                ],
                'miss_report': await resolver.miss_report(_PROJECT, _TOMBSTONED[:8], resolution),
            })

        assert answers[0] == answers[1]
        reader = answers[1]
        assert reader['tombstone']['deleter'] == 'stage1_cycle_summary_trim'
        assert [t['memory_id'] for t in reader['listing']] == [_TOMBSTONED]
        assert [p['reason'] for p in reader['presence']] == ['present', 'missing', 'run_unknown', 'expired']
        assert [t['memory_id'] for t in reader['miss_report']['mem0_tombstone']] == [_TOMBSTONED]
