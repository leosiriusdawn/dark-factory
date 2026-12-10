"""Recon flag suppression over composite task ids (task 9733, S13 β; boundary tests B3/B4).

A ``stage1_flag_suppression`` row and a flag both carry a task_id that may be
composite (``'3105,4223'``).  Suppression drops a flag when any of its
components is suppressed for its flag_type, and records on the row each drop
that left a component uncovered.  Rows are written only through the
operator's public writer, :func:`write_suppression_record`.
"""

from __future__ import annotations

import json
import logging
from dataclasses import replace
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio

from fused_memory.models.memory import AddMemoryResponse
from fused_memory.recon_state.recon_ledger import ReconLedgerRecord, ReconLedgerStore
from fused_memory.reconciliation.flag_dedup import (
    EntityStandingSuppressionResult,
    build_suppression_payload,
    filter_suppressed,
    write_suppression_record,
)
from fused_memory.reconciliation.stage1_flag_chain import (
    FlagChainContext,
    run_stage1_flag_chain,
)

PROJECT = 'p'


@pytest_asyncio.fixture
async def service(tmp_path):
    ledger = ReconLedgerStore(tmp_path / 'reconciliation.db')
    await ledger.initialize()
    memory_service = AsyncMock()
    memory_service.recon_ledger = ledger
    memory_service.add_memory = AsyncMock(return_value=AddMemoryResponse(memory_ids=['mirror-id']))
    try:
        yield memory_service
    finally:
        await ledger.close()


def _flag(task_id: object, flag_type: str = 'task_memory_mismatch') -> dict[str, Any]:
    return {'task_id': task_id, 'flag_type': flag_type, 'description': f'finding for {task_id!r}'}


async def _kept_task_ids(service: Any, flags: list[dict[str, Any]]) -> list[object]:
    outcome = await filter_suppressed(service, PROJECT, flags, run_id='run-1')
    return [f['task_id'] for f in outcome.kept_flags]


class TestCompositeDrop:
    @pytest.mark.asyncio
    async def test_wildcard_row_drops_every_flag_naming_its_task(self, service):
        await write_suppression_record(service, project_id=PROJECT, task_id=3105)

        kept = await _kept_task_ids(
            service,
            [
                _flag('3105'),
                _flag(3105),
                _flag('3105,4223'),
                _flag('3105, 4223'),
                _flag('4223,3105'),
                _flag('4223'),
                _flag('9999,4223'),
            ],
        )

        assert kept == ['4223', '9999,4223']

    @pytest.mark.asyncio
    async def test_composite_row_drops_the_identical_composite_flag(self, service):
        await write_suppression_record(service, project_id=PROJECT, task_id='3105,4223')

        assert await _kept_task_ids(service, [_flag('3105,4223')]) == []

    @pytest.mark.asyncio
    async def test_scoped_row_drops_a_composite_flag_of_its_family_only(self, service):
        await write_suppression_record(
            service, project_id=PROJECT, task_id=3105, flag_types=['missing_deliverable']
        )
        family_variant = _flag('3105,4223', 'deliverable_missing')
        unrelated = _flag('3105,4223', 'stale_status')

        outcome = await filter_suppressed(
            service, PROJECT, [family_variant, unrelated], run_id='run-1'
        )

        assert outcome.kept_flags == [unrelated]

    @pytest.mark.asyncio
    async def test_flags_without_components_are_kept(self, service):
        await write_suppression_record(service, project_id=PROJECT, task_id=3105)
        componentless: list[object] = [None, '', ',', True, 3105.5]

        assert await _kept_task_ids(service, [_flag(t) for t in componentless]) == componentless


async def _rows(service: Any) -> dict[tuple[str, str], ReconLedgerRecord]:
    rows = await service.recon_ledger.list_suppressions(PROJECT)
    return {(row.task_id, row.flag_type): row for row in rows}


async def _payload(service: Any, task_id: str, flag_type: str = '') -> dict[str, Any]:
    return json.loads((await _rows(service))[(task_id, flag_type)].payload_json)


class _DelegatingLedger:
    """The real store, with the methods named in *overrides* replaced."""

    def __init__(self, real: ReconLedgerStore, **overrides: Any) -> None:
        self._real = real
        self._overrides = overrides

    def __getattr__(self, name: str) -> Any:
        if name in self._overrides:
            return self._overrides[name]
        return getattr(self._real, name)


class TestPartialHitRecord:
    @pytest.mark.asyncio
    async def test_partial_drops_are_recorded_on_the_row_in_flag_order(self, service):
        await write_suppression_record(service, project_id=PROJECT, task_id=3105)
        before = (await _rows(service))[('3105', '')]

        outcome = await filter_suppressed(
            service,
            PROJECT,
            [_flag('3105,4223'), _flag('3105, 4223'), _flag('4223,3105'), _flag('3105')],
            run_id='run-1',
        )

        after = (await _rows(service))[('3105', '')]
        payload = json.loads(after.payload_json)
        assert payload['partial_hits'] == [
            {'run_id': 'run-1', 'subject': '3105,4223', 'uncovered': ['4223']},
            {'run_id': 'run-1', 'subject': '3105, 4223', 'uncovered': ['4223']},
            {'run_id': 'run-1', 'subject': '4223,3105', 'uncovered': ['4223']},
        ]
        assert payload['partial_hit_count'] == 3
        assert outcome.partial_drops == 3
        assert (payload['kind'], payload['task_id']) == ('stage1_flag_suppression', '3105')
        assert after.state == 'active'
        assert (after.created_at, after.expires_at) == (before.created_at, before.expires_at)

    @pytest.mark.asyncio
    async def test_composite_row_covering_the_flag_records_nothing(self, service):
        await write_suppression_record(service, project_id=PROJECT, task_id='3105,4223')

        outcome = await filter_suppressed(service, PROJECT, [_flag('3105,4223')], run_id='run-1')

        assert 'partial_hits' not in await _payload(service, '3105,4223')
        assert outcome.partial_drops == 0

    @pytest.mark.asyncio
    async def test_rows_jointly_covering_the_flag_record_nothing(self, service):
        await write_suppression_record(service, project_id=PROJECT, task_id=3105)
        await write_suppression_record(service, project_id=PROJECT, task_id=4223)

        outcome = await filter_suppressed(service, PROJECT, [_flag('3105,4223')], run_id='run-1')

        assert 'partial_hits' not in await _payload(service, '3105')
        assert 'partial_hits' not in await _payload(service, '4223')
        assert outcome.partial_drops == 0

    @pytest.mark.asyncio
    async def test_every_matching_row_records_the_hit(self, service):
        await write_suppression_record(
            service, project_id=PROJECT, task_id=3105, flag_types=['missing_deliverable']
        )
        await write_suppression_record(service, project_id=PROJECT, task_id=3105)
        hit = {'run_id': 'run-1', 'subject': '3105,9999', 'uncovered': ['9999']}

        await filter_suppressed(
            service, PROJECT, [_flag('3105,9999', 'missing_deliverable')], run_id='run-1'
        )

        assert (await _payload(service, '3105'))['partial_hits'] == [hit]
        assert (await _payload(service, '3105', 'missing_deliverable'))['partial_hits'] == [hit]

    @pytest.mark.asyncio
    async def test_history_keeps_the_ten_newest_hits(self, service):
        await write_suppression_record(service, project_id=PROJECT, task_id=3105)
        for run_id, count in (('run-1', 5), ('run-2', 4), ('run-3', 3)):
            flags = [_flag(f'3105,{n}') for n in range(count)]
            await filter_suppressed(service, PROJECT, flags, run_id=run_id)

        payload = await _payload(service, '3105')

        assert [(h['run_id'], h['subject']) for h in payload['partial_hits']] == [
            ('run-1', '3105,2'),
            ('run-1', '3105,3'),
            ('run-1', '3105,4'),
            ('run-2', '3105,0'),
            ('run-2', '3105,1'),
            ('run-2', '3105,2'),
            ('run-2', '3105,3'),
            ('run-3', '3105,0'),
            ('run-3', '3105,1'),
            ('run-3', '3105,2'),
        ]
        assert payload['partial_hit_count'] == 12

    @pytest.mark.asyncio
    async def test_a_row_lifted_between_read_and_write_gains_nothing(self, service):
        await write_suppression_record(service, project_id=PROJECT, task_id=3105)
        real = service.recon_ledger

        async def list_then_lift(project_id: str) -> list[ReconLedgerRecord]:
            rows = await real.list_suppressions(project_id)
            await real.mark_addressed(
                project_id,
                'stage1_flag_suppression',
                '3105',
                '',
                '',
                addressed_by='operator',
                addressed_run_id='lift',
            )
            return rows

        service.recon_ledger = _DelegatingLedger(real, list_suppressions=list_then_lift)

        outcome = await filter_suppressed(service, PROJECT, [_flag('3105,4223')], run_id='run-1')

        assert outcome.kept_flags == []
        lifted = (await real.list_by_kind(PROJECT, 'stage1_flag_suppression', 'addressed'))[0]
        assert lifted.state == 'addressed'
        assert 'partial_hits' not in json.loads(lifted.payload_json)

    @pytest.mark.asyncio
    async def test_a_failed_record_write_never_undrops_the_flag(self, service, caplog):
        await write_suppression_record(service, project_id=PROJECT, task_id=3105)

        async def failing_upsert(*_args: object, **_kwargs: object) -> bool:
            raise RuntimeError('disk full')

        service.recon_ledger = _DelegatingLedger(
            service.recon_ledger, upsert_if_state=failing_upsert
        )

        with caplog.at_level(logging.WARNING, logger='fused_memory.reconciliation.flag_dedup'):
            outcome = await filter_suppressed(
                service, PROJECT, [_flag('3105,4223')], run_id='run-1'
            )

        assert outcome.kept_flags == []
        assert outcome.partial_drops == 1
        assert any(
            r.levelno == logging.WARNING and '3105' in r.getMessage() for r in caplog.records
        )

    @pytest.mark.asyncio
    async def test_malformed_history_restarts_from_this_call(self, service):
        await write_suppression_record(service, project_id=PROJECT, task_id=3105)
        row = (await _rows(service))[('3105', '')]
        malformed = {**json.loads(row.payload_json), 'partial_hits': 'x', 'partial_hit_count': True}
        await service.recon_ledger.upsert(
            ReconLedgerRecord(
                project_id=row.project_id,
                record_kind=row.record_kind,
                payload_json=json.dumps(malformed),
                state=row.state,
                created_at=row.created_at,
                task_id=row.task_id,
                flag_type=row.flag_type,
                run_id=row.run_id,
                expires_at=row.expires_at,
            )
        )

        await filter_suppressed(service, PROJECT, [_flag('3105,4223')], run_id='run-1')

        payload = await _payload(service, '3105')
        assert payload['partial_hits'] == [
            {'run_id': 'run-1', 'subject': '3105,4223', 'uncovered': ['4223']}
        ]
        assert payload['partial_hit_count'] == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize('payload_json', ['[]', '7', '{not json'])
    async def test_a_non_object_payload_is_left_byte_identical(
        self, service, caplog, payload_json
    ):
        await write_suppression_record(service, project_id=PROJECT, task_id=3105)
        row = (await _rows(service))[('3105', '')]
        await service.recon_ledger.upsert(replace(row, payload_json=payload_json))

        with caplog.at_level(logging.WARNING, logger='fused_memory.reconciliation.flag_dedup'):
            outcome = await filter_suppressed(
                service, PROJECT, [_flag('3105,4223')], run_id='run-1'
            )

        assert outcome.kept_flags == []
        assert outcome.partial_drops == 1
        assert (await _rows(service))[('3105', '')].payload_json == payload_json
        assert any(
            r.levelno == logging.WARNING and 'task_id=3105' in r.getMessage()
            for r in caplog.records
        )


async def _no_storm_escape(result: EntityStandingSuppressionResult) -> None:
    return None


def _chain_context(service: Any) -> FlagChainContext:
    taskmaster = AsyncMock()
    taskmaster.get_task = AsyncMock(return_value={'id': '3105', 'status': 'in-progress'})
    return FlagChainContext(
        memory_service=service,
        taskmaster=taskmaster,
        escalate_suppression_storm=_no_storm_escape,
        project_id=PROJECT,
        project_root='/tmp/test',
        known_projects={},
        run_id='run-b4',
        events=[],
        active_tasks=None,
    )


class TestStage1FlagChain:
    @pytest.mark.asyncio
    async def test_a_partial_drop_is_published_and_recorded(self, service):
        await write_suppression_record(service, project_id=PROJECT, task_id=3105)
        unrelated = _flag('100')

        outcome = await run_stage1_flag_chain(
            [_flag('3105,4223', 'missing_deliverable'), dict(unrelated)], _chain_context(service)
        )

        assert [f['task_id'] for f in outcome.kept_flags] == ['100']
        assert outcome.stats['stage1_flag_suppression_partial_drops'] == 1
        assert (await _payload(service, '3105'))['partial_hits'] == [
            {'run_id': 'run-b4', 'subject': '3105,4223', 'uncovered': ['4223']}
        ]

    @pytest.mark.asyncio
    async def test_the_partial_drop_stat_is_zero_without_suppression(self, service):
        outcome = await run_stage1_flag_chain([_flag('100')], _chain_context(service))

        assert outcome.stats['stage1_flag_suppression_partial_drops'] == 0


class TestWritePathCoverage:
    @pytest.mark.asyncio
    async def test_a_composite_write_covered_by_its_components_rows_is_skipped(self, service):
        await write_suppression_record(service, project_id=PROJECT, task_id=2405)
        await write_suppression_record(service, project_id=PROJECT, task_id=540)
        service.add_memory.reset_mock()

        result = await write_suppression_record(service, project_id=PROJECT, task_id='2405,540')

        assert sorted(await _rows(service)) == [('2405', ''), ('540', '')]
        service.add_memory.assert_not_called()
        assert result.memory_ids == []

    @pytest.mark.asyncio
    async def test_a_superset_row_covers_a_composite_write(self, service):
        await write_suppression_record(service, project_id=PROJECT, task_id='2405,540,544')

        await write_suppression_record(service, project_id=PROJECT, task_id='2405,540')

        assert sorted(await _rows(service)) == [('2405,540,544', '')]

    @pytest.mark.asyncio
    async def test_scoped_coverage_covers_only_its_family(self, service):
        await write_suppression_record(
            service, project_id=PROJECT, task_id=2405, flag_types=['missing_deliverable']
        )
        await write_suppression_record(service, project_id=PROJECT, task_id=540)

        await write_suppression_record(
            service, project_id=PROJECT, task_id='2405,540', flag_types=['deliverable_missing']
        )
        assert ('2405,540', 'deliverable_missing') not in await _rows(service)

        await write_suppression_record(service, project_id=PROJECT, task_id='2405,540')
        assert [key for key in await _rows(service) if key[0] == '2405,540'] == [('2405,540', '')]

    @pytest.mark.asyncio
    async def test_a_partly_covered_composite_write_lands(self, service):
        await write_suppression_record(service, project_id=PROJECT, task_id=2405)

        await write_suppression_record(service, project_id=PROJECT, task_id='2405,540')

        assert ('2405,540', '') in await _rows(service)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('task_id', 'stored'),
        [('540,540', '540'), (' 2405 , 540 ', '2405,540'), ('007,8', '7,8')],
    )
    async def test_task_ids_are_stored_in_canonical_form(self, service, task_id, stored):
        await write_suppression_record(service, project_id=PROJECT, task_id=task_id)

        assert list(await _rows(service)) == [(stored, '')]


@pytest.mark.parametrize('task_id', [True, 42.0, '-5', '2405,-5', ','])
def test_build_suppression_payload_rejects_a_non_task_id(task_id):
    with pytest.raises(ValueError, match='build_suppression_payload') as raised:
        build_suppression_payload(task_id)

    assert repr(task_id) in str(raised.value)
