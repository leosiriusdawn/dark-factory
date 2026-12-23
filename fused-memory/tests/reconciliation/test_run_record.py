"""The typed reconciliation run record: RunError, the StageId-keyed stage map,
and the journal as the only decoder of a legacy stored row."""

from __future__ import annotations

import contextlib
import json
import sqlite3
from datetime import UTC, datetime
from typing import Any

import pytest
from _fm_helpers import FakeMemoryLookup, build_journal_with_closed_run
from _stored_run_rows import write_stored_stage_reports
from pydantic import ValidationError

from fused_memory.models.reconciliation import (
    ReconciliationRun,
    RunError,
    RunStatus,
    RunType,
    StageAgentOutcome,
    StageId,
    StageReport,
)
from fused_memory.recon_state.journal import ReconciliationJournal
from fused_memory.reconciliation import citation_repair

STARTED = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)
PROJECT = 'proj'
RUN_ID = 'run-legacy-1'
DANGLING = 'beacf7fc-b76a-4c0b-876d-f4cf6d906d42'
SUCCESSOR = '746b4ab9-ca3c-418b-982a-32b85bfcf94b'

FINDING: dict[str, Any] = {
    'finding_id': 'f-1', 'description': 'a finding', 'severity': 'medium',
}

# A live-shaped ``_error`` record as harness code before task 9729 wrote it:
# the exception core, its sqlite3 classification, the usage-cap deferral flag
# and a cycle-summary backstop breadcrumb.
LEGACY_ERROR: dict[str, Any] = {
    'error_type': 'OperationalError',
    'error_message': 'database is locked',
    'failed_stage': 'task_knowledge_sync',
    'traceback': 'Traceback (most recent call last):\n...\nOperationalError: database is locked\n',
    'sqlite_errorname': 'SQLITE_BUSY',
    'sqlite_errorcode': 5,
    'deferred': True,
    'stage1_cycle_summary_backstop_written': True,
}

LEGACY_RESUME: dict[str, Any] = {'count': 1, 'last_stage': 'memory_consolidator'}

# The keys harness.py::build_stale_run_diagnostics records for a stale run.
STALE_DIAGNOSTICS: dict[str, Any] = {
    'disposition': 'recovered',
    'project_id': PROJECT,
    'run_type': 'full',
    'instance_id': 'inst-1',
    'age_seconds': 7200.0,
    'lock_holder': None,
    'lock_heartbeat_age': None,
}


def _boom() -> RuntimeError:
    try:
        raise RuntimeError('boom')
    except RuntimeError as exc:
        return exc


class TestRunErrorFromException:
    def test_records_the_exception_core_and_its_traceback(self):
        err = RunError.from_exception(_boom(), failed_stage=StageId.task_knowledge_sync)

        assert err.error_type == 'RuntimeError'
        assert err.error_message == 'boom'
        assert err.failed_stage is StageId.task_knowledge_sync
        assert 'RuntimeError: boom' in err.traceback
        assert err.deferred is False
        assert err.sqlite == {'sqlite_errorname': None, 'sqlite_errorcode': None}
        assert err.diagnostics == {}

    def test_message_overrides_the_text_and_deferred_is_set(self):
        err = RunError.from_exception(
            _boom(), failed_stage=None, message='Run cancelled', deferred=True,
        )

        assert err.error_message == 'Run cancelled'
        assert err.error_type == 'RuntimeError'
        assert err.failed_stage is None
        assert err.deferred is True

    def test_a_sqlite3_error_is_classified(self):
        with (
            contextlib.closing(sqlite3.connect(':memory:')) as conn,
            pytest.raises(sqlite3.OperationalError) as excinfo,
        ):
            conn.execute('SELECT * FROM missing_table')
        err = RunError.from_exception(excinfo.value, failed_stage=StageId.integrity_check)

        assert isinstance(err.sqlite['sqlite_errorname'], str)
        assert err.sqlite['sqlite_errorname']


class TestRunErrorImmutability:
    def test_is_frozen(self):
        err = RunError.from_exception(_boom(), failed_stage=None)

        with pytest.raises(ValidationError):
            err.error_type = 'Other'

    def test_with_diagnostic_returns_a_new_record(self):
        err = RunError.from_exception(_boom(), failed_stage=StageId.memory_consolidator)

        stamped = err.with_diagnostic('stage1_cycle_summary_backstop_written', True)

        assert stamped.diagnostics == {'stage1_cycle_summary_backstop_written': True}
        assert err.diagnostics == {}
        assert stamped.error_type == err.error_type
        assert stamped.failed_stage is StageId.memory_consolidator

    @pytest.mark.parametrize('field', ['sqlite', 'diagnostics'])
    def test_its_maps_refuse_an_in_place_write(self, field):
        built = RunError(error_type='E', error_message='m', failed_stage=None)
        stamped = RunError.from_exception(_boom(), failed_stage=None).with_diagnostic('k', 1)

        for err in (built, stamped):
            with pytest.raises(TypeError):
                getattr(err, field)['k'] = 2

    def test_its_maps_dump_as_plain_dicts(self):
        err = RunError.from_exception(_boom(), failed_stage=None).with_diagnostic('k', 1)

        dumped = err.model_dump(mode='json')

        assert type(dumped['sqlite']) is dict
        assert dumped['sqlite'] == {'sqlite_errorname': None, 'sqlite_errorcode': None}
        assert type(dumped['diagnostics']) is dict
        assert dumped['diagnostics'] == {'k': 1}
        assert RunError.model_validate(dumped) == err


class TestReconciliationRunShape:
    def test_an_error_key_in_the_stage_map_is_rejected(self):
        with pytest.raises(ValidationError):
            ReconciliationRun.model_validate({
                'id': 'run-1',
                'project_id': 'proj',
                'run_type': RunType.full,
                'trigger_reason': 'test',
                'started_at': STARTED,
                'stage_reports': {
                    '_error': {'error_type': 'RuntimeError', 'error_message': 'x'},
                },
            })

    def test_a_legacy_meta_key_reserved_by_the_stored_shape_is_rejected(self):
        with pytest.raises(ValidationError) as raised:
            ReconciliationRun(
                id='run-1', project_id='proj', run_type=RunType.full,
                trigger_reason='test', started_at=STARTED,
                legacy_meta={'_error': {'x': 1}, 'memory_consolidator': 5, '_resume': {}},
            )

        message = str(raised.value)
        assert 'run-1' in message
        assert "['_error', 'memory_consolidator']" in message

    def test_defaults_carry_no_error_and_no_legacy_meta(self):
        run = ReconciliationRun(
            id='run-1', project_id='proj', run_type=RunType.full,
            trigger_reason='test', started_at=STARTED,
        )

        assert run.error is None
        assert run.legacy_meta == {}
        assert run.stage_reports == {}


# ── The journal as the only decoder (boundary row 8) ──────────────────────


async def _journal(tmp_path) -> ReconciliationJournal:
    journal = ReconciliationJournal(tmp_path)
    await journal.initialize()
    return journal


async def _seed_run(
    journal: ReconciliationJournal, blob: dict[str, Any], *, completed: bool = True,
) -> None:
    """A run row whose stage_reports column holds *blob* verbatim."""
    await journal.start_run(ReconciliationRun(
        id=RUN_ID, project_id=PROJECT, run_type=RunType.full,
        trigger_reason='test', started_at=STARTED,
    ))
    if completed:
        await journal.complete_run(RUN_ID, RunStatus.completed)
    write_stored_stage_reports(journal, RUN_ID, blob)


def _stage1_report() -> StageReport:
    return StageReport(
        stage=StageId.memory_consolidator,
        started_at=STARTED,
        completed_at=STARTED,
        items_flagged=[dict(FINDING)],
        stats={'memories_reviewed': 3},
        llm_calls=2,
        tokens_used=1200,
        agent_outcome=StageAgentOutcome.completed,
    )


async def _get(journal: ReconciliationJournal) -> ReconciliationRun:
    run = await journal.get_run(RUN_ID)
    assert run is not None
    return run


async def _raw_blob(journal: ReconciliationJournal) -> dict[str, Any]:
    fetched = await journal.get_run_with_stage_reports_text(RUN_ID)
    assert fetched is not None
    _, text = fetched
    assert text is not None
    return json.loads(text)


def _legacy_blob() -> dict[str, Any]:
    return {
        '_error': dict(LEGACY_ERROR),
        '_resume': dict(LEGACY_RESUME),
        'integrity_check': {'items_flagged': [dict(FINDING)]},
        'memory_consolidator': _stage1_report().model_dump(mode='json'),
    }


class TestJournalDecode:
    @pytest.mark.asyncio
    async def test_a_legacy_row_decodes_into_the_typed_record(self, tmp_path):
        journal = await _journal(tmp_path)
        try:
            await _seed_run(journal, _legacy_blob())

            run = await _get(journal)

            assert run.error is not None
            assert run.error.error_type == 'OperationalError'
            assert run.error.error_message == 'database is locked'
            assert run.error.failed_stage is StageId.task_knowledge_sync
            assert run.error.deferred is True
            assert run.error.traceback == LEGACY_ERROR['traceback']
            assert run.error.sqlite == {'sqlite_errorname': 'SQLITE_BUSY', 'sqlite_errorcode': 5}
            assert run.error.diagnostics == {'stage1_cycle_summary_backstop_written': True}
            assert run.legacy_meta == {'_resume': LEGACY_RESUME}
            assert '_resume' not in run.stage_reports
            assert all(type(key) is StageId for key in run.stage_reports)
            assert run.stage_reports[StageId.memory_consolidator] == _stage1_report()

            synthetic = run.stage_reports[StageId.integrity_check]
            assert isinstance(synthetic, StageReport)
            assert synthetic.stage is StageId.integrity_check
            assert synthetic.agent_outcome is StageAgentOutcome.not_launched
            assert synthetic.items_flagged == [FINDING]
            assert synthetic.started_at == run.started_at
            assert run.completed_at is not None
            assert synthetic.completed_at == run.completed_at
        finally:
            await journal.close()

    @pytest.mark.asyncio
    async def test_a_synthetic_report_on_an_open_run_ends_when_it_started(self, tmp_path):
        journal = await _journal(tmp_path)
        try:
            await _seed_run(
                journal, {'integrity_check': {'items_flagged': [dict(FINDING)]}},
                completed=False,
            )

            run = await _get(journal)

            assert run.completed_at is None
            synthetic = run.stage_reports[StageId.integrity_check]
            assert synthetic.started_at == run.started_at
            assert synthetic.completed_at == run.started_at
        finally:
            await journal.close()

    @pytest.mark.asyncio
    async def test_a_stale_recovery_record_carries_its_diagnostics(self, tmp_path):
        journal = await _journal(tmp_path)
        try:
            await _seed_run(journal, {'_error': {
                'error_type': 'StaleRunRecovery',
                'error_message': 'Run recovered by harness (StaleRunRecovery)',
                'failed_stage': None,
                **STALE_DIAGNOSTICS,
            }})

            run = await _get(journal)

            assert run.error is not None
            assert run.error.failed_stage is None
            assert run.error.sqlite == {}
            assert run.error.traceback == ''
            assert run.error.deferred is False
            assert run.error.diagnostics == STALE_DIAGNOSTICS
        finally:
            await journal.close()

    @pytest.mark.asyncio
    async def test_an_unknown_key_is_kept_verbatim_in_legacy_meta(self, tmp_path):
        journal = await _journal(tmp_path)
        try:
            await _seed_run(journal, {'seed': {'anything': [1, 2]}})

            run = await _get(journal)

            assert run.legacy_meta == {'seed': {'anything': [1, 2]}}
            assert run.stage_reports == {}
            assert run.error is None
        finally:
            await journal.close()

    @pytest.mark.asyncio
    async def test_a_malformed_error_record_names_the_run(self, tmp_path):
        journal = await _journal(tmp_path)
        try:
            await _seed_run(journal, {'_error': {'error_message': 'no type', 'failed_stage': None}})

            with pytest.raises(ValueError, match=RUN_ID):
                await journal.get_run(RUN_ID)
        finally:
            await journal.close()

    @pytest.mark.asyncio
    async def test_a_non_dict_stage_value_names_the_run_and_the_key(self, tmp_path):
        journal = await _journal(tmp_path)
        try:
            await _seed_run(journal, {'task_knowledge_sync': ['not', 'a', 'report']})

            with pytest.raises(ValueError, match=RUN_ID) as raised:
                await journal.get_run(RUN_ID)
            assert 'task_knowledge_sync' in str(raised.value)
        finally:
            await journal.close()


class TestJournalEncode:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('deferred', [False, True])
    async def test_the_error_is_written_flat_beside_the_reports(self, tmp_path, deferred):
        journal = await _journal(tmp_path)
        try:
            await _seed_run(journal, {})
            run = await _get(journal)
            report = _stage1_report()
            run.stage_reports[StageId.memory_consolidator] = report
            run.error = RunError.from_exception(
                _boom(), failed_stage=StageId.memory_consolidator, deferred=deferred,
            )
            run.legacy_meta = {'_resume': dict(LEGACY_RESUME)}

            await journal.update_run_stage_reports(run)

            blob = await _raw_blob(journal)
            stored_error = blob['_error']
            assert stored_error['error_type'] == 'RuntimeError'
            assert stored_error['error_message'] == 'boom'
            assert stored_error['failed_stage'] == 'memory_consolidator'
            assert 'RuntimeError: boom' in stored_error['traceback']
            assert stored_error['sqlite_errorname'] is None
            assert stored_error['sqlite_errorcode'] is None
            if deferred:
                assert stored_error['deferred'] is True
            else:
                assert 'deferred' not in stored_error
            assert blob['_resume'] == LEGACY_RESUME
            assert blob['memory_consolidator'] == report.model_dump(mode='json')
            assert set(blob) == {'_error', '_resume', 'memory_consolidator'}
        finally:
            await journal.close()

    @pytest.mark.asyncio
    async def test_an_assigned_reserved_legacy_meta_key_is_refused_before_writing(self, tmp_path):
        journal = await _journal(tmp_path)
        try:
            await _seed_run(journal, _legacy_blob())
            run = await _get(journal)
            run.legacy_meta = {**run.legacy_meta, 'integrity_check': 5}

            with pytest.raises(ValueError, match=r"\['integrity_check'\]"):
                await journal.update_run_stage_reports(run)

            assert await _raw_blob(journal) == _legacy_blob()
        finally:
            await journal.close()

    @pytest.mark.asyncio
    async def test_decode_then_encode_round_trips_a_legacy_row(self, tmp_path):
        journal = await _journal(tmp_path)
        try:
            await _seed_run(journal, _legacy_blob())
            before = await _get(journal)

            await journal.update_run_stage_reports(before)
            after = await _get(journal)

            assert after.error == before.error
            assert after.legacy_meta == before.legacy_meta
            assert after.stage_reports == before.stage_reports
            assert (await _raw_blob(journal))['_error'] == LEGACY_ERROR
        finally:
            await journal.close()


class TestCitationRepairRoundTrip:
    @pytest.mark.asyncio
    async def test_a_repair_keeps_the_error_record_and_the_resume_marker(self, tmp_path):
        journal = await build_journal_with_closed_run(
            tmp_path,
            run_id=RUN_ID,
            project_id=PROJECT,
            findings=[{**FINDING, 'cited_memories': [{
                'memory_id': DANGLING,
                'store': 'mem0',
                'metadata_fingerprint': {
                    'category': 'procedural_knowledge',
                    'agent_id': 'recon-stage-memory_consolidator',
                    'created_at': '2026-07-20T00:00:00Z',
                },
            }]}],
            extra_stage_reports={'_error': dict(LEGACY_ERROR), '_resume': dict(LEGACY_RESUME)},
        )
        try:
            memory = FakeMemoryLookup({DANGLING: None, SUCCESSOR: {
                'id': SUCCESSOR,
                'content': 'the surviving entry',
                'metadata': {
                    'category': 'procedural_knowledge',
                    'agent_id': 'recon-stage-memory_consolidator',
                    'created_at': '2026-07-26T04:34:05Z',
                },
            }})

            outcome = await citation_repair.repair_memory_citation(
                journal,
                memory,
                target_run_id=RUN_ID,
                finding_id='f-1',
                memory_id=DANGLING,
                store='mem0',
                replacement_memory_id=SUCCESSOR,
                repaired_by='run:caller-1',
            )

            assert outcome['status'] == 'repaired'
            blob = await _raw_blob(journal)
            assert blob['_error'] == LEGACY_ERROR
            assert blob['_resume'] == LEGACY_RESUME
            cited = blob['memory_consolidator']['items_flagged'][0]['cited_memories']
            assert [c['memory_id'] for c in cited] == [SUCCESSOR]
            execution = await journal.get_run_stage_execution(
                PROJECT, RUN_ID, 'task_knowledge_sync',
            )
            assert execution is not None
            assert execution['resumed'] is True
        finally:
            await journal.close()
