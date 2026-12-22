"""The typed reconciliation run record: RunError, the StageId-keyed stage map,
and the journal as the only decoder of a legacy stored row."""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from fused_memory.models.reconciliation import (
    ReconciliationRun,
    RunError,
    RunType,
    StageId,
)

STARTED = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)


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
        try:
            sqlite3.connect(':memory:').execute('SELECT * FROM missing_table')
        except sqlite3.OperationalError as exc:
            err = RunError.from_exception(exc, failed_stage=StageId.integrity_check)
        else:  # pragma: no cover - the query always fails
            pytest.fail('expected sqlite3.OperationalError')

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

    def test_defaults_carry_no_error_and_no_legacy_meta(self):
        run = ReconciliationRun(
            id='run-1', project_id='proj', run_type=RunType.full,
            trigger_reason='test', started_at=STARTED,
        )

        assert run.error is None
        assert run.legacy_meta == {}
        assert run.stage_reports == {}
