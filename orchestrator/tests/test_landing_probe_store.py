"""The landing test probe's sqlite store: landing_probe/store.py, on tmp_path."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

import pytest

from orchestrator.landing_probe.outcomes import FunctionResult, ProbeOutcome
from orchestrator.landing_probe.store import (
    FileSummary,
    FunctionRecord,
    FunctionSummary,
    LandingProbeStatus,
    LandingProbeStore,
    LandingRecord,
    ProbedLanding,
)
from orchestrator.verify_outcome_store import NodeExecution, Outcome

pytestmark = pytest.mark.medium

_T0 = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


def _landing(
    merge_sha: str,
    status: LandingProbeStatus = LandingProbeStatus.PROBED,
    *,
    attempts: int = 1,
    detail: str | None = None,
    task_ids: tuple[str, ...] = ('101',),
) -> LandingRecord:
    return LandingRecord(
        merge_sha=merge_sha,
        base_sha=f'{merge_sha}-base',
        task_ids=task_ids,
        landed_at=_T0,
        probed_at=_T0 + timedelta(hours=1),
        status=status,
        detail=detail,
        modified_functions=2,
        support_files_changed=1,
        wall_secs=12.5,
        attempts=attempts,
    )


def _fn(
    file_path: str,
    qualname: str,
    outcome: ProbeOutcome,
    exc_type: str | None = None,
    *,
    old_path: str | None = None,
) -> FunctionRecord:
    return FunctionRecord.for_function(
        file_path=file_path,
        old_path=old_path or file_path,
        qualname=qualname,
        result=FunctionResult(outcome, exc_type, 'msg' if exc_type else None, None, None),
    )


@pytest.fixture
def store(tmp_path) -> LandingProbeStore:
    return LandingProbeStore(tmp_path / 'nested' / 'landing_test_probe.db')


class TestRecordAndRead:
    def test_a_landing_and_its_results_round_trip(self, store):
        landing = _landing('aaa', task_ids=('101', '102'))
        results = (
            _fn('tests/test_a.py', 'TestA::test_x', ProbeOutcome.FAILED, 'builtins.AssertionError'),
            FunctionRecord.for_function(
                file_path='tests/test_b.py',
                old_path='tests/test_old_b.py',
                qualname='test_y',
                result=FunctionResult(ProbeOutcome.COULD_NOT_COLLECT, 'builtins.ImportError', 'gone', 'pkg', 'f'),
            ),
        )
        store.record_landing(landing, results)

        read = store.landing('aaa')
        assert read == ProbedLanding(landing=landing, results=tuple(sorted(results, key=lambda r: r.function_id)))
        assert isinstance(read.landing.status, LandingProbeStatus)
        assert all(isinstance(r.outcome, ProbeOutcome) for r in read.results)
        assert read.landing.landed_at.tzinfo is not None
        assert read.landing.task_ids == ('101', '102')

    def test_a_never_recorded_landing_reads_as_none(self, store):
        assert store.landing('nope') is None

    def test_re_recording_replaces_the_landing_and_its_results(self, store):
        store.record_landing(
            _landing('aaa', LandingProbeStatus.ERROR, detail='clone failed'),
            (_fn('tests/test_a.py', 'test_x', ProbeOutcome.FAILED, 'E'),),
        )
        retried = _landing('aaa', attempts=2)
        store.record_landing(retried, (_fn('tests/test_a.py', 'test_z', ProbeOutcome.PASSED),))

        read = store.landing('aaa')
        assert read is not None
        assert read.landing == retried
        assert [r.function_id for r in read.results] == ['tests/test_a.py::test_z']

    def test_the_store_creates_its_directory(self, tmp_path):
        LandingProbeStore(tmp_path / 'a' / 'b' / 'probe.db')
        assert (tmp_path / 'a' / 'b' / 'probe.db').is_file()

    def test_a_naive_datetime_is_refused(self):
        with pytest.raises(ValueError, match='timezone'):
            LandingRecord(
                merge_sha='x', base_sha=None, task_ids=(), landed_at=datetime(2026, 1, 1),
                probed_at=_T0, status=LandingProbeStatus.UNMEASURABLE, detail=None,
                modified_functions=0, support_files_changed=0, wall_secs=0.0, attempts=1,
            )

    def test_an_offset_datetime_round_trips(self, store):
        offset = datetime(2026, 12, 1, 7, 0, tzinfo=timezone(timedelta(hours=-5)))
        landing = LandingRecord(
            merge_sha='off', base_sha=None, task_ids=(), landed_at=offset, probed_at=offset,
            status=LandingProbeStatus.UNMEASURABLE, detail='no first parent', modified_functions=0,
            support_files_changed=0, wall_secs=0.0, attempts=1,
        )
        store.record_landing(landing, ())
        read = store.landing('off')
        assert read is not None
        assert read.landing.landed_at == offset


class TestSettledShas:
    def test_non_error_landings_and_exhausted_errors_are_settled(self, store):
        store.record_landing(_landing('probed'), ())
        store.record_landing(_landing('none', LandingProbeStatus.NO_MODIFIED_TESTS), ())
        store.record_landing(_landing('unmeasurable', LandingProbeStatus.UNMEASURABLE), ())
        store.record_landing(_landing('retry', LandingProbeStatus.ERROR, attempts=2), ())
        store.record_landing(_landing('given-up', LandingProbeStatus.ERROR, attempts=3), ())

        assert store.settled_shas(max_attempts=3) == frozenset({'probed', 'none', 'unmeasurable', 'given-up'})
        assert store.settled_shas(max_attempts=2) == frozenset(
            {'probed', 'none', 'unmeasurable', 'retry', 'given-up'}
        )


class TestSummaries:
    @pytest.fixture
    def filled(self, store) -> LandingProbeStore:
        store.record_landing(
            _landing('one'),
            (
                _fn('tests/test_a.py', 'test_x', ProbeOutcome.FAILED, 'builtins.AssertionError'),
                _fn('tests/test_a.py', 'test_y', ProbeOutcome.PASSED),
                _fn('tests/test_b.py', 'test_z', ProbeOutcome.ERRORED, 'builtins.RuntimeError'),
            ),
        )
        store.record_landing(
            _landing('two'),
            (
                _fn('tests/test_a.py', 'test_x', ProbeOutcome.COULD_NOT_COLLECT, 'builtins.ImportError'),
                _fn('tests/test_a.py', 'test_y', ProbeOutcome.SKIPPED),
            ),
        )
        store.record_landing(
            _landing('three'),
            (_fn('tests/test_a.py', 'test_x', ProbeOutcome.FAILED, 'builtins.AssertionError'),),
        )
        return store

    def test_per_function(self, filled):
        assert filled.test_function_summary() == (
            FunctionSummary(
                function_id='tests/test_a.py::test_x',
                file_path='tests/test_a.py',
                landings_probed=3,
                landings_broken=3,
                broken_by_exc_type={'builtins.AssertionError': 2, 'builtins.ImportError': 1},
            ),
            FunctionSummary('tests/test_a.py::test_y', 'tests/test_a.py', 2, 0, {}),
            FunctionSummary('tests/test_b.py::test_z', 'tests/test_b.py', 1, 1, {'builtins.RuntimeError': 1}),
        )

    def test_per_function_filtered_by_file(self, filled):
        summary = filled.test_function_summary(file_path='tests/test_b.py')
        assert [row.function_id for row in summary] == ['tests/test_b.py::test_z']

    def test_per_file(self, filled):
        assert filled.test_file_summary() == (
            FileSummary(
                file_path='tests/test_a.py',
                landings_probed=3,
                landings_broken=3,
                broken_by_exc_type={'builtins.AssertionError': 2, 'builtins.ImportError': 1},
            ),
            FileSummary('tests/test_b.py', 1, 1, {'builtins.RuntimeError': 1}),
        )

    def test_exception_type_counts(self, filled):
        assert filled.exception_type_counts() == {
            'builtins.AssertionError': 2,
            'builtins.ImportError': 1,
            'builtins.RuntimeError': 1,
        }


class TestFunctionIdentity:
    def test_the_function_id_joins_the_verify_outcome_store(self):
        record = _fn('tests/test_a.py', 'TestA::test_x', ProbeOutcome.PASSED)
        execution = NodeExecution(node_id='tests/test_a.py::TestA::test_x[case-1]', outcome=Outcome.PASS, seconds=0.1)
        assert record.function_id == execution.function == 'tests/test_a.py::TestA::test_x'
