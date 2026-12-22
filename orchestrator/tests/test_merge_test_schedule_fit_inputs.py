"""What the daily fit reads (merge test schedule, leaf A3; plans/rotating-merge-test-schedule-prd.md §6.1)."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import pytest
from _merge_test_schedule_fit_rows import (
    FakeOutcomeTotals,
    RaisingEventRows,
    fit_sources,
    flake_row,
    run_totals,
)

from orchestrator.flake_ledger import FlakeCallSite, FlakeVerdict
from orchestrator.merge_test_schedule.fit_inputs import (
    FitInputGap,
    FitInputs,
    FitInputsUnavailable,
    OutcomeStore,
    read_fit_inputs,
)
from orchestrator.merge_test_schedule.model import ModelFit, fit_model
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig
from orchestrator.verify_outcome_store import (
    LOCAL_RUNNER,
    NodeExecution,
    Outcome,
    RunIdentity,
    Stage,
    record_leg,
)

NOW = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)
A = 'orchestrator/tests/test_a.py'
B = 'orchestrator/tests/test_b.py'
OTHER_A = 'escalation/tests/test_a.py'
NO_HAZARDS = MergeTestScheduleConfig(fit_hazards=False)


def _inputs(sources, config: MergeTestScheduleConfig = NO_HAZARDS) -> FitInputs:
    inputs = read_fit_inputs(sources, config, NOW)
    assert isinstance(inputs, FitInputs), inputs
    return inputs


def _fit(inputs: FitInputs, config: MergeTestScheduleConfig = NO_HAZARDS) -> ModelFit:
    return fit_model(
        inputs.file_runs, inputs.flaky_reds, inputs.exposure, inputs.catches, config.start_hazards(),
        config.hazard_prior_catches, fitted_at=NOW,
    )


_TIMED = [
    run_totals(A, runs=4, seconds=8.0),
    run_totals(B, runs=2, seconds=3.0),
    run_totals(A, runs=10, seconds=100.0, stage=Stage.TASK),
    run_totals(B, runs=5, seconds=50.0, runner='verify-trial'),
]


class TestRunTimes:
    def test_seconds_are_each_local_merge_files_mean_over_its_runs(self):
        fit = _fit(_inputs(fit_sources(FakeOutcomeTotals(_TIMED))))

        assert dict(fit.seconds) == {A: pytest.approx(2.0), B: pytest.approx(1.5)}
        assert fit.full_run_seconds == pytest.approx(3.5)

    def test_the_reader_is_asked_for_the_seconds_window_as_utc_dates(self):
        outcomes = FakeOutcomeTotals(_TIMED)

        _inputs(fit_sources(outcomes), MergeTestScheduleConfig(fit_hazards=False, seconds_window_days=14))

        assert outcomes.asked == [(date(2026, 12, 8), date(2026, 12, 22))]

    def test_source_counts_name_the_rows_read_and_kept(self):
        inputs = _inputs(fit_sources(FakeOutcomeTotals(_TIMED)))

        assert inputs.source_counts['file_run_rows'] == 4
        assert inputs.source_counts['files_timed'] == 2
        assert inputs.source_counts['file_runs'] == 6

    def test_no_local_merge_rows_leave_no_seconds_and_no_flake_rate(self):
        remote_only = [run_totals(A, runs=3, seconds=9.0, runner='verify-trial')]
        rows = [flake_row('tests/test_a.py::t', NOW - timedelta(hours=1))]

        fit = _fit(_inputs(fit_sources(FakeOutcomeTotals(remote_only), flake_rows=rows)))

        assert dict(fit.seconds) == {}
        assert fit.flake_rate is None

    def test_a_failed_outcome_read_is_unavailable(self):
        inputs = read_fit_inputs(fit_sources(FakeOutcomeTotals(None)), NO_HAZARDS, NOW)

        assert isinstance(inputs, FitInputsUnavailable)
        assert inputs.gap is FitInputGap.OUTCOMES_UNREADABLE

    def test_a_naive_now_is_refused(self):
        with pytest.raises(ValueError, match='timezone-aware'):
            read_fit_inputs(fit_sources(FakeOutcomeTotals(_TIMED)), NO_HAZARDS, NOW.replace(tzinfo=None))


class TestFlakeRate:
    def test_local_merge_gate_isolation_passes_over_the_files_runs(self):
        recent = NOW - timedelta(days=2)
        rows = [
            flake_row('tests/test_a.py::t', recent),
            flake_row('tests/test_a.py::u[x-1]', recent),
            flake_row('tests/test_b.py::t', recent, verdict=FlakeVerdict.fails_in_isolation),
            flake_row('tests/test_b.py::t', recent, call_site=FlakeCallSite.main_probe),
            flake_row('tests/test_b.py::t', recent, runner='verify-trial'),
            flake_row('tests/test_b.py::t', NOW - timedelta(days=15)),
        ]

        fit = _fit(_inputs(fit_sources(FakeOutcomeTotals(_TIMED), flake_rows=rows)))

        assert dict(fit.flake_rate) == {A: pytest.approx(0.5), B: 0.0}

    def test_an_id_naming_several_timed_files_or_none_counts_for_no_file(self):
        timed = [run_totals(A, runs=2, seconds=2.0), run_totals(OTHER_A, runs=2, seconds=2.0)]
        rows = [
            flake_row('tests/test_a.py::t', NOW - timedelta(days=1)),
            flake_row('tests/test_missing.py::t', NOW - timedelta(days=1)),
            flake_row('orchestrator::tests/test_a.py::t', NOW - timedelta(days=1)),
        ]

        inputs = _inputs(fit_sources(FakeOutcomeTotals(timed), flake_rows=rows))

        assert dict(_fit(inputs).flake_rate) == {A: pytest.approx(0.5), OTHER_A: 0.0}
        assert inputs.source_counts['flake_rows'] == 3
        assert inputs.source_counts['flake_rows_unmapped'] == 2


class TestOutcomeStore:
    def test_the_adapter_reads_a_real_store(self, tmp_path):
        db = tmp_path / 'verify_outcomes.db'
        for run_key, seconds in (('r1', (1.0, 2.0)), ('r2', (5.0,))):
            run = RunIdentity(
                run_key=run_key, stage=Stage.MERGE, runner=LOCAL_RUNNER, task_id='7', attempt=0, sha=None,
                base_sha=None, chain_task_ids=None,
            )
            executions = [NodeExecution(f'{A}::t{i}', Outcome.PASS, s) for i, s in enumerate(seconds)]
            assert record_leg(db, run, leg='orchestrator', segment=None, executions=executions, recorded_at=NOW)

        fit = _fit(_inputs(fit_sources(OutcomeStore(db))))

        assert dict(fit.seconds) == {A: pytest.approx(4.0)}

    def test_a_missing_store_answers_no_rows_and_is_not_created(self, tmp_path):
        db = tmp_path / 'verify_outcomes.db'

        assert OutcomeStore(db).file_run_totals(since=date(2026, 12, 8), until=date(2026, 12, 22)) == []
        assert not db.exists()


class TestFitHazardsOff:
    def test_the_event_source_is_never_called(self):
        events = RaisingEventRows()

        inputs = _inputs(fit_sources(FakeOutcomeTotals(_TIMED), events=events))

        assert events.calls == 0
        assert inputs.source_counts['fit_hazards'] == 0
        assert (inputs.exposure, inputs.catches) == ((), ())
