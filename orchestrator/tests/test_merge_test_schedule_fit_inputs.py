"""What the daily fit reads (merge test schedule, leaf A3; plans/rotating-merge-test-schedule-prd.md §6.1)."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import pytest
from _merge_test_schedule_fit_rows import (
    FakeEventRows,
    FakeOutcomeTotals,
    RaisingEventRows,
    class_entry,
    fit_sources,
    flake_row,
    leg_unit,
    merge_verify_data,
    run_totals,
    schedule_block,
    unavailable_block,
)
from shared.run_events import EventType

from orchestrator.event_store import EventStore
from orchestrator.flake_ledger import FlakeCallSite, FlakeVerdict
from orchestrator.merge_test_schedule.fit_inputs import (
    FitInputGap,
    FitInputs,
    FitInputsUnavailable,
    OutcomeStore,
    read_fit_inputs,
)
from orchestrator.merge_test_schedule.model import FileClass, ModelFit, fit_model
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig
from orchestrator.verify_evidence import Leg, UnitOutcome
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
HAZARDS = MergeTestScheduleConfig()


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


def _exposure(inputs: FitInputs) -> dict[FileClass, int]:
    exposed: dict[FileClass, int] = {}
    for row in inputs.exposure:
        exposed[row.cls] = exposed.get(row.cls, 0) + row.file_members
    return {cls: members for cls, members in exposed.items() if members}


def _hazard_inputs(events, config: MergeTestScheduleConfig = HAZARDS, now: datetime = NOW) -> FitInputs:
    inputs = read_fit_inputs(fit_sources(FakeOutcomeTotals([]), events=events), config, now)
    assert isinstance(inputs, FitInputs), inputs
    return inputs


_REST_BLOCK = schedule_block(new_members=3, by_class={'rest': class_entry(10, 4, 3)})


class TestExposure:
    def test_a_log_mode_row_exposes_every_file_of_the_class(self):
        events = FakeEventRows()
        events.merge_verify(NOW - timedelta(hours=1), schedule=_REST_BLOCK)

        inputs = _hazard_inputs(events)

        assert _exposure(inputs) == {FileClass.REST: 30}
        start, prior = HAZARDS.start_hazards().rest, HAZARDS.hazard_prior_catches
        assert _fit(inputs, HAZARDS).hazard[FileClass.REST] == pytest.approx(prior / (prior / start + 30))
        assert inputs.source_counts['merge_verify_rows'] == 1
        assert inputs.source_counts['scheduled_verifies'] == 1
        assert inputs.source_counts['exposure_verifies'] == 1

    def test_a_row_without_files_exposes_the_files_it_would_run(self):
        events = FakeEventRows()
        events.merge_verify(
            NOW - timedelta(hours=1), schedule=schedule_block(new_members=3, by_class={'rest': class_entry(None, 4, 3)}),
        )

        assert _exposure(_hazard_inputs(events)) == {FileClass.REST: 12}

    @pytest.mark.parametrize(
        'row',
        [
            {'retry_scope': 'failed_only', 'schedule': _REST_BLOCK},
            {'units': [leg_unit(UnitOutcome.CACHE_HIT)], 'schedule': _REST_BLOCK},
            {'units': [leg_unit(leg=Leg.LINT)], 'schedule': _REST_BLOCK},
            {'units_recorded': False, 'schedule': _REST_BLOCK},
            {'schedule': unavailable_block()},
            {'scheduled': False},
        ],
        ids=['failed-only-retry', 'replayed-test-leg', 'lint-leg-only', 'no-units', 'plan-unavailable', 'no-block'],
    )
    def test_a_row_that_examined_no_file_exposes_nothing(self, row):
        events = FakeEventRows()
        events.merge_verify(NOW - timedelta(hours=1), **row)

        inputs = _hazard_inputs(events)

        assert _exposure(inputs) == {}
        assert inputs.source_counts['exposure_verifies'] == 0

    def test_unpriced_classes_expose_nothing(self):
        by_class = {'changed': class_entry(3, 3), 'gate_only': class_entry(2, 2), 'rest': class_entry(5, 1)}
        events = FakeEventRows()
        events.merge_verify(NOW - timedelta(hours=1), schedule=schedule_block(by_class=by_class))

        assert _exposure(_hazard_inputs(events)) == {FileClass.REST: 5}

    def test_rows_are_read_over_the_hazard_window_with_fire_safe_off(self):
        events = FakeEventRows()
        events.merge_verify(NOW - timedelta(days=31), schedule=_REST_BLOCK)
        events.merge_verify(NOW - timedelta(days=29), schedule=_REST_BLOCK)

        inputs = _hazard_inputs(events, MergeTestScheduleConfig(hazard_window_days=30))

        assert (EventType.merge_verify, NOW - timedelta(days=30), False) in events.asked
        assert _exposure(inputs) == {FileClass.REST: 30}

    def test_a_malformed_block_is_skipped_and_counted(self):
        events = FakeEventRows()
        events.merge_verify(NOW - timedelta(hours=2), schedule={**_REST_BLOCK, 'by_class': ['rest']})
        events.merge_verify(NOW - timedelta(hours=1), schedule=_REST_BLOCK)

        inputs = _hazard_inputs(events)

        assert inputs.source_counts['rows_unreadable'] == 1
        assert _exposure(inputs) == {FileClass.REST: 30}

    def test_no_event_store_is_unavailable(self):
        inputs = read_fit_inputs(fit_sources(FakeOutcomeTotals([]), events=None), HAZARDS, NOW)

        assert isinstance(inputs, FitInputsUnavailable)
        assert inputs.gap is FitInputGap.NO_EVENT_STORE

    def test_a_failed_event_read_is_unavailable(self):
        inputs = read_fit_inputs(fit_sources(FakeOutcomeTotals([]), events=RaisingEventRows()), HAZARDS, NOW)

        assert isinstance(inputs, FitInputsUnavailable)
        assert inputs.gap is FitInputGap.EVENTS_UNREADABLE
        assert 'database is locked' in inputs.detail

    def test_a_real_event_store_reads_back_the_same_exposure(self, tmp_path):
        store = EventStore(tmp_path / 'runs.db', run_id='t')
        assert store.emit(EventType.merge_verify, task_id='1', data=merge_verify_data(schedule=_REST_BLOCK))

        inputs = _hazard_inputs(store, now=datetime.now(UTC))

        assert _exposure(inputs) == {FileClass.REST: 30}
