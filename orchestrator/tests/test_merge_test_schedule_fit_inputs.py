"""What the daily fit reads (merge test schedule, leaf A3; plans/rotating-merge-test-schedule-prd.md §6.1)."""

from __future__ import annotations

import logging
from dataclasses import fields, replace
from datetime import UTC, date, datetime, timedelta

import pytest
from _merge_test_schedule_fit_rows import (
    FakeEventRows,
    FakeOutcomeTotals,
    RaisingEventRows,
    class_entry,
    failing_entry,
    fit_sources,
    flake_row,
    leg_unit,
    merge_verify_data,
    run_totals,
    schedule_block,
    unavailable_block,
)
from _merge_test_schedule_gate_scene import A_FILES, B_FILES, answering, green, open_gate_scene, red
from _merge_test_schedule_gate_scene import A as MODULE_A
from shared.run_events import EventType

from orchestrator.config import LOCAL_VERIFY_HOST_NAME
from orchestrator.event_store import EventStore
from orchestrator.flake_ledger import FlakeCallSite, FlakeOccurrenceRow, FlakeVerdict
from orchestrator.merge_test_schedule.fit_inputs import (
    CatchCounts,
    ExposureCounts,
    FitInputGap,
    FitInputs,
    FitInputsUnavailable,
    FitSources,
    FlakeCounts,
    OutcomeStore,
    RunTimeCounts,
    VerifyRowCounts,
    read_fit_inputs,
)
from orchestrator.merge_test_schedule.model import (
    PRICED_CLASSES,
    Catch,
    FileClass,
    ModelFit,
    fit_model,
)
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
            flake_row('tests/test_a.py::t', recent, merge_sha='m1'),
            flake_row('tests/test_a.py::u[x-1]', recent, merge_sha='m2'),
            flake_row('tests/test_b.py::t', recent, verdict=FlakeVerdict.fails_in_isolation),
            flake_row('tests/test_b.py::t', recent, call_site=FlakeCallSite.main_probe),
            flake_row('tests/test_b.py::t', recent, runner='verify-trial'),
            flake_row('tests/test_b.py::t', NOW - timedelta(days=15)),
        ]

        fit = _fit(_inputs(fit_sources(FakeOutcomeTotals(_TIMED), flake_rows=rows)))

        assert fit.flake_rate is not None
        assert dict(fit.flake_rate) == {A: pytest.approx(0.5), B: 0.0}

    def test_an_id_naming_several_timed_files_or_none_counts_for_no_file(self):
        timed = [run_totals(A, runs=2, seconds=2.0), run_totals(OTHER_A, runs=2, seconds=2.0)]
        rows = [
            flake_row('tests/test_a.py::t', NOW - timedelta(days=1)),
            flake_row('tests/test_missing.py::t', NOW - timedelta(days=1)),
            flake_row('orchestrator::tests/test_a.py::t', NOW - timedelta(days=1)),
        ]

        inputs = _inputs(fit_sources(FakeOutcomeTotals(timed), flake_rows=rows))

        flake_rate = _fit(inputs).flake_rate
        assert flake_rate is not None
        assert dict(flake_rate) == {A: pytest.approx(0.5), OTHER_A: 0.0}
        assert inputs.source_counts['flake_rows'] == 3
        assert inputs.source_counts['flake_rows_unmapped'] == 2

    def test_two_flaky_tests_of_one_file_in_one_run_are_one_red(self):
        timed = [run_totals(A, runs=2, seconds=2.0)]
        at = NOW - timedelta(days=1)
        rows = [flake_row('tests/test_a.py::t', at, merge_sha='m1'), flake_row('tests/test_a.py::u', at, merge_sha='m1')]

        inputs = _inputs(fit_sources(FakeOutcomeTotals(timed), flake_rows=rows))

        flake_rate = _fit(inputs).flake_rate
        assert flake_rate is not None
        assert dict(flake_rate) == {A: pytest.approx(0.5)}
        assert inputs.source_counts['flake_rows'] == 2
        assert inputs.source_counts['flake_rows_same_run'] == 1

    def test_without_a_merge_sha_a_run_is_its_task_and_moment(self):
        timed = [run_totals(A, runs=4, seconds=4.0)]
        first, later = NOW - timedelta(days=2), NOW - timedelta(days=1)
        rows = [
            flake_row('tests/test_a.py::t', first, task_id='7'),
            flake_row('tests/test_a.py::u', first, task_id='7'),
            flake_row('tests/test_a.py::t', later, task_id='7'),
            flake_row('tests/test_a.py::t', first, task_id='8'),
        ]

        flake_rate = _fit(_inputs(fit_sources(FakeOutcomeTotals(timed), flake_rows=rows))).flake_rate

        assert flake_rate is not None
        assert dict(flake_rate) == {A: pytest.approx(0.75)}

    def test_the_flake_window_starts_at_the_runs_first_utc_day(self):
        asked: list[datetime] = []
        rows = [
            flake_row('tests/test_a.py::t', datetime(2026, 12, 8, 5, 0, tzinfo=UTC)),
            flake_row('tests/test_b.py::t', datetime(2026, 12, 7, 23, 0, tzinfo=UTC)),
        ]

        def flake_rows(since: datetime) -> list[FlakeOccurrenceRow]:
            asked.append(since)
            return list(rows)

        sources = FitSources(outcomes=FakeOutcomeTotals(_TIMED), events=None, flake_rows=flake_rows)
        flake_rate = _fit(_inputs(sources, MergeTestScheduleConfig(fit_hazards=False, seconds_window_days=14))).flake_rate

        assert asked == [datetime(2026, 12, 8, tzinfo=UTC)]
        assert flake_rate is not None
        assert dict(flake_rate) == {A: pytest.approx(0.25), B: 0.0}

    def test_an_unreadable_stamp_counts_for_no_file_and_is_logged(self, caplog):
        row = replace(flake_row('tests/test_a.py::t', NOW - timedelta(days=1)), observed_at='not a time')

        with caplog.at_level(logging.WARNING, logger='orchestrator.merge_test_schedule.state'):
            inputs = _inputs(fit_sources(FakeOutcomeTotals(_TIMED), flake_rows=[row]))

        assert inputs.source_counts['flake_rows'] == 0
        assert any('not a time' in record.getMessage() for record in caplog.records)

    def test_the_flake_rows_and_the_runs_name_one_local_runner(self):
        assert LOCAL_VERIFY_HOST_NAME == LOCAL_RUNNER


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


_RUN_STAGES = (RunTimeCounts, FlakeCounts)
_HAZARD_STAGES = (VerifyRowCounts, ExposureCounts, CatchCounts)


def _stage_keys(*stages: type) -> list[str]:
    return [stage_field.name for stage in stages for stage_field in fields(stage)]


class TestSourceCounts:
    def test_every_stage_field_is_one_stored_key(self):
        keys = _stage_keys(*_RUN_STAGES, *_HAZARD_STAGES)

        inputs = read_fit_inputs(fit_sources(FakeOutcomeTotals(_TIMED), events=FakeEventRows()), HAZARDS, NOW)

        assert isinstance(inputs, FitInputs), inputs
        assert len(set(keys)) == len(keys)
        assert sorted(inputs.source_counts) == sorted(['fit_hazards', *keys])
        assert inputs.source_counts == inputs.counts.as_mapping()

    def test_with_hazards_off_only_the_run_stages_are_stored(self):
        inputs = _inputs(fit_sources(FakeOutcomeTotals(_TIMED)))

        assert inputs.counts.hazards is None
        assert sorted(inputs.source_counts) == sorted(['fit_hazards', *_stage_keys(*_RUN_STAGES)])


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

    def test_a_verify_that_replayed_any_test_leg_exposes_nothing_and_is_counted(self):
        units = [leg_unit(UnitOutcome.RAN_GREEN), leg_unit(UnitOutcome.CACHE_HIT, prefix='escalation')]
        events = FakeEventRows()
        events.merge_verify(NOW - timedelta(hours=2), units=units, schedule=_REST_BLOCK)
        events.merge_verify(NOW - timedelta(hours=1), schedule=_REST_BLOCK)

        inputs = _hazard_inputs(events)

        assert _exposure(inputs) == {FileClass.REST: 30}
        assert inputs.source_counts['exposure_verifies'] == 1
        assert inputs.source_counts['exposure_rows_with_replays'] == 1

    def test_a_replayed_lint_leg_leaves_the_exposure(self):
        units = [leg_unit(UnitOutcome.RAN_GREEN), leg_unit(UnitOutcome.CACHE_HIT, leg=Leg.LINT)]
        events = FakeEventRows()
        events.merge_verify(NOW - timedelta(hours=1), units=units, schedule=_REST_BLOCK)

        inputs = _hazard_inputs(events)

        assert _exposure(inputs) == {FileClass.REST: 30}
        assert inputs.source_counts['exposure_rows_with_replays'] == 0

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


_RED_AT = NOW - timedelta(days=20)
C = 'orchestrator/tests/test_c.py'
D = 'orchestrator/tests/test_d.py'


def _catches(inputs: FitInputs) -> list[tuple[FileClass, str]]:
    return sorted((catch.cls, catch.path) for catch in inputs.catches)


def _red_row(events: FakeEventRows, at: datetime, *paths: str, task_id: str = '1', **data) -> None:
    failing = [failing_entry(path, 'rest') for path in paths]
    events.merge_verify(at, task_id=task_id, passed=False, schedule=schedule_block(failing=failing), **data)


class TestCatches:
    def test_a_red_rows_priced_failing_entries_are_catches(self):
        events = FakeEventRows()
        failing = [
            failing_entry(A, 'rest'), failing_entry(B, 'recent_red'),
            failing_entry(C, 'changed'), failing_entry(D, 'gate_only'),
        ]
        events.merge_verify(_RED_AT, passed=False, schedule=schedule_block(failing=failing))
        events.merge_verify(
            _RED_AT, task_id='2', passed=True, schedule=schedule_block(failing=[failing_entry(C, 'rest')]),
        )

        inputs = _hazard_inputs(events)

        assert _catches(inputs) == [(FileClass.RECENT_RED, B), (FileClass.REST, A)]
        fit = _fit(inputs, HAZARDS)
        assert {cls: fit.catches[cls] for cls in PRICED_CLASSES} == {
            FileClass.RECENT_RED: 1, FileClass.OLDER_RED: 0, FileClass.GUARD: 0, FileClass.REST: 1,
        }
        assert inputs.source_counts['red_verifies'] == 1
        assert inputs.source_counts['catch_sightings'] == 2
        assert inputs.source_counts['catches'] == 2

    def test_an_inherited_merge_probe_of_the_task_makes_the_red_mains(self):
        events = FakeEventRows()
        _red_row(events, _RED_AT, A)
        events.main_probe(_RED_AT + timedelta(hours=1), 'inherited')

        inputs = _hazard_inputs(events)

        assert _catches(inputs) == []
        assert inputs.source_counts['main_red_verifies'] == 1

    @pytest.mark.parametrize(
        'probe',
        [
            {'verdict': 'task_own'},
            {'verdict': 'failsafe'},
            {'verdict': 'inherited', 'task_id': '2'},
            {'verdict': 'inherited', 'role': 'task'},
            {'verdict': 'inherited', 'after': timedelta(hours=25)},
            {'verdict': 'inherited', 'after': -timedelta(hours=1)},
        ],
        ids=['task-own', 'failsafe', 'another-task', 'task-role', 'too-late', 'before-the-red'],
    )
    def test_a_probe_that_does_not_answer_the_red_leaves_it_a_catch(self, probe):
        events = FakeEventRows()
        _red_row(events, _RED_AT, A)
        after = probe.pop('after', timedelta(hours=1))
        events.main_probe(_RED_AT + after, **probe)

        inputs = _hazard_inputs(events)

        assert _catches(inputs) == [(FileClass.REST, A)]
        assert inputs.source_counts['main_red_verifies'] == 0

    @pytest.mark.parametrize(
        ('first', 'second', 'caught'),
        [('task_own', 'inherited', [(FileClass.REST, A)]), ('inherited', 'task_own', [])],
    )
    def test_the_first_probe_after_the_red_decides(self, first, second, caught):
        events = FakeEventRows()
        _red_row(events, _RED_AT, A)
        events.main_probe(_RED_AT + timedelta(hours=1), first)
        events.main_probe(_RED_AT + timedelta(hours=2), second)

        assert _catches(_hazard_inputs(events)) == caught

    @pytest.mark.parametrize(
        ('later', 'caught'),
        [
            ({'after': timedelta(days=3)}, 1),
            ({'after': timedelta(days=3), 'chain_request_ids': ['r9']}, 1),
            ({'after': timedelta(days=8)}, 2),
            ({'task_id': '2', 'chain_request_ids': ['r2']}, 2),
            ({'task_id': '2', 'chain_request_ids': ['r1']}, 1),
        ],
        ids=[
            'same-task-3-days-later', 'same-task-only-3-days-later', 'same-task-8-days-later',
            'another-task-and-request', 'shared-request-only',
        ],
    )
    def test_a_later_red_joins_a_counted_catch_under_the_join_rule(self, later, caught):
        events = FakeEventRows()
        _red_row(events, _RED_AT, A, chain_request_ids=['r1'])
        after = later.pop('after', timedelta(hours=1))
        later.setdefault('chain_request_ids', ['r1'])
        _red_row(events, _RED_AT + after, A, **later)

        inputs = _hazard_inputs(events)

        assert len(inputs.catches) == caught
        assert inputs.source_counts['catches_joined'] == 2 - caught

    def test_overflow_and_main_reds_are_counted(self):
        events = FakeEventRows()
        for task_id, overflow in (('1', 3), ('2', 2)):
            events.merge_verify(
                _RED_AT, task_id=task_id, passed=False,
                schedule=schedule_block(failing=[failing_entry(A, 'rest')], failing_overflow=overflow),
            )
        events.main_probe(_RED_AT + timedelta(minutes=5), 'inherited', task_id='2')

        inputs = _hazard_inputs(events)

        assert inputs.source_counts['failing_overflow'] == 5
        assert inputs.source_counts['red_verifies'] == 2
        assert inputs.source_counts['main_red_verifies'] == 1
        assert _catches(inputs) == [(FileClass.REST, A)]


@pytest.mark.medium
@pytest.mark.asyncio
async def test_the_reader_reads_the_block_the_gate_writes(tmp_path):
    scene = await open_gate_scene(tmp_path)
    await scene.verify(scene.merge('t1', {'README.md': '# t1\n'}), answering(green()))
    failing = A_FILES[0]
    await scene.verify(scene.merge('t2', {'README.md': '# t2\n'}), answering(red({MODULE_A: [failing]})))

    inputs = read_fit_inputs(fit_sources(FakeOutcomeTotals([]), events=scene.events), HAZARDS, datetime.now(UTC))

    assert isinstance(inputs, FitInputs), inputs
    blocks = [row['data']['schedule'] for row in scene.merge_verify_rows()]
    assert [block['status'] for block in blocks] == ['planned', 'planned']
    expected: dict[FileClass, int] = {}
    for block in blocks:
        for cls, entry in block['by_class'].items():
            if FileClass(cls) in PRICED_CLASSES:
                expected[FileClass(cls)] = expected.get(FileClass(cls), 0) + entry['files'] * block['new_members']
    assert sum(expected.values()) == 2 * len((*A_FILES, *B_FILES))
    assert _exposure(inputs) == expected
    assert scene.events.fetch_events_by_type(EventType.main_probe) == []
    (entry,) = blocks[1]['failing']
    assert entry['path'] == failing
    assert inputs.catches == (Catch(FileClass(entry['cls']), failing),)
