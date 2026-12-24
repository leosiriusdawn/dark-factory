"""The rotating merge test schedule's pure value model (plans/rotating-merge-test-schedule-prd.md §6.1)."""

from __future__ import annotations

import math
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock

import pytest
from _merge_test_schedule_fit import FULL_RUN_SECONDS, START_HAZARDS, model_fit

from orchestrator.merge_test_schedule.model import (
    CATCH_JOIN_WINDOW,
    PRICED_CLASSES,
    Catch,
    ClassExposure,
    FileClass,
    FileRun,
    FlakyRed,
    Mode,
    Prices,
    RedSighting,
    RunReason,
    ScheduleParams,
    StartHazards,
    file_class,
    fit_model,
    is_scheduling,
    joins,
    value,
)

_NOW = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
_PRICES = Prices(leak_full_runs=25, delay_full_runs_per_request=0.05, false_red_full_runs=0.05)
_PARAMS = ScheduleParams(_PRICES, bound_main_moves=8, recent_red_days=7, older_red_days=28)


def _value(cls, seconds, *, flake_rate=None, members=1, fit=None) -> float:
    return value(cls, seconds, flake_rate, members, members, fit or model_fit(), _PRICES)


def _cls(*, changed=False, gate_only=False, red_age=None, guard=False) -> FileClass:
    last_red_at = None if red_age is None else _NOW - red_age
    return file_class(changed, gate_only, last_red_at, guard, _NOW, _PARAMS)


class TestVocabulary:
    def test_mode_is_off_then_log_with_no_on(self):
        assert list(Mode) == [Mode.OFF, Mode.LOG]
        assert [m.value for m in Mode] == ['off', 'log']

    def test_file_classes(self):
        assert {c.value for c in FileClass} == {
            'changed', 'gate_only', 'recent_red', 'older_red', 'guard', 'rest',
        }

    def test_run_reasons(self):
        assert {r.value for r in RunReason} == {
            'changed', 'helper_changed', 'gate_only', 'full_breadth', 'must_run',
            'no_coverage', 'value', 'bound', 'rotation',
        }


class TestIsScheduling:
    def test_log_schedules(self):
        assert is_scheduling(Mode.LOG) is True

    def test_off_does_not_schedule(self):
        assert is_scheduling(Mode.OFF) is False

    @pytest.mark.parametrize('configured', [None, 'log', MagicMock()], ids=['none', 'plain-string', 'config-double'])
    def test_anything_that_is_no_mode_does_not_schedule(self, configured):
        assert is_scheduling(configured) is False


class TestFileClass:
    def test_changed(self):
        assert _cls(changed=True) is FileClass.CHANGED

    def test_gate_only(self):
        assert _cls(gate_only=True) is FileClass.GATE_ONLY

    def test_red_exactly_recent_window_is_recent(self):
        assert _cls(red_age=timedelta(days=7)) is FileClass.RECENT_RED

    def test_red_just_past_recent_window_is_older(self):
        assert _cls(red_age=timedelta(days=7, seconds=1)) is FileClass.OLDER_RED

    def test_red_exactly_older_window_is_older(self):
        assert _cls(red_age=timedelta(days=28)) is FileClass.OLDER_RED

    def test_red_just_past_older_window_is_rest(self):
        assert _cls(red_age=timedelta(days=28, seconds=1)) is FileClass.REST

    def test_guard(self):
        assert _cls(guard=True) is FileClass.GUARD

    def test_rest(self):
        assert _cls() is FileClass.REST

    def test_changed_beats_gate_only(self):
        assert _cls(changed=True, gate_only=True) is FileClass.CHANGED

    def test_gate_only_beats_recent_red(self):
        assert _cls(gate_only=True, red_age=timedelta(days=1)) is FileClass.GATE_ONLY

    def test_recent_red_beats_guard(self):
        assert _cls(red_age=timedelta(days=1), guard=True) is FileClass.RECENT_RED

    def test_older_red_beats_guard(self):
        assert _cls(red_age=timedelta(days=20), guard=True) is FileClass.OLDER_RED

    def test_stale_red_guard_is_guard(self):
        assert _cls(red_age=timedelta(days=40), guard=True) is FileClass.GUARD


class TestValueArithmetic:
    """The §6.1 worked numbers at F=25, g=0.05, K=0.05, U=38954 test-seconds."""

    def test_recent_red_runs_at_700_seconds(self):
        assert _value(FileClass.RECENT_RED, 700.0) > 0

    def test_older_red_breaks_even_near_97_seconds(self):
        assert _value(FileClass.OLDER_RED, 97.0) >= 0
        assert _value(FileClass.OLDER_RED, 98.0) < 0

    def test_guard_breaks_even_near_6_3_seconds(self):
        assert _value(FileClass.GUARD, 6.3) >= 0
        assert _value(FileClass.GUARD, 6.4) < 0

    def test_rest_breaks_even_near_1_1_seconds(self):
        assert _value(FileClass.REST, 1.0) >= 0
        assert _value(FileClass.REST, 1.1) < 0

    def test_batch_of_twelve_runs_the_median_rest_file(self):
        assert _value(FileClass.REST, 3.45, members=12) == pytest.approx(9.5, abs=0.1)


class TestFlakeTerm:
    def test_zero_rate_equals_absent_rate(self):
        assert _value(FileClass.GUARD, 2.0, flake_rate=0.0) == _value(FileClass.GUARD, 2.0)

    def test_rate_lowers_value_by_rate_times_k_times_u(self):
        drop = _value(FileClass.GUARD, 2.0) - _value(FileClass.GUARD, 2.0, flake_rate=0.01)
        assert drop == pytest.approx(0.01 * 0.05 * FULL_RUN_SECONDS)


class TestValueTotality:
    def test_class_without_hazard_is_infinitely_valuable(self):
        assert _value(FileClass.REST, 5.0, fit=model_fit(hazard={})) == math.inf

    def test_unpriced_class_is_infinitely_valuable(self):
        assert _value(FileClass.CHANGED, 5.0) == math.inf


class TestFitModel:
    def _fit_of(self, *, file_runs=(), flaky_reds=(), exposure=(), catches=(), start=START_HAZARDS, prior=15):
        return fit_model(file_runs, flaky_reds, exposure, catches, start, prior, fitted_at=_NOW)

    def test_no_rows_gives_the_start_hazards(self):
        fit = self._fit_of()
        for cls in PRICED_CLASSES:
            assert fit.hazard[cls] == pytest.approx(START_HAZARDS.for_class(cls), rel=1e-12)
            assert fit.catches[cls] == 0
        assert fit.flake_rate is None
        assert fit.full_run_seconds == 0
        assert dict(fit.seconds) == {}
        assert fit.fitted_at == _NOW

    def test_hazard_blends_prior_catches_and_exposure(self):
        start = StartHazards(recent_red=1e-3, older_red=1e-4, guard=1e-5, rest=1e-6)
        fit = self._fit_of(
            start=start,
            exposure=(
                ClassExposure(FileClass.OLDER_RED, 30_000),
                ClassExposure(FileClass.OLDER_RED, 20_000),
                ClassExposure(FileClass.GUARD, 500_000),
            ),
            catches=tuple(Catch(FileClass.OLDER_RED, f'p{i}.py') for i in range(25))
            + (Catch(FileClass.GUARD, 'g.py'),),
        )
        # (15 + 25) / (15 / 1e-4 + 50_000) and (15 + 1) / (15 / 1e-5 + 500_000)
        assert fit.hazard[FileClass.OLDER_RED] == pytest.approx(2e-4)
        assert fit.hazard[FileClass.GUARD] == pytest.approx(8e-6)
        assert fit.catches[FileClass.OLDER_RED] == 25
        assert fit.catches[FileClass.GUARD] == 1
        assert fit.hazard[FileClass.REST] == pytest.approx(1e-6)

    def test_seconds_is_the_mean_of_per_run_sums(self):
        fit = self._fit_of(file_runs=(
            FileRun('a.py', 'r1', 2.0),
            FileRun('a.py', 'r1', 1.0),
            FileRun('a.py', 'r2', 5.0),
            FileRun('b.py', 'r1', 1.5),
        ))
        assert dict(fit.seconds) == {'a.py': pytest.approx(4.0), 'b.py': pytest.approx(1.5)}
        assert fit.full_run_seconds == pytest.approx(5.5)

    def test_flake_rate_is_flaky_reds_over_executions(self):
        fit = self._fit_of(
            file_runs=(FileRun('a.py', 'r1', 1.0), FileRun('a.py', 'r2', 1.0), FileRun('b.py', 'r1', 1.0)),
            flaky_reds=(FlakyRed('a.py'), FlakyRed('never_run.py')),
        )
        assert fit.flake_rate == {'a.py': pytest.approx(0.5), 'b.py': 0.0}

    def test_fit_id_is_zero_until_stored(self):
        assert self._fit_of().fit_id == 0

    def test_mappings_do_not_alias_the_caller_dicts(self):
        seconds = {'a.py': 1.0}
        hazard = {FileClass.REST: 1e-6}
        fit = model_fit(seconds=seconds, hazard=hazard)
        seconds['b.py'] = 2.0
        hazard[FileClass.GUARD] = 1e-5
        assert dict(fit.seconds) == {'a.py': 1.0}
        assert dict(fit.hazard) == {FileClass.REST: 1e-6}


class TestScheduleParams:
    def test_bound_below_one_is_rejected(self):
        with pytest.raises(ValueError, match=r'bound_main_moves.*0'):
            ScheduleParams(_PRICES, bound_main_moves=0, recent_red_days=7, older_red_days=28)

    def test_older_window_shorter_than_recent_is_rejected(self):
        with pytest.raises(ValueError, match=r'older_red_days.*3.*recent_red_days.*7'):
            ScheduleParams(_PRICES, bound_main_moves=8, recent_red_days=7, older_red_days=3)


def _sighting(file='A/tests/test_a.py', at=_NOW, requests=('r1',), tasks=('t1',)) -> RedSighting:
    return RedSighting(file=file, observed_at=at, request_ids=frozenset(requests), task_ids=frozenset(tasks))


class TestCatchJoin:
    """§6.1's catch rule: two reds of one file join within the window when they share a request or a task."""

    def test_window_is_seven_days(self):
        assert timedelta(days=7) == CATCH_JOIN_WINDOW

    @pytest.mark.parametrize(
        ('later', 'joined'),
        [
            (_sighting(at=_NOW), True),
            (_sighting(at=_NOW + timedelta(days=7)), True),
            (_sighting(at=_NOW + timedelta(days=7, seconds=1)), False),
            (_sighting(at=_NOW - timedelta(seconds=1)), False),
            (_sighting(file='A/tests/test_b.py', at=_NOW + timedelta(days=1)), False),
            (_sighting(at=_NOW + timedelta(days=1), requests=('r2',), tasks=('t1',)), True),
            (_sighting(at=_NOW + timedelta(days=1), requests=('r1',), tasks=('t2',)), True),
            (_sighting(at=_NOW + timedelta(days=1), requests=('r2',), tasks=('t2',)), False),
        ],
        ids=['same_time', 'at_window', 'past_window', 'before', 'other_file', 'shared_task', 'shared_request',
             'disjoint'],
    )
    def test_joins(self, later, joined):
        assert joins(_sighting(), later) is joined

    def test_a_naive_time_is_refused(self):
        with pytest.raises(ValueError, match='observed_at'):
            _sighting(at=_NOW.replace(tzinfo=None))
