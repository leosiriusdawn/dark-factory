"""Whether a lane test's failing evidence is explained by starvation: ``offline_lane_starvation``'s rules.

PRD ``plans/offline-lane-red-path-prd.md`` D6, amended by task 12679.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from _lane_episode_fakes import PYTEST_TIMEOUT_LINE, QUIET_WINDOW, STARVED_WINDOW
from shared.testing_own_time import OwnTimeExceeded, Reading, WallLimitExceeded

from orchestrator.offline_lane_records import FailureRecord, RunRecord, WindowPressure
from orchestrator.offline_lane_starvation import (
    HostStallSnapshot,
    explained_by_starvation,
    host_pressure_totals,
    is_harness_timeout,
    starved,
    window_pressure,
)

A = 'tests/test_a.py::test_one'
NUMERIC = 'default_parallel_tolerance_equivalent_across_repeated_runs (debug profile)'
NEXTEST_TIMEOUT_LINE = (
    'TIMEOUT [2165.393s] (40/41) reify-solver-elastic::determinism '
    'default_parallel_tolerance_equivalent_across_repeated_runs'
)
NEXTEST_FAIL_LINE = (
    'FAIL [  12.194s] ( 63/134) reify-eval-core::eval_core '
    'snapshot_function_wider::a_slow_node_read_by_a_cell_walked_with_a_fault'
)
NEXTEST_SIGNAL_LINE = 'SIGTERM [ 285.515s] (106/134) reify-eval-core::eval_core store_validity_wider::x'
B = 'tests/test_b.py::test_two'
T0 = datetime(2026, 12, 9, 20, 0, tzinfo=UTC)

_BEFORE = HostStallSnapshot(at_secs=0, cpu_some_us=0, io_some_us=0)
_AFTER = HostStallSnapshot(at_secs=100, cpu_some_us=60_000_000, io_some_us=25_000_000)


def _qualified(exc: BaseException) -> str:
    return f'{type(exc).__module__}.{type(exc).__qualname__}: {exc}'


_READING = Reading(elapsed=40.0, on_cpu=1.0, run_delay=35.0, state='R', uncredited=0.5)


def _run(
    phase: str,
    *,
    failing: dict[str, str] | None = None,
    also: tuple[FailureRecord, ...] = (),
    pressure: WindowPressure | None = STARVED_WINDOW,
) -> RunRecord:
    failures = tuple(FailureRecord(node, 'failed', line) for node, line in (failing or {}).items()) + also
    return RunRecord(
        command='integration',
        leg='generic',
        head='a1' * 20,
        phase=phase,
        started_at=T0,
        ended_at=T0,
        returncode=1 if failures else 0,
        ended_by='exit',
        output_path=f'/records/{phase}.log',
        junit_path=None,
        failures=failures,
        ids_available=True,
        outcomes=None,
        session_complete=True,
        probe=None,
        pressure=pressure,
    )


class TestWindowPressure:
    def test_the_counter_deltas_over_the_elapsed_window_are_the_mean_stall_percentages(self) -> None:
        assert window_pressure(_BEFORE, _AFTER) == WindowPressure(60.0, 25.0)

    @pytest.mark.parametrize(
        ('before', 'after'),
        [(None, _AFTER), (_BEFORE, None), (None, None)],
        ids=['no-before', 'no-after', 'neither'],
    )
    def test_a_missing_side_gives_no_reading(
        self, before: HostStallSnapshot | None, after: HostStallSnapshot | None
    ) -> None:
        assert window_pressure(before, after) is None

    @pytest.mark.parametrize('at_secs', [0, -5])
    def test_a_window_with_no_elapsed_time_gives_no_reading(self, at_secs: float) -> None:
        assert window_pressure(_BEFORE, HostStallSnapshot(at_secs, 1, 1)) is None

    @pytest.mark.parametrize(
        'after',
        [HostStallSnapshot(100, -1, 0), HostStallSnapshot(100, 0, -1)],
        ids=['cpu-backwards', 'io-backwards'],
    )
    def test_a_counter_that_went_backwards_gives_no_reading(self, after: HostStallSnapshot) -> None:
        assert window_pressure(_BEFORE, after) is None

    def test_a_reading_is_clamped_at_one_hundred_percent(self) -> None:
        after = HostStallSnapshot(at_secs=10, cpu_some_us=11_000_000, io_some_us=10_500_000)
        assert window_pressure(_BEFORE, after) == WindowPressure(100.0, 100.0)


def _psi(total: int) -> str:
    return (
        f'some avg10=1.50 avg60=2.00 avg300=3.00 total={total}\n'
        f'full avg10=0.00 avg60=0.00 avg300=0.00 total=7\n'
    )


class TestHostPressureTotals:
    def test_the_cpu_and_io_some_totals_are_read_at_the_clocks_instant(self) -> None:
        files = {'cpu': _psi(123_456), 'io': _psi(789)}

        totals = host_pressure_totals(read=files.__getitem__, clock=lambda: 42.5)

        assert totals == HostStallSnapshot(at_secs=42.5, cpu_some_us=123_456, io_some_us=789)

    def test_an_unreadable_file_raises_for_the_launch_to_log(self) -> None:
        def read(name: str) -> str:
            raise OSError(f'no /proc/pressure/{name}')

        with pytest.raises(OSError, match='no /proc/pressure/cpu'):
            host_pressure_totals(read=read, clock=lambda: 1.0)

    def test_a_file_carrying_no_total_raises_for_the_launch_to_log(self) -> None:
        files = {'cpu': _psi(1), 'io': 'some avg10=0.00 avg60=0.00 avg300=0.00\n'}

        with pytest.raises(ValueError, match='io pressure carries no stall total'):
            host_pressure_totals(read=files.__getitem__, clock=lambda: 1.0)


class TestStarved:
    @pytest.mark.parametrize(
        ('pressure', 'expected'),
        [
            (WindowPressure(30.0, 0.0), True),
            (WindowPressure(57.1, 0.0), True),
            (WindowPressure(29.99, 99.0), False),
            (None, False),
        ],
        ids=['at-threshold', 'above', 'below-whatever-the-io', 'no-reading'],
    )
    def test_a_window_is_starved_at_or_above_the_threshold(
        self, pressure: WindowPressure | None, expected: bool
    ) -> None:
        assert starved(pressure) is expected


class TestIsHarnessTimeout:
    @pytest.mark.parametrize(
        'line',
        [
            PYTEST_TIMEOUT_LINE,
            f'failed on teardown with "{PYTEST_TIMEOUT_LINE}"',
            _qualified(OwnTimeExceeded(budget=5.0, reading=_READING)),
            _qualified(WallLimitExceeded(wall_limit=60.0, reading=_READING)),
            'textual.pilot.WaitForScreenTimeout: Timed out while waiting for widgets to process pending messages.',
            'textual.pilot.WaitForScreenTimeout',
            NEXTEST_TIMEOUT_LINE,
        ],
        ids=[
            'pytest-timeout', 'pytest-timeout-teardown', 'own-time', 'wall-limit', 'screen-wait', 'bare-name',
            'nextest-timeout',
        ],
    )
    def test_a_harness_wall_clock_bound_is_a_harness_timeout(self, line: str) -> None:
        assert is_harness_timeout(line)

    @pytest.mark.parametrize(
        'line',
        [
            'httpcore.ReadTimeout: timed out',
            "subprocess.TimeoutExpired: Command '['sleep', '9']' timed out after 5 seconds",
            'TimeoutError: x',
            'assert 12.56 < 5.0',
            f'AssertionError: child said {PYTEST_TIMEOUT_LINE}',
            'AssertionError: shared.testing_own_time.OwnTimeExceeded: after 4.00 s',
            'shared.testing_own_time.OwnTimeExceededElsewhere: x',
            NEXTEST_FAIL_LINE,
            NEXTEST_SIGNAL_LINE,
            '',
        ],
        ids=[
            'product-read-timeout',
            'subprocess-timeout',
            'bare-timeout-error',
            'timing-assertion',
            'quotes-pytest-timeout',
            'quotes-own-time',
            'longer-name',
            'nextest-fail',
            'nextest-signal',
            'empty',
        ],
    )
    def test_anything_else_is_not(self, line: str) -> None:
        assert not is_harness_timeout(line)


class TestExplainedByStarvation:
    def test_a_harness_timeout_in_a_starved_run_and_absence_from_another_is_explained(self) -> None:
        runs = [_run('detect', failing={A: PYTEST_TIMEOUT_LINE}), _run('confirm', pressure=QUIET_WINDOW)]
        assert explained_by_starvation(A, runs)

    def test_none_entries_are_skipped(self) -> None:
        assert explained_by_starvation(A, [_run('detect', failing={A: PYTEST_TIMEOUT_LINE}), None])

    def test_a_failure_in_an_unstarved_run_is_real_evidence(self) -> None:
        runs = [
            _run('detect', failing={A: PYTEST_TIMEOUT_LINE}),
            _run('confirm', failing={A: PYTEST_TIMEOUT_LINE}, pressure=QUIET_WINDOW),
        ]
        assert not explained_by_starvation(A, runs)

    def test_a_failure_in_a_run_with_no_reading_is_not_explained(self) -> None:
        runs = [
            _run('detect', failing={A: PYTEST_TIMEOUT_LINE}),
            _run('confirm', failing={A: PYTEST_TIMEOUT_LINE}, pressure=None),
        ]
        assert not explained_by_starvation(A, runs)

    def test_a_non_harness_failure_in_a_starved_run_is_not_explained(self) -> None:
        runs = [
            _run('detect', failing={A: PYTEST_TIMEOUT_LINE}),
            _run('confirm', failing={A: 'AssertionError: a'}),
        ]
        assert not explained_by_starvation(A, runs)

    def test_a_node_that_failed_in_no_run_is_not_explained(self) -> None:
        runs = [_run('detect', failing={B: PYTEST_TIMEOUT_LINE}), _run('confirm')]
        assert not explained_by_starvation(A, runs)

    def test_no_runs_explain_nothing(self) -> None:
        assert not explained_by_starvation(A, [])
        assert not explained_by_starvation(A, [None, None])

    def test_a_numeric_nodes_starved_nextest_timeouts_the_confirm_never_names_are_explained(self) -> None:
        detect = _run('detect', failing={NUMERIC: NEXTEST_TIMEOUT_LINE}, also=(
            FailureRecord(NUMERIC, 'failed', NEXTEST_TIMEOUT_LINE.replace('2165.393s', '2166.001s')),
        ))
        assert explained_by_starvation(NUMERIC, [detect, _run('confirm')])

    def test_a_numeric_node_that_also_failed_by_assertion_is_not_explained(self) -> None:
        detect = _run('detect', failing={NUMERIC: NEXTEST_TIMEOUT_LINE}, also=(
            FailureRecord(NUMERIC, 'failed', NEXTEST_FAIL_LINE),
        ))
        assert not explained_by_starvation(NUMERIC, [detect, _run('confirm')])
