"""``offline_lane_nextest.py``: how the numeric leg's nextest output names its failing tests.

The ids are spelled as reify's leg-native confirm spells them, so the lane's
detect evidence and reify's outcome record name a test the same way.
"""

from __future__ import annotations

import pytest
from _nextest_detect_output import DETECT_LINES, DETECT_TEXT, STARVED_CLEARED_IDS

from orchestrator.offline_lane_nextest import is_nextest_timeout, nextest_failures
from orchestrator.offline_lane_records import FIRST_LINE_MAX_CHARS, FailureRecord

_DEBUG_FINISHED = '    Finished `test` profile [unoptimized + debuginfo] target(s) in 3m 33s'
_RELEASE_FINISHED = '    Finished `release` profile [optimized] target(s) in 3m 40s'
_STARTING = '    Starting 134 tests across 8 binaries (1382 tests and 781 binaries skipped)'


def _run(*body: str, finished: str | None = _RELEASE_FINISHED) -> str:
    head = [] if finished is None else [finished]
    return '\n'.join([*head, _STARTING, *body])


def _timeout_lines() -> list[str]:
    return [line.strip() for line in DETECT_LINES if line.strip().startswith('TIMEOUT')]


class TestTheObservedDetect:
    def test_each_timeout_is_one_record_spelled_as_reifys_confirm_spells_it(self):
        failures = nextest_failures(DETECT_TEXT)

        assert {failure.node for failure in failures} == set(STARVED_CLEARED_IDS)
        assert len(failures) == len(STARVED_CLEARED_IDS)
        assert all(failure.kind == 'failed' for failure in failures)
        assert {failure.first_line for failure in failures} == set(_timeout_lines())

    def test_a_record_carries_its_own_stripped_status_line(self):
        by_node = {failure.node: failure.first_line for failure in nextest_failures(DETECT_TEXT)}

        assert by_node['default_parallel_tolerance_equivalent_across_repeated_runs (debug profile)'] == (
            'TIMEOUT [2165.393s] (40/41) reify-solver-elastic::determinism '
            'default_parallel_tolerance_equivalent_across_repeated_runs'
        )
        assert by_node['snapshot_function_wider::a_measure_over_a_shape_walked_joined'] == (
            'TIMEOUT [2161.392s] ( 55/134) reify-eval-core::eval_core '
            'snapshot_function_wider::a_measure_over_a_shape_walked_joined'
        )

    def test_the_summary_relist_adds_no_duplicate(self):
        failures = nextest_failures(DETECT_TEXT)

        assert len(set(failures)) == len(failures)


@pytest.mark.parametrize(
    'line',
    [
        '        PASS [   3.505s] ( 1/41) reify-eval::tensegrity_t0a tensegrity_surfaces_emits_two_tagged_facets',
        '        SLOW [>2040.000s] (─────) reify-solver-elastic::determinism default_parallel',
        ' TERMINATING [>2160.000s] (─────) reify-solver-elastic::determinism default_parallel',
        '     Summary [2224.999s] 41 tests run: 39 passed (5 slow), 2 timed out, 1475 skipped',
        ' Nextest run ID 7541818c-d19d-4dfd-81f1-ffd95c0cdafd with nextest profile: default',
        '   Compiling reify-eval v0.1.0 (/wt/crates/reify-eval)',
        'error: test run failed',
    ],
    ids=['pass', 'slow', 'terminating', 'summary', 'run-id', 'cargo', 'error'],
)
def test_a_line_that_is_no_failing_status_records_nothing(line: str):
    assert nextest_failures(_run(line)) == ()


@pytest.mark.parametrize(
    ('line', 'test'),
    [
        (
            '        FAIL [  12.194s] ( 63/134) reify-eval-core::eval_core '
            'snapshot_function_wider::a_slow_node_read_by_a_cell_walked_with_a_fault',
            'snapshot_function_wider::a_slow_node_read_by_a_cell_walked_with_a_fault',
        ),
        ('     SIGTERM [ 285.515s] (106/134) reify-eval-core::eval_core store_validity_wider::x', 'store_validity_wider::x'),
        ('   LEAK-FAIL [   0.412s] (  7/134) reify-eval::leaks a_leaky_test', 'a_leaky_test'),
        ('  TRY 2 FAIL [   1.000s] (  3/134) reify-eval::retry a_retried_test', 'a_retried_test'),
        ('     TIMEOUT [2160.248s] reify-eval-core::eval_core store_validity_wider::y', 'store_validity_wider::y'),
    ],
    ids=['fail', 'signal', 'leak-fail', 'retry', 'no-counter'],
)
def test_a_failing_status_line_is_recorded_with_its_own_stripped_line(line: str, test: str):
    assert nextest_failures(_run(line)) == (FailureRecord(test, 'failed', line.strip()),)


def test_a_failing_line_before_any_run_starts_records_nothing():
    line = '     TIMEOUT [2160.248s] (1/9) reify-eval-core::eval_core store_validity_wider::y'

    assert nextest_failures('\n'.join([_RELEASE_FINISHED, line])) == ()


def test_a_run_with_no_cargo_profile_before_it_records_nothing():
    line = '     TIMEOUT [2160.248s] (1/9) reify-eval-core::eval_core store_validity_wider::y'

    assert nextest_failures(_run(line, finished=None)) == ()


def test_a_profile_line_in_a_tests_captured_output_does_not_respell_its_run():
    first = '     TIMEOUT [2160.248s] (1/9) reify-eval-core::eval_core first'
    second = '     TIMEOUT [2160.248s] (2/9) reify-eval-core::eval_core second'

    failures = nextest_failures(_run(first, _RELEASE_FINISHED, second, finished=_DEBUG_FINISHED))

    assert [failure.node for failure in failures] == ['first (debug profile)', 'second (debug profile)']


def test_a_long_status_line_is_cut_to_the_first_line_cap():
    test = 'a' * (2 * FIRST_LINE_MAX_CHARS)
    line = f'     TIMEOUT [2160.248s] (1/9) reify-eval-core::eval_core {test}'

    [failure] = nextest_failures(_run(line))

    assert failure.node == test
    assert failure.first_line == line.strip()[:FIRST_LINE_MAX_CHARS]


def test_empty_output_records_nothing():
    assert nextest_failures('') == ()


_TIMEOUT_LINE = (
    'TIMEOUT [2165.393s] (40/41) reify-solver-elastic::determinism '
    'default_parallel_tolerance_equivalent_across_repeated_runs'
)


class TestIsNextestTimeout:
    def test_a_stored_timeout_first_line_is_one(self):
        first_lines = {failure.first_line for failure in nextest_failures(DETECT_TEXT)}

        assert _TIMEOUT_LINE in first_lines
        assert all(is_nextest_timeout(line) for line in first_lines)

    @pytest.mark.parametrize(
        'line',
        [
            'TIMEOUT [2160.248s] reify-eval-core::eval_core store_validity_wider::x',
            'TRY 2 TIMEOUT [ 12.000s] (3/9) b t',
            _TIMEOUT_LINE[:60],
        ],
        ids=['no-counter', 'retry', 'cut-mid-name'],
    )
    def test_a_terminate_after_timeout_is_one(self, line: str):
        assert is_nextest_timeout(line)

    @pytest.mark.parametrize(
        'line',
        [
            'FAIL [  12.194s] ( 63/134) reify-eval-core::eval_core x',
            'SIGTERM [ 285.515s] (106/134) reify-eval-core::eval_core x',
            'SIGKILL [ 285.515s] (106/134) reify-eval-core::eval_core x',
            'LEAK-FAIL [   0.412s] (  7/134) reify-eval::leaks x',
            'ABORT [   0.412s] (  7/134) reify-eval::aborts x',
            'TERMINATING [>2160.000s] (─────) b t',
            'SLOW [>2040.000s] (─────) b t',
            'panicked at x: TIMEOUT [1.0s] b t',
            'TimeoutError: x',
            '',
        ],
        ids=[
            'fail', 'sigterm', 'sigkill', 'leak-fail', 'abort', 'terminating', 'slow', 'quoted-mid-line',
            'timeout-error', 'empty',
        ],
    )
    def test_anything_else_is_not(self, line: str):
        assert not is_nextest_timeout(line)
