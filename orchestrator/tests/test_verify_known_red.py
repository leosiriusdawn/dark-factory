"""The pure subtraction of a known red from a verdict (task 12439, PRD §6.7 and §6.13 K4).

verify_known_red.subtract_known_red removes covered failing ids from a red; subtraction_refusal is
K4's single list of reds nothing may be subtracted from; reported_modules names the module test legs
whose report a landing may clear entries from.
"""
from __future__ import annotations

import dataclasses
import os
import sys
import textwrap
from pathlib import Path

import pytest
from shared.testing_own_time import run_on_own_time

from orchestrator.known_red_wire import CoveredCheck, WireCover
from orchestrator.verify import VerifyResult
from orchestrator.verify_evidence import (
    Leg,
    PerTestHit,
    PerTestTally,
    UnitOutcome,
    UnitTier,
    VerifyUnit,
    module_leg_name,
)
from orchestrator.verify_known_red import (
    SubtractionRefusal,
    reported_modules,
    subtract_known_red,
    subtraction_refusal,
    without_checks,
)

MODULE = 'orchestrator'
T_ID = 'tests/test_t.py::test_t'
V_ID = 'tests/test_v.py::test_v'
T = CoveredCheck(module=MODULE, test_id=T_ID, file='orchestrator/tests/test_t.py')
V = CoveredCheck(module=MODULE, test_id=V_ID, file='orchestrator/tests/test_v.py')
ROOT = 'a' * 40
_XDIST_RUN_OWN_TIME_BUDGET_SECS = 120.0

# The tail pytest-xdist prints when a worker dies under --max-worker-restart=0.
WORKER_DEATH_OUTPUT = (
    "[gw0] node down: Not properly terminated\n"
    "F\n"
    "replacing crashed worker gw0\n"
    "worker gw0 crashed and worker restarting disabled\n"
    "FAILED tests/test_t.py::test_t - worker 'gw0' crashed while running 'tests/test_t.py::test_t'\n"
    "1 failed, 3 passed in 1.20s\n"
)


def _unit(module: str | None, leg: Leg, outcome: UnitOutcome = UnitOutcome.RAN_RED) -> VerifyUnit:
    return VerifyUnit(module_leg_name(module, leg), UnitTier.MODULE, None, outcome)


def _red(*test_ids: str, **overrides) -> VerifyResult:
    fields = {
        'passed': False,
        'test_output': ''.join(f'FAILED {test_id} - AssertionError\n' for test_id in test_ids),
        'lint_output': '', 'type_output': '', 'summary': 'red', 'category': 'test',
        'failing_test_ids': list(test_ids),
        'failing_test_ids_by_module': {MODULE: list(test_ids)},
        'failing_leg_categories': ['test_failure'],
        'incomplete_causes': [],
        'units': (_unit(MODULE, Leg.TEST), _unit(MODULE, Leg.LINT, UnitOutcome.RAN_GREEN)),
    }
    fields.update(overrides)
    return VerifyResult(**fields)


def _cover(*checks: CoveredCheck) -> WireCover:
    return WireCover(root_sha=ROOT, checks=checks)


# ---------------------------------------------------------------------------
# subtract_known_red
# ---------------------------------------------------------------------------


def test_a_red_wholly_covered_passes_over_the_known_red():
    result = subtract_known_red(_red(T_ID), _cover(T))

    assert result.passed
    assert result.failing_test_ids == []
    assert result.failing_test_ids_by_module == {MODULE: []}
    assert result.over_known_red == (T,)


def test_scenario_26_a_red_partly_covered_keeps_only_the_rest():
    result = subtract_known_red(_red(T_ID, V_ID), _cover(T))

    assert not result.passed
    assert result.failing_test_ids == [V_ID]
    assert result.failing_test_ids_by_module == {MODULE: [V_ID]}
    assert result.over_known_red == (T,)


def _hinted_red(*printed: str) -> VerifyResult:
    """A red failing T then V, whose output prints T's FAILED line as *printed* and whose hint names it."""
    output = ''.join(f'FAILED {node_id} - AssertionError\n' for node_id in (*printed, V_ID))
    return _red(T_ID, V_ID, test_output=output, cause_hint=f'FAILED {printed[0]} - AssertionError')


@pytest.mark.parametrize('printed_t', [
    pytest.param(T_ID, id='module_relative'),
    pytest.param(f'{MODULE}/{T_ID}', id='repo_relative'),
    pytest.param(f'{T_ID}@serial', id='xdist_group'),
])
def test_a_partly_covered_red_hints_only_what_still_fails(printed_t: str):
    red = _hinted_red(printed_t)

    result = subtract_known_red(red, _cover(T))

    assert result.failing_test_ids == [V_ID]
    assert result.cause_hint == f'FAILED {V_ID} - AssertionError'
    assert result.test_output == red.test_output


def test_the_same_relative_id_failing_in_another_module_stays_counted_but_leaves_the_hint():
    output = f'FAILED {T_ID} - AssertionError\nFAILED {T_ID} - AssertionError\nFAILED {V_ID} - AssertionError\n'
    red = _red(
        T_ID, V_ID, test_output=output,
        failing_test_ids_by_module={MODULE: [T_ID, V_ID], 'shared': [T_ID]},
        units=(_unit(MODULE, Leg.TEST), _unit('shared', Leg.TEST)),
    )

    result = subtract_known_red(red, _cover(T))

    assert result.failing_test_ids == [T_ID, V_ID]
    assert result.failing_test_ids_by_module == {MODULE: [V_ID], 'shared': [T_ID]}
    assert result.cause_hint == f'FAILED {V_ID} - AssertionError'


def test_a_rest_printing_no_failed_line_hints_the_tally_not_the_passed_over_check():
    tally = '==================== 1 failed, 5 passed, 1 error in 1.00s ===================='
    output = '\n'.join([
        '==================== ERRORS ====================',
        '__________ ERROR at setup of test_v __________',
        'E   RuntimeError: fixture broke',
        '==================== FAILURES ====================',
        '__________ test_t __________',
        'E   AssertionError: t broke',
        '==================== short test summary info ====================',
        f'FAILED {T_ID} - AssertionError: t broke',
        f'ERROR {V_ID} - RuntimeError: fixture broke',
        tally,
    ])

    result = subtract_known_red(_red(T_ID, V_ID, test_output=output), _cover(T))

    assert result.failing_test_ids == [V_ID]
    assert result.cause_hint == tally
    assert 'test_t' not in result.cause_hint


def test_a_lone_carriage_return_in_captured_output_is_not_a_line_break():
    output = '\n'.join([
        f'FAILED {T_ID} - AssertionError',
        'progress 50%\rERROR: captured, not at column 0',
        'E   RuntimeError: fixture broke',
        f'ERROR {V_ID} - RuntimeError: fixture broke',
    ])

    result = subtract_known_red(_red(T_ID, V_ID, test_output=output), _cover(T))

    assert result.cause_hint == 'E   RuntimeError: fixture broke'


def test_a_wholly_covered_red_carries_no_hint():
    result = subtract_known_red(_red(T_ID, cause_hint=f'FAILED {T_ID} - AssertionError'), _cover(T))

    assert result.passed
    assert result.cause_hint == ''


def test_a_red_with_nothing_covered_keeps_its_hint():
    red = _hinted_red(T_ID)

    elsewhere = CoveredCheck(module=MODULE, test_id='tests/test_w.py::test_w', file='orchestrator/tests/test_w.py')

    assert subtract_known_red(red, _cover(elsewhere)).cause_hint == f'FAILED {T_ID} - AssertionError'


@pytest.mark.parametrize(
    ('printed', 'junit'),
    [
        pytest.param(T_ID, 'tests.test_t::test_t', id='function'),
        pytest.param('tests/test_t.py::TestX::test_y', 'tests.test_t.TestX::test_y', id='class_method'),
        pytest.param('tests/test_t.py::test_p[1]', 'tests.test_t::test_p[1]', id='parametrized'),
        pytest.param(T_ID, f'{MODULE}.tests.test_t::test_t', id='repo_rootdir'),
    ],
)
def test_a_junit_spelled_failing_id_matches_its_printed_check(printed: str, junit: str):
    check = CoveredCheck(module=MODULE, test_id=printed, file='orchestrator/tests/test_t.py')
    unrelated = 'tests.test_v::test_v'

    result = subtract_known_red(_red(junit, unrelated), _cover(check))

    assert not result.passed
    assert result.failing_test_ids == [unrelated]
    assert result.failing_test_ids_by_module == {MODULE: [unrelated]}
    assert result.over_known_red == (check,)


def test_a_cover_of_nothing_failing_or_no_cover_leaves_the_red_unchanged():
    red = _red(V_ID)

    assert subtract_known_red(red, _cover(T)) == red
    assert subtract_known_red(red, _cover(T)).over_known_red == ()
    assert subtract_known_red(red, None) is red


def test_a_cover_in_another_module_does_not_match():
    other = CoveredCheck(module='shared', test_id=T_ID, file='shared/tests/test_t.py')

    assert subtract_known_red(_red(T_ID), _cover(other)) == _red(T_ID)


def test_a_non_collecting_id_is_never_subtracted():
    non_collecting = 'tests/test_f.py'
    covered_file = CoveredCheck(module=MODULE, test_id=non_collecting, file='orchestrator/tests/test_f.py')

    red = _red(non_collecting)

    assert subtract_known_red(red, _cover(covered_file)) == red


# ---------------------------------------------------------------------------
# subtraction_refusal: K4's single list
# ---------------------------------------------------------------------------


def test_a_complete_test_red_is_not_refused():
    assert subtraction_refusal(_red(T_ID)) is None


@pytest.mark.parametrize(
    ('red', 'reason'),
    [
        (_red(T_ID, timed_out=True), SubtractionRefusal.TIMED_OUT),
        (_red(T_ID, units=(_unit(MODULE, Leg.TEST), _unit(MODULE, Leg.LINT))), SubtractionRefusal.RED_NON_TEST_UNIT),
        (_red(T_ID, units=(_unit(MODULE, Leg.TEST), _unit(MODULE, Leg.TYPE))), SubtractionRefusal.RED_NON_TEST_UNIT),
        (_red(T_ID, units=(_unit(MODULE, Leg.TEST), _unit('shared', Leg.TEST))), SubtractionRefusal.UNREPORTED_TEST_LEG),
        (_red(T_ID, failing_test_ids=None, failing_test_ids_by_module=None), SubtractionRefusal.IDS_UNRECORDED),
        (_red(T_ID, units=None), SubtractionRefusal.UNITS_UNRECORDED),
        (_red(T_ID, test_output=WORKER_DEATH_OUTPUT), SubtractionRefusal.WORKER_DEATH),
        (_red(T_ID, incomplete_causes=['infra_kill']), SubtractionRefusal.INCOMPLETE),
        (_red(T_ID, failing_leg_categories=['test_failure', 'infra_kill']), SubtractionRefusal.LEG_CATEGORY),
        (_red(T_ID, failing_leg_categories=None), SubtractionRefusal.LEG_CATEGORY),
    ],
    ids=[
        'timed_out', 'red_lint', 'red_type', 'unreported_leg', 'ids_none', 'units_none', 'worker_death',
        'incomplete', 'other_category', 'categories_none',
    ],
)
def test_each_refusal_names_its_reason_and_subtracts_nothing(red, reason):
    assert subtraction_refusal(red) is reason
    assert subtract_known_red(red, _cover(T)) is red


def test_scenario_45_a_truncated_session_is_refused():
    truncated = (
        'tests/test_a.py ..F\n'
        '[gw1] [ 40%] PASSED tests/test_b.py::test_b\n'
        '!!!!!!!!!!!!!!!!!!!! xdist.dsession.Interrupted: maximum crashed workers reached: 1 !!!!!!!!!!!!!!!!!!!!\n'
        '1 failed, 2 passed in 0.50s\n'
    )
    red = _red(T_ID, test_output=truncated)

    assert subtraction_refusal(red) in (SubtractionRefusal.WORKER_DEATH, SubtractionRefusal.TRUNCATED_SESSION)
    assert subtract_known_red(red, _cover(T)) is red


# ---------------------------------------------------------------------------
# reported_modules
# ---------------------------------------------------------------------------


def test_reported_modules_are_the_test_legs_that_ran_and_wrote_a_report():
    red = _red(T_ID, units=(
        _unit(MODULE, Leg.TEST),
        _unit('shared', Leg.TEST, UnitOutcome.RAN_GREEN),
        _unit('escalation', Leg.TEST, UnitOutcome.CACHE_HIT),
        _unit('scripts', Leg.LINT, UnitOutcome.RAN_GREEN),
    ))

    assert reported_modules(red) == frozenset({MODULE, 'shared'})


def test_no_module_reported_without_a_junit_report_or_after_a_worker_death():
    assert reported_modules(_red(T_ID, failing_test_ids=None, failing_test_ids_by_module=None)) == frozenset()
    assert reported_modules(_red(T_ID, test_output=WORKER_DEATH_OUTPUT)) == frozenset()


def test_a_leg_a_per_test_replay_served_does_not_report():
    replay = PerTestTally(
        cache_hit=1, would_hit=0, ran_green=3, ran_red=0, hits=(PerTestHit(T_ID, 7),), leaks=(),
    )
    replayed = dataclasses.replace(_unit('shared', Leg.TEST, UnitOutcome.RAN_GREEN), tests=replay)
    red = _red(T_ID, units=(_unit(MODULE, Leg.TEST), replayed))

    assert reported_modules(red) == frozenset({MODULE})


def test_a_red_leg_missing_from_the_by_module_map_wrote_no_report():
    red = _red(T_ID, units=(_unit(MODULE, Leg.TEST), _unit('shared', Leg.TEST)))

    assert reported_modules(red) == frozenset({MODULE})


# ---------------------------------------------------------------------------
# without_checks
# ---------------------------------------------------------------------------


def test_without_checks_removes_exactly_those_ids():
    result = without_checks(_red(T_ID, V_ID), [T])

    assert result.failing_test_ids == [V_ID]
    assert result.failing_test_ids_by_module == {MODULE: [V_ID]}
    assert result.over_known_red == ()
    assert not result.passed


# ---------------------------------------------------------------------------
# Open question 10: what an xdist worker death really exits with
# ---------------------------------------------------------------------------


@pytest.mark.large
def test_q10_an_xdist_worker_death_exits_1_like_a_test_failure_and_only_its_output_refuses_it(tmp_path: Path):
    """Measured 2026-12-23 (pytest 9.0.3, xdist 3.8.0): exit status 1, the same as a plain test failure.

    So the exit status cannot tell a worker death from a red; K4's refusal rests on verify.py's output detectors.
    """
    package = tmp_path / 'q10pkg'
    package.mkdir()
    (package / 'test_q10.py').write_text(textwrap.dedent('''
        import os


        def test_dies():
            os._exit(1)


        def test_passes():
            assert True
    '''))
    env = {key: value for key, value in os.environ.items() if not key.startswith('PYTEST_')}
    proc = run_on_own_time(
        [sys.executable, '-m', 'pytest', '-n', '2', '--max-worker-restart=0', '-p', 'no:cacheprovider', str(package)],
        budget=_XDIST_RUN_OWN_TIME_BUDGET_SECS, cwd=tmp_path, env=env,
    )
    output = proc.stdout + proc.stderr

    assert proc.returncode == 1, f'measured exit status {proc.returncode}; output:\n{output}'
    red = _red('test_q10.py::test_dies', test_output=output)
    assert subtraction_refusal(red) in (SubtractionRefusal.WORKER_DEATH, SubtractionRefusal.TRUNCATED_SESSION), (
        f'measured exit status {proc.returncode}; output:\n{output}'
    )
