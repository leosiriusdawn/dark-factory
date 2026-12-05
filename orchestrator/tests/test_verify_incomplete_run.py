"""A verify result says, as a structured field, whether its run completed (task 11000).

``VerifyResult.incomplete_causes`` is non-empty only when the run failed and
every failing leg ended without a verdict.  Drives the real verify entry points
over real bash legs (``_verify_leg_scripts``).
"""

from __future__ import annotations

import json
import shlex
from pathlib import Path

import pytest
from _verify_leg_scripts import verify, verify_modules, write_leg
from _xdist_crash_fixtures import XDIST_CRASH_ATTRIBUTED_FAILED_OUTPUT

from orchestrator.verify import VerifyResult
from orchestrator.verify_event_channel import VERIFY_EVENT_LOG_ENV
from orchestrator.verify_runner import result_from_dict, result_to_dict

pytestmark = [pytest.mark.usefixtures('code_default_config'), pytest.mark.medium]

PASSES = 'exit 0\n'
KILLED = 'kill -9 $$\n'
ORDINARY_FAILURE = 'FAILED tests/test_x.py::test_y - AssertionError'
GENUINE_FAILURE = f'echo {shlex.quote(ORDINARY_FAILURE)}\nexit 1\n'
LINT_FAILURE = 'echo "x.py:1:1: F401 unused import"\nexit 1\n'
SURVIVING_FAILURE = 'FAILED orchestrator/tests/test_x.py::test_real - AssertionError\n'


@pytest.fixture(autouse=True)
def _no_ambient_channel(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(VERIFY_EVENT_LOG_ENV, raising=False)


def printing(output: str) -> str:
    """Leg lines printing *output* verbatim, then failing."""
    return f'printf %s {shlex.quote(output)}\nexit 1\n'


def channel_record(**fields: object) -> str:
    return json.dumps({'v': 1, 'ts_ns': 1, 'pid': 1, **fields})


def run_all_with_one_killed_member(worktree: Path) -> str:
    """Leg lines appending a run_all whose only failed member ended rc 124, then failing."""
    records = worktree / 'run_all.events.jsonl'
    records.write_text('\n'.join([
        channel_record(
            event='run_start', run_id='r', scope='all', branch='pool', discovered=1,
        ),
        channel_record(
            event='member_finish', member='slow.sh', attempt=1, rc=124, verdict='FAIL',
            duration_ms=1, fail_detail=[], fail_detail_omitted=0,
        ),
        channel_record(
            event='run_finish', discovered=1, failures=1, failed=['slow.sh'], flaky=[],
            skipped=[], interrupted=False, names_omitted=0,
        ),
    ]) + '\n')
    return f'cat {shlex.quote(str(records))} >> "${VERIFY_EVENT_LOG_ENV}"\nexit 1\n'


@pytest.mark.asyncio
async def test_a_killed_test_leg_beside_passing_lint_and_type_is_killed(tmp_path: Path) -> None:
    write_leg(tmp_path, 'test_leg.sh', KILLED)
    write_leg(tmp_path, 'lint_leg.sh', PASSES)
    write_leg(tmp_path, 'type_leg.sh', PASSES)

    result = await verify(tmp_path, lint=True, type_check=True)

    assert result.incomplete_causes == ['killed']


@pytest.mark.timing(reason='the verify command timeout path is the behaviour under test')
@pytest.mark.asyncio
async def test_a_test_leg_past_its_command_timeout_timed_out(tmp_path: Path) -> None:
    write_leg(tmp_path, 'test_leg.sh', 'sleep 120\n')

    result = await verify(
        tmp_path, verify_command_timeout_secs=1.0, verify_timeout_retries=0,
    )

    assert result.incomplete_causes == ['timed_out']


@pytest.mark.parametrize(
    ('output', 'expected'),
    [
        pytest.param(XDIST_CRASH_ATTRIBUTED_FAILED_OUTPUT, ['worker_died'], id='nothing-survived'),
        pytest.param(
            XDIST_CRASH_ATTRIBUTED_FAILED_OUTPUT + SURVIVING_FAILURE, [],
            id='a-genuine-failure-survived',
        ),
    ],
)
@pytest.mark.asyncio
async def test_a_worker_death_truncated_session_completes_only_with_a_surviving_failure(
    tmp_path: Path, output: str, expected: list[str],
) -> None:
    write_leg(tmp_path, 'test_leg.sh', printing(output))

    result = await verify(tmp_path, role='merge', is_merge_verify=True)

    assert not result.passed
    assert result.incomplete_causes == expected


@pytest.mark.asyncio
async def test_a_run_all_whose_only_failed_member_was_killed_is_member_killed(
    tmp_path: Path,
) -> None:
    write_leg(tmp_path, 'test_leg.sh', run_all_with_one_killed_member(tmp_path))

    result = await verify(tmp_path)

    assert result.incomplete_causes == ['member_killed']


@pytest.mark.parametrize(
    ('test_leg', 'lint_leg', 'expected_passed'),
    [
        pytest.param(KILLED, LINT_FAILURE, False, id='killed-beside-a-failing-lint-leg'),
        pytest.param(GENUINE_FAILURE, PASSES, False, id='genuine-test-failure'),
        pytest.param(PASSES, PASSES, True, id='all-pass'),
    ],
)
@pytest.mark.asyncio
async def test_a_completed_failing_leg_or_a_pass_has_no_incomplete_cause(
    tmp_path: Path, test_leg: str, lint_leg: str, expected_passed: bool,
) -> None:
    write_leg(tmp_path, 'test_leg.sh', test_leg)
    write_leg(tmp_path, 'lint_leg.sh', lint_leg)

    result = await verify(tmp_path, lint=True)

    assert result.passed is expected_passed
    assert result.incomplete_causes == []


@pytest.mark.parametrize(
    ('legs', 'expected'),
    [
        pytest.param({'a': KILLED, 'b': GENUINE_FAILURE}, [], id='one-killed-one-failing'),
        pytest.param({'a': KILLED, 'b': KILLED}, ['killed'], id='both-killed'),
    ],
)
@pytest.mark.asyncio
async def test_a_multi_module_run_is_incomplete_only_when_every_failing_module_is(
    tmp_path: Path, legs: dict[str, str], expected: list[str],
) -> None:
    result = await verify_modules(tmp_path, legs)

    assert not result.passed
    assert result.incomplete_causes == expected


def _failed_result(*, incomplete_causes: list[str] | None) -> VerifyResult:
    return VerifyResult(
        passed=False, test_output='', lint_output='', type_output='', summary='',
        incomplete_causes=incomplete_causes,
    )


def test_incomplete_causes_round_trips_the_verify_runner_codec() -> None:
    result = _failed_result(incomplete_causes=['killed'])

    assert result_from_dict(result_to_dict(result)).incomplete_causes == ['killed']


def test_a_payload_without_incomplete_causes_reads_as_not_recorded() -> None:
    payload = result_to_dict(_failed_result(incomplete_causes=['killed']))
    del payload['incomplete_causes']

    assert result_from_dict(payload).incomplete_causes is None
