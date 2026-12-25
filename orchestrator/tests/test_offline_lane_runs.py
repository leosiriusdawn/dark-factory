"""``offline_lane_runs.py``: where a lane command runs, and how the lane provisions its worktree.

``command_cwd`` keeps a lane command inside the offline-deep worktree;
``provision_worktree`` provisions that worktree, fail-open; every sub-run
records its window pressure from the meter it is given.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Awaitable, Callable, Iterator, Sequence
from functools import partial
from pathlib import Path

import pytest
from _canon_stub import canon_calls, canon_niceness, write_canon_stub
from _lane_episode_fakes import PYTEST_TIMEOUT_LINE
from _nextest_detect_output import DETECT_TEXT, STARVED_CLEARED_IDS
from _reify_confirm_contract import REIFY_REFUSED_LINE
from shared.lane_probe import (
    LANE_ROLE_VARIABLE,
    NO_VERDICT_READ,
    NO_VERDICT_VARIABLE,
    OFFLINE_LANE_ROLE,
)
from shared.verify_admission import nice_prefix

from orchestrator.build_canon import PRIMITIVE, UNPREFIXED, LegLauncher
from orchestrator.config import LaneCommand
from orchestrator.offline_lane_names import LEGACY_INFRA_COMMAND, LEGACY_NUMERIC_COMMAND
from orchestrator.offline_lane_nextest import nextest_failures
from orchestrator.offline_lane_records import (
    FailureRecord,
    Leg,
    Phase,
    RunRecord,
    RunRecordStore,
    WindowPressure,
)
from orchestrator.offline_lane_reify_confirm import NUMERIC_CONFIRM_IDS_EXIT, UNREPORTED_KIND_LINE
from orchestrator.offline_lane_runs import (
    INFRA_SCOPE,
    RUN_ALL_INFRA_SCRIPT,
    RUN_OFFLINE_DEEP_SCRIPT,
    OutputFormat,
    command_cwd,
    command_runner,
    confirm_runner,
    infra_runner,
    launch,
    provision_worktree,
    run_probe,
    suite_runner,
)
from orchestrator.offline_lane_starvation import (
    HostStallSnapshot,
    PressureMeter,
    explained_by_starvation,
    host_pressure_totals,
    is_harness_timeout,
)

pytestmark = pytest.mark.medium

_ESCAPES = 'outside the offline-deep worktree'


def test_command_cwd_refuses_a_cwd_resolving_outside_the_worktree(tmp_path: Path):
    worktree, outside = tmp_path / 'wt', tmp_path / 'outside'
    worktree.mkdir()
    outside.mkdir()
    (worktree / 'escape').symlink_to(outside)

    with pytest.raises(ValueError, match=_ESCAPES) as excinfo:
        command_cwd(worktree, LaneCommand(name='q', command='true', cwd='escape'))

    message = str(excinfo.value)
    assert 'offline-lane: q:' in message
    assert "'escape'" in message
    assert str(outside.resolve()) in message
    assert str(worktree.resolve()) in message


def test_command_cwd_refuses_an_escaping_cwd_that_skipped_load_validation(tmp_path: Path):
    worktree = tmp_path / 'wt'
    worktree.mkdir()
    unvalidated = LaneCommand(name='q', command='true').model_copy(update={'cwd': '..'})

    with pytest.raises(ValueError, match=_ESCAPES):
        command_cwd(worktree, unvalidated)


def test_command_cwd_keeps_an_in_tree_cwd(tmp_path: Path):
    worktree = tmp_path / 'wt'
    (worktree / 'sub').mkdir(parents=True)
    (worktree / 'link').symlink_to(worktree / 'sub')

    assert command_cwd(worktree, LaneCommand(name='q', command='true', cwd='sub')) == worktree / 'sub'
    assert command_cwd(worktree, LaneCommand(name='q', command='true', cwd='link')) == worktree / 'link'


def test_command_cwd_accepts_a_worktree_reached_through_a_symlink(tmp_path: Path):
    real = tmp_path / 'wt'
    (real / 'sub').mkdir(parents=True)
    worktree = tmp_path / 'wt-link'
    worktree.symlink_to(real)

    assert command_cwd(worktree, LaneCommand(name='q', command='true')) == worktree
    assert command_cwd(worktree, LaneCommand(name='q', command='true', cwd='sub')) == worktree / 'sub'


_RUNS_LOGGER = 'orchestrator.offline_lane_runs'
# Far above the suite's 420 s pytest timeout: where the bound is not under test, a hang is the pytest
# timeout's to catch, never a cut-off by provision_worktree that would decide the verdict.
_UNREACHED_BOUND_SECS = 3600.0


def _runs_log_records(caplog: pytest.LogCaptureFixture, level: int) -> list[logging.LogRecord]:
    return [record for record in caplog.records if record.name == _RUNS_LOGGER and record.levelno == level]


@pytest.mark.asyncio
async def test_provision_worktree_runs_the_command_through_the_shell_in_the_worktree_under_the_lane_env(
    tmp_path: Path,
):
    command = f'echo "${LANE_ROLE_VARIABLE}" > provisioned'

    provisioned = await provision_worktree(tmp_path, command, _UNREACHED_BOUND_SECS)

    assert provisioned is True
    assert (tmp_path / 'provisioned').read_text().strip() == OFFLINE_LANE_ROLE


@pytest.mark.asyncio
async def test_provision_worktree_with_an_empty_command_runs_nothing(tmp_path: Path):
    assert await provision_worktree(tmp_path, '', _UNREACHED_BOUND_SECS) is True
    assert list(tmp_path.iterdir()) == []


@pytest.mark.asyncio
async def test_provision_worktree_reports_a_failing_command_with_its_exit_status_and_output_tail(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
):
    caplog.set_level(logging.INFO, logger=_RUNS_LOGGER)
    command = 'echo jsdom-missing; exit 3'

    assert await provision_worktree(tmp_path, command, _UNREACHED_BOUND_SECS) is False

    [warning] = _runs_log_records(caplog, logging.WARNING)
    message = warning.getMessage()
    assert command in message
    assert 'exit 3' in message
    assert 'jsdom-missing' in message


@pytest.mark.asyncio
@pytest.mark.timeout(30)
@pytest.mark.timing(reason='provision_worktree cuts off a command that outlives its bound')
async def test_provision_worktree_cuts_off_a_command_that_outlives_its_bound(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
):
    caplog.set_level(logging.INFO, logger=_RUNS_LOGGER)

    assert await provision_worktree(tmp_path, 'sleep 30', 0.5) is False

    [error] = _runs_log_records(caplog, logging.ERROR)
    assert 'timed out' in error.getMessage()


@pytest.mark.asyncio
async def test_provision_worktree_that_cannot_start_returns_false_rather_than_raising(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
):
    caplog.set_level(logging.INFO, logger=_RUNS_LOGGER)

    assert await provision_worktree(tmp_path / 'missing', 'true', _UNREACHED_BOUND_SECS) is False

    assert _runs_log_records(caplog, logging.ERROR)


_HEAD = 'abcdef0123456789'
_STARVED_WINDOW = WindowPressure(60.0, 25.0)


class _ScriptedMeter:
    """Answers a window of 60% CPU and 25% IO some stall over 100 s, one reading per call."""

    def __init__(self) -> None:
        self._readings: Iterator[HostStallSnapshot] = iter(
            [HostStallSnapshot(0, 0, 0), HostStallSnapshot(100, 60_000_000, 25_000_000)]
        )

    def __call__(self) -> HostStallSnapshot:
        return next(self._readings)


def _store_with_pass(tmp_path: Path, command: str = 'q') -> tuple[RunRecordStore, Path]:
    store = RunRecordStore(tmp_path / 'project')
    store.allocate_pass(command, Leg.GENERIC, _HEAD)
    worktree = tmp_path / 'wt'
    worktree.mkdir()
    return store, worktree


def _stored(store: RunRecordStore, command: str, phase: Phase) -> RunRecord:
    lane_pass = store.current_pass(command)
    assert lane_pass is not None
    loaded = store.load_pass(command, lane_pass.pass_id)
    assert loaded is not None
    stored = loaded.detect if phase is Phase.DETECT else loaded.confirm
    assert stored is not None
    assert store.last_record(command, phase) == stored
    return stored


async def _launch_exit_0(store: RunRecordStore, worktree: Path, meter: PressureMeter) -> RunRecord:
    lane_pass = store.current_pass('q')
    assert lane_pass is not None
    launched = await launch(
        ['sh', '-c', 'exit 0'],
        cwd=worktree,
        env={'PATH': os.environ['PATH']},
        store=store,
        lane_pass=lane_pass,
        phase=Phase.DETECT,
        output_format=OutputFormat.PYTEST,
        timeout_secs=_UNREACHED_BOUND_SECS,
        launcher=UNPREFIXED,
        nice=(),
        meter=meter,
    )
    return launched.record


@pytest.mark.asyncio
async def test_a_launched_sub_run_records_the_window_pressure_its_meter_read(tmp_path: Path):
    store, worktree = _store_with_pass(tmp_path)

    record = await _launch_exit_0(store, worktree, _ScriptedMeter())

    assert record.pressure == _STARVED_WINDOW
    assert _stored(store, 'q', Phase.DETECT).pressure == _STARVED_WINDOW



_CHAINED_TIMEOUT_NODE = (
    'tests/test_app.py::TestDecisionQueueRender::test_a_height_only_resize_does_not_reflow_and_keeps_the_scroll'
)
_CHAINED_TIMEOUT_LOG = f"""\
=================================== FAILURES ===================================
_ TestDecisionQueueRender.test_a_height_only_resize_does_not_reflow_and_keeps_the_scroll _
[gw13] linux -- Python 3.13.9 /wt/.venv/bin/python
asyncio/runners.py:118: in run
    return self._loop.run_until_complete(task)
asyncio/base_events.py:723: in run_until_complete
    raise RuntimeError('Event loop stopped before Future completed.')
E   RuntimeError: Event loop stopped before Future completed.

The above exception was the direct cause of the following exception:
../shared/src/shared/pytest_timeout_delivery.py:122: in pytest_runtest_call
    return (yield from _enforce_fired_timeout(item))
../shared/src/shared/pytest_timeout_delivery.py:76: in _enforce_fired_timeout
    raise pytest.fail.Exception(str(timeout), pytrace=True) from exc
E   {PYTEST_TIMEOUT_LINE}
----------------------------- Captured stdout call -----------------------------
+++++++++++++++++++++++++++++++++++ Timeout ++++++++++++++++++++++++++++++++++++
+++++++++++++++++++++++++++++++++++ Timeout ++++++++++++++++++++++++++++++++++++
=========================== short test summary info ============================
FAILED {_CHAINED_TIMEOUT_NODE}
1 failed, 542 passed in 83.69s (0:01:23)
"""


@pytest.mark.asyncio
async def test_an_async_tests_chained_pytest_timeout_is_recorded_as_the_timeout_and_explained_by_starvation(
    tmp_path: Path,
):
    store, worktree = _store_with_pass(tmp_path)
    log = tmp_path / 'cockpit.log'
    log.write_text(_CHAINED_TIMEOUT_LOG)
    lane_pass = store.current_pass('q')
    assert lane_pass is not None

    launched = await launch(
        ['cat', str(log)],
        cwd=worktree,
        env={'PATH': os.environ['PATH']},
        store=store,
        lane_pass=lane_pass,
        phase=Phase.DETECT,
        output_format=OutputFormat.PYTEST,
        timeout_secs=_UNREACHED_BOUND_SECS,
        launcher=UNPREFIXED,
        nice=(),
        meter=_ScriptedMeter(),
    )

    record = launched.record
    assert record.failures == (FailureRecord(_CHAINED_TIMEOUT_NODE, 'failed', PYTEST_TIMEOUT_LINE),)
    assert explained_by_starvation(_CHAINED_TIMEOUT_NODE, [record])

def _unreadable_pressure(name: str) -> str:
    raise OSError(f'no /proc/pressure/{name}')


def _pressure_without_totals(name: str) -> str:
    return 'some avg10=0.00 avg60=0.00 avg300=0.00\n'


def _broken_pressure_reader(name: str) -> str:
    raise RuntimeError('psi went away')


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('read', 'cause'),
    [
        (_unreadable_pressure, 'no /proc/pressure/cpu'),
        (_pressure_without_totals, 'cpu pressure carries no stall total'),
        (_broken_pressure_reader, 'psi went away'),
    ],
    ids=['unreadable', 'no-total', 'reader-bug'],
)
async def test_a_host_pressure_read_that_fails_is_logged_and_never_fails_the_sub_run(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, read: Callable[[str], str], cause: str,
):
    caplog.set_level(logging.WARNING, logger=_RUNS_LOGGER)
    store, worktree = _store_with_pass(tmp_path)

    record = await _launch_exit_0(store, worktree, partial(host_pressure_totals, read=read))

    assert record.returncode == 0
    assert record.pressure is None
    assert _stored(store, 'q', Phase.DETECT).pressure is None
    warnings = _runs_log_records(caplog, logging.WARNING)
    assert [cause in warning.getMessage() for warning in warnings] == [True, True]


@pytest.mark.asyncio
async def test_a_confirm_sub_run_records_its_own_window(tmp_path: Path):
    store, worktree = _store_with_pass(tmp_path)
    lane_pass = store.current_pass('q')
    assert lane_pass is not None
    confirm = confirm_runner(store, lane_pass, lambda: _UNREACHED_BOUND_SECS, meter=_ScriptedMeter())

    launched = await confirm(['sh', '-c', 'exit 0'], cwd=worktree, output_format=OutputFormat.PYTEST, junit_path=None, nice=())

    assert launched.record.phase == Phase.CONFIRM.value
    assert _stored(store, 'q', Phase.CONFIRM).pressure == _STARVED_WINDOW


@pytest.mark.asyncio
async def test_a_generic_commands_detect_records_its_window(tmp_path: Path):
    store, worktree = _store_with_pass(tmp_path)
    run_command = command_runner(store, lambda: _UNREACHED_BOUND_SECS, meter=_ScriptedMeter())

    returncode, _tail = await run_command(LaneCommand(name='q', command='true'), worktree, _HEAD)

    assert returncode == 0
    assert _stored(store, 'q', Phase.DETECT).pressure == _STARVED_WINDOW



# Task 15015: only a generic detect is told that the lane reads the no-verdict exit status, whatever the
# lane itself inherited: each test runs under a lane whose own environment carries a stale handshake, as
# one run inside a lane detect does.
_WRITES_NO_VERDICT_VARIABLE = f'echo "${{{NO_VERDICT_VARIABLE}-unset}}" > told'
_INHERITED_HANDSHAKE = 'inherited'


@pytest.mark.asyncio
async def test_a_generic_detect_is_told_the_lane_reads_the_no_verdict_status(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setenv(NO_VERDICT_VARIABLE, _INHERITED_HANDSHAKE)
    store, worktree = _store_with_pass(tmp_path)
    run_command = command_runner(store, lambda: _UNREACHED_BOUND_SECS, meter=_ScriptedMeter())

    returncode, _tail = await run_command(LaneCommand(name='q', command=_WRITES_NO_VERDICT_VARIABLE), worktree, _HEAD)

    assert returncode == 0
    assert (worktree / 'told').read_text().strip() == NO_VERDICT_READ


@pytest.mark.asyncio
async def test_a_confirm_is_never_told_the_lane_reads_the_no_verdict_status(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setenv(NO_VERDICT_VARIABLE, _INHERITED_HANDSHAKE)
    store, worktree = _store_with_pass(tmp_path)
    lane_pass = store.current_pass('q')
    assert lane_pass is not None
    confirm = confirm_runner(store, lane_pass, lambda: _UNREACHED_BOUND_SECS, meter=_ScriptedMeter())

    await confirm(
        ['sh', '-c', _WRITES_NO_VERDICT_VARIABLE], cwd=worktree, output_format=OutputFormat.PYTEST,
        junit_path=None, nice=(),
    )

    assert (worktree / 'told').read_text().strip() == 'unset'


@pytest.mark.asyncio
async def test_an_outage_probe_is_never_told_the_lane_reads_the_no_verdict_status(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setenv(NO_VERDICT_VARIABLE, _INHERITED_HANDSHAKE)
    worktree = tmp_path / 'wt'
    worktree.mkdir()

    await run_probe(LaneCommand(name='q', command='true', outage_probe=_WRITES_NO_VERDICT_VARIABLE), worktree)

    assert (worktree / 'told').read_text().strip() == 'unset'


# Task 10785 (PRD C8): a lane run goes through the tree's build primitive when the launcher says so.


def _store_with_canon_pass(tmp_path: Path, command: str = 'q', leg: Leg = Leg.GENERIC) -> tuple[RunRecordStore, Path]:
    store = RunRecordStore(tmp_path / 'project')
    store.allocate_pass(command, leg, _HEAD)
    worktree = tmp_path / 'wt'
    worktree.mkdir(exist_ok=True)
    write_canon_stub(worktree)
    return store, worktree


# nice -n 19 saturates at the ceiling whatever the test process's own niceness.
_BACKGROUND_NICENESS = 19


def _prefixed(worktree: Path) -> LegLauncher:
    return LegLauncher.through(worktree / PRIMITIVE)


def _resolver(launcher: LegLauncher) -> Callable[[Path], Awaitable[LegLauncher]]:
    async def launcher_for(worktree: Path) -> LegLauncher:
        return launcher

    return launcher_for


async def _launch_through(
    store: RunRecordStore, worktree: Path, launcher: LegLauncher, nice: Sequence[str] = (),
) -> RunRecord:
    lane_pass = store.current_pass('q')
    assert lane_pass is not None
    launched = await launch(
        ['sh', '-c', 'exit 0'],
        cwd=worktree,
        env={'PATH': os.environ['PATH']},
        store=store,
        lane_pass=lane_pass,
        phase=Phase.DETECT,
        output_format=OutputFormat.PYTEST,
        timeout_secs=_UNREACHED_BOUND_SECS,
        launcher=launcher,
        nice=nice,
    )
    return launched.record


@pytest.mark.asyncio
async def test_a_prefixed_launch_runs_its_argv_through_the_primitive(tmp_path: Path):
    store, worktree = _store_with_canon_pass(tmp_path)

    record = await _launch_through(store, worktree, _prefixed(worktree))

    assert record.returncode == 0
    assert canon_calls(worktree) == [['exec', '--', 'sh', '-c', 'exit 0']]


@pytest.mark.asyncio
async def test_a_prefixed_launch_runs_the_primitive_inside_its_nice_tier(tmp_path: Path):
    store, worktree = _store_with_canon_pass(tmp_path)

    record = await _launch_through(store, worktree, _prefixed(worktree), nice_prefix('background'))

    assert record.returncode == 0
    assert canon_calls(worktree) == [['exec', '--', 'sh', '-c', 'exit 0']]
    assert canon_niceness(worktree) == [_BACKGROUND_NICENESS]


@pytest.mark.asyncio
async def test_an_unprefixed_launch_never_starts_the_primitive(tmp_path: Path):
    store, worktree = _store_with_canon_pass(tmp_path)

    record = await _launch_through(store, worktree, UNPREFIXED)

    assert record.returncode == 0
    assert canon_calls(worktree) is None


@pytest.mark.asyncio
async def test_a_generic_commands_detect_goes_through_the_resolved_launcher(tmp_path: Path):
    store, worktree = _store_with_canon_pass(tmp_path)
    run_command = command_runner(
        store, lambda: _UNREACHED_BOUND_SECS, launcher_for=_resolver(_prefixed(worktree)),
    )

    returncode, _tail = await run_command(LaneCommand(name='q', command='true'), worktree, _HEAD)

    assert returncode == 0
    assert canon_calls(worktree) == [['exec', '--', 'sh', '-c', 'true']]
    assert canon_niceness(worktree) == [_BACKGROUND_NICENESS]


@pytest.mark.asyncio
async def test_a_confirm_sub_run_goes_through_its_launcher(tmp_path: Path):
    store, worktree = _store_with_canon_pass(tmp_path)
    lane_pass = store.current_pass('q')
    assert lane_pass is not None
    confirm = confirm_runner(
        store, lane_pass, lambda: _UNREACHED_BOUND_SECS, launcher=_prefixed(worktree),
    )

    launched = await confirm(
        ['sh', '-c', 'exit 0'], cwd=worktree, output_format=OutputFormat.PYTEST, junit_path=None,
        nice=nice_prefix('background'),
    )

    assert launched.record.phase == Phase.CONFIRM.value
    assert canon_calls(worktree) == [['exec', '--', 'sh', '-c', 'exit 0']]
    assert canon_niceness(worktree) == [_BACKGROUND_NICENESS]


def _write_script(worktree: Path, relative: str) -> None:
    script = worktree / relative
    script.parent.mkdir(parents=True, exist_ok=True)
    script.write_text('#!/bin/sh\nexit 0\n')
    script.chmod(0o755)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('factory', 'command', 'leg', 'script', 'args', 'niceness'),
    [
        (suite_runner, LEGACY_NUMERIC_COMMAND, Leg.NUMERIC, RUN_OFFLINE_DEEP_SCRIPT, ['--test-threads=2'], _BACKGROUND_NICENESS),
        (infra_runner, LEGACY_INFRA_COMMAND, Leg.INFRA, RUN_ALL_INFRA_SCRIPT, ['--scope', INFRA_SCOPE], os.nice(0)),
    ],
    ids=['suite', 'infra'],
)
async def test_the_legacy_detect_seams_go_through_the_resolved_launcher(
    tmp_path: Path, factory, command: str, leg: Leg, script: str, args: list[str], niceness: int,
):
    store, worktree = _store_with_canon_pass(tmp_path, command, leg)
    _write_script(worktree, script)
    run = factory(store, lambda: _UNREACHED_BOUND_SECS, launcher_for=_resolver(_prefixed(worktree)))

    returncode, _tail = await run(worktree, _HEAD, 2)

    assert returncode == 0
    assert canon_calls(worktree) == [['exec', '--', script, *args]]
    assert canon_niceness(worktree) == [niceness]


# Task 14617: the numeric detect records nextest's failing tests, spelled as reify's confirm spells them.


@pytest.mark.asyncio
async def test_the_numeric_detect_records_nextests_failing_tests(tmp_path: Path):
    store, worktree = _store_with_canon_pass(tmp_path, LEGACY_NUMERIC_COMMAND, Leg.NUMERIC)
    printed = tmp_path / 'detect.out'
    printed.write_text(DETECT_TEXT + '\n')
    script = worktree / RUN_OFFLINE_DEEP_SCRIPT
    script.parent.mkdir(parents=True, exist_ok=True)
    script.write_text(f"#!/bin/sh\ncat '{printed}'\nexit 100\n")
    script.chmod(0o755)
    run = suite_runner(store, lambda: _UNREACHED_BOUND_SECS)

    returncode, _tail = await run(worktree, _HEAD, 2)

    record = store.last_record(LEGACY_NUMERIC_COMMAND, Phase.DETECT)
    assert record is not None
    assert returncode == 100
    assert record.returncode == 100
    assert record.failures == nextest_failures(DETECT_TEXT)
    assert record.ids_available is True


# Task 14617: the numeric confirm's record names each id it printed, whose kind reify does not report.

_DEBUG_ID, _RELEASE_ID = STARVED_CLEARED_IDS[0], STARVED_CLEARED_IDS[2]


async def _launch_in(
    store: RunRecordStore, worktree: Path, argv: list[str], phase: Phase, output_format: OutputFormat,
) -> RunRecord:
    lane_pass = store.current_pass('q')
    assert lane_pass is not None
    launched = await launch(
        argv,
        cwd=worktree,
        env={'PATH': os.environ['PATH']},
        store=store,
        lane_pass=lane_pass,
        phase=phase,
        output_format=output_format,
        timeout_secs=_UNREACHED_BOUND_SECS,
        launcher=UNPREFIXED,
        nice=(),
        meter=_ScriptedMeter(),
    )
    return launched.record


def _printing(*lines: str, exit_status: int) -> list[str]:
    printed = ''.join(f'{line}\n' for line in lines)
    return ['sh', '-c', f'printf %s "$1"; exit {exit_status}', 'sh', printed]


@pytest.mark.asyncio
async def test_a_numeric_confirm_on_its_ids_exit_records_each_printed_id_with_its_kind_unreported(tmp_path: Path):
    store, worktree = _store_with_pass(tmp_path)

    record = await _launch_in(
        store, worktree, _printing(_DEBUG_ID, '', f'  {_RELEASE_ID}  ', exit_status=NUMERIC_CONFIRM_IDS_EXIT),
        Phase.CONFIRM, OutputFormat.PRINTED_IDS,
    )

    assert record.failures == (
        FailureRecord(_DEBUG_ID, 'failed', UNREPORTED_KIND_LINE),
        FailureRecord(_RELEASE_ID, 'failed', UNREPORTED_KIND_LINE),
    )
    assert not is_harness_timeout(UNREPORTED_KIND_LINE)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('lines', 'exit_status'),
    [((_DEBUG_ID, _RELEASE_ID), 0), ((REIFY_REFUSED_LINE,), 64)],
    ids=['exit-0', 'refused'],
)
async def test_a_numeric_confirm_on_any_other_exit_records_no_failures(
    tmp_path: Path, lines: tuple[str, ...], exit_status: int,
):
    store, worktree = _store_with_pass(tmp_path)

    record = await _launch_in(
        store, worktree, _printing(*lines, exit_status=exit_status), Phase.CONFIRM, OutputFormat.PRINTED_IDS,
    )

    assert record.failures == ()


@pytest.mark.asyncio
async def test_a_starved_nextest_timeout_the_numeric_confirm_reproduced_is_not_explained_by_starvation(
    tmp_path: Path,
):
    store, worktree = _store_with_pass(tmp_path)
    log = tmp_path / 'detect.log'
    log.write_text(DETECT_TEXT)
    detect = await _launch_in(store, worktree, ['cat', str(log)], Phase.DETECT, OutputFormat.NEXTEST)
    confirm = await _launch_in(
        store, worktree, _printing(_DEBUG_ID, exit_status=NUMERIC_CONFIRM_IDS_EXIT),
        Phase.CONFIRM, OutputFormat.PRINTED_IDS,
    )

    assert detect.pressure == confirm.pressure == _STARVED_WINDOW
    assert explained_by_starvation(_DEBUG_ID, [detect])
    assert not explained_by_starvation(_DEBUG_ID, [detect, confirm])
