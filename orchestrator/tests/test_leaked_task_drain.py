"""conftest.py's ``_drain_leaked_tasks`` fails the test that left a task on its
event loop, naming the task, and keeps every such leak from hanging loop
teardown (tasks 5811 and 5741).

The nested arms run ``_leaked_task_drain_probe.py`` in a REAL nested pytest
session under this subproject's inifile, serially, with pytest-timeout armed:
a test cannot observe its own teardown failing in-process.  The control arm
disables conftest.py: the one-cancel-proof leak swallows loop teardown's single
cancel, the session hangs, and pytest-timeout kills it -- the banner is visible
because the session is serial.  The treatment arm is the shipped
configuration: every leak shape, including one an inner fixture makes in its
own teardown, is NAMED at the teardown of the test that leaked it, and the
session still finishes.

The in-process tests pin ``_leaked_task_drain.drain_leaked_tasks`` itself:
every leak shape it must finish, and the record it returns.
"""
from __future__ import annotations

import asyncio
import contextlib
import gc
import logging
import shutil
import subprocess
import time
from collections.abc import Callable, Coroutine
from pathlib import Path
from typing import Any

import pytest
from _leaked_task_drain import LeakedTask, LeakOutcome, drain_leaked_tasks, leaked_tasks_message
from _leaked_task_shapes import (
    refuses_every_cancel,
    spawns_a_child_when_cancelled,
    survives_one_cancel,
    swallows_generator_exit,
)
from _probe_session import run_probe_session

pytestmark = pytest.mark.medium

_PROBE = Path(__file__).with_name('_leaked_task_drain_probe.py')
#: The control arm's whole run time: it hangs until pytest-timeout kills it.
_CONTROL_KILL_SECS = 15
#: The treatment arm can only fail by hanging, so its bound buys nothing tight;
#: its slowest leak spends the drain's whole ~3.5 s bound.
_TREATMENT_KILL_SECS = 60

#: A tiny explicit schedule, so each in-process test stays fast.
_ROUNDS = (0.2, 0.2)
#: Headroom for a loaded host on every elapsed-time bound.
_SLACK_SECS = 2.0
_CONNECT_PIPES = 'BaseSubprocessTransport._connect_pipes'

#: Each leaking probe test, and the coroutine its teardown error must name.
_LEAKS = {
    'test_leaks_a_plain_task': '_leaked_waiter',
    'test_an_inner_fixture_leaks_in_its_own_teardown': '_leaked_by_fixture_teardown',
    'test_leaves_a_task_that_survives_one_cancel': 'survives_one_cancel',
    'test_leaks_a_task_that_refuses_every_cancel': 'refuses_every_cancel',
    'test_leaks_a_task_whose_cancel_spawns_a_child': 'spawns_a_child_when_cancelled',
}
_SPAWN_ARM = 'test_leaks_a_task_whose_cancel_spawns_a_child'


def _nested_session(
    basetemp: Path, kill_secs: int, *extra: str,
) -> subprocess.CompletedProcess[str]:
    return run_probe_session(
        _PROBE, basetemp=basetemp, kill_secs=kill_secs,
        backstop_secs=kill_secs * 8, extra=extra,
    )


@pytest.fixture(scope='module')
def probe_run(tmp_path_factory: pytest.TempPathFactory) -> subprocess.CompletedProcess[str]:
    return _nested_session(tmp_path_factory.mktemp('leaked-task-drain-probe'), _TREATMENT_KILL_SECS)


def _tails(run: subprocess.CompletedProcess[str]) -> str:
    return f'rc={run.returncode}\n{run.stdout[-3000:]}{run.stderr[-2000:]}'


def _teardown_report(stdout: str, test_name: str) -> str:
    """The body of pytest's ``ERROR at teardown of <test_name>`` section, or ''."""
    lines = stdout.splitlines()
    header = f'ERROR at teardown of {test_name} '
    starts = [index for index, line in enumerate(lines) if header in line]
    if not starts:
        return ''
    body: list[str] = []
    for line in lines[starts[0] + 1:]:
        if line.startswith(('____', '====')):
            break
        body.append(line)
    return '\n'.join(body)


def _skip_the_spawn_arm_without_sleep(test_name: str) -> None:
    if test_name == _SPAWN_ARM and shutil.which('sleep') is None:
        pytest.skip('the probe skips its spawn arm: no `sleep` on PATH')


@pytest.mark.large
def test_without_the_drain_the_leak_hangs_loop_teardown_until_killed(tmp_path: Path) -> None:
    run = _nested_session(
        tmp_path / 'probe-basetemp', _CONTROL_KILL_SECS,
        '--noconftest', '-k', 'survives_one_cancel',
    )
    assert run.returncode != 0, run.stdout[-2000:]
    assert 'Timeout' in run.stdout and '_cancel_all_tasks' in run.stdout, (
        'the control arm must die of pytest-timeout INSIDE loop teardown, '
        f'proving the leak hangs there; got rc={run.returncode}\n'
        f'{run.stdout[-2000:]}{run.stderr[-2000:]}'
    )


@pytest.mark.large
def test_with_the_drain_every_leak_shape_fails_and_the_session_still_finishes(
    probe_run: subprocess.CompletedProcess[str],
) -> None:
    # pytest counts a test whose call passed and whose teardown erred as both.
    tally = '5 passed, 1 skipped, 4 errors' if shutil.which('sleep') is None else '6 passed, 5 errors'
    assert '+ Timeout +' not in probe_run.stdout, _tails(probe_run)
    assert probe_run.returncode == 1, _tails(probe_run)
    assert tally in probe_run.stdout, _tails(probe_run)


@pytest.mark.large
@pytest.mark.parametrize(('test_name', 'coroutine'), list(_LEAKS.items()))
def test_each_leak_is_named_at_the_teardown_of_the_test_that_leaked_it(
    probe_run: subprocess.CompletedProcess[str], test_name: str, coroutine: str,
) -> None:
    _skip_the_spawn_arm_without_sleep(test_name)

    report = _teardown_report(probe_run.stdout, test_name)

    assert f' running {coroutine} (' in report, _tails(probe_run)


@pytest.mark.large
def test_a_leak_that_refuses_every_cancel_is_reported_stuck(
    probe_run: subprocess.CompletedProcess[str],
) -> None:
    report = _teardown_report(probe_run.stdout, 'test_leaks_a_task_that_refuses_every_cancel')

    assert f'({LeakOutcome.STUCK.value})' in report, _tails(probe_run)


@pytest.mark.large
def test_a_sibling_that_leaks_nothing_is_not_blamed(
    probe_run: subprocess.CompletedProcess[str],
) -> None:
    blamed = [
        line
        for line in probe_run.stdout.splitlines()
        if ('ERROR' in line or 'FAILED' in line) and 'test_leaks_nothing' in line
    ]
    assert blamed == [], _tails(probe_run)


# --- the leaked coroutines: each awaits an Event, never a long sleep --------
# The shapes the nested probe also leaks are in _leaked_task_shapes.py.


async def _waits_forever() -> None:
    await asyncio.Event().wait()


async def _spawns_a_child() -> None:
    proc = await asyncio.create_subprocess_exec(
        'sleep', '30',
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    await proc.communicate()


async def _spawned_by_a_cancel_handler() -> None:
    await asyncio.Event().wait()


async def _spawns_a_task_when_cancelled(spawned: list[asyncio.Task[None]]) -> None:
    try:
        await asyncio.Event().wait()
    except asyncio.CancelledError:
        spawned.append(asyncio.get_running_loop().create_task(
            _spawned_by_a_cancel_handler(), name='spawned-by-a-cancel-handler',
        ))
        raise


async def _swallows_the_cancel() -> None:
    try:
        await asyncio.Event().wait()
    except asyncio.CancelledError:
        return


async def _raises_when_cancelled() -> None:
    try:
        await asyncio.Event().wait()
    except asyncio.CancelledError:
        raise RuntimeError('raised by a cancel handler') from None


async def _returns_promptly() -> None:
    await asyncio.sleep(0)


# --- helpers ----------------------------------------------------------------


def _other_tasks() -> set[asyncio.Task[Any]]:
    own = asyncio.current_task()
    return {task for task in asyncio.all_tasks() if task is not own}


def _leak(coroutine: Coroutine[Any, Any, None], name: str) -> asyncio.Task[None]:
    return asyncio.get_running_loop().create_task(coroutine, name=name)


def _by_coroutine(leaks: tuple[LeakedTask, ...], suffix: str) -> list[LeakedTask]:
    return [leak for leak in leaks if leak.coroutine.endswith(suffix)]


def _require_sleep_binary() -> None:
    if shutil.which('sleep') is None:
        pytest.skip('no `sleep` on PATH to spawn as the child')


def _assert_no_unretrieved_exception(caplog: pytest.LogCaptureFixture) -> None:
    gc.collect()
    unretrieved = [
        record.getMessage() for record in caplog.records
        if 'exception was never retrieved' in record.getMessage()
    ]
    assert unretrieved == []


def _drop_a_failed_future(loop: asyncio.AbstractEventLoop) -> Exception:
    error = BrokenPipeError()
    loop.create_future().set_exception(error)
    gc.collect()
    return error


# --- drain_leaked_tasks ------------------------------------------------------


@pytest.mark.asyncio
async def test_a_loop_with_no_leak_drains_to_nothing_at_once() -> None:
    coro = drain_leaked_tasks(round_secs=_ROUNDS)
    try:
        with pytest.raises(StopIteration) as stop:
            coro.send(None)
    finally:
        coro.close()
    assert stop.value.value == ()


@pytest.mark.asyncio
async def test_a_cooperative_leak_is_cancelled_and_named_with_its_await_chain() -> None:
    task = _leak(_waits_forever(), 'leak-waits-forever')
    await asyncio.sleep(0)

    (leak,) = await drain_leaked_tasks(round_secs=_ROUNDS)

    assert leak.name == 'leak-waits-forever'
    assert leak.coroutine.endswith('_waits_forever')
    assert leak.outcome is LeakOutcome.CANCELLED
    # Captured BEFORE the cancel: a finished coroutine has no frames to walk.
    assert leak.await_chain[0].endswith(' _waits_forever'), leak.await_chain
    assert any(entry.endswith(' Event.wait') for entry in leak.await_chain[1:]), leak.await_chain
    assert task.done()


@pytest.mark.asyncio
async def test_a_leak_that_survives_one_cancel_is_released_by_the_next_round() -> None:
    task = _leak(survives_one_cancel(), 'leak-survives-one-cancel')
    await asyncio.sleep(0)

    (leak,) = await drain_leaked_tasks(round_secs=_ROUNDS)

    # CANCELLED, not STUCK: a later round's re-cancel released it, before the close.
    assert leak.outcome is LeakOutcome.CANCELLED
    assert task.done()


@pytest.mark.asyncio
async def test_a_spawn_cancelled_mid_connect_finishes_and_its_pipe_task_is_never_reported() -> None:
    _require_sleep_binary()
    _leak(_spawns_a_child(), 'leak-spawns-a-child')
    await asyncio.sleep(0)
    pending = _other_tasks()

    leaks = await drain_leaked_tasks(round_secs=_ROUNDS)

    # A done spawner means its transport's _wait() resolved: the child exited.
    assert all(task.done() for task in pending)
    assert _other_tasks() == set()
    assert len(_by_coroutine(leaks, '_spawns_a_child')) == 1, leaks
    assert [leak for leak in leaks if leak.coroutine == _CONNECT_PIPES] == []


@pytest.mark.timing(reason="the drain's per-round cancel bound is the behaviour under test")
@pytest.mark.asyncio
async def test_a_leak_whose_cancel_spawns_a_child_is_finished_within_the_schedule() -> None:
    _require_sleep_binary()
    _leak(spawns_a_child_when_cancelled(), 'leak-spawns-a-child-when-cancelled')
    await asyncio.sleep(0)
    started = time.monotonic()

    leaks = await drain_leaked_tasks(round_secs=_ROUNDS)

    assert time.monotonic() - started < sum(_ROUNDS) + _ROUNDS[-1] + _SLACK_SECS
    assert _other_tasks() == set()
    assert len(_by_coroutine(leaks, 'spawns_a_child_when_cancelled')) == 1, leaks
    assert [leak for leak in leaks if leak.coroutine == _CONNECT_PIPES] == []


@pytest.mark.asyncio
async def test_a_leak_that_refuses_every_cancel_is_closed_and_reported_stuck(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.ERROR, logger='asyncio')
    task = _leak(refuses_every_cancel(), 'leak-refuses-every-cancel')
    await asyncio.sleep(0)

    (leak,) = await drain_leaked_tasks(round_secs=_ROUNDS)

    # STUCK and done: no round released it, and closing its coroutine did.
    assert leak.outcome is LeakOutcome.STUCK
    assert leak.coroutine == 'refuses_every_cancel'
    assert task.done()
    del task
    _assert_no_unretrieved_exception(caplog)


@pytest.mark.asyncio
async def test_a_leak_that_also_swallows_the_close_is_reported_unstoppable_and_left_pending() -> None:
    released = asyncio.Event()
    task = _leak(swallows_generator_exit(released), 'leak-swallows-generator-exit')
    await asyncio.sleep(0)
    try:
        (leak,) = await drain_leaked_tasks(round_secs=_ROUNDS)

        assert leak.outcome is LeakOutcome.UNSTOPPABLE
        assert leak.coroutine == 'swallows_generator_exit'
        assert not task.done()
    finally:
        # Nothing the drain does stops it, so this test owns its end.
        released.set()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_an_empty_schedule_is_refused_by_name() -> None:
    with pytest.raises(ValueError, match='round_secs must name at least one round'):
        await drain_leaked_tasks(round_secs=())


@pytest.mark.asyncio
async def test_a_task_a_cancel_handler_spawns_is_reported_and_finished_too() -> None:
    spawned: list[asyncio.Task[None]] = []
    task = _leak(_spawns_a_task_when_cancelled(spawned), 'leak-spawns-a-task-when-cancelled')
    await asyncio.sleep(0)

    leaks = await drain_leaked_tasks(round_secs=_ROUNDS)

    assert sorted(leak.name for leak in leaks) == [
        'leak-spawns-a-task-when-cancelled', 'spawned-by-a-cancel-handler',
    ]
    assert task.done() and all(child.done() for child in spawned)
    assert len(spawned) == 1


@pytest.mark.parametrize(('leaked', 'outcome'), [
    (_swallows_the_cancel, LeakOutcome.FINISHED),
    (_raises_when_cancelled, LeakOutcome.RAISED),
])
@pytest.mark.asyncio
async def test_a_leak_is_classified_by_how_it_ended(
    leaked: Callable[[], Coroutine[Any, Any, None]], outcome: LeakOutcome,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.ERROR, logger='asyncio')
    task = _leak(leaked(), 'leak-classified')
    await asyncio.sleep(0)

    (leak,) = await drain_leaked_tasks(round_secs=_ROUNDS)

    assert leak.outcome is outcome
    assert task.done()
    del task
    _assert_no_unretrieved_exception(caplog)


@pytest.mark.asyncio
async def test_an_unretrieved_exception_is_reported_to_the_test_that_owns_its_loop_alone(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.ERROR, logger='asyncio')
    another = asyncio.new_event_loop()
    another.close()

    _drop_a_failed_future(another)

    _assert_no_unretrieved_exception(caplog)


@pytest.mark.asyncio
async def test_a_task_that_already_finished_is_never_reported() -> None:
    await _leak(_returns_promptly(), 'already-finished')

    assert await drain_leaked_tasks(round_secs=_ROUNDS) == ()


# --- leaked_tasks_message ----------------------------------------------------


_CANCELLED_LEAK = LeakedTask(
    name='leak-one', coroutine='_first_leaked_coroutine',
    task_repr="<Task pending name='leak-one'>",
    await_chain=('test_x.py:10 _first_leaked_coroutine', 'locks.py:213 Event.wait'),
    outcome=LeakOutcome.CANCELLED,
)
_STUCK_LEAK = LeakedTask(
    name='leak-two', coroutine='_second_leaked_coroutine',
    task_repr="<Task pending name='leak-two'>",
    await_chain=('test_y.py:20 _second_leaked_coroutine',),
    outcome=LeakOutcome.STUCK,
)
_UNSTOPPABLE_LEAK = LeakedTask(
    name='leak-three', coroutine='_third_leaked_coroutine',
    task_repr="<Task pending name='leak-three'>",
    await_chain=('test_z.py:30 _third_leaked_coroutine',),
    outcome=LeakOutcome.UNSTOPPABLE,
)


def test_the_message_names_every_field_of_every_leak() -> None:
    text = leaked_tasks_message((_CANCELLED_LEAK, _STUCK_LEAK))

    for leak in (_CANCELLED_LEAK, _STUCK_LEAK):
        assert leak.name in text
        assert leak.coroutine in text
        assert leak.outcome.value in text
        for entry in leak.await_chain:
            assert entry in text


def test_the_message_says_a_stuck_leak_ignored_every_cancel_and_was_closed() -> None:
    assert 'ignored every cancel' in leaked_tasks_message((_STUCK_LEAK,))
    assert 'coroutine was closed' in leaked_tasks_message((_STUCK_LEAK,))
    assert 'ignored every cancel' not in leaked_tasks_message((_CANCELLED_LEAK,))


def test_the_message_says_an_unstoppable_leak_is_still_pending_and_may_hang_teardown() -> None:
    text = leaked_tasks_message((_UNSTOPPABLE_LEAK,))

    assert 'STILL PENDING' in text
    assert 'loop teardown may hang' in text
    assert 'coroutine was closed' not in text


def test_the_message_points_at_the_owner_seam() -> None:
    text = leaked_tasks_message((_CANCELLED_LEAK,))

    assert 'stop the component that started' in text
    assert 'cancel and await it' in text
