"""conftest.py's ``_drain_leaked_tasks`` keeps a leaked one-cancel-proof task
from hanging the session at loop teardown (task 5811).

Both arms run the SAME probe test in a REAL nested pytest session under this
subproject's inifile, serially, with pytest-timeout armed.  The control arm
disables conftest.py: the leftover task swallows loop teardown's single
cancel, the session hangs, and pytest-timeout kills it -- the banner is
visible because the session is serial.  The treatment arm is the shipped
configuration and must simply pass.

The in-process tests pin ``_leaked_task_drain.drain_leaked_tasks`` itself
(task 5741): every leak shape it must finish, and the record it returns.
"""
from __future__ import annotations

import asyncio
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
from _probe_session import run_probe_session

pytestmark = pytest.mark.medium

_PROBE = Path(__file__).with_name('_leaked_task_drain_probe.py')
#: The control arm's whole run time: it hangs until pytest-timeout kills it.
_CONTROL_KILL_SECS = 15
#: The treatment arm can only fail by hanging, so its bound buys nothing tight;
#: it spends ~5s in the drain's bounded wait before Runner.close frees the task.
_TREATMENT_KILL_SECS = 60

#: A tiny explicit schedule, so each in-process test stays fast.
_ROUNDS = (0.2, 0.2)
#: Headroom for a loaded host on every elapsed-time bound.
_SLACK_SECS = 2.0
_CONNECT_PIPES = 'BaseSubprocessTransport._connect_pipes'


def _nested_session(
    basetemp: Path, kill_secs: int, *extra: str,
) -> subprocess.CompletedProcess[str]:
    return run_probe_session(
        _PROBE, basetemp=basetemp, kill_secs=kill_secs,
        backstop_secs=kill_secs * 8, extra=extra,
    )


@pytest.mark.large
def test_without_the_drain_the_leak_hangs_loop_teardown_until_killed(tmp_path: Path) -> None:
    run = _nested_session(tmp_path / 'probe-basetemp', _CONTROL_KILL_SECS, '--noconftest')
    assert run.returncode != 0, run.stdout[-2000:]
    assert 'Timeout' in run.stdout and '_cancel_all_tasks' in run.stdout, (
        'the control arm must die of pytest-timeout INSIDE loop teardown, '
        f'proving the leak hangs there; got rc={run.returncode}\n'
        f'{run.stdout[-2000:]}{run.stderr[-2000:]}'
    )


@pytest.mark.large
def test_with_the_drain_the_same_leak_is_harmless(tmp_path: Path) -> None:
    run = _nested_session(tmp_path / 'probe-basetemp', _TREATMENT_KILL_SECS)
    assert run.returncode == 0, run.stdout[-3000:] + run.stderr[-2000:]
    assert '1 passed' in run.stdout, run.stdout[-500:]


# --- the leaked coroutines: each awaits an Event, never a long sleep --------


async def _waits_forever() -> None:
    await asyncio.Event().wait()


async def _survives_the_first_cancel() -> None:
    try:
        await asyncio.Event().wait()
    except asyncio.CancelledError:
        await asyncio.Event().wait()


async def _spawns_a_child() -> None:
    proc = await asyncio.create_subprocess_exec(
        'sleep', '30',
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    await proc.communicate()


async def _spawns_a_child_when_cancelled() -> None:
    try:
        await asyncio.Event().wait()
    except asyncio.CancelledError:
        proc = await asyncio.create_subprocess_exec(
            'sleep', '1',
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        await proc.communicate()
        raise


async def _refuses_every_cancel() -> None:
    while True:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            continue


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


# --- drain_leaked_tasks ------------------------------------------------------


@pytest.mark.asyncio
async def test_a_loop_with_no_leak_drains_to_nothing_at_once() -> None:
    started = time.monotonic()

    assert await drain_leaked_tasks(round_secs=_ROUNDS) == ()
    assert time.monotonic() - started < _ROUNDS[0]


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
    task = _leak(_survives_the_first_cancel(), 'leak-survives-the-first-cancel')
    await asyncio.sleep(0)
    started = time.monotonic()

    (leak,) = await drain_leaked_tasks(round_secs=_ROUNDS)

    assert leak.outcome is LeakOutcome.CANCELLED
    assert task.done()
    assert time.monotonic() - started < sum(_ROUNDS) + _SLACK_SECS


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


@pytest.mark.asyncio
async def test_a_leak_whose_cancel_spawns_a_child_is_finished_within_the_schedule() -> None:
    _require_sleep_binary()
    _leak(_spawns_a_child_when_cancelled(), 'leak-spawns-a-child-when-cancelled')
    await asyncio.sleep(0)
    started = time.monotonic()

    leaks = await drain_leaked_tasks(round_secs=_ROUNDS)

    assert time.monotonic() - started < sum(_ROUNDS) + _ROUNDS[-1] + _SLACK_SECS
    assert _other_tasks() == set()
    assert len(_by_coroutine(leaks, '_spawns_a_child_when_cancelled')) == 1, leaks
    assert [leak for leak in leaks if leak.coroutine == _CONNECT_PIPES] == []


@pytest.mark.asyncio
async def test_a_leak_that_refuses_every_cancel_is_closed_and_reported_stuck(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.ERROR, logger='asyncio')
    task = _leak(_refuses_every_cancel(), 'leak-refuses-every-cancel')
    await asyncio.sleep(0)
    started = time.monotonic()

    (leak,) = await drain_leaked_tasks(round_secs=_ROUNDS)

    assert leak.outcome is LeakOutcome.STUCK
    assert leak.coroutine.endswith('_refuses_every_cancel')
    assert time.monotonic() - started < sum(_ROUNDS) + _ROUNDS[-1] + _SLACK_SECS
    assert task.done()
    del task
    _assert_no_unretrieved_exception(caplog)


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


def test_the_message_points_at_the_owner_seam() -> None:
    text = leaked_tasks_message((_CANCELLED_LEAK,))

    assert 'stop the component that started' in text
    assert 'cancel and await it' in text
