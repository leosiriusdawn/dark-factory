"""Finish every task a test left on its event loop, then fail that test naming each one.

When pytest-asyncio closes a test's loop, ``asyncio.runners._cancel_all_tasks``
cancels each pending task ONCE and then gathers them with no bound.  A task
that outlives that one cancel wedges loop teardown until pytest-timeout kills
the run, and a thread-method session dies of ``os._exit`` naming nothing.
Two such shapes are measured: a spawn cancelled before its pipes connect, and
a cancel handler that spawns a child (tasks 5741 and 12356).

``drain_leaked_tasks`` finishes every such task first, within
``CANCEL_ROUND_SECS``: each round re-enumerates and re-cancels, asyncio's own
pipe-connecting task is never cancelled, and as a last resort the coroutine of
a task that ignores every cancel is closed.  ``fail_on_leaked_tasks`` then
fails the test that leaked them, naming each coroutine and where it waited.

One shape survives even that: a coroutine that also swallows the
``GeneratorExit`` of its close.  It is still pending when the drain returns,
so loop teardown can still hang on it; the failure names it ``unstoppable``
and says so.
"""

from __future__ import annotations

import asyncio
import asyncio.base_subprocess
import contextlib
import enum
import os
from collections.abc import Collection, Sequence
from typing import Any, NamedTuple

import pytest


class LeakOutcome(enum.Enum):
    """How a leaked task ended once drained.  The value is its display word."""

    CANCELLED = 'cancelled'
    FINISHED = 'finished'
    RAISED = 'raised'
    #: Ignored every cancel round; closing its coroutine finished it.
    STUCK = 'stuck'
    #: Ignored every cancel round AND the close: still pending, so loop
    #: teardown may still hang on it.
    UNSTOPPABLE = 'unstoppable'


class _Sighting(NamedTuple):
    name: str
    coroutine: str
    task_repr: str
    await_chain: tuple[str, ...]


class LeakedTask(NamedTuple):
    """A task left on the loop, as it stood before the drain first cancelled it.

    ``await_chain`` runs from the task's own coroutine inwards, one
    ``'<file>:<line> <qualname>'`` entry per frame it was suspended in.
    """

    name: str
    coroutine: str
    task_repr: str
    await_chain: tuple[str, ...]
    outcome: LeakOutcome


#: The drain's whole bound: one wait per round, plus a final wait as long as
#: the last round for any task whose coroutine had to be closed.  Round 1 is
#: twice the slowest single-cancel drain measured over 3 full suites (0.98 s,
#: esc-5741-1), so a graceful cleanup usually ends untouched.  Each later round
#: re-cancels, which releases a spawn cancelled mid-connect.  Worst case ~3.5 s.
CANCEL_ROUND_SECS: tuple[float, ...] = (2.0, 0.5, 0.5)

#: asyncio's internal half of a spawn.  Left alone it connects the child's
#: pipes, which is what lets its spawner's ``transp.close(); await
#: transp._wait()`` finish; cancelled, it never does (task 12356).  It is
#: waited on but never cancelled or reported.  Matched by code-object identity.
_CONNECT_PIPES_CODE = asyncio.base_subprocess.BaseSubprocessTransport._connect_pipes.__code__

_MAX_CHAIN_HOPS = 40
_MAX_REPR_CHARS = 400


async def drain_leaked_tasks(
    *, round_secs: Sequence[float] = CANCEL_ROUND_SECS,
) -> tuple[LeakedTask, ...]:
    """Finish every task on the running loop but the caller's, within ``round_secs``.

    Returns one record per task found, in the order found; ``()`` at once when
    there is none.  Every task it touched is done when it returns, except one
    recorded ``UNSTOPPABLE``: it swallowed the ``GeneratorExit`` of its close too.
    """
    if not round_secs:
        raise ValueError(
            'drain_leaked_tasks: round_secs must name at least one round; '
            'its last entry also bounds the wait after closing a stuck coroutine'
        )
    sightings: dict[asyncio.Task[Any], _Sighting] = {}
    for secs in round_secs:
        pending = _pending_tasks()
        if not pending:
            return _records(sightings, stuck=frozenset())
        await _cancel_round(pending, sightings, secs)
    stuck = await _close_the_stuck(sightings, round_secs[-1])
    return _records(sightings, stuck)


async def fail_on_leaked_tasks() -> None:
    """Fail the running test if it left any task on its loop, draining them first."""
    leaks = await drain_leaked_tasks()
    if leaks:
        pytest.fail(leaked_tasks_message(leaks), pytrace=False)


def leaked_tasks_message(leaks: Sequence[LeakedTask]) -> str:
    blocks = '\n'.join(_describe(leak) for leak in leaks)
    return (
        f'{len(leaks)} task(s) were left on the event loop after every fixture '
        f'tore down (now drained):\n{blocks}\n'
        'Fix: stop the component that started each task through its public seam '
        '(e.g. `await worker.stop()`), or keep a reference to the task and cancel '
        'and await it in the test.  Never add a per-test opt-out.'
    )


def _describe(leak: LeakedTask) -> str:
    lines = [
        f'  {leak.name!r} running {leak.coroutine} ({leak.outcome.value})',
        f'    {leak.task_repr}',
        *(f'    awaiting {entry}' for entry in leak.await_chain),
    ]
    if leak.outcome is LeakOutcome.STUCK:
        lines.append('    it ignored every cancel, so its coroutine was closed')
    elif leak.outcome is LeakOutcome.UNSTOPPABLE:
        lines.append(
            '    it ignored every cancel, and closing its coroutine did not stop it '
            'either (as one that swallows GeneratorExit does): it is STILL PENDING, '
            'so loop teardown may hang on it'
        )
    return '\n'.join(lines)


def _pending_tasks() -> list[asyncio.Task[Any]]:
    own = asyncio.current_task()
    return [task for task in asyncio.all_tasks() if task is not own and not task.done()]


def _is_connect_pipes(task: asyncio.Task[Any]) -> bool:
    return getattr(task.get_coro(), 'cr_code', None) is _CONNECT_PIPES_CODE


async def _cancel_round(
    pending: list[asyncio.Task[Any]], sightings: dict[asyncio.Task[Any], _Sighting],
    secs: float,
) -> None:
    """Record each task not seen before, cancel all but asyncio's pipe connectors, wait."""
    leaks = [task for task in pending if not _is_connect_pipes(task)]
    _sight_new(leaks, sightings)
    for task in leaks:
        task.cancel()
    await asyncio.wait(pending, timeout=secs)


async def _close_the_stuck(
    sightings: dict[asyncio.Task[Any], _Sighting], secs: float,
) -> frozenset[asyncio.Task[Any]]:
    """Close the coroutine of every task still pending, then cancel it so it finishes.

    A closed coroutine can no longer refuse: the task's next step raises out of
    it.  Its exception is retrieved by ``_records``.  A coroutine that swallows
    the close's ``GeneratorExit`` makes ``close()`` raise ``RuntimeError`` and
    stays suspended; whether the follow-up cancel then finished it is read off
    ``task.done()`` by ``_outcome``.
    """
    pending = _pending_tasks()
    stuck = [task for task in pending if not _is_connect_pipes(task)]
    _sight_new(stuck, sightings)
    for task in stuck:
        with contextlib.suppress(RuntimeError):
            task.get_coro().close()
        task.cancel()
    if pending:
        await asyncio.wait(pending, timeout=secs)
    return frozenset(stuck)


def _sight_new(
    tasks: list[asyncio.Task[Any]], sightings: dict[asyncio.Task[Any], _Sighting],
) -> None:
    for task in tasks:
        if task not in sightings:
            sightings[task] = _sight(task)


def _sight(task: asyncio.Task[Any]) -> _Sighting:
    coroutine = task.get_coro()
    return _Sighting(
        name=task.get_name(),
        coroutine=getattr(coroutine, '__qualname__', type(coroutine).__name__),
        task_repr=repr(task)[:_MAX_REPR_CHARS],
        await_chain=_await_chain(coroutine),
    )


def _await_chain(awaitable: object) -> tuple[str, ...]:
    """Where *awaitable* is suspended, outermost frame first.

    ``Task.get_stack()`` shows only the outermost frame of a suspended
    coroutine, so this follows ``cr_await`` / ``gi_yieldfrom`` inwards.
    """
    chain: list[str] = []
    for _ in range(_MAX_CHAIN_HOPS):
        frame = getattr(awaitable, 'cr_frame', None) or getattr(awaitable, 'gi_frame', None)
        if frame is not None:
            code = frame.f_code
            chain.append(f'{os.path.basename(code.co_filename)}:{frame.f_lineno} {code.co_qualname}')
        awaitable = getattr(awaitable, 'cr_await', None) or getattr(awaitable, 'gi_yieldfrom', None)
        if awaitable is None:
            break
    return tuple(chain)


def _records(
    sightings: dict[asyncio.Task[Any], _Sighting], stuck: Collection[asyncio.Task[Any]],
) -> tuple[LeakedTask, ...]:
    return tuple(
        LeakedTask(**sighting._asdict(), outcome=_outcome(task, stuck))
        for task, sighting in sightings.items()
    )


def _outcome(task: asyncio.Task[Any], stuck: Collection[asyncio.Task[Any]]) -> LeakOutcome:
    """Classify how *task* ended, retrieving its exception so asyncio never logs it."""
    if not task.done():
        return LeakOutcome.UNSTOPPABLE
    raised = task.exception() if not task.cancelled() else None
    if task in stuck:
        return LeakOutcome.STUCK
    if task.cancelled():
        return LeakOutcome.CANCELLED
    return LeakOutcome.RAISED if raised is not None else LeakOutcome.FINISHED
