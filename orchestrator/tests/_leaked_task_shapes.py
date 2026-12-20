"""The leak shapes that conftest.py's ``_drain_leaked_tasks`` must finish (task 5741).

Stdlib only, so both ``test_leaked_task_drain.py`` and the nested session's
``_leaked_task_drain_probe.py`` (which also runs under ``--noconftest``) import
the same coroutines, and a fix to a shape lands once.  Each awaits an
``asyncio.Event``, never a long sleep, so the cost-class raiser stays quiet.
"""
from __future__ import annotations

import asyncio


async def survives_one_cancel() -> None:
    """Swallows the first cancel, as a spawn cancelled before its pipes connect does."""
    try:
        await asyncio.Event().wait()
    except asyncio.CancelledError:
        await asyncio.Event().wait()


async def refuses_every_cancel() -> None:
    """Swallows every cancel; only closing its coroutine stops it."""
    while True:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            continue


async def spawns_a_child_when_cancelled() -> None:
    """Spawns ``sleep 1`` from its cancel handler, after the drain's first cancel (task 12356)."""
    try:
        await asyncio.Event().wait()
    except asyncio.CancelledError:
        proc = await asyncio.create_subprocess_exec(
            'sleep', '1',
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            await proc.communicate()
        finally:
            # A later round's cancel lands in communicate(), which leaves the
            # child running; kill and reap it, as the lane's own git calls do,
            # so it does not outlive the test's loop.
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
        raise


async def swallows_generator_exit(released: asyncio.Event) -> None:
    """Swallows every cancel AND the GeneratorExit of having its coroutine closed.

    Nothing the drain does stops it; once *released* is set, its next cancel does.
    """
    while True:
        try:
            await asyncio.Event().wait()
        except BaseException:
            if released.is_set():
                raise
