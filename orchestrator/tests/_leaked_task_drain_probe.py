"""The tests that test_leaked_task_drain.py runs in a nested pytest session.

Not collected by the suite (no ``test_`` prefix).  Each ``test_leaks_*`` /
``test_an_inner_fixture_*`` test leaves one leak shape behind for conftest.py's
``_drain_leaked_tasks``: a plain task, one made in an inner fixture's own
teardown, one that survives ONE cancel (a spawn cancelled before its pipes
connect), one that refuses every cancel, and one whose cancel spawns a child
(task 12356).  ``test_leaks_nothing`` must not be blamed for any of them.
"""
import asyncio
import shutil
from collections.abc import AsyncIterator, Coroutine
from typing import Any

import pytest
import pytest_asyncio

#: Strong references, so no leaked task is garbage-collected before teardown.
_KEEP: list[asyncio.Task] = []


def _keep(coroutine: Coroutine[Any, Any, None], name: str) -> None:
    _KEEP.append(asyncio.get_running_loop().create_task(coroutine, name=name))


async def _leaked_waiter() -> None:
    await asyncio.Event().wait()


async def _leaked_by_fixture_teardown() -> None:
    await asyncio.Event().wait()


async def _survives_one_cancel() -> None:
    try:
        await asyncio.Event().wait()
    except asyncio.CancelledError:
        await asyncio.Event().wait()


async def _refuses_every_cancel() -> None:
    while True:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            continue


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


@pytest_asyncio.fixture
async def leaks_in_its_own_teardown() -> AsyncIterator[None]:
    yield
    _keep(_leaked_by_fixture_teardown(), 'leaked-by-fixture-teardown')


@pytest.mark.asyncio
async def test_leaks_nothing() -> None:
    await asyncio.get_running_loop().create_task(asyncio.sleep(0), name='awaited')


@pytest.mark.asyncio
async def test_leaks_a_plain_task() -> None:
    _keep(_leaked_waiter(), 'leaked-waiter')
    await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_an_inner_fixture_leaks_in_its_own_teardown(leaks_in_its_own_teardown: None) -> None:
    await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_leaves_a_task_that_survives_one_cancel() -> None:
    _keep(_survives_one_cancel(), 'survives-one-cancel')
    await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_leaks_a_task_that_refuses_every_cancel() -> None:
    _keep(_refuses_every_cancel(), 'refuses-every-cancel')
    await asyncio.sleep(0)


@pytest.mark.medium
@pytest.mark.asyncio
async def test_leaks_a_task_whose_cancel_spawns_a_child() -> None:
    if shutil.which('sleep') is None:
        pytest.skip('no `sleep` on PATH to spawn as the child')
    _keep(_spawns_a_child_when_cancelled(), 'spawns-a-child-when-cancelled')
    await asyncio.sleep(0)
