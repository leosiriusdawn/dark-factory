"""wait_until_entered waits for the blocked call however long it takes, and fails
naming the task when the task ends before reaching it."""
from __future__ import annotations

import asyncio

import pytest
from shared.testing_virtual_clock import virtual_clock_test

from reconciliation.blocked_calls import wait_until_entered

_AN_HOUR_OF_LOOP_TIME = 3600


async def _returns_at_once() -> None:
    return None


@virtual_clock_test
async def test_it_returns_once_the_call_is_entered_however_late():
    entered = asyncio.Event()
    parked = asyncio.create_task(asyncio.Event().wait())
    asyncio.get_running_loop().call_later(_AN_HOUR_OF_LOOP_TIME, entered.set)

    await wait_until_entered(entered, parked)

    assert entered.is_set()
    assert not parked.done()
    parked.cancel()


@virtual_clock_test
async def test_it_fails_naming_the_task_when_the_task_ends_first():
    task = asyncio.create_task(_returns_at_once(), name='ends-before-entering')

    with pytest.raises(pytest.fail.Exception) as failure:
        await wait_until_entered(asyncio.Event(), task)

    assert 'ends-before-entering' in str(failure.value)
