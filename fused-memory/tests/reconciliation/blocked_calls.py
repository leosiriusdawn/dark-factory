"""Park a coroutine inside one awaited call, so a test can act while it waits there."""
from __future__ import annotations

import asyncio
from typing import Any

import pytest


def block_first_call(monkeypatch: pytest.MonkeyPatch, obj: object, name: str) -> asyncio.Event:
    """Make the first call of ``obj.<name>`` set the returned event and never return."""
    original = getattr(obj, name)
    entered = asyncio.Event()

    async def blocking_first_call(*args, **kwargs):
        if not entered.is_set():
            entered.set()
            await asyncio.Event().wait()
        return await original(*args, **kwargs)

    monkeypatch.setattr(obj, name, blocking_first_call)
    return entered


async def wait_until_entered(entered: asyncio.Event, task: asyncio.Future[Any]) -> None:
    """Return once ``entered`` is set; fail if ``task`` ends first.

    A hang is bounded by the per-test ``timeout`` in fused-memory/pyproject.toml.
    """
    entered_wait = asyncio.ensure_future(entered.wait())
    try:
        await asyncio.wait({entered_wait, task}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        entered_wait.cancel()
    if not entered.is_set():
        pytest.fail(f'the task ended before the blocked call was reached; task: {task!r}')
