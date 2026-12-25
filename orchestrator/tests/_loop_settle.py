"""A wait bounded by loop yields, not by a clock, for legs on the test's own loop."""

from __future__ import annotations

import asyncio
from collections.abc import Callable

SETTLE_YIELDS = 1000


async def settle(predicate: Callable[[], bool], *, label: str) -> None:
    """Yield the event loop until *predicate* holds.

    Every leg the caller waits on must run on the test's own loop, so a count
    of zero-length yields bounds the wait and no clock does: a predicate that
    never holds fails here by *label*, whatever the host load.
    """
    for _ in range(SETTLE_YIELDS):
        if predicate():
            return
        await asyncio.sleep(0)
    raise AssertionError(f'{label}: still false after {SETTLE_YIELDS} loop yields')
