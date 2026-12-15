"""Every Scheduler a test builds is closed when the test ends, pass or fail."""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest_asyncio

from orchestrator.scheduler import Scheduler


class Schedulers:
    """Owns the Schedulers a test builds and awaits each one's aclose()."""

    def __init__(self) -> None:
        self._owned: list[Scheduler] = []

    def own(self, scheduler: Scheduler) -> Scheduler:
        self._owned.append(scheduler)
        return scheduler

    async def aclose(self) -> None:
        for scheduler in self._owned:
            await scheduler.aclose()


@pytest_asyncio.fixture
async def schedulers() -> AsyncIterator[Schedulers]:
    owned = Schedulers()
    try:
        yield owned
    finally:
        await owned.aclose()
