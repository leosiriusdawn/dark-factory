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
        """Close every owned Scheduler, even when an earlier close raises."""
        errors: list[Exception] = []
        for scheduler in self._owned:
            try:
                await scheduler.aclose()
            except Exception as exc:
                errors.append(exc)
        if errors:
            raise ExceptionGroup('closing owned Schedulers failed', errors)


@pytest_asyncio.fixture
async def schedulers() -> AsyncIterator[Schedulers]:
    owned = Schedulers()
    try:
        yield owned
    finally:
        await owned.aclose()
