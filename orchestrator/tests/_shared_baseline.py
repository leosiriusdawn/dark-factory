"""A test-run baseline built once by the first test that asks, then restored in place for each later one."""

from __future__ import annotations

import shutil
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Generic, TypeVar

F = TypeVar('F')
T = TypeVar('T')


class BaselineSlot(Generic[F]):
    """A directory a build fills once; every later checkout restores it to the built state at the same path."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self._snapshot = directory.with_name(f'{directory.name}.snapshot')
        self._facts: tuple[F] | None = None

    async def checkout(self, build: Callable[[Path], Awaitable[F]]) -> F:
        """The built baseline's facts, with :attr:`directory` holding exactly what *build* left there."""
        if self._facts is None:
            return await self._build(build)
        shutil.rmtree(self.directory)
        shutil.copytree(self._snapshot, self.directory, symlinks=True)
        return self._facts[0]

    async def _build(self, build: Callable[[Path], Awaitable[F]]) -> F:
        self.directory.mkdir(parents=True, exist_ok=True)
        try:
            facts = await build(self.directory)
        except BaseException:
            shutil.rmtree(self.directory)
            self.directory.mkdir()
            raise
        shutil.copytree(self.directory, self._snapshot, symlinks=True)
        self._facts = (facts,)
        return facts


class SharedOutcome(Generic[T]):
    """The first successful outcome of an awaited computation, handed to every later caller."""

    def __init__(self) -> None:
        self._outcome: tuple[T] | None = None

    async def get(self, compute: Callable[[], Awaitable[T]]) -> T:
        if self._outcome is None:
            self._outcome = (await compute(),)
        return self._outcome[0]
