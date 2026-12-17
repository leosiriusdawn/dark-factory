"""A test-run baseline built once by the first test that asks, then restored in place for each later one.

Every caller gets a private deep copy of the kept facts or outcome, just as it gets a restored
directory, so no sharer's mutation can reach a sibling.
"""

from __future__ import annotations

import copy
import copyreg
import shutil
from collections.abc import Awaitable, Callable, Mapping
from pathlib import Path
from types import MappingProxyType
from typing import Any, Generic, TypeVar

F = TypeVar('F')
T = TypeVar('T')
V = TypeVar('V')


class BaselineSlot(Generic[F]):
    """A directory a build fills once; every later checkout restores it to the built state at the same path."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self._snapshot = directory.with_name(f'{directory.name}.snapshot')
        self._facts: tuple[F] | None = None

    async def checkout(self, build: Callable[[Path], Awaitable[F]]) -> F:
        """A copy of the built baseline's facts, with :attr:`directory` holding exactly what *build* left there."""
        if self._facts is None:
            self._facts = (await self._build(build),)
        else:
            self._restore()
        return _private_copy(self._facts[0])

    def _restore(self) -> None:
        _remove_if_present(self.directory)
        shutil.copytree(self._snapshot, self.directory, symlinks=True)

    async def _build(self, build: Callable[[Path], Awaitable[F]]) -> F:
        self._empty()
        try:
            facts = await build(self.directory)
            shutil.copytree(self.directory, self._snapshot, symlinks=True)
        except BaseException as failure:
            self._empty_after(failure)
            raise
        return facts

    def _empty(self) -> None:
        """Leave :attr:`directory` empty and no snapshot behind."""
        _remove_if_present(self.directory)
        _remove_if_present(self._snapshot)
        self.directory.mkdir(parents=True)

    def _empty_after(self, failure: BaseException) -> None:
        """Empty the slot after a failed build, keeping *failure* the raised error if emptying fails too."""
        try:
            self._empty()
        except OSError as cleanup_error:
            failure.add_note(f'emptying the baseline slot {self.directory} after this failure also failed: {cleanup_error!r}')


def _private_copy(value: V) -> V:
    """A deep copy of *value*, copying each read-only mapping proxy in it, which copy cannot reduce, as a proxy over a copied dict."""
    previous = copyreg.dispatch_table.get(MappingProxyType)
    copyreg.dispatch_table[MappingProxyType] = _reduce_mapping_proxy
    try:
        return copy.deepcopy(value)
    finally:
        if previous is None:
            del copyreg.dispatch_table[MappingProxyType]
        else:
            copyreg.dispatch_table[MappingProxyType] = previous


def _reduce_mapping_proxy(proxy: Mapping[Any, Any]) -> tuple[type[MappingProxyType[Any, Any]], tuple[dict[Any, Any]]]:
    return MappingProxyType, (dict(proxy),)


def _remove_if_present(path: Path) -> None:
    if path.exists():
        shutil.rmtree(path)


class SharedOutcome(Generic[T]):
    """The first successful outcome of an awaited computation, copied out to every caller."""

    def __init__(self) -> None:
        self._outcome: tuple[T] | None = None

    async def get(self, compute: Callable[[], Awaitable[T]]) -> T:
        if self._outcome is None:
            self._outcome = (await compute(),)
        return _private_copy(self._outcome[0])
