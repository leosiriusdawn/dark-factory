"""Build a test scene once per worker process, and charge its readers for it.

A scene that several tests only READ is built inside the first reader's test,
memoised per worker, and handed to every reader as frozen facts, never as live
scene objects: one outcome object is shared by every reader in the worker, so
anything a reader could mutate would leak into the readers after it.
:meth:`SharedScenes.get` refuses an outcome with a mutable part.

A reader under a git spawn budget makes no spawns of its own when it reads a
memoised outcome, so :class:`SpawnCharge` charges it the build's count.  The
counting instrument is ``_orch_helpers.py::count_git_spawns``.

A flat helper module, as ``_merge_queue_harness.py`` documents: consumers
import it by bare module name.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Awaitable, Callable, Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any, Generic, TypeVar

import pytest
from _orch_helpers import count_git_spawns
from _tree_scan import is_frozen_dataclass

_Outcome = TypeVar('_Outcome')

#: A scene build: ``(scratch_dir, monkeypatch) -> frozen outcome``.
SceneBuild = Callable[[Path, pytest.MonkeyPatch], Awaitable[_Outcome]]

_MUTABLE_BUILTINS = (list, dict, set, bytearray)


def frozen_record(record: Mapping[str, Any]) -> Mapping[str, Any]:
    """*record* as a read-only mapping, its nested dicts, lists and sets frozen too."""
    return MappingProxyType({key: _frozen(value) for key, value in record.items()})


def _frozen(value: Any) -> Any:
    if isinstance(value, Mapping):
        return frozen_record(value)
    if isinstance(value, list | tuple):
        return tuple(_frozen(item) for item in value)
    if isinstance(value, set | frozenset):
        return frozenset(value)
    return value


def _mutable_parts(value: object, where: str) -> Iterator[str]:
    """Where *value* holds something a reader could mutate in place.

    Containers are walked; any other object counts as an opaque fact.
    """
    if isinstance(value, _MUTABLE_BUILTINS):
        yield f'{where} is a {type(value).__name__}'
    elif dataclasses.is_dataclass(value) and not isinstance(value, type):
        if not is_frozen_dataclass(value):
            yield f'{where} is an unfrozen {type(value).__name__}'
        for field in dataclasses.fields(value):
            yield from _mutable_parts(getattr(value, field.name), f'{where}.{field.name}')
    elif isinstance(value, tuple | frozenset):
        for index, item in enumerate(value):
            yield from _mutable_parts(item, f'{where}[{index}]')
    elif isinstance(value, MappingProxyType):
        for key, item in value.items():
            yield from _mutable_parts(item, f'{where}[{key!r}]')


@dataclass(frozen=True)
class Shared(Generic[_Outcome]):
    """A memoised build's *outcome*, the git spawns the build made, and whether
    this get is the one that ran it."""

    outcome: _Outcome
    build_spawns: int
    built_here: bool


class SharedScenes:
    """Build each scene once per worker process; its readers get frozen facts.

    Co-locate a scene's readers with ``pytest.mark.xdist_group(<scene name>)``
    so ``--dist loadgroup`` builds it once.  The build runs inside the first
    reader's test, under that test's function-scoped autouse fixtures, with a
    monkeypatch of its own that is undone before any reader sees the outcome.
    """

    def __init__(self) -> None:
        self._built: dict[SceneBuild[Any], tuple[Any, int]] = {}

    async def get(
        self, build: SceneBuild[_Outcome], tmp_path_factory: pytest.TempPathFactory,
    ) -> Shared[_Outcome]:
        if build in self._built:
            outcome, spawns = self._built[build]
            return Shared(outcome, spawns, built_here=False)
        with pytest.MonkeyPatch.context() as mp:
            spawned = count_git_spawns(mp)
            outcome = await build(tmp_path_factory.mktemp(build.__name__), mp)
            spawns = spawned()
        if not (dataclasses.is_dataclass(outcome) and not isinstance(outcome, type)):
            raise TypeError(
                f'{build.__name__} returned a {type(outcome).__name__}; a shared '
                'outcome must be a frozen dataclass of facts',
            )
        mutable = list(_mutable_parts(outcome, build.__name__))
        if mutable:
            raise TypeError(
                f'{build.__name__} would share mutable state between readers: '
                + '; '.join(mutable),
            )
        self._built[build] = (outcome, spawns)
        return Shared(outcome, spawns, built_here=True)


@dataclass
class SpawnCharge:
    """The git spawns a test is charged for shared builds it read but did not run.

    A reader of a memoised outcome makes no spawns of its own, so a spawn
    budget charges it the build's count: a blind counting seam still charges 0.
    """

    spawns: int = 0

    def charged(self, shared: Shared[_Outcome]) -> _Outcome:
        if not shared.built_here:
            self.spawns += shared.build_spawns
        return shared.outcome


SHARED_SCENES = SharedScenes()
