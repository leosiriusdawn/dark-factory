"""The contract of _shared_baseline.py: a baseline built once, then restored in place for every later checkout."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest
from _shared_baseline import BaselineSlot, SharedOutcome


class _Facts:
    """A facts object whose identity the tests compare."""


class _Builder:
    """A build that writes a file and a sqlite table into its directory, counting its calls."""

    def __init__(self) -> None:
        self.calls: list[Path] = []
        self.facts = _Facts()

    async def __call__(self, directory: Path) -> _Facts:
        self.calls.append(directory)
        (directory / 'kept.txt').write_text('built\n')
        with closing(sqlite3.connect(directory / 'rows.db')) as db:
            db.execute('CREATE TABLE rows (value TEXT)')
            db.execute("INSERT INTO rows VALUES ('a'), ('b')")
            db.commit()
        return self.facts


def _rows(directory: Path) -> list[str]:
    with closing(sqlite3.connect(directory / 'rows.db')) as db:
        return [value for (value,) in db.execute('SELECT value FROM rows ORDER BY value')]


@pytest.fixture
def slot(tmp_path: Path) -> BaselineSlot[_Facts]:
    directory = tmp_path / 'baseline'
    directory.mkdir()
    return BaselineSlot(directory)


@pytest.mark.asyncio
async def test_the_first_checkout_builds_in_the_slot_directory(slot: BaselineSlot[_Facts]) -> None:
    build = _Builder()

    facts = await slot.checkout(build)

    assert facts is build.facts
    assert build.calls == [slot.directory]
    assert (slot.directory / 'kept.txt').read_text() == 'built\n'


@pytest.mark.asyncio
async def test_a_later_checkout_restores_the_built_directory_without_building(slot: BaselineSlot[_Facts]) -> None:
    build = _Builder()
    first = await slot.checkout(build)
    (slot.directory / 'added.txt').write_text('added after the build\n')
    (slot.directory / 'kept.txt').write_text('edited\n')

    second = await slot.checkout(build)

    assert second is first
    assert len(build.calls) == 1
    assert not (slot.directory / 'added.txt').exists()
    assert (slot.directory / 'kept.txt').read_text() == 'built\n'
    assert _rows(slot.directory) == ['a', 'b']


@pytest.mark.asyncio
async def test_a_build_that_raises_is_not_kept(slot: BaselineSlot[_Facts]) -> None:
    async def failing(directory: Path) -> _Facts:
        (directory / 'partial.txt').write_text('half built\n')
        raise RuntimeError('build failed')

    with pytest.raises(RuntimeError, match='build failed'):
        await slot.checkout(failing)
    build = _Builder()

    facts = await slot.checkout(build)

    assert facts is build.facts
    assert build.calls == [slot.directory]


@pytest.mark.asyncio
async def test_a_shared_outcome_is_computed_once() -> None:
    computed: list[object] = []

    async def compute() -> object:
        outcome = object()
        computed.append(outcome)
        return outcome

    outcome = SharedOutcome[object]()

    first = await outcome.get(compute)
    second = await outcome.get(compute)

    assert first is second
    assert computed == [first]


@pytest.mark.asyncio
async def test_a_shared_outcome_that_raises_is_not_kept() -> None:
    async def failing() -> object:
        raise RuntimeError('compute failed')

    outcome = SharedOutcome[object]()
    with pytest.raises(RuntimeError, match='compute failed'):
        await outcome.get(failing)
    kept = object()

    async def compute() -> object:
        return kept

    assert await outcome.get(compute) is kept
