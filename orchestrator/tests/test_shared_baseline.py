"""The contract of _shared_baseline.py: a baseline built once, then restored in place for every later checkout."""

from __future__ import annotations

import os
import pickle
import shutil
import sqlite3
from contextlib import closing
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType

import pytest
from _shared_baseline import BaselineSlot, SharedOutcome


@dataclass
class _Facts:
    """Mutable facts, as a VerifyResult or a recorded-entries dict is."""

    rows: list[str] = field(default_factory=lambda: ['a', 'b'])


class _Builder:
    """A build that writes a file and a sqlite table into its directory, recording what it found there."""

    def __init__(self) -> None:
        self.calls: list[Path] = []
        self.found: list[list[str]] = []
        self.facts = _Facts()

    async def __call__(self, directory: Path) -> _Facts:
        self.calls.append(directory)
        self.found.append(sorted(p.name for p in directory.iterdir()))
        (directory / 'kept.txt').write_text('built\n')
        with closing(sqlite3.connect(directory / 'rows.db')) as db:
            db.execute('CREATE TABLE rows (value TEXT)')
            db.execute("INSERT INTO rows VALUES ('a'), ('b')")
            db.commit()
        return self.facts


def _snapshot_of(slot: BaselineSlot[_Facts]) -> Path:
    return slot.directory.with_name(f'{slot.directory.name}.snapshot')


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

    assert facts == build.facts
    assert build.calls == [slot.directory]
    assert (slot.directory / 'kept.txt').read_text() == 'built\n'


@pytest.mark.asyncio
async def test_a_later_checkout_restores_the_built_directory_without_building(slot: BaselineSlot[_Facts]) -> None:
    build = _Builder()
    first = await slot.checkout(build)
    (slot.directory / 'added.txt').write_text('added after the build\n')
    (slot.directory / 'kept.txt').write_text('edited\n')

    second = await slot.checkout(build)

    assert second == first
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
    assert not _snapshot_of(slot).exists()
    build = _Builder()

    facts = await slot.checkout(build)

    assert facts == build.facts
    assert build.calls == [slot.directory]
    assert build.found == [[]]


@pytest.mark.asyncio
async def test_every_checkout_hands_out_its_own_copy_of_the_facts(slot: BaselineSlot[_Facts]) -> None:
    build = _Builder()
    first = await slot.checkout(build)
    first.rows.append('mutated by the first sharer')

    second = await slot.checkout(build)
    second.rows.clear()

    assert (await slot.checkout(build)).rows == ['a', 'b']


@pytest.mark.skipif(os.geteuid() == 0, reason='root reads a mode-000 file, so the snapshot copy would not fail')
@pytest.mark.asyncio
async def test_a_build_whose_directory_cannot_be_snapshotted_is_not_kept(slot: BaselineSlot[_Facts]) -> None:
    async def unreadable(directory: Path) -> _Facts:
        sealed = directory / 'sealed.txt'
        sealed.write_text('unreadable\n')
        sealed.chmod(0)
        return _Facts()

    with pytest.raises(OSError):
        await slot.checkout(unreadable)
    assert not _snapshot_of(slot).exists()
    build = _Builder()

    await slot.checkout(build)

    assert build.found == [[]]
    assert (await slot.checkout(build)) == build.facts
    assert sorted(p.name for p in slot.directory.iterdir()) == ['kept.txt', 'rows.db']


@pytest.mark.asyncio
async def test_a_sharer_that_removed_the_directory_still_gets_it_restored(slot: BaselineSlot[_Facts]) -> None:
    build = _Builder()
    await slot.checkout(build)
    shutil.rmtree(slot.directory)

    await slot.checkout(build)

    assert len(build.calls) == 1
    assert (slot.directory / 'kept.txt').read_text() == 'built\n'


@pytest.mark.asyncio
async def test_a_shared_outcome_is_computed_once() -> None:
    computed: list[_Facts] = []

    async def compute() -> _Facts:
        outcome = _Facts()
        computed.append(outcome)
        return outcome

    outcome = SharedOutcome[_Facts]()

    first = await outcome.get(compute)
    second = await outcome.get(compute)

    assert first == second == _Facts()
    assert len(computed) == 1


@pytest.mark.asyncio
async def test_every_caller_of_a_shared_outcome_gets_its_own_copy() -> None:
    async def compute() -> _Facts:
        return _Facts()

    outcome = SharedOutcome[_Facts]()
    (await outcome.get(compute)).rows.append('mutated by the first caller')

    assert (await outcome.get(compute)).rows == ['a', 'b']


@pytest.mark.asyncio
async def test_facts_holding_a_read_only_mapping_are_copied_with_it_and_pickling_is_left_as_it_was() -> None:
    proxy = MappingProxyType({'alpha': ['passed']})

    async def compute() -> dict[str, MappingProxyType[str, list[str]]]:
        return {'outcomes': proxy}

    copied = (await SharedOutcome[dict[str, MappingProxyType[str, list[str]]]]().get(compute))['outcomes']

    assert copied == proxy
    assert copied['alpha'] is not proxy['alpha']
    with pytest.raises(TypeError, match='mappingproxy'):
        pickle.dumps(proxy)


@pytest.mark.asyncio
async def test_a_shared_outcome_that_raises_is_not_kept() -> None:
    async def failing() -> _Facts:
        raise RuntimeError('compute failed')

    outcome = SharedOutcome[_Facts]()
    with pytest.raises(RuntimeError, match='compute failed'):
        await outcome.get(failing)

    async def compute() -> _Facts:
        return _Facts(rows=['kept'])

    assert await outcome.get(compute) == _Facts(rows=['kept'])
