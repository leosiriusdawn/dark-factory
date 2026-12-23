"""The shared-scene memo builds each scene once and hands readers frozen facts.

Readers of a memoised scene must not be able to change what the next reader
sees, and the build's patches and git cost must stay with the build.
"""

from __future__ import annotations

import dataclasses
import sys
from pathlib import Path
from types import MappingProxyType

import pytest
from _shared_scenes import Shared, SharedScenes, SpawnCharge, frozen_record

from orchestrator.git_ops import _run

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]


async def _git(repo: Path, *args: str) -> str:
    rc, out, err = await _run(['git', *args], cwd=repo)
    assert rc == 0, (args, err)
    return out.strip()


_PATCHED_BY_A_BUILD = 'original'


def _counted(build):
    """*build* wrapped so the test can read how often the memo ran it."""
    calls: list[Path] = []

    async def counted_build(scratch: Path, mp: pytest.MonkeyPatch):
        calls.append(scratch)
        return await build(scratch, mp)

    return counted_build, calls


@dataclasses.dataclass(frozen=True)
class _Fact:
    value: object


@dataclasses.dataclass
class _Unfrozen:
    value: object


async def _three_git_spawns(scratch: Path, mp: pytest.MonkeyPatch) -> _Fact:
    await _git(scratch, 'init', '-q')
    await _git(scratch, 'status', '--porcelain')
    await _git(scratch, 'rev-parse', '--git-dir')
    return _Fact(scratch)


class TestSharedScenes:
    async def test_a_build_runs_once_and_later_gets_read_its_frozen_outcome(
        self, tmp_path_factory: pytest.TempPathFactory,
    ) -> None:
        scenes = SharedScenes()
        build, calls = _counted(_three_git_spawns)

        first = await scenes.get(build, tmp_path_factory)
        again = await scenes.get(build, tmp_path_factory)

        assert len(calls) == 1
        assert (first.built_here, again.built_here) == (True, False)
        assert again.outcome is first.outcome
        assert first.build_spawns == again.build_spawns == 3

    async def test_a_patch_made_through_the_build_monkeypatch_is_undone_on_return(
        self, tmp_path_factory: pytest.TempPathFactory,
    ) -> None:
        async def patching(scratch: Path, mp: pytest.MonkeyPatch) -> _Fact:
            mp.setattr(sys.modules[__name__], '_PATCHED_BY_A_BUILD', 'patched')
            await _git(scratch, 'init', '-q')
            return _Fact(_PATCHED_BY_A_BUILD)

        shared = await SharedScenes().get(patching, tmp_path_factory)

        assert shared.outcome == _Fact('patched')
        assert _PATCHED_BY_A_BUILD == 'original'

    async def test_the_scratch_dir_is_the_factorys_not_the_first_readers(
        self, tmp_path: Path, tmp_path_factory: pytest.TempPathFactory,
    ) -> None:
        build, calls = _counted(_three_git_spawns)
        await SharedScenes().get(build, tmp_path_factory)

        (scratch,) = calls
        assert scratch.is_dir()
        assert scratch.is_relative_to(tmp_path_factory.getbasetemp())
        assert not scratch.is_relative_to(tmp_path)
        assert scratch.name.startswith(build.__name__)

    async def test_a_raising_build_propagates_and_is_not_memoised(
        self, tmp_path_factory: pytest.TempPathFactory,
    ) -> None:
        async def raising(scratch: Path, mp: pytest.MonkeyPatch) -> None:
            raise ValueError('the scene broke')

        scenes = SharedScenes()
        build, calls = _counted(raising)
        for _ in range(2):
            with pytest.raises(ValueError, match='the scene broke'):
                await scenes.get(build, tmp_path_factory)
        assert len(calls) == 2

    @pytest.mark.parametrize(('outcome', 'refusal'), [
        pytest.param('a string', 'frozen dataclass of facts', id='not-a-dataclass'),
        pytest.param(_Fact([1]), r'\.value is a list', id='a-list-inside'),
        pytest.param(
            _Fact((_Fact({'k': 1}),)), r'\.value\[0\]\.value is a dict',
            id='a-dict-nested-in-a-tuple',
        ),
        pytest.param(
            _Fact(MappingProxyType({'k': [1]})), r"\.value\['k'\] is a list",
            id='a-list-behind-a-proxy',
        ),
        pytest.param(_Unfrozen(1), 'build is an unfrozen _Unfrozen', id='an-unfrozen-dataclass'),
        pytest.param(
            _Fact(_Unfrozen(1)), r'\.value is an unfrozen _Unfrozen',
            id='an-unfrozen-dataclass-inside',
        ),
    ])
    async def test_an_outcome_a_reader_could_mutate_is_refused_and_not_memoised(
        self, outcome: object, refusal: str, tmp_path_factory: pytest.TempPathFactory,
    ) -> None:
        async def build(scratch: Path, mp: pytest.MonkeyPatch) -> object:
            return outcome

        scenes = SharedScenes()
        build, calls = _counted(build)
        for _ in range(2):
            with pytest.raises(TypeError, match=refusal):
                await scenes.get(build, tmp_path_factory)
        assert len(calls) == 2

    async def test_frozen_records_and_tuples_are_shared(
        self, tmp_path_factory: pytest.TempPathFactory,
    ) -> None:
        fact = _Fact((frozen_record({'rows': [{'k': 1}], 'ids': {'a'}}), frozenset({1})))

        async def build(scratch: Path, mp: pytest.MonkeyPatch) -> _Fact:
            return fact

        shared = await SharedScenes().get(build, tmp_path_factory)

        assert shared.outcome is fact


class TestSpawnCharge:
    async def test_the_get_that_ran_the_build_is_charged_nothing(self) -> None:
        charge = SpawnCharge()
        fact = _Fact('built')

        assert charge.charged(Shared(fact, build_spawns=7, built_here=True)) is fact
        assert charge.spawns == 0

    async def test_each_reader_get_is_charged_the_build_and_charges_accumulate(self) -> None:
        charge = SpawnCharge()
        fact = _Fact('built')

        assert charge.charged(Shared(fact, build_spawns=7, built_here=False)) is fact
        assert charge.spawns == 7
        charge.charged(Shared(_Fact('other'), build_spawns=5, built_here=False))
        assert charge.spawns == 12
