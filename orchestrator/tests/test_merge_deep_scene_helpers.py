"""The deep scene layer's own builders keep their contracts at their price.

The deep merge-ahead modules build their scenes through _merge_deep_scene.py,
so a builder that writes the wrong commit, or quietly costs more git spawns,
shifts every consumer at once.  Every read here is a public git read.
"""

from __future__ import annotations

import dataclasses
import hashlib
import sys
from pathlib import Path
from types import MappingProxyType

import pytest
from _merge_deep_scene import (
    BranchEdit,
    _create_branch_editing,
    create_branches,
    deep_config,
    lane_requests,
    live_lane_scene,
)
from _merge_deep_scene import git_repo as git_repo
from _orch_helpers import count_git_spawns
from _shared_scenes import Shared, SharedScenes, SpawnCharge, frozen_record

from orchestrator.git_ops import _run

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]


async def _git(repo: Path, *args: str) -> str:
    rc, out, err = await _run(['git', *args], cwd=repo)
    assert rc == 0, (args, err)
    return out.strip()


def _blob_id(content: str) -> str:
    data = content.encode()
    return hashlib.sha1(b'blob %d\0' % len(data) + data).hexdigest()


async def _branches(repo: Path) -> set[str]:
    out = await _git(repo, 'for-each-ref', '--format=%(refname:short)', 'refs/heads/')
    return set(out.splitlines())


_EDITS = {
    'task/1': BranchEdit('one.txt', 'one\n', 'one: own work'),
    'task/2': BranchEdit('shared.txt', 'rewritten\nshared\n', 'two rewrites shared.txt'),
}


class TestCreateBranches:
    async def test_each_branch_is_one_commit_on_the_base_editing_its_file(
        self, git_repo: Path,
    ) -> None:
        main = await _git(git_repo, 'rev-parse', 'main')
        shas = await create_branches(git_repo, _EDITS)

        assert set(shas) == set(_EDITS)
        for branch, edit in _EDITS.items():
            assert shas[branch] == await _git(git_repo, 'rev-parse', branch)
            assert await _git(git_repo, 'rev-parse', f'{branch}^@') == main
            changed = await _git(git_repo, 'diff', '--name-only', main, branch)
            assert changed.splitlines() == [edit.filename], branch
            blob = await _git(git_repo, 'rev-parse', f'{branch}:{edit.filename}')
            assert blob == _blob_id(edit.content), branch
            assert await _git(git_repo, 'show', '-s', '--format=%B', branch) == edit.message

    async def test_a_named_base_is_the_parent(self, git_repo: Path) -> None:
        await create_branches(git_repo, {'task/base': BranchEdit('b.txt', 'b\n', 'base')})
        shas = await create_branches(
            git_repo, {'task/on-base': BranchEdit('c.txt', 'c\n', 'on base')}, base='task/base',
        )
        assert await _git(git_repo, 'rev-parse', f'{shas["task/on-base"]}^1') == (
            await _git(git_repo, 'rev-parse', 'task/base')
        )

    async def test_the_whole_batch_costs_two_git_spawns(
        self, git_repo: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        spawns = count_git_spawns(monkeypatch)
        edits = {f'task/{n}': BranchEdit(f'{n}.txt', f'{n}\n', f'{n}') for n in range(8)}
        await create_branches(git_repo, edits)
        assert spawns() == 2, 'one existence check plus one fast-import, whatever the batch size'

    async def test_head_index_and_working_tree_are_untouched(self, git_repo: Path) -> None:
        await create_branches(git_repo, _EDITS)
        assert await _git(git_repo, 'symbolic-ref', 'HEAD') == 'refs/heads/main'
        assert await _git(git_repo, 'status', '--porcelain') == ''

    @pytest.mark.parametrize('existing_at', ['main', 'a-diverged-commit'])
    async def test_a_batch_naming_an_existing_branch_raises_and_creates_nothing(
        self, git_repo: Path, existing_at: str,
    ) -> None:
        if existing_at == 'main':
            await _git(git_repo, 'branch', 'task/2')
        else:
            await create_branches(git_repo, {'task/2': BranchEdit('x.txt', 'x\n', 'x')})
        before = await _branches(git_repo)
        tip_before = await _git(git_repo, 'rev-parse', 'task/2')

        with pytest.raises(RuntimeError, match='task/2'):
            await create_branches(git_repo, _EDITS)

        assert await _branches(git_repo) == before
        assert await _git(git_repo, 'rev-parse', 'task/2') == tip_before


class TestCreateBranchEditing:
    async def test_the_parent_is_head_at_call_time_and_base_ends_checked_out(
        self, git_repo: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        await _git(git_repo, 'checkout', '-q', '-b', 'side')
        (git_repo / 'side.txt').write_text('side\n')
        await _git(git_repo, 'add', 'side.txt')
        await _git(git_repo, 'commit', '-q', '-m', 'side work')
        side = await _git(git_repo, 'rev-parse', 'HEAD')

        spawns = count_git_spawns(monkeypatch)
        sha = await _create_branch_editing(git_repo, 'task/7', 'seven.txt', 'seven\n')
        cost = spawns()

        assert sha == await _git(git_repo, 'rev-parse', 'task/7')
        assert await _git(git_repo, 'rev-parse', f'{sha}^1') == side
        assert await _git(git_repo, 'show', '-s', '--format=%B', sha) == 'Edit seven.txt in task/7'
        assert await _git(git_repo, 'rev-parse', f'{sha}:seven.txt') == _blob_id('seven\n')
        assert await _git(git_repo, 'symbolic-ref', 'HEAD') == 'refs/heads/main'
        assert await _git(git_repo, 'status', '--porcelain') == ''
        assert cost <= 3, f'_create_branch_editing made {cost} git spawns'


class TestLaneRequests:
    async def test_each_request_carries_a_clean_registered_worktree_of_its_branch(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        scene = live_lane_scene(tmp_path, monkeypatch, merge_deep=deep_config())
        repo = scene.git_ops.project_root
        main = await _git(repo, 'rev-parse', 'main')

        reqs = await lane_requests(scene, 'A', 'B', awaited_by_workflow=True)

        assert list(reqs) == ['A', 'B']
        listed = await _git(repo, 'worktree', 'list', '--porcelain')
        registered = {
            Path(line.removeprefix('worktree ')) for line in listed.splitlines()
            if line.startswith('worktree ')
        }
        for name, req in reqs.items():
            branch = f'task/{name}'
            tip = await _git(repo, 'rev-parse', branch)
            assert req.task_id == name
            assert req.branch.full_name == branch
            assert req.awaited_by_workflow is True
            assert req.worktree in registered, (name, registered)
            assert await _git(req.worktree, 'rev-parse', 'HEAD') == tip
            assert await _git(req.worktree, 'status', '--porcelain') == ''
            assert await _git(repo, 'rev-parse', f'{tip}^@') == main
            assert (await _git(repo, 'diff', '--name-only', main, branch)).splitlines() == [
                f'{name}.txt',
            ]
            assert await _git(repo, 'rev-parse', f'{branch}:{name}.txt') == _blob_id(f'{name}\n')
            assert await _git(repo, 'show', '-s', '--format=%B', branch) == f'{name}: own work'

    async def test_n_requests_cost_one_worktree_add_each_plus_one_branch_batch(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        scene = live_lane_scene(tmp_path, monkeypatch, merge_deep=deep_config())
        spawns = count_git_spawns(monkeypatch)
        names = tuple('ABCDEF')
        await lane_requests(scene, *names)
        assert spawns() <= len(names) + 2, f'{len(names)} requests made {spawns()} git spawns'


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

    @pytest.mark.parametrize('outcome', [
        pytest.param('a string', id='not-a-dataclass'),
        pytest.param(_Fact([1]), id='a-list-inside'),
        pytest.param(_Fact((_Fact({'k': 1}),)), id='a-dict-nested-in-a-tuple'),
        pytest.param(_Fact(MappingProxyType({'k': [1]})), id='a-list-behind-a-proxy'),
        pytest.param(_Unfrozen(1), id='an-unfrozen-dataclass'),
        pytest.param(_Fact(_Unfrozen(1)), id='an-unfrozen-dataclass-inside'),
    ])
    async def test_an_outcome_a_reader_could_mutate_is_refused_and_not_memoised(
        self, outcome: object, tmp_path_factory: pytest.TempPathFactory,
    ) -> None:
        async def build(scratch: Path, mp: pytest.MonkeyPatch) -> object:
            return outcome

        scenes = SharedScenes()
        build, calls = _counted(build)
        for _ in range(2):
            with pytest.raises(TypeError):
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
