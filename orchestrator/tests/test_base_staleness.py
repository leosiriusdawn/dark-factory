"""Tests for orchestrator.base_staleness: how far a verify's base trails main."""

from __future__ import annotations

import dataclasses
from pathlib import Path

import pytest
from _git_fixtures import LIB_VARIABLE_SEED, seed_repo
from _review_merge_repo import commit_off_main, commit_on_main

from orchestrator.base_staleness import (
    BaseStaleness,
    classify_base_staleness,
    measure_base_staleness,
)
from orchestrator.config import GitConfig
from orchestrator.git_ops import GitOps

BASE = 'a' * 40
MAIN = 'b' * 40


def _classify(changed_files: list[str], module_prefixes: list[str]) -> BaseStaleness:
    return classify_base_staleness(
        base=BASE, main=MAIN, distance_commits=3,
        changed_files=changed_files, module_prefixes=module_prefixes,
    )


class TestClassifyBaseStaleness:
    def test_splits_harness_files_by_what_delivers_them(self):
        staleness = _classify(
            [
                'pyproject.toml',
                'scripts/orchestrator.yaml',
                'scripts/pyproject.toml',
                'scripts/tests/test_x.py',
                'dashboard/pyproject.toml',
                'dashboard/orchestrator.yaml',
                'myscripts/pyproject.toml',
                'scripts/sub/pyproject.toml',
            ],
            ['scripts'],
        )

        assert staleness.harness_files_rebase_delivers == (
            'pyproject.toml', 'scripts/pyproject.toml',
        )
        assert staleness.harness_files_restart_delivers == ('scripts/orchestrator.yaml',)
        assert staleness.rebase_changes_verify_harness is True
        assert (staleness.base, staleness.main, staleness.distance_commits) == (BASE, MAIN, 3)

    def test_carries_every_changed_file_in_the_order_given(self):
        staleness = _classify(['lib.py', 'pyproject.toml', 'a.txt'], [])

        assert staleness.changed_files == ('lib.py', 'pyproject.toml', 'a.txt')

    def test_multi_segment_prefix_matches_its_own_pyproject(self):
        staleness = _classify(['tests/scripts/pyproject.toml'], ['tests/scripts'])

        assert staleness.harness_files_rebase_delivers == ('tests/scripts/pyproject.toml',)

    def test_non_harness_change_carries_shas_and_distance_without_files(self):
        staleness = _classify(['lib.py'], ['scripts'])

        assert staleness.harness_files_rebase_delivers == ()
        assert staleness.harness_files_restart_delivers == ()
        assert staleness.rebase_changes_verify_harness is False
        assert (staleness.base, staleness.main, staleness.distance_commits) == (BASE, MAIN, 3)

    def test_restart_delivered_change_alone_does_not_change_the_rebase_harness(self):
        staleness = _classify(['scripts/orchestrator.yaml'], ['scripts'])

        assert staleness.harness_files_restart_delivers == ('scripts/orchestrator.yaml',)
        assert staleness.rebase_changes_verify_harness is False


class TestBaseStalenessInvariants:
    @pytest.mark.parametrize(
        ('base', 'main', 'distance', 'named'),
        [
            ('', MAIN, 1, "''"),
            (BASE, '', 1, "''"),
            (BASE, BASE, 1, BASE),
            (BASE, MAIN, 0, '0'),
            (BASE, MAIN, -2, '-2'),
        ],
    )
    def test_invalid_values_raise_naming_them(self, base, main, distance, named):
        with pytest.raises(ValueError, match=named):
            BaseStaleness(base=base, main=main, distance_commits=distance)

    def test_harness_file_outside_changed_files_raises_naming_it(self):
        with pytest.raises(ValueError, match='scripts/orchestrator.yaml'):
            BaseStaleness(
                base=BASE, main=MAIN, distance_commits=1,
                changed_files=('pyproject.toml',),
                harness_files_rebase_delivers=('pyproject.toml',),
                harness_files_restart_delivers=('scripts/orchestrator.yaml',),
            )

    def test_unmeasured_distance_sentinel_is_accepted(self):
        assert BaseStaleness(base=BASE, main=MAIN, distance_commits=-1).distance_commits == -1

    def test_value_is_frozen(self):
        staleness = BaseStaleness(base=BASE, main=MAIN, distance_commits=1)

        pytest.raises(dataclasses.FrozenInstanceError, setattr, staleness, 'main', BASE)


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'repo', LIB_VARIABLE_SEED)


@pytest.fixture
def git_ops(repo: Path) -> GitOps:
    return GitOps(
        GitConfig(
            main_branch='main', branch_prefix='task/',
            remote='origin', worktree_dir='.worktrees',
        ),
        repo,
    )


@pytest.mark.medium
@pytest.mark.asyncio
class TestMeasureBaseStaleness:
    async def test_base_at_main_is_not_stale(self, git_ops):
        main = await git_ops.get_main_sha()

        assert await measure_base_staleness(git_ops, main, ['scripts']) is None

    async def test_unknown_base_is_not_stale(self, git_ops):
        assert await measure_base_staleness(git_ops, '', []) is None

    async def test_abbreviated_spelling_of_main_is_not_stale(self, git_ops):
        main = await git_ops.get_main_sha()

        assert await measure_base_staleness(git_ops, main[:12], []) is None

    async def test_main_advanced_by_a_root_pyproject_change(self, git_ops, repo):
        old_main = await git_ops.get_main_sha()
        new_main = commit_on_main(
            repo, {'pyproject.toml': '[tool.pytest.ini_options]\n'}, 'change pyproject.toml',
        )

        staleness = await measure_base_staleness(git_ops, old_main, [])

        assert staleness == BaseStaleness(
            base=old_main, main=new_main, distance_commits=1,
            changed_files=('pyproject.toml',),
            harness_files_rebase_delivers=('pyproject.toml',),
            harness_files_restart_delivers=(),
        )

    async def test_base_off_main_history_is_not_stale(self, git_ops, repo):
        side_sha = commit_off_main(
            repo, await git_ops.get_main_sha(), {'pyproject.toml': '[tool.ruff]\n'},
            'change pyproject.toml off main',
        )

        assert await measure_base_staleness(git_ops, side_sha, []) is None
