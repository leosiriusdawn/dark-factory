"""GitOps's scan-tree primitives: the culprit scan's worktree kind, its reclaim and its merge.

Real repos throughout; the scan engine that composes these is
``orchestrator/src/orchestrator/merge_lane/culprit_scan.py``.
"""

from __future__ import annotations

import asyncio
import subprocess
from pathlib import Path

import pytest
from _git_fixtures import seed_repo

from orchestrator.config import GitConfig
from orchestrator.git_ops import PROTECTED_PREFIXES, GitOps, WorktreeKind

pytestmark = pytest.mark.medium


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ['git', *args], cwd=repo, check=True, capture_output=True, text=True,
    ).stdout.strip()


def _registered(repo: Path) -> set[str]:
    porcelain = _git(repo, 'worktree', 'list', '--porcelain')
    return {
        str(Path(line.removeprefix('worktree ')).resolve())
        for line in porcelain.splitlines()
        if line.startswith('worktree ')
    }


class TestCulpritScanKind:
    def test_its_band_is_culpritscan(self) -> None:
        assert WorktreeKind.CULPRIT_SCAN.value == '_culpritscan-'

    def test_the_band_is_protected_by_the_culprit_scan(self, tmp_path: Path) -> None:
        assert PROTECTED_PREFIXES[WorktreeKind.CULPRIT_SCAN.value] == 'merge-culprit-scan'
        registry = GitOps(GitConfig(), tmp_path).protected_prefixes()
        assert registry[WorktreeKind.CULPRIT_SCAN.value] == 'merge-culprit-scan'

    def test_an_ephemeral_scan_tree_is_checked_out_and_leaves_nothing(
        self, tmp_path: Path,
    ) -> None:
        repo = seed_repo(tmp_path / 'repo')
        sha = _git(repo, 'rev-parse', 'HEAD')
        git_ops = GitOps(GitConfig(), repo)

        async def _inside() -> tuple[Path, str, bool]:
            async with git_ops.ephemeral_worktree(WorktreeKind.CULPRIT_SCAN, sha) as tree:
                return tree, _git(tree, 'rev-parse', 'HEAD'), str(tree.resolve()) in _registered(repo)

        tree, head, registered = asyncio.run(_inside())

        assert tree.parent == git_ops.worktree_base
        assert tree.name.startswith('_culpritscan-')
        assert head == sha
        assert registered
        assert not tree.exists()
        assert not tree.with_name(f'{tree.name}.lock').exists()
        assert str(tree.resolve()) not in _registered(repo)


def _leak(repo: Path, git_ops: GitOps, name: str, *, lock: bool) -> Path:
    """A registered worktree under worktree_base that no live process owns."""
    git_ops.worktree_base.mkdir(parents=True, exist_ok=True)
    tree = git_ops.worktree_base / name
    _git(repo, 'worktree', 'add', '--detach', str(tree), 'HEAD')
    if lock:
        tree.with_name(f'{name}.lock').write_text('', encoding='utf-8')
    return tree


class TestReclaimLeaked:
    @pytest.mark.parametrize('lock', [False, True], ids=['no-lock-file', 'unheld-lock-file'])
    def test_a_leaked_tree_is_removed(self, tmp_path: Path, lock: bool) -> None:
        repo = seed_repo(tmp_path / 'repo')
        git_ops = GitOps(GitConfig(), repo)
        tree = _leak(repo, git_ops, '_culpritscan-dead', lock=lock)

        reclaimed = asyncio.run(git_ops.reclaim_leaked(WorktreeKind.CULPRIT_SCAN))

        assert reclaimed == (tree,)
        assert not tree.exists()
        assert str(tree.resolve()) not in _registered(repo)
        assert not tree.with_name('_culpritscan-dead.lock').exists()

    def test_a_live_tree_is_untouched(self, tmp_path: Path) -> None:
        repo = seed_repo(tmp_path / 'repo')
        sha = _git(repo, 'rev-parse', 'HEAD')
        git_ops = GitOps(GitConfig(), repo)

        async def _reclaim_while_live() -> tuple[tuple[Path, ...], Path, str]:
            async with git_ops.ephemeral_worktree(WorktreeKind.CULPRIT_SCAN, sha) as tree:
                reclaimed = await git_ops.reclaim_leaked(WorktreeKind.CULPRIT_SCAN)
                return reclaimed, tree, _git(tree, 'rev-parse', 'HEAD')

        reclaimed, tree, head = asyncio.run(_reclaim_while_live())

        assert reclaimed == ()
        assert head == sha

    def test_only_the_named_kind_is_reclaimed(self, tmp_path: Path) -> None:
        repo = seed_repo(tmp_path / 'repo')
        git_ops = GitOps(GitConfig(), repo)
        probe = _leak(repo, git_ops, '_mainprobe-x', lock=False)

        assert asyncio.run(git_ops.reclaim_leaked(WorktreeKind.CULPRIT_SCAN)) == ()
        assert probe.is_dir()
        assert str(probe.resolve()) in _registered(repo)

        assert asyncio.run(git_ops.reclaim_leaked(WorktreeKind.MAIN_PROBE)) == (probe,)
        assert not probe.exists()
        assert str(probe.resolve()) not in _registered(repo)

    def test_an_orphan_lock_file_is_removed(self, tmp_path: Path) -> None:
        repo = seed_repo(tmp_path / 'repo')
        git_ops = GitOps(GitConfig(), repo)
        git_ops.worktree_base.mkdir(parents=True)
        lock = git_ops.worktree_base / '_culpritscan-gone.lock'
        lock.write_text('', encoding='utf-8')

        reclaimed = asyncio.run(git_ops.reclaim_leaked(WorktreeKind.CULPRIT_SCAN))

        assert reclaimed == (git_ops.worktree_base / '_culpritscan-gone',)
        assert not lock.exists()

    def test_nothing_of_the_kind_reclaims_nothing(self, tmp_path: Path) -> None:
        repo = seed_repo(tmp_path / 'repo')
        git_ops = GitOps(GitConfig(), repo)

        assert asyncio.run(git_ops.reclaim_leaked(WorktreeKind.CULPRIT_SCAN)) == ()
