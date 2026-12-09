"""GitOps's scan-tree primitives: the culprit scan's worktree kind, its reclaim and its merge.

Real repos throughout; the scan engine that composes these is
``orchestrator/src/orchestrator/merge_lane/culprit_scan.py``.
"""

from __future__ import annotations

import asyncio
import shutil
import subprocess
from pathlib import Path

import pytest
from _git_fixtures import seed_repo
from _worktree_registrations import lane_admin_dir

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


def _mid_add_sibling(repo: Path, git_ops: GitOps) -> Path:
    """The admin entry a concurrent ``git worktree add`` leaves for an instant; git's worktree enumeration dies on it."""
    entry = repo / '.git' / 'worktrees' / '_culpritscan-sibling'
    entry.mkdir(parents=True)
    (entry / 'gitdir').write_text(
        f'{git_ops.worktree_base / "_culpritscan-sibling" / ".git"}\n', encoding='utf-8',
    )
    (entry / 'commondir').write_text('', encoding='utf-8')
    return entry


def _enumeration_blocked(repo: Path) -> bool:
    listing = subprocess.run(['git', 'worktree', 'list'], cwd=repo, capture_output=True, check=False)
    return listing.returncode != 0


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

    def test_a_scan_tree_git_cannot_remove_leaves_no_registration(self, tmp_path: Path) -> None:
        repo = seed_repo(tmp_path / 'repo')
        sha = _git(repo, 'rev-parse', 'HEAD')
        git_ops = GitOps(GitConfig(), repo)

        async def _inside() -> tuple[Path, Path, Path, bool]:
            async with git_ops.ephemeral_worktree(WorktreeKind.CULPRIT_SCAN, sha) as tree:
                admin = lane_admin_dir(tree)
                sibling = _mid_add_sibling(repo, git_ops)
                return tree, admin, sibling, _enumeration_blocked(repo)

        tree, admin, sibling, blocked = asyncio.run(_inside())

        assert blocked
        assert not tree.exists()
        assert not admin.exists()
        assert (sibling / 'commondir').read_text(encoding='utf-8') == ''
        assert not tree.with_name(f'{tree.name}.lock').exists()
        shutil.rmtree(sibling)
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

    def test_a_leaked_tree_git_cannot_remove_is_deregistered(self, tmp_path: Path) -> None:
        repo = seed_repo(tmp_path / 'repo')
        git_ops = GitOps(GitConfig(), repo)
        tree = _leak(repo, git_ops, '_culpritscan-dead', lock=False)
        admin = lane_admin_dir(tree)
        sibling = _mid_add_sibling(repo, git_ops)
        assert _enumeration_blocked(repo)

        reclaimed = asyncio.run(git_ops.reclaim_leaked(WorktreeKind.CULPRIT_SCAN))

        assert reclaimed == (tree,)
        assert not tree.exists()
        assert not admin.exists()
        assert (sibling / 'commondir').read_text(encoding='utf-8') == ''
        shutil.rmtree(sibling)
        assert str(tree.resolve()) not in _registered(repo)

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


def _branch_commit(repo: Path, name: str, base: str, path: str, text: str) -> str:
    """Commit *path* = *text* on a new branch *name* off *base*; return its tip, leaving main checked out."""
    _git(repo, 'checkout', '-q', '-B', name, base)
    (repo / path).write_text(text, encoding='utf-8')
    _git(repo, 'add', '-A')
    _git(repo, 'commit', '-q', '-m', f'member {name}')
    tip = _git(repo, 'rev-parse', 'HEAD')
    _git(repo, 'checkout', '-q', 'main')
    return tip


class TestMergeCommitIntoWorktree:
    def _merge(self, repo: Path, root: str, commit: str) -> tuple[bool, str, str, str, Path]:
        git_ops = GitOps(GitConfig(), repo)

        async def _inside() -> tuple[bool, str, str, str, Path]:
            async with git_ops.ephemeral_worktree(WorktreeKind.CULPRIT_SCAN, root) as tree:
                merged = await git_ops.merge_commit_into_worktree(tree, commit)
                return (
                    merged,
                    _git(tree, 'rev-parse', 'HEAD'),
                    _git(tree, 'rev-parse', 'HEAD^@'),
                    _git(tree, 'status', '--porcelain'),
                    tree,
                )

        return asyncio.run(_inside())

    def test_a_clean_member_merges_onto_the_root(self, tmp_path: Path) -> None:
        repo = seed_repo(tmp_path / 'repo')
        root = _git(repo, 'rev-parse', 'HEAD')
        tip = _branch_commit(repo, 'member', root, 'member.txt', 'member\n')

        merged, head, parents, status, _tree = self._merge(repo, root, tip)

        assert merged is True
        assert head != root
        assert parents.split() == [root, tip]
        assert status == ''
        assert _git(repo, 'show', f'{head}:member.txt') == 'member'

    def test_a_conflicting_member_is_refused_and_the_merge_aborted(self, tmp_path: Path) -> None:
        repo = seed_repo(tmp_path / 'repo')
        start = _git(repo, 'rev-parse', 'HEAD')
        tip = _branch_commit(repo, 'member', start, 'README.md', 'member side\n')
        (repo / 'README.md').write_text('root side\n', encoding='utf-8')
        _git(repo, 'commit', '-q', '-am', 'root changes the same line')
        root = _git(repo, 'rev-parse', 'HEAD')

        merged, head, _parents, status, _tree = self._merge(repo, root, tip)

        assert merged is False
        assert head == root
        assert status == ''

    def test_a_commit_the_root_contains_leaves_the_root(self, tmp_path: Path) -> None:
        repo = seed_repo(tmp_path / 'repo')
        contained = _git(repo, 'rev-parse', 'HEAD')
        (repo / 'later.txt').write_text('later\n', encoding='utf-8')
        _git(repo, 'add', '-A')
        _git(repo, 'commit', '-q', '-m', 'later')
        root = _git(repo, 'rev-parse', 'HEAD')

        merged, head, _parents, status, _tree = self._merge(repo, root, contained)

        assert merged is True
        assert head == root
        assert status == ''
