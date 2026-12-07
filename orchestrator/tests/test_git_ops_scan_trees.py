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
