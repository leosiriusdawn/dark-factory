"""Which files a commit's tree holds: one read-only ``git ls-tree``, raising when git fails."""
from __future__ import annotations

from collections.abc import Collection
from pathlib import Path

from shared.git_async import run_git


async def present_files(repo: Path, sha: str, files: Collection[str]) -> frozenset[str]:
    """Which of *files* are in *sha*'s tree: one ``git ls-tree``."""
    result = await run_git(['git', 'ls-tree', '-r', '--name-only', sha, '--', *sorted(files)], cwd=repo)
    if not result.ok:
        raise RuntimeError(f'git ls-tree {sha} failed (rc={result.returncode}): {result.stderr.strip()}')
    return frozenset(result.stdout.splitlines())
