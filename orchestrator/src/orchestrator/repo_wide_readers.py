"""Which committed test files read the repository's tree rather than named modules, so any tree change can move them.

Synchronous: call it off the event loop. Rationale: docs/tests-only-task-selection.md.
"""

from __future__ import annotations

import functools
import logging
import subprocess
from pathlib import Path

from shared.contained_git_env import contained_git_env

logger = logging.getLogger(__name__)

GIT_TIMEOUT_SECS = 30.0

#: Fixed strings marking a tree walker: a glob or directory listing, a repo-root
#: anchor, or a git child. Over-inclusion only adds tests to a narrowed run.
REPO_WIDE_SIGNATURE: tuple[str, ...] = (
    'glob(',
    'os.walk(',
    '.iterdir(',
    'os.listdir(',
    'os.scandir(',
    'ls-files',
    '.parents[',
    'REPO_ROOT',
    'PROJECT_ROOT',
    'repo_root',
    'project_root',
    "['git'",
    '["git"',
    "('git'",
    '("git"',
    "'git ",
    '"git ',
)


def repo_wide_readers(worktree: Path, roots: tuple[str, ...]) -> frozenset[str] | None:
    """The repo-relative files under *roots* (``'.'`` is the whole tree) in HEAD's tree that carry a signature; None when git cannot say."""
    try:
        common_dir, tree_sha = _tree_identity(worktree)
        return _readers_of_tree(common_dir, tree_sha, roots)
    except (subprocess.SubprocessError, OSError, RuntimeError, ValueError) as exc:
        logger.warning('repo-wide readers unavailable in %s: %s', worktree, exc)
        return None


def _tree_identity(worktree: Path) -> tuple[str, str]:
    proc = subprocess.run(
        ['git', '-C', str(worktree), 'rev-parse', '--path-format=absolute', '--git-common-dir', 'HEAD^{tree}'],
        capture_output=True, text=True, check=True, timeout=GIT_TIMEOUT_SECS, env=contained_git_env(worktree),
    )
    common_dir, tree_sha = proc.stdout.splitlines()
    return common_dir, tree_sha


@functools.lru_cache(maxsize=64)
def _readers_of_tree(common_dir: str, tree_sha: str, roots: tuple[str, ...]) -> frozenset[str]:
    patterns = [arg for fragment in REPO_WIDE_SIGNATURE for arg in ('-e', fragment)]
    proc = subprocess.run(
        ['git', f'--git-dir={common_dir}', 'grep', '-l', '-z', '-F', '--no-color', *patterns, tree_sha, '--', *roots],
        capture_output=True, check=False, timeout=GIT_TIMEOUT_SECS, env=contained_git_env(Path(common_dir)),
    )
    if proc.returncode == 1:
        return frozenset()
    if proc.returncode != 0:
        stderr = proc.stderr.decode('utf-8', 'surrogateescape').strip()[:500]
        raise RuntimeError(f'git grep over tree {tree_sha} exited {proc.returncode}: {stderr}')
    prefix = f'{tree_sha}:'
    return frozenset(
        record.removeprefix(prefix)
        for record in proc.stdout.decode('utf-8', 'surrogateescape').split('\0')
        if record
    )
