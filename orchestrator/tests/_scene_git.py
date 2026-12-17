"""Git commands for building a real-repository test scene, confined to that scene's isolated repo.

Every call first asserts the repository is an isolated throwaway one and runs
git with a ceiling at its root, so a scene builder can never reach the
checkout running the tests.  It also builds a task branch's worktree as
``GitOps.create_worktree`` plus ``GitOps.commit`` would, without GitOps.

Deliberately imports no merge-lane module: it is shared support for real-git
tests, not a test of the lane seam, and stays out of the merge-lane ratchet.
"""
from __future__ import annotations

import asyncio
import shutil
import subprocess
from collections.abc import Mapping
from pathlib import Path
from typing import Protocol

from _orch_helpers import assert_isolated_git_repo, git_env_with_ceiling

#: Spawns one task_branch_worktree call makes; measured by test_scene_git.py.
SCENE_BRANCH_GIT_SPAWNS = 3


def git(root: Path, *args: str) -> str:
    """Run ``git *args`` in *root*, failing the test on a non-zero exit; returns stripped stdout."""
    assert_isolated_git_repo(root)
    proc = subprocess.run(
        ['git', *args], cwd=str(root), capture_output=True,
        env=git_env_with_ceiling(root), text=True, check=False,
    )
    assert proc.returncode == 0, f'git {" ".join(args)} failed: {proc.stderr.strip()}'
    return proc.stdout.strip()


async def _git_async_result(root: Path, *args: str) -> tuple[int, str, str]:
    assert_isolated_git_repo(root)
    proc = await asyncio.create_subprocess_exec(
        'git', *args, cwd=str(root), env=git_env_with_ceiling(root),
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await proc.communicate()
    assert proc.returncode is not None
    return proc.returncode, stdout.decode().strip(), stderr.decode().strip()


async def git_async(root: Path, *args: str) -> str:
    """:func:`git` for a scene built while a lane runs on the same event loop."""
    returncode, stdout, stderr = await _git_async_result(root, *args)
    assert returncode == 0, f'git {" ".join(args)} failed: {stderr}'
    return stdout


async def _add_branch_worktree(repo: Path, branch: str, worktree: Path, base: str) -> None:
    """``git worktree add -b``, retried once as GitOps retries a concurrent-churn flake.

    A failed add can leave *branch* created and the worktree directory
    behind; the retry clears a directory the call made, then checks out
    *branch* if it now exists, as create_worktree reuses an existing branch.
    """
    worktree_predates_call = worktree.exists()
    returncode, _, _ = await _git_async_result(
        repo, 'worktree', 'add', '-b', branch, str(worktree), base,
    )
    if returncode == 0:
        return
    if not worktree_predates_call:
        shutil.rmtree(worktree, ignore_errors=True)
    branch_exists, _, _ = await _git_async_result(
        repo, 'rev-parse', '--verify', '--quiet', f'refs/heads/{branch}',
    )
    if branch_exists == 0:
        await git_async(repo, 'worktree', 'add', str(worktree), branch)
    else:
        await git_async(repo, 'worktree', 'add', '-b', branch, str(worktree), base)


async def task_branch_worktree(
    repo: Path, *, branch: str, worktree: Path, files: Mapping[str, str], message: str,
    base: str = 'main',
) -> Path:
    """Check out a new *branch* off *base* at *worktree*, holding one commit of *files*.

    The branch, worktree and tree GitOps.create_worktree plus GitOps.commit
    make, without create_worktree's repo config (core.hooksPath, gc.auto,
    maintenance.auto), which no lane operation reads.
    """
    await _add_branch_worktree(repo, branch, worktree, base)
    for rel, content in files.items():
        target = worktree / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content)
    await git_async(worktree, 'add', '-A')
    await git_async(worktree, 'commit', '-m', message)
    return worktree


class _BranchNaming(Protocol):
    @property
    def branch_prefix(self) -> str: ...

    @property
    def main_branch(self) -> str: ...


class TaskWorktreeLayout(Protocol):
    """The GitOps attributes that decide where create_worktree puts a task branch."""

    @property
    def project_root(self) -> Path: ...

    @property
    def worktree_base(self) -> Path: ...

    @property
    def config(self) -> _BranchNaming: ...


async def gitops_task_branch(
    git_ops: TaskWorktreeLayout, name: str, files: Mapping[str, str], message: str,
) -> Path:
    """:func:`task_branch_worktree` at the branch and worktree ``git_ops.create_worktree(name)`` uses."""
    return await task_branch_worktree(
        git_ops.project_root,
        branch=f'{git_ops.config.branch_prefix}{name}',
        worktree=git_ops.worktree_base / name,
        files=files,
        message=message,
        base=git_ops.config.main_branch,
    )


def commit(root: Path, message: str, files: dict[str, str]) -> str:
    """Write *files* (repo-relative path to content), commit them all, and return the new sha."""
    for rel, content in files.items():
        target = root / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content)
    git(root, 'add', '-A')
    git(root, 'commit', '-m', message)
    return git(root, 'rev-parse', 'HEAD')


def numbered_line(prefix: str, i: int) -> str:
    """One distinct source line, unique per (*prefix*, *i*)."""
    return f'{prefix}_{i:04d} = {i * 7919}\n'


def numbered_lines(prefix: str, count: int = 20) -> str:
    """*count* distinct lines under *prefix*, so no two scene files share a line."""
    return ''.join(numbered_line(prefix, i) for i in range(count))
