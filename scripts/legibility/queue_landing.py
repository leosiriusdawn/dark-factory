"""scripts/legibility/queue_landing.py — land a legibility write on its target's
main through that target's own merge queue, from a detached generation
worktree, so the target's main checkout is never written.

A run opens :func:`open_generation_tree` (a detached worktree of main's tip in
a scratch dir outside the checkout), reads and writes its tracked legibility
files there, and hands the changed paths to :func:`land`, which lands them as
one commit through one merge request
(``scripts/_merge_queue_landing.py::land_files``) and answers with the
:class:`legibility.unlanded.CommitResult` both writers already branch on.

Both writers of a project (trickle and census) land under one label,
:func:`landing_label`, so :func:`in_flight` tells a run whether an earlier
legibility landing of its project may still land, and the run skips rather
than stack a second request that would conflict with it. This mirrors
``scripts/memory-metadata-coverage-census.sh``'s generation worktree and its
reclaim-before-measuring step.
"""
from __future__ import annotations

import contextlib
import os
import shutil
import subprocess
import tempfile
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path

from _merge_queue_landing import (
    LandingNotConfirmed,
    land_files,
    reclaim_retained_deploys,
)
from legibility.unlanded import CommitResult

LANDING_TIMEOUT_SECS = 72000
"""How long one landing waits for the queue: the coverage census unit's
CENSUS_LANDING_TIMEOUT_SECS, below the 24 h nightly cadence."""

_AMBIENT_GIT_ENV = (
    'GIT_DIR', 'GIT_WORK_TREE', 'GIT_INDEX_FILE', 'GIT_COMMON_DIR',
    'GIT_OBJECT_DIRECTORY', 'GIT_ALTERNATE_OBJECT_DIRECTORIES', 'GIT_NAMESPACE',
    'GIT_CONFIG_GLOBAL', 'GIT_CONFIG_SYSTEM', 'GIT_CONFIG_COUNT', 'GIT_CONFIG_PARAMETERS',
)
"""An inherited git context that would redirect ``git -C <repo>`` into another
repository: `-C` only changes directory, and GIT_DIR skips discovery."""

_SCRATCH_PREFIX = 'legibility-generation-'


def landing_label(project_id: str) -> str:
    """The one deploy label every legibility landing of *project_id* uses."""
    return f'legibility-{project_id}'


@dataclass(frozen=True)
class GenerationTree:
    """A detached worktree of main's tip, *base_sha*, checked out at *root*."""

    root: Path
    base_sha: str


class GenerationTreeUnavailable(Exception):
    """The generation worktree could not be prepared: *reason* says why."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


@contextlib.contextmanager
def open_generation_tree(repo: str | os.PathLike[str]) -> Iterator[GenerationTree]:
    """A detached worktree of *repo*'s main tip in a fresh scratch dir outside
    the checkout, removed with its scratch dir on exit, also when the body
    raises. GenerationTreeUnavailable when main or the worktree is missing."""
    scratch = Path(tempfile.mkdtemp(prefix=_SCRATCH_PREFIX))
    root = scratch / 'tree'
    try:
        base = _git(repo, 'rev-parse', '--verify', '--quiet', 'main^{commit}')
        if base.returncode != 0:
            raise GenerationTreeUnavailable(f'{repo} has no main branch to generate from')
        base_sha = base.stdout.strip()
        added = _git(repo, 'worktree', 'add', '--detach', '--quiet', str(root), base_sha)
        if added.returncode != 0:
            raise GenerationTreeUnavailable(
                f'could not add a generation worktree of {base_sha} in {repo}: '
                f'{added.stderr.strip()}',
            )
        yield GenerationTree(root=root, base_sha=base_sha)
    finally:
        if root.exists():
            _git(repo, 'worktree', 'remove', '--force', str(root))
        _git(repo, 'worktree', 'prune')
        shutil.rmtree(scratch, ignore_errors=True)


def in_flight(repo: str | os.PathLike[str], project_id: str, *, port: int | str) -> tuple[str, ...]:
    """The deploy branches of *project_id*'s legibility landings whose request
    may still land; every one that can no longer land is torn down."""
    return reclaim_retained_deploys(str(repo), landing_label(project_id), port=str(port))


def land(
    repo: str | os.PathLike[str],
    tree: GenerationTree,
    paths: Sequence[str | os.PathLike[str]],
    message: str,
    *,
    project_id: str,
    port: int | str,
    timeout_secs: float = LANDING_TIMEOUT_SECS,
) -> CommitResult:
    """Land *paths* (relative to *tree*'s root, or absolute inside it) as
    *tree* holds them, on *repo*'s main, through its merge queue. A path whose
    content equals the base's is dropped; nothing left to land makes no queue
    call and is a failed result. Never raises for a landing that does not
    land: the result carries the failure's tag and the queue's reason."""
    try:
        files = _changed_files(repo, tree, paths)
    except (OSError, ValueError) as exc:
        return CommitResult(ok=False, sha=None, stderr=str(exc), attempts=1)
    if not files:
        return CommitResult(
            ok=False, sha=None, attempts=1,
            stderr=f'nothing to land: base {tree.base_sha} already carries every written path',
        )
    try:
        landing = land_files(
            str(repo), files, tree.base_sha, port=str(port), label=landing_label(project_id),
            message=message, timeout_secs=timeout_secs,
        )
    except LandingNotConfirmed as refused:
        stderr = f'{refused.failure.value}: {refused.detail}'
        if refused.reason and refused.reason not in refused.detail:
            stderr += f' (queue reason: {refused.reason})'
        return CommitResult(ok=False, sha=None, stderr=stderr, attempts=1)
    return CommitResult(ok=True, sha=landing.landed_as, stderr='', attempts=1)


def _changed_files(
    repo: str | os.PathLike[str], tree: GenerationTree, paths: Sequence[str | os.PathLike[str]],
) -> dict[str, bytes]:
    """Each written path, tree-relative, mapped to its bytes in *tree*, for
    every path whose bytes differ from the base's copy."""
    root = tree.root.resolve()
    files: dict[str, bytes] = {}
    for path in paths:
        resolved = (root / path).resolve()
        if resolved == root or not resolved.is_relative_to(root):
            raise ValueError(f'refusing to land {path}: not a file inside {tree.root}')
        relative = resolved.relative_to(root).as_posix()
        content = resolved.read_bytes()
        if _base_blob(repo, tree.base_sha, relative) != content:
            files[relative] = content
    return files


def _base_blob(repo: str | os.PathLike[str], base_sha: str, relative: str) -> bytes | None:
    shown = subprocess.run(
        ['git', '-C', str(repo), 'cat-file', 'blob', f'{base_sha}:{relative}'],
        capture_output=True, env=_git_env(),
    )
    return shown.stdout if shown.returncode == 0 else None


def _git(repo: str | os.PathLike[str], *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ['git', '-C', str(repo), *args], capture_output=True, text=True, env=_git_env(),
    )


def _git_env() -> dict[str, str]:
    return {name: value for name, value in os.environ.items() if name not in _AMBIENT_GIT_ENV}
