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
reclaim-before-measuring step. Every git call of a landing, this module's own
and the queue helper's, runs under ``scripts/git_env.py::scrubbed_git_env``,
the drift-pinned copy of the redirecting-name list, which covers the names
that shell script unsets process-wide.

A write that does not land is put back with :func:`roll_back`, which
quarantines it from the generation worktree. When that roll-back cannot
complete, the worktree is KEPT (:meth:`GenerationTree.retain`): detached,
still registered in the target repo's worktree list, under a
``legibility-generation-*`` scratch dir, and named by the roll-back's failure
text and :attr:`legibility.unlanded.Rollback.left_in`. Nothing expires a kept
tree; recovering and removing one is the OPERATIONS.md runbook that
``legibility/unlanded.py::RUNBOOK_SECTION`` names.
"""
from __future__ import annotations

import contextlib
import dataclasses
import os
import shutil
import subprocess
import sys
import tempfile
import threading
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from pathlib import Path

from _merge_queue_landing import (
    LandingFailure,
    LandingNotConfirmed,
    land_files,
    reclaim_retained_deploys,
)
from git_env import scrubbed_git_env
from legibility import unlanded
from legibility.unlanded import CommitResult

LANDING_TIMEOUT_SECS = 72000
"""How long one landing waits for the queue: the coverage census unit's
CENSUS_LANDING_TIMEOUT_SECS, below the 24 h nightly cadence."""

_SCRATCH_PREFIX = 'legibility-generation-'


def landing_label(project_id: str) -> str:
    """The one deploy label every legibility landing of *project_id* uses."""
    return f'legibility-{project_id}'


@dataclass(frozen=True)
class GenerationTree:
    """A detached worktree of main's tip, *base_sha*, checked out at *root*."""

    root: Path
    base_sha: str
    _kept: threading.Event = field(
        default_factory=threading.Event, compare=False, repr=False,
    )

    def retain(self) -> None:
        """Keep this tree, and its scratch dir, when its context exits."""
        self._kept.set()

    @property
    def retained(self) -> bool:
        return self._kept.is_set()


class GenerationTreeUnavailable(Exception):
    """The generation worktree could not be prepared: *reason* says why."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


@contextlib.contextmanager
def open_generation_tree(repo: str | os.PathLike[str]) -> Iterator[GenerationTree]:
    """A detached worktree of *repo*'s main tip in a fresh scratch dir outside
    the checkout, removed with its scratch dir on exit, also when the body
    raises, unless the body retained it (:meth:`GenerationTree.retain`).
    GenerationTreeUnavailable when main or the worktree is missing."""
    scratch = Path(tempfile.mkdtemp(prefix=_SCRATCH_PREFIX))
    root = scratch / 'tree'
    tree: GenerationTree | None = None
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
        tree = GenerationTree(root=root, base_sha=base_sha)
        yield tree
    finally:
        if tree is not None and tree.retained:
            print(f'legibility: generation worktree {root} kept for recovery', file=sys.stderr)
        else:
            if root.exists():
                _git(repo, 'worktree', 'remove', '--force', str(root))
            shutil.rmtree(scratch, ignore_errors=True)
        _git(repo, 'worktree', 'prune')


def roll_back(
    tree: GenerationTree,
    paths: Sequence[str | os.PathLike[str]],
    *,
    project_id: str,
    label: str,
) -> unlanded.Rollback:
    """Put a write that did not land back, in *tree*
    (``legibility/unlanded.py::roll_back`` run in its root). A roll-back that
    is not restored retains *tree*, so every path its failure text names,
    the outputs and any quarantine, still exists after the context exits."""
    rollback = unlanded.roll_back(tree.root, paths, project_id=project_id, label=label)
    if rollback.restored:
        return rollback
    tree.retain()
    return dataclasses.replace(
        rollback,
        failure=f'{rollback.failure}; the generation worktree {tree.root} is kept for recovery',
        left_in=tree.root,
    )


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
    land: the result carries the failure's tag and the queue's reason, and
    ``may_still_land`` when its request may still land from the kept deploy.
    A landing on main whose main-checkout copy is not synced
    (``CHECKOUT_NOT_SYNCED``) landed, and is a landed result."""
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
        if refused.failure is LandingFailure.CHECKOUT_NOT_SYNCED:
            return _landed_unsynced(repo, refused)
        stderr = f'{refused.failure.value}: {refused.detail}'
        if refused.reason and refused.reason not in refused.detail:
            stderr += f' (queue reason: {refused.reason})'
        return CommitResult(
            ok=False, sha=None, stderr=stderr, attempts=1, may_still_land=refused.may_still_land,
        )
    return CommitResult(ok=True, sha=landing.landed_as, stderr='', attempts=1)


def _landed_unsynced(repo: str | os.PathLike[str], refused: LandingNotConfirmed) -> CommitResult:
    """A landing git confirmed on main whose main-checkout copy differs. This
    route never reads the main checkout, so the content landed: the result is
    main's tip, which carries the deploy commit, and a journal note."""
    print(f'legibility: landed on main, but {refused.detail}', file=sys.stderr)
    main = _git(repo, 'rev-parse', '--verify', '--quiet', 'main^{commit}')
    sha = main.stdout.strip() if main.returncode == 0 else None
    return CommitResult(ok=True, sha=sha or None, stderr='', attempts=1)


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
        capture_output=True, env=scrubbed_git_env(os.environ),
    )
    return shown.stdout if shown.returncode == 0 else None


def _git(repo: str | os.PathLike[str], *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ['git', '-C', str(repo), *args], capture_output=True, text=True,
        env=scrubbed_git_env(os.environ),
    )
