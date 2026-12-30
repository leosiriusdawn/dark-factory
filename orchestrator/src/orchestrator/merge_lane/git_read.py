"""Read-only git queries that keep git's own reason when they cannot answer.

``orchestrator/src/orchestrator/git_ops.py::GitOps`` answers a failed read with
``None`` or a message-only :class:`~orchestrator.git_run.GitQueryError`.  The
merge content relation must hand git's stderr to its caller (PRD
``plans/one-merge-request-per-task-prd.md``, INV-2), so these reads raise
:class:`GitReadFailed`, which carries the command and the stderr as attributes.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from pathlib import Path

from orchestrator.git_ops import GitOps
from orchestrator.git_run import GitQueryError, run_in_worktree_triple

logger = logging.getLogger(__name__)


class GitReadFailed(GitQueryError):
    """A read-only git command exited non-zero; its command and stderr are attributes."""

    def __init__(self, command: Sequence[str], stderr: str) -> None:
        super().__init__(f'{" ".join(command)} failed: {stderr.strip()}')
        self.command = tuple(command)
        self.stderr = stderr


async def git_read_in(
    cwd: Path, command: list[str], *, input_text: str | None = None,
) -> str:
    """*command*'s stdout, run in *cwd*; a non-zero exit raises :class:`GitReadFailed`."""
    rc, out, err = await run_in_worktree_triple(command, cwd=cwd, input_text=input_text)
    if rc != 0:
        raise GitReadFailed(command, err)
    return out


async def git_read(
    git_ops: GitOps, command: list[str], *, input_text: str | None = None,
) -> str:
    """:func:`git_read_in` run in the project root."""
    return await git_read_in(git_ops.project_root, command, input_text=input_text)


async def resolve_commit(git_ops: GitOps, rev: str) -> str:
    """The full sha of the commit *rev* names, read once."""
    out = await git_read(git_ops, ['git', 'rev-parse', '--verify', f'{rev}^{{commit}}'])
    return out.strip()


async def resolve_commit_or_none_in(cwd: Path, rev: str) -> str | None:
    """The full sha of the commit *rev* names in *cwd*, or ``None`` when no commit by that name exists.

    Any other git failure raises :class:`GitReadFailed`.
    """
    command = ['git', 'rev-parse', '--verify', '--quiet', '--end-of-options', f'{rev}^{{commit}}']
    rc, out, err = await run_in_worktree_triple(command, cwd=cwd)
    if rc == 0:
        return out.strip()
    if rc == 1:
        return None
    raise GitReadFailed(command, err)


async def is_ancestor_or_raise(
    git_ops: GitOps, *, ancestor: str, descendant: str,
) -> bool:
    """Whether *ancestor* is an ancestor of *descendant*; a git error raises :class:`GitReadFailed`.

    The stderr-keeping twin of
    ``orchestrator/src/orchestrator/git_ops.py::GitOps.is_ancestor_checked``,
    for callers that must report why git could not answer.
    """
    command = ['git', 'merge-base', '--is-ancestor', ancestor, descendant]
    rc, _, err = await run_in_worktree_triple(command, cwd=git_ops.project_root)
    if rc in (0, 1):
        return rc == 0
    raise GitReadFailed(command, err)


async def base_landed_or_none(
    git_ops: GitOps, base_sha: str | None, main_sha: str | None, *, reader: str,
) -> bool | None:
    """Whether *main_sha* contains *base_sha*: ``None`` when undecided.

    Undecided means no base, no main, or a failed ancestry read, which fails
    open and is logged against *reader*.
    """
    if not base_sha or not main_sha:
        return None
    if base_sha == main_sha:
        return True
    try:
        return await is_ancestor_or_raise(git_ops, ancestor=base_sha, descendant=main_sha)
    except Exception:
        logger.warning(
            '%s: main containment of base %s unknown; landedness undecided',
            reader, base_sha, exc_info=True,
        )
        return None


async def second_parents(git_ops: GitOps, commits: Sequence[str]) -> tuple[str, ...]:
    """Each merge commit's second parent, in order, read by one ``git rev-parse``.

    No commits runs no git.  A commit with no second parent makes git exit
    non-zero, which raises :class:`GitReadFailed`, as does an answer whose
    line count is not one per commit.
    """
    if not commits:
        return ()
    command = ['git', 'rev-parse', *(f'{commit}^2' for commit in commits)]
    parents = tuple((await git_read(git_ops, command)).split())
    if len(parents) != len(commits):
        raise GitReadFailed(command, f'expected {len(commits)} parents, read {len(parents)}')
    return parents


__all__ = [
    'GitReadFailed',
    'base_landed_or_none',
    'git_read',
    'git_read_in',
    'is_ancestor_or_raise',
    'resolve_commit',
    'resolve_commit_or_none_in',
    'second_parents',
]
