"""Lifting a lane's skip-worktree flags around a git operation that moves its tree (task 14286).

Reify's ``scripts/setup-worktree-debug-port.sh``, before reify task 12230,
wrote a per-lane port into a lane's ``.mcp.json`` and flagged the file with
``git update-index --skip-worktree``, so the port never showed in a diff or
landed in a commit.  From 12230 on, the committed ``.mcp.json`` templates the
port on ``REIFY_DEBUG_PORT`` and the script sets no flag, lifting any flag an
older run left; so once 12230 is on reify main, the flags this module meets
are legacy ones.  The module is not reify-specific, though: it lifts EVERY
flagged regular file, in every orchestrated project's lanes.  It can retire
only once 12230 is on reify main and no lane of any orchestrated project
carries a flag on any path (census, per lane:
``git -C <lane> ls-files -v | grep '^[Ss] '``); follow-up
tkt_0RY7P6RP9V8EFHRZCSB5BRDV5T holds that condition.

While a flagged file is present, git refuses every checkout, reset, rebase and
merge whose target changes that file's committed content ("Entry '.mcp.json'
not uptodate. Cannot merge.", "could not detach HEAD").  One committed
``.mcp.json`` change therefore broke the recycling of every lane.

:func:`clear_skip_worktree` lifts the flags and puts the committed content
back, so the operation is unobstructed.  That is enough before an acquire,
whose tail re-runs the script.  :func:`skip_worktree_cleared` also re-flags
afterwards, for an operation no re-provision follows.  A path whose committed
blob the operation left unchanged gets its saved per-lane bytes back, flagged.
A changed path keeps the new committed content, unflagged; a script that
predates 12230 re-flags it at the lane's next acquire.  Re-running the script mid-task would allocate a new port, out of
step with the ``REIFY_DEBUG_PORT`` the task's agents were already handed.

Failures are logged and never raised: a path that could not be cleared leaves
the operation to fail through its caller's own handling, with git's message.

Layering: this module sits BELOW ``orchestrator/src/orchestrator/git_ops.py``,
``orchestrator/src/orchestrator/rebase_drops.py`` and
``orchestrator/src/orchestrator/dispatch_base.py``, which import it.  The git
runner is injected, as in ``orchestrator/src/orchestrator/lane_attach.py``,
and is only ever called as ``run(cmd, cwd=worktree)``.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path

from orchestrator.ref_ledger import GitRunner

logger = logging.getLogger(__name__)

#: ``git ls-files -v`` tags of a skip-worktree entry; lower case when it is
#: also assume-unchanged.
_SKIP_WORKTREE_TAGS = ('S', 's')


@dataclass(frozen=True)
class ClearedPath:
    """A path whose flag was lifted: its stage-0 blob and worktree bytes at that moment."""

    path: str
    blob: str
    content: bytes


@dataclass(frozen=True)
class ClearedSkipWorktree:
    """Every path :func:`clear_skip_worktree` lifted the flag of in *worktree*."""

    worktree: Path
    paths: tuple[ClearedPath, ...] = ()


async def clear_skip_worktree(run: GitRunner, worktree: Path) -> ClearedSkipWorktree:
    """Lift the skip-worktree flag of every flagged regular file present in
    *worktree*, and check out its committed content.

    A flagged path absent from the worktree is sparse-checkout state, which git
    moves over, so it is left alone.  A failed listing or flag change clears
    nothing.  A failed restore re-flags the paths over their saved bytes and
    clears nothing, so no commit stages those bytes.  Only when that re-flag
    fails too are the paths returned as cleared, their flag lifted, so that a
    :func:`skip_worktree_cleared` exit tries the re-flag again.
    """
    nothing = ClearedSkipWorktree(worktree)
    flagged = await _flagged_present(run, worktree)
    if not flagged:
        return nothing
    blobs = await _stage0_blobs(run, worktree, flagged)
    saved = tuple(_saved(worktree, path, blobs) for path in flagged if path in blobs)
    cleared = tuple(entry for entry in saved if entry is not None)
    if not cleared:
        return nothing
    paths = [entry.path for entry in cleared]
    if not await _git_ok(run, worktree, 'update-index', '--no-skip-worktree', '--', *paths):
        return nothing
    restored = await _git_ok(run, worktree, '--literal-pathspecs', 'checkout', '--', *paths)
    if not restored and await _flag_and_write_back(run, worktree, cleared):
        return nothing
    return ClearedSkipWorktree(worktree, cleared)


async def reflag_unchanged(run: GitRunner, cleared: ClearedSkipWorktree) -> tuple[str, ...]:
    """Re-flag every path of *cleared* whose stage-0 blob is unchanged, with its
    saved bytes written back; return those paths.

    A changed path, a missing stage-0 entry included, stays unflagged with the
    new committed content, and a WARNING names it.  Never raises.
    """
    if not cleared.paths:
        return ()
    try:
        return await _reflag(run, cleared)
    except Exception:
        logger.warning(
            'Could not re-flag skip-worktree paths %s in %s',
            [entry.path for entry in cleared.paths], cleared.worktree, exc_info=True,
        )
        return ()


@asynccontextmanager
async def skip_worktree_cleared(
    run: GitRunner, worktree: Path,
) -> AsyncIterator[ClearedSkipWorktree]:
    """:func:`clear_skip_worktree` on entry, :func:`reflag_unchanged` on exit."""
    cleared = await clear_skip_worktree(run, worktree)
    try:
        yield cleared
    finally:
        await reflag_unchanged(run, cleared)


async def _reflag(run: GitRunner, cleared: ClearedSkipWorktree) -> tuple[str, ...]:
    worktree = cleared.worktree
    blobs = await _stage0_blobs(run, worktree, [entry.path for entry in cleared.paths])
    unchanged: list[ClearedPath] = []
    for entry in cleared.paths:
        if blobs.get(entry.path) == entry.blob:
            unchanged.append(entry)
        else:
            _warn_changed(worktree, entry, blobs.get(entry.path))
    if not unchanged:
        return ()
    return await _flag_and_write_back(run, worktree, unchanged)


async def _flag_and_write_back(
    run: GitRunner, worktree: Path, entries: Sequence[ClearedPath],
) -> tuple[str, ...]:
    """Flag *entries*, then write back their saved bytes; return the flagged paths.

    Flag first: git ignores a flagged path's worktree bytes, so a refused flag
    leaves whatever is on disk visible, and the bytes are written only once
    they are hidden.  A failed write leaves the path flagged over its old bytes.
    """
    paths = [entry.path for entry in entries]
    if not await _git_ok(run, worktree, 'update-index', '--skip-worktree', '--', *paths):
        return ()
    for entry in entries:
        _write_saved(worktree, entry)
    return tuple(paths)


def _write_saved(worktree: Path, entry: ClearedPath) -> None:
    try:
        (worktree / entry.path).write_bytes(entry.content)
    except OSError as exc:
        logger.warning(
            'Could not write back skip-worktree path %s in %s: %s', entry.path, worktree, exc,
        )


def _warn_changed(worktree: Path, entry: ClearedPath, new_blob: str | None) -> None:
    logger.warning(
        'Left %s unflagged in %s: the operation changed its committed blob %s -> %s, '
        'so it keeps the committed content',
        entry.path, worktree, entry.blob[:12], (new_blob or 'none')[:12],
    )


async def _flagged_present(run: GitRunner, worktree: Path) -> list[str]:
    """Skip-worktree paths present in *worktree* as regular, non-symlink files."""
    rc, out, err = await run(['git', 'ls-files', '-v', '-z'], cwd=worktree)
    if rc != 0:
        _warn_failed(worktree, 'ls-files -v -z', err)
        return []
    flagged = [
        entry[2:] for entry in out.split('\0') if entry[:1] in _SKIP_WORKTREE_TAGS
    ]
    return [path for path in flagged if _is_plain_file(worktree / path)]


def _is_plain_file(path: Path) -> bool:
    return not path.is_symlink() and path.is_file()


async def _stage0_blobs(
    run: GitRunner, worktree: Path, paths: Sequence[str],
) -> dict[str, str]:
    """Each of *paths*' stage-0 index blob; a path without one is absent."""
    rc, out, err = await run(
        ['git', '--literal-pathspecs', 'ls-files', '-s', '-z', '--', *paths], cwd=worktree,
    )
    if rc != 0:
        _warn_failed(worktree, 'ls-files -s -z', err)
        return {}
    blobs: dict[str, str] = {}
    for entry in out.split('\0'):
        meta, _, path = entry.partition('\t')
        fields = meta.split()
        if len(fields) == 3 and fields[2] == '0':
            blobs[path] = fields[1]
    return blobs


def _saved(worktree: Path, path: str, blobs: dict[str, str]) -> ClearedPath | None:
    """*path*'s blob and bytes, or ``None`` once a failed read is logged."""
    try:
        return ClearedPath(path, blobs[path], (worktree / path).read_bytes())
    except OSError as exc:
        logger.warning('Could not read skip-worktree path %s in %s: %s', path, worktree, exc)
        return None


async def _git_ok(run: GitRunner, worktree: Path, *args: str) -> bool:
    """Whether ``git <args>`` in *worktree* succeeded; a failure is logged."""
    rc, _, err = await run(['git', *args], cwd=worktree)
    if rc != 0:
        _warn_failed(worktree, ' '.join(args), err)
    return rc == 0


def _warn_failed(worktree: Path, command: str, stderr: str) -> None:
    logger.warning('git %s failed in %s: %s', command, worktree, stderr.strip())
