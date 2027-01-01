"""Landed task branches whose work main later rewrote, keeping only the declared capability.

The landing's effect is ABSENT at main HEAD, because too few of its added lines
survive there, yet the capability the task declared is still present.  So only
the delivered-checks differential can accept one of these landings as evidence.

Imports no merge-lane module, like ``_scene_git``, so it stays out of the
merge-lane ratchet.
"""
from __future__ import annotations

from pathlib import Path

from _scene_git import commit, git, numbered_lines

_ADDED_LINES = 30


def capability_check(mid: str) -> dict[str, str]:
    """The ``delivered_checks`` entry declaring *mid*'s capability present."""
    return {
        'name': f'{mid}-cap', 'kind': 'grep',
        'pattern': f'def capability_{mid}', 'expect': 'present',
    }


def land_then_rewrite(root: Path, mid: str) -> str:
    """Land ``task/<mid>`` by a no-ff merge, then rewrite it; returns the merge commit, its citation."""
    _branch_with_capability(root, mid)
    git(root, 'checkout', '-q', 'main')
    git(root, 'merge', '--no-ff', f'task/{mid}', '-m', f'Merge task/{mid} into main')
    citation = git(root, 'rev-parse', 'HEAD')
    _rewrite_down_to_the_capability(root, mid)
    return citation


def fast_forward_then_rewrite(root: Path, mid: str) -> tuple[str, str]:
    """Land a two-commit ``task/<mid>`` by fast-forward, then rewrite it; returns (base, tip).

    *base* is main before the branch.  The tip's own parent already carries the
    capability, so the tip made it true only as measured from *base*.
    """
    base = git(root, 'rev-parse', 'main')
    added = _branch_with_capability(root, mid)
    tip = commit(
        root, f'impl({mid}): extend the capability',
        {_path(mid): added + numbered_lines(f'{mid}_more', _ADDED_LINES)},
    )
    git(root, 'checkout', '-q', 'main')
    git(root, 'merge', '--ff-only', f'task/{mid}')
    _rewrite_down_to_the_capability(root, mid)
    return base, tip


def _path(mid: str) -> str:
    return f'pkg/{mid}.py'


def _capability(mid: str) -> str:
    return f'def capability_{mid}():\n    return {mid!r}\n'


def _branch_with_capability(root: Path, mid: str) -> str:
    """Check out a new ``task/<mid>`` off main with one commit; returns the file's content there."""
    git(root, 'checkout', '-q', '-b', f'task/{mid}', 'main')
    content = numbered_lines(mid, _ADDED_LINES) + _capability(mid)
    commit(root, f'impl({mid}): add the capability', {_path(mid): content})
    return content


def _rewrite_down_to_the_capability(root: Path, mid: str) -> None:
    """Advance main with a commit that cites no task and keeps only the checked lines."""
    commit(root, 'refactor: shrink the module', {_path(mid): _capability(mid)})
