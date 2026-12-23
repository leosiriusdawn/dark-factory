"""Where a linked worktree's git state lives, read from its ``.git`` file.

Config-free and imports nothing first-party, so config-free modules can use it.
"""

from __future__ import annotations

from pathlib import Path

__all__ = ['admindir_common_dir', 'common_git_dir', 'parse_gitdir']

_GITDIR_PREFIX = 'gitdir:'


def parse_gitdir(worktree: Path) -> Path:
    """Read ``<worktree>/.git`` (a linked-worktree gitdir file) and return
    the resolved admindir it points at.

    Raises ``ValueError`` (naming the ``.git`` path) if it is missing, is a
    directory (a non-linked/main repo), or lacks a well-formed ``gitdir:``
    line with a non-empty value. A relative gitdir value is resolved
    against ``worktree`` — not the process cwd — matching git's own
    convention for relocatable worktrees.
    """
    git_path = worktree / '.git'
    if not git_path.is_file():
        raise ValueError(
            f'expected a linked-worktree gitdir file at '
            f'{git_path}, but it is missing or not a regular file'
        )
    content = git_path.read_text()
    if not content.startswith(_GITDIR_PREFIX):
        raise ValueError(
            f"{git_path} does not start with 'gitdir:': {content!r}"
        )
    value = content[len(_GITDIR_PREFIX):].strip()
    if not value:
        raise ValueError(f'{git_path} has an empty gitdir value')
    admindir = Path(value)
    if not admindir.is_absolute():
        admindir = worktree / admindir
    return admindir.resolve()


def admindir_common_dir(admindir: Path) -> Path:
    """The common git dir an admindir (``<common>/worktrees/<name>``) belongs to: its grandparent."""
    return admindir.parent.parent


def common_git_dir(worktree: Path) -> Path:
    """The common git dir every worktree of the repo shares.

    Raises ``ValueError`` as ``parse_gitdir`` does.
    """
    return admindir_common_dir(parse_gitdir(worktree))
