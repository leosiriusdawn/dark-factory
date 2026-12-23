"""Where a sandboxed codex child keeps its state, and what a read-only one's cell may write.

Config-free on purpose, so ``invoke.py::_invoke_codex`` imports it at module
level. The rest of the codex sandbox surface lives in
``write_set.py::compute_write_set`` and ``write_set.py::ensure_codex_home``;
the rationale for all of it is ``plans/os-sandbox-codex-home-writer-audit.md``.
"""

from __future__ import annotations

from pathlib import Path

from orchestrator.agents.worktree_gitdir import common_git_dir

__all__ = ['codex_read_only_cell', 'codex_sandbox_env']


def codex_sandbox_env(worktree: Path) -> dict[str, str]:
    """The worktree's granted ``.task`` dir for codex's sqlite state and temp files.

    No enumerated grant covers the codex-home root, so the DBs cannot live there."""
    sqlite_dir = str(worktree / '.task' / 'codex-sqlite')
    return {'CODEX_SQLITE_HOME': sqlite_dir, 'SQLITE_TMPDIR': sqlite_dir}


def codex_read_only_cell(
    sandbox_extras: list[str] | None, worktree: Path,
) -> tuple[list[str], list[str] | None]:
    """The ``(modules, extras)`` a read-only codex child's cell is wrapped with.

    No module grant, and *sandbox_extras* without the tree grants: the
    worktree root and everything in its common git dir. The outer sandbox
    then enforces what codex's own ``-s read-only`` cannot inside a cell
    (``plans/os-sandbox-codex-home-writer-audit.md`` §Read-only roles in a
    cell). Raises ``ValueError`` for a *worktree* with no linked-worktree
    ``.git`` file.
    """
    if sandbox_extras is None:
        return [], None
    tree = worktree.resolve()
    git_dir = common_git_dir(worktree)
    return [], [
        extra for extra in sandbox_extras
        if (path := Path(extra).resolve()) != tree and not path.is_relative_to(git_dir)
    ]
