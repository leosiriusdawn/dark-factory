"""Where a sandboxed codex child keeps its sqlite state and temp files.

Config-free on purpose, so ``invoke.py::_invoke_codex`` imports it at module
level. The rest of the codex sandbox surface lives in
``write_set.py::compute_write_set`` and ``write_set.py::ensure_codex_home``;
the rationale for all of it is ``plans/os-sandbox-codex-home-writer-audit.md``.
"""

from __future__ import annotations

from pathlib import Path

__all__ = ['codex_sandbox_env']


def codex_sandbox_env(worktree: Path) -> dict[str, str]:
    """The worktree's granted ``.task`` dir for codex's sqlite state and temp files.

    No enumerated grant covers the codex-home root, so the DBs cannot live there."""
    sqlite_dir = str(worktree / '.task' / 'codex-sqlite')
    return {'CODEX_SQLITE_HOME': sqlite_dir, 'SQLITE_TMPDIR': sqlite_dir}
