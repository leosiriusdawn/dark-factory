"""codex exec refuses a cwd outside a git repo, so an eval reader runs it in a fresh empty one."""

from __future__ import annotations

from pathlib import Path

from shared.git_async import run_git

__all__ = ['init_empty_repo']


async def init_empty_repo(cwd: Path) -> None:
    """Make *cwd* an empty git repo: ``codex exec`` refuses a directory outside one."""
    try:
        result = await run_git(['git', 'init', '-q'], cwd=cwd)
    except OSError as exc:
        raise RuntimeError(f'git init -q could not start in {cwd}: {exc}') from exc
    if not result.ok:
        raise RuntimeError(f'git init -q failed in {cwd} (rc={result.returncode}): {result.stderr.strip()}')
