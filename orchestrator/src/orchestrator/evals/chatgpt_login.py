"""How an eval reader runs codex on the ChatGPT login, never an API key, in a fresh empty git repo."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from shared.cli_invoke import CliRunner, SubprocessResult, run_cli_subprocess
from shared.git_async import run_git

from orchestrator.agents.invoke import CODEX_CREDENTIAL_VARS

__all__ = ['chatgpt_login_runner', 'init_empty_repo']


def chatgpt_login_runner(inner: CliRunner = run_cli_subprocess) -> CliRunner:
    """*inner* with codex's credential variables removed from the env it is handed.

    ``agents/invoke.py::_invoke_codex`` keeps them in the codex child's env;
    without them codex can only authenticate with the ``~/.codex`` ChatGPT
    login, never an API key.
    """

    async def run(cmd: list[str], cwd: Path, env: dict[str, str], **kwargs: Any) -> SubprocessResult:
        login_only = {name: value for name, value in env.items() if name not in CODEX_CREDENTIAL_VARS}
        return await inner(cmd, cwd, login_only, **kwargs)

    return run


async def init_empty_repo(cwd: Path) -> None:
    """Make *cwd* an empty git repo: ``codex exec`` refuses a directory outside one."""
    try:
        result = await run_git(['git', 'init', '-q'], cwd=cwd)
    except OSError as exc:
        raise RuntimeError(f'git init -q could not start in {cwd}: {exc}') from exc
    if not result.ok:
        raise RuntimeError(f'git init -q failed in {cwd} (rc={result.returncode}): {result.stderr.strip()}')
