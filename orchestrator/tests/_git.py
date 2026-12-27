"""The test fixtures' git runner: ``(returncode, stdout, stderr)`` over :func:`orchestrator.git_run.run_in_worktree`."""

from __future__ import annotations

from pathlib import Path

from orchestrator.git_run import run_in_worktree_triple


async def run(
    cmd: list[str], cwd: Path | None = None, *, input_text: str | None = None,
) -> tuple[int, str, str]:
    """Run *cmd* in *cwd* and return ``(returncode, stdout, stderr)``."""
    return await run_in_worktree_triple(cmd, cwd, input_text=input_text)
