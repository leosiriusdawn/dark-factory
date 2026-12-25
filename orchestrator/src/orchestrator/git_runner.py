"""The production git runner: the one adapter from ``shared.git_async.run_git``
to the ``(cmd, cwd=...) -> (rc, stdout, stderr)`` triple every injected runner
returns (``orchestrator/src/orchestrator/ref_ledger.py::GitRunner``).

The queued-work launch (``queued_work_launch.py::launch_for``) and the store of
conflicts with main alone (``queued_work_main_conflicts.py::MainConflicts``)
default to it.  It adds nothing to the shared spawn, so a change to that seam
is made in ``shared.git_async`` alone.
"""

from __future__ import annotations

from pathlib import Path

from shared.git_async import run_git


async def spawn_git(cmd: list[str], cwd: Path | None = None) -> tuple[int, str, str]:
    """Run *cmd* in *cwd* through ``shared.git_async.run_git``."""
    result = await run_git(cmd, cwd=cwd)
    return result.returncode, result.stdout, result.stderr
