"""Builders for scenes whose worktree carries a skip-worktree-flagged file (task 14286).

Reify's ``scripts/setup-worktree-debug-port.sh`` writes a per-lane port into
each lane's ``.mcp.json`` and flags the file with
``git update-index --skip-worktree``.  These builders put a scratch repo in that
state.  test_skip_worktree.py, test_lane_skip_worktree.py and
test_dispatch_base.py share them, so no test file imports another.

Imports no merge-lane module, so it stays out of the merge-lane ratchet.
"""
from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path

from _scene_git import git
from shared.git_async import run_git

MCP_FILE = '.mcp.json'

#: A reify-like ``scripts/setup-worktree-debug-port.sh``: it appends a lane port
#: to ``<worktree>/.mcp.json``, flags the file, and prints the port, as
#: /home/leo/src/reify/scripts/setup-worktree-debug-port.sh does.
PATCHING_DEBUG_PORT_STUB = (
    '#!/usr/bin/env bash\n'
    'set -euo pipefail\n'
    "printf 'lane-port 39411\\n' >> \"$1/.mcp.json\"\n"
    'git -C "$1" update-index --skip-worktree .mcp.json\n'
    'echo 39411\n'
)


def flag_patched(worktree: Path, content: str) -> None:
    """Write *content* to the worktree's ``.mcp.json``, then flag it skip-worktree."""
    (worktree / MCP_FILE).write_text(content)
    git(worktree, 'update-index', '--skip-worktree', '--', MCP_FILE)


def skip_worktree_paths(worktree: Path) -> set[str]:
    """Every path ``git ls-files -v`` tags skip-worktree ('S', or 's' when also assume-unchanged)."""
    listing = git(worktree, 'ls-files', '-v', '-z')
    return {entry[2:] for entry in listing.split('\0') if entry[:1] in ('S', 's')}


async def scene_run(
    cmd: Sequence[str], cwd: Path | None = None,
) -> tuple[int, str, str]:
    """A ``GitRunner``: ``(cmd, cwd=...) -> (rc, stdout, stderr)`` over ``run_git``."""
    result = await run_git(cmd, cwd)
    return result.returncode, result.stdout, result.stderr
