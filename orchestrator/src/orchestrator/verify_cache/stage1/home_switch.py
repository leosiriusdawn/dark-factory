"""Whether a tree holds the home switch: the guard that masks a test session's home (A7.20)."""

from __future__ import annotations

from pathlib import Path

from orchestrator.verify_cache.tree_objects import object_ids, tree_of

HOME_SWITCH_GUARD = 'tests/repo_guards/test_session_home_is_masked.py'


async def holds_home_switch(repo: Path, rev: str) -> bool:
    """Whether *rev*'s tree in *repo* holds HOME_SWITCH_GUARD; a rev git cannot read raises TreeReadError."""
    found = await object_ids(repo, await tree_of(repo, rev), (HOME_SWITCH_GUARD,))
    return found[HOME_SWITCH_GUARD] is not None
