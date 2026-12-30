"""A real commit main does not contain, for tests that judge a verify base's landedness.

Its counterpart, moving main past a base, is
``_merge_deep_scene.py::_external_main_bump``.
"""
from __future__ import annotations

from pathlib import Path

from _scene_git import git_async


async def unlanded_commit(repo: Path, parent: str, message: str = 'unlanded') -> str:
    """A commit on *parent*, holding its tree, that no ref points at.

    *message* keeps two commits made on one parent within a second distinct.
    """
    return await git_async(repo, 'commit-tree', f'{parent}^{{tree}}', '-p', parent, '-m', message)
