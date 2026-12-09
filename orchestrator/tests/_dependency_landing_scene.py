"""A real repository where two tasks a flake-debt task depends on landed their fixes into main.

``task/10348`` branches off main, adds ``pkg/fix.py`` (20 lines), then an amend
rewrites its first 15 lines, so only 5 of the work commit's added lines survive
(the decayed-work-commit shape), and it lands as ``Merge task/10348 into main``.
Task 8762 then lands fast-forward-shaped: two commits straight onto main, the
second its landing commit.  A later main commit edits ``pkg/fix.py`` again.  The
``task/10348`` ref is deleted, as worktree cleanup does.

A consumer imports the ``scene`` fixture by redundant alias
(``from _dependency_landing_scene import scene as scene``), because pytest
finds fixtures only in the requesting module's namespace and its conftests.

Deliberately imports no merge-lane module: it is shared support for real-git
tests, not a test of the lane seam, and stays out of the merge-lane ratchet.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pytest
from _git_fixtures import seed_repo
from _scene_git import commit, git, numbered_line, numbered_lines

DEP_TASK = '10348'
DEP_FILES = ('pkg/fix.py',)
LINEAR_TASK = '8762'
LINEAR_FILES = ('pkg/linear.py',)

_DEP_BRANCH = f'task/{DEP_TASK}'
_FIX_LINES = 20
_AMENDED_LINES = 15


def _amended_fix() -> str:
    return ''.join(
        numbered_line('amended' if i < _AMENDED_LINES else 'fix', i) for i in range(_FIX_LINES)
    )


@dataclass(frozen=True)
class DependencyScene:
    """The scene's repository root and the sha of every commit a test names; HEAD is on main."""

    root: Path
    pre: str
    dep_work: str
    dep_amend: str
    dep_landing: str
    linear_work: str
    linear_tip: str
    late_fix: str


def build_dependency_scene(root: Path) -> DependencyScene:
    seed_repo(root)
    pre = commit(root, 'chore: groundwork on main', {'pkg/base.py': numbered_lines('base')})

    git(root, 'checkout', '-b', _DEP_BRANCH, 'main')
    dep_work = commit(
        root, f'feat({DEP_TASK}): fix the flaky fixture',
        {DEP_FILES[0]: numbered_lines('fix', _FIX_LINES)},
    )
    dep_amend = commit(root, 'amend: rework the fixture fix', {DEP_FILES[0]: _amended_fix()})

    git(root, 'checkout', 'main')
    git(root, 'merge', '--no-ff', _DEP_BRANCH, '-m', f'Merge {_DEP_BRANCH} into main')
    dep_landing = git(root, 'rev-parse', 'HEAD')

    linear_work = commit(
        root, f'feat({LINEAR_TASK}): linear work', {LINEAR_FILES[0]: numbered_lines('linear')},
    )
    linear_tip = commit(
        root, f'feat({LINEAR_TASK}): linear notes', {'pkg/linear_notes.py': numbered_lines('notes')},
    )

    late_fix = commit(
        root, f'fix: a later edit of {DEP_FILES[0]}',
        {DEP_FILES[0]: _amended_fix() + numbered_lines('late', 3)},
    )

    git(root, 'branch', '-D', _DEP_BRANCH)
    return DependencyScene(
        root=root, pre=pre, dep_work=dep_work, dep_amend=dep_amend, dep_landing=dep_landing,
        linear_work=linear_work, linear_tip=linear_tip, late_fix=late_fix,
    )


@pytest.fixture
def scene(tmp_path: Path) -> DependencyScene:
    return build_dependency_scene(tmp_path / 'repo')
