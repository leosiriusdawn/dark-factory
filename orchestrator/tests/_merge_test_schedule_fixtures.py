"""Real-git scenes and small builders for the merge test schedule tests.

Every git call goes through ``_scene_git``, so it gets the isolated-repo assert and the git ceiling.
Imports no merge-lane module except ``merge_lane.tested_tree``, which it only uses.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path

from _git_fixtures import RepoSeed, seed_repo
from _scene_git import commit, git

from orchestrator.config import ModuleConfig
from orchestrator.merge_lane.tested_tree import TestedTree, TreeMember


@dataclass(frozen=True)
class SchedRepo:
    """A throwaway repository on branch main."""

    root: Path

    @classmethod
    def init(cls, dest: Path, files: Mapping[str, str]) -> SchedRepo:
        seed_repo(dest, RepoSeed(files=tuple(sorted(files.items())), message='init'))
        return cls(dest)

    def commit(self, files: Mapping[str, str | None], message: str = 'change') -> str:
        """Write, or delete where the content is None, then commit on main; returns the new sha."""
        removed = sorted(path for path, content in files.items() if content is None)
        if removed:
            git(self.root, 'rm', '-q', '--', *removed)
        return commit(self.root, message, {path: content for path, content in files.items() if content is not None})

    def head(self) -> str:
        return git(self.root, 'rev-parse', 'HEAD')

    def rev(self, spec: str) -> str:
        return git(self.root, 'rev-parse', spec)

    def branch_commit(self, files: Mapping[str, str], message: str = 'off main') -> str:
        """A commit whose parent is main's head and whose tree adds *files*; main does not move."""
        for path, content in files.items():
            target = self.root / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content)
        git(self.root, 'add', '-A')
        tree = git(self.root, 'write-tree')
        sha = git(self.root, 'commit-tree', tree, '-p', 'HEAD', '-m', message)
        git(self.root, 'reset', '-q', '--hard', 'HEAD')
        return sha


def module_configs(prefixes: Iterable[str]) -> list[ModuleConfig]:
    return [ModuleConfig(prefix=prefix, test_command='pytest tests') for prefix in prefixes]


def tree_for(tip: str, root: str | None, members: int = 1) -> TestedTree:
    """A tested tree over *root* whose last of *members* own-or-built-on members verifies *tip*."""
    built_on = tuple(
        TreeMember(request_id=f'req-{i}', task_id=f'{i}', merge_commit=tip, tip=None, own=False)
        for i in range(members - 1)
    )
    own = TreeMember(request_id='req-own', task_id='own', merge_commit=tip, tip=None, own=True)
    return TestedTree(base_commit=root or tip, root_commit=root, members=(*built_on, own))
