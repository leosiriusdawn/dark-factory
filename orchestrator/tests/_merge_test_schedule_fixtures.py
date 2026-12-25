"""Real-git scenes and small builders for the merge test schedule tests.

Every git call gets ``_scene_git``'s isolated-repo assert and git ceiling: through ``_scene_git``, or through
``_git_on_index``, which adds only a scratch index file.
Imports no merge-lane module except ``merge_lane.tested_tree``, which it only uses.
"""
from __future__ import annotations

import subprocess
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from _git_fixtures import RepoSeed, seed_repo
from _orch_helpers import assert_isolated_git_repo, git_env_with_ceiling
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

    def branch_commit(
        self, files: Mapping[str, str], message: str = 'off main', parent: str = 'HEAD', merged: Sequence[str] = (),
    ) -> str:
        """A commit whose parent is *parent*, main's head by default, and whose tree is the parent's plus *files*.

        Built on a scratch index, so main, the working tree and the index are left as they were; passing an
        unlanded commit as *parent* chains unlanded commits. Each of *merged* is a further parent, after
        *parent*, which makes an off-main merge commit like a stacked tested tree's in-lane merges.
        """
        index = self.root / '.git' / 'branch-commit-index'
        try:
            _git_on_index(self.root, index, 'read-tree', parent)
            for path, content in sorted(files.items()):
                blob = _git_on_index(self.root, index, 'hash-object', '-w', '--stdin', stdin=content)
                _git_on_index(self.root, index, 'update-index', '--add', '--cacheinfo', f'100644,{blob},{path}')
            tree = _git_on_index(self.root, index, 'write-tree')
        finally:
            index.unlink(missing_ok=True)
        further = [arg for extra in merged for arg in ('-p', extra)]
        return git(self.root, 'commit-tree', tree, '-p', parent, *further, '-m', message)

    def fast_forward(self, commit: str) -> str:
        """Advance main to *commit*, a descendant of its head, so main's first-parent line runs through it."""
        git(self.root, 'merge', '--ff-only', '-q', commit)
        return self.head()

    def merge(self, commit: str, message: str = 'merge') -> str:
        """Land *commit* on main through a new merge commit, so *commit* itself stays off the first-parent line."""
        git(self.root, 'merge', '--no-ff', '-q', '-m', message, commit)
        return self.head()


def _git_on_index(root: Path, index: Path, *args: str, stdin: str = '') -> str:
    """``git *args`` in *root* with *index* as its index file; fails the test on a non-zero exit."""
    assert_isolated_git_repo(root)
    proc = subprocess.run(
        ['git', *args], cwd=str(root), input=stdin.encode('utf-8'), capture_output=True, check=False,
        env={**git_env_with_ceiling(root), 'GIT_INDEX_FILE': str(index)},
    )
    assert proc.returncode == 0, f'git {" ".join(args)} failed: {proc.stderr.decode("utf-8", "replace").strip()}'
    return proc.stdout.decode('utf-8').strip()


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


def stacked_tree(root: str, members: Iterable[tuple[str, str, bool]]) -> TestedTree:
    """A tested tree over *root* from explicit ``(request_id, merge_commit, own)`` members, in land order.

    Unlike ``tree_for``, each member keeps its own merge commit, as an entry stacked on other entries does.
    """
    listed = tuple(
        TreeMember(request_id=request_id, task_id=request_id, merge_commit=merge_commit, tip=None, own=own)
        for request_id, merge_commit, own in members
    )
    return TestedTree(base_commit=root, root_commit=root, members=listed)
