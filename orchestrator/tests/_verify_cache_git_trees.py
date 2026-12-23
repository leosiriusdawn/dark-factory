"""Tree ids written from a test repo's working copy, with index-only gitlinks."""
from __future__ import annotations

import subprocess
from collections.abc import Mapping
from pathlib import Path
from types import MappingProxyType

from _orch_helpers import git_env_with_ceiling

COMMIT_1 = '1' * 40
COMMIT_2 = '2' * 40

_NO_GITLINKS: Mapping[str, str] = MappingProxyType({})


def git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ['git', *args], cwd=repo, env=git_env_with_ceiling(repo),
        check=True, capture_output=True, text=True,
    ).stdout.strip()


def write_tree(repo: Path, gitlinks: Mapping[str, str] = _NO_GITLINKS) -> str:
    """The working copy's tree plus each index-only gitlink, which `git add -A` drops."""
    git(repo, 'add', '-A')
    for path, commit in gitlinks.items():
        git(repo, 'update-index', '--add', '--cacheinfo', f'160000,{commit},{path}')
    return git(repo, 'write-tree')
