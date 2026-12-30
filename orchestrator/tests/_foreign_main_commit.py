"""Move a test repo's main by a commit that changes its tree, without touching its checkout or index.

A lane under test owns the repo's working tree and index while a verify is held, so
the commit is built with plumbing against a private index file. Unlike
``_merge_deep_scene.py::_external_main_bump``, which keeps main's tree, the commit
adds ``FOREIGN.txt``: a gate that rebases onto it must re-verify the rebased tree.
"""
from __future__ import annotations

import asyncio
from pathlib import Path

from _orch_helpers import git_env_with_ceiling
from df_pytest_isolation import git_redirect_env

FOREIGN_PATH = 'FOREIGN.txt'


def _hermetic_env(repo: Path, index_file: Path | None) -> dict[str, str]:
    env = git_env_with_ceiling(repo)
    for key in git_redirect_env(env):
        del env[key]
    if index_file is not None:
        env['GIT_INDEX_FILE'] = str(index_file)
    return env


async def _git(repo: Path, *argv: str, index_file: Path | None = None, stdin: bytes | None = None) -> str:
    proc = await asyncio.create_subprocess_exec(
        'git', *argv, cwd=repo, env=_hermetic_env(repo, index_file), stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    out, err = await proc.communicate(stdin)
    assert proc.returncode == 0, (argv, err.decode())
    return out.decode().strip()


async def move_main_by_a_foreign_commit(repo: Path, scratch: Path) -> str:
    """Land a commit adding ``FOREIGN.txt`` directly on main; return its SHA.

    *scratch* holds the private index file, so it must lie outside *repo*'s working tree.
    """
    index_file = scratch / 'foreign.index'
    old = await _git(repo, 'rev-parse', 'refs/heads/main')
    await _git(repo, 'read-tree', old, index_file=index_file)
    blob = await _git(repo, 'hash-object', '-w', '--stdin', stdin=b'landed elsewhere\n')
    await _git(repo, 'update-index', '--add', '--cacheinfo', f'100644,{blob},{FOREIGN_PATH}', index_file=index_file)
    tree = await _git(repo, 'write-tree', index_file=index_file)
    new = await _git(repo, 'commit-tree', tree, '-p', old, '-m', 'Foreign landing')
    await _git(repo, 'update-ref', 'refs/heads/main', new, old)
    return new
