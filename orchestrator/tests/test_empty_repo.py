"""An eval reader's codex runs in a fresh empty git repo (evals/empty_repo.py)."""

from __future__ import annotations

import subprocess

import pytest

from orchestrator.evals.empty_repo import init_empty_repo

pytestmark = pytest.mark.medium


@pytest.mark.asyncio
async def test_init_empty_repo_makes_a_commitless_git_repo(tmp_path):
    repo = tmp_path / 'x'
    repo.mkdir()

    await init_empty_repo(repo)

    inside = subprocess.run(
        ['git', '-C', str(repo), 'rev-parse', '--is-inside-work-tree'], capture_output=True, text=True, check=False,
    )
    head = subprocess.run(
        ['git', '-C', str(repo), 'rev-parse', '--verify', 'HEAD'], capture_output=True, text=True, check=False,
    )
    assert inside.stdout.strip() == 'true'
    assert head.returncode != 0


@pytest.mark.asyncio
async def test_init_empty_repo_raises_naming_the_dir_when_git_fails(tmp_path):
    not_a_dir = tmp_path / 'plain-file'
    not_a_dir.write_text('not a directory')

    with pytest.raises(RuntimeError, match='plain-file'):
        await init_empty_repo(not_a_dir)
