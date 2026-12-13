"""What changed a declared file on ``main`` after a note was written (PRD C7, file markers).

plans/fused-recall-relations-and-routes-prd.md C7: a file marker is a candidate
once a commit on the project's main branch touched the path after the note was
created, and the judge sees a capped diff of the path over that period.
GitFileHistory runs against a real repository built here, with fixed commit
instants; git itself is never mocked.
"""

from __future__ import annotations

import os
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from fused_memory.maintenance.link_adjudicator import TRUNCATION_MARKER
from fused_memory.maintenance.overtaken_claim_file_history import (
    FileHistoryUnavailable,
    GitFileHistory,
)

pytestmark = pytest.mark.medium

#: Every repository this module runs git in is built under tmp_path.
GIT_PROGRAM = 'git'

T0 = datetime(2026, 11, 1, 12, tzinfo=UTC)


def _git(root: Path, *args: str, at: datetime | None = None) -> str:
    env = {**os.environ, 'GIT_CONFIG_GLOBAL': os.devnull, 'GIT_CONFIG_SYSTEM': os.devnull}
    if at is not None:
        env['GIT_AUTHOR_DATE'] = env['GIT_COMMITTER_DATE'] = at.isoformat()
    completed = subprocess.run(
        [GIT_PROGRAM, '-c', 'user.name=t', '-c', 'user.email=t@example.com',
         '-c', 'commit.gpgsign=false', *args],
        cwd=root, env=env, check=True, capture_output=True, text=True,
    )
    return completed.stdout.strip()


def _commit(root: Path, path: str, text: str, at: datetime, message: str) -> str:
    target = root / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text)
    _git(root, 'add', path)
    _git(root, 'commit', '-q', '-m', message, at=at)
    return _git(root, 'rev-parse', 'HEAD')


@pytest.fixture
def repo(tmp_path) -> Path:
    root = tmp_path / 'repo'
    root.mkdir()
    _git(root, 'init', '-q', '-b', 'main')
    _commit(root, 'src/a.py', 'base\n', T0 - timedelta(days=10), 'base')
    return root


@pytest.fixture
def history() -> GitFileHistory:
    return GitFileHistory(timeout=30)


class TestNewestCommit:
    @pytest.mark.asyncio
    async def test_no_commit_after_the_instant_is_none(self, repo, history):
        assert await history.newest_commit(repo, 'src/a.py', T0) is None

    @pytest.mark.asyncio
    async def test_the_newest_of_two_commits_after_the_instant(self, repo, history):
        _commit(repo, 'src/a.py', 'base\nalpha\n', T0 + timedelta(days=1), 'first')
        second = _commit(repo, 'src/a.py', 'base\nalpha\nbeta\n', T0 + timedelta(days=2), 'second')

        newest = await history.newest_commit(repo, 'src/a.py', T0)

        assert newest is not None
        assert newest.sha == second
        assert newest.committed_at == T0 + timedelta(days=2)

    @pytest.mark.asyncio
    async def test_a_commit_only_on_another_branch_does_not_count(self, repo, history):
        _git(repo, 'checkout', '-q', '-b', 'feature')
        _commit(repo, 'src/a.py', 'base\nbranch\n', T0 + timedelta(days=1), 'on a branch')
        _git(repo, 'checkout', '-q', 'main')

        assert await history.newest_commit(repo, 'src/a.py', T0) is None

    @pytest.mark.asyncio
    async def test_a_commit_to_another_path_does_not_count(self, repo, history):
        _commit(repo, 'src/b.py', 'other\n', T0 + timedelta(days=1), 'elsewhere')

        assert await history.newest_commit(repo, 'src/a.py', T0) is None


class TestPatchSince:
    @pytest.mark.asyncio
    async def test_the_newer_change_comes_first(self, repo, history):
        _commit(repo, 'src/a.py', 'base\nalpha\n', T0 + timedelta(days=1), 'first')
        _commit(repo, 'src/a.py', 'base\nalpha\nbeta\n', T0 + timedelta(days=2), 'second')

        patch = await history.patch_since(repo, 'src/a.py', T0, field_chars=100_000)

        assert '+beta' in patch and '+alpha' in patch
        assert patch.index('+beta') < patch.index('+alpha')
        assert '+base' not in patch

    @pytest.mark.asyncio
    async def test_a_long_patch_is_cut_with_the_truncation_marker(self, repo, history):
        _commit(repo, 'src/a.py', 'base\n' + 'x' * 400 + '\n', T0 + timedelta(days=1), 'long')
        full = await history.patch_since(repo, 'src/a.py', T0, field_chars=100_000)

        capped = await history.patch_since(repo, 'src/a.py', T0, field_chars=50)

        assert capped == full[:50] + TRUNCATION_MARKER.format(total=len(full))


class TestUnknownIsNotNone:
    @pytest.mark.asyncio
    async def test_a_directory_that_is_no_repository(self, tmp_path, history, monkeypatch):
        monkeypatch.setenv('GIT_CEILING_DIRECTORIES', str(tmp_path))
        plain = tmp_path / 'plain'
        plain.mkdir()

        with pytest.raises(FileHistoryUnavailable) as caught:
            await history.newest_commit(plain, 'src/a.py', T0)

        assert caught.value.root == plain
        assert str(plain) in str(caught.value)
        assert 'not a git repository' in str(caught.value)

    @pytest.mark.asyncio
    async def test_a_repository_with_no_main(self, tmp_path, history):
        root = tmp_path / 'trunk-only'
        root.mkdir()
        _git(root, 'init', '-q', '-b', 'trunk')
        _commit(root, 'src/a.py', 'base\n', T0, 'base')

        with pytest.raises(FileHistoryUnavailable) as caught:
            await history.patch_since(root, 'src/a.py', T0, field_chars=100)

        assert str(root) in str(caught.value)
        assert 'main' in caught.value.detail
