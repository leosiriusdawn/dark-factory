"""A linked worktree's git locations, read from its ``.git`` file, and the read-only codex cell built on them.

Hand-built dirs, no real git.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from orchestrator.agents.codex_sandbox_env import codex_read_only_cell
from orchestrator.agents.worktree_gitdir import admindir_common_dir, common_git_dir, parse_gitdir


def _linked(base: Path, gitdir_value: str) -> Path:
    worktree = base / 'lane'
    worktree.mkdir(parents=True)
    (worktree / '.git').write_text(f'gitdir: {gitdir_value}\n')
    return worktree


class TestParseGitdir:
    def test_an_absolute_gitdir_resolves_to_the_admindir(self, tmp_path: Path):
        admindir = tmp_path / 'repo' / '.git' / 'worktrees' / 'lane'
        admindir.mkdir(parents=True)
        worktree = _linked(tmp_path, str(admindir))

        assert parse_gitdir(worktree) == admindir.resolve()

    def test_a_relative_gitdir_resolves_against_the_worktree(self, tmp_path: Path, monkeypatch):
        admindir = tmp_path / 'repo' / '.git' / 'worktrees' / 'lane'
        admindir.mkdir(parents=True)
        worktree = _linked(tmp_path, '../repo/.git/worktrees/lane')
        monkeypatch.chdir(admindir)

        assert parse_gitdir(worktree) == admindir.resolve()

    def test_a_git_directory_is_refused(self, tmp_path: Path):
        (tmp_path / '.git').mkdir()

        with pytest.raises(ValueError, match='missing or not a regular file'):
            parse_gitdir(tmp_path)

    def test_a_missing_git_file_is_refused(self, tmp_path: Path):
        with pytest.raises(ValueError, match='missing or not a regular file'):
            parse_gitdir(tmp_path)

    def test_an_empty_gitdir_value_is_refused(self, tmp_path: Path):
        (tmp_path / '.git').write_text('gitdir:   \n')

        with pytest.raises(ValueError, match='empty gitdir value'):
            parse_gitdir(tmp_path)

    def test_content_without_the_gitdir_prefix_is_refused(self, tmp_path: Path):
        (tmp_path / '.git').write_text('ref: refs/heads/main\n')

        with pytest.raises(ValueError, match="does not start with 'gitdir:'"):
            parse_gitdir(tmp_path)


class TestCommonGitDir:
    def test_it_is_the_admindirs_grandparent(self, tmp_path: Path):
        common = tmp_path / 'repo' / '.git'
        (common / 'worktrees' / 'lane').mkdir(parents=True)
        worktree = _linked(tmp_path, '../repo/.git/worktrees/lane')

        assert common_git_dir(worktree) == common.resolve()
        assert admindir_common_dir(parse_gitdir(worktree)) == common.resolve()

    def test_a_git_directory_is_refused(self, tmp_path: Path):
        (tmp_path / '.git').mkdir()

        with pytest.raises(ValueError):
            common_git_dir(tmp_path)


class TestCodexReadOnlyCell:
    def test_a_symlinked_lane_base_still_drops_the_tree_grants(self, tmp_path: Path):
        real = tmp_path / 'real'
        common = real / 'repo' / '.git'
        (common / 'worktrees' / 'lane').mkdir(parents=True)
        (common / 'objects').mkdir()
        lane = real / 'lane'
        lane.mkdir()
        (lane / '.git').write_text(f'gitdir: {common / "worktrees" / "lane"}\n')
        link = tmp_path / 'link'
        link.symlink_to(real)
        meta = real / '.task-meta' / 'lane'
        extras = [str(link / 'lane'), str(link / 'repo' / '.git' / 'objects'), str(meta), '/tmp']

        assert codex_read_only_cell(extras, link / 'lane') == ([], [str(meta), '/tmp'])

    def test_no_extras_give_no_extras_and_no_modules(self, tmp_path: Path):
        assert codex_read_only_cell(None, tmp_path) == ([], None)

    def test_a_main_checkout_git_directory_is_refused(self, tmp_path: Path):
        (tmp_path / '.git').mkdir()

        with pytest.raises(ValueError, match='missing or not a regular file'):
            codex_read_only_cell([str(tmp_path)], tmp_path)
