"""Contract tests for ``_git_checkouts``: the checkout and its lane commit with no git configuration from outside the repository."""
from __future__ import annotations

from pathlib import Path

import pytest
from _git_checkouts import main_checkout_with_lane
from _scene_git import commit, git

pytestmark = pytest.mark.medium

_IDENTITY_ENV = ('EMAIL', 'GIT_AUTHOR_NAME', 'GIT_AUTHOR_EMAIL', 'GIT_COMMITTER_NAME', 'GIT_COMMITTER_EMAIL')


def _mask_git_configuration_outside_the_repository(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    gitconfig = tmp_path / 'gitconfig'
    gitconfig.write_text('[user]\n\tuseConfigOnly = true\n')
    monkeypatch.setenv('GIT_CONFIG_GLOBAL', str(gitconfig))
    monkeypatch.setenv('GIT_CONFIG_SYSTEM', str(gitconfig))
    for name in _IDENTITY_ENV:
        monkeypatch.delenv(name, raising=False)


def test_the_checkout_and_its_lane_commit_with_no_git_configuration_outside_the_repository(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _mask_git_configuration_outside_the_repository(tmp_path, monkeypatch)
    checkout, lane = main_checkout_with_lane(tmp_path)

    side = commit(lane, 'side', {'side.txt': 'x\n'})
    on_main = commit(checkout, 'main', {'main.txt': 'y\n'})

    assert git(lane, 'cat-file', '-t', side) == 'commit'
    assert git(checkout, 'cat-file', '-t', on_main) == 'commit'
