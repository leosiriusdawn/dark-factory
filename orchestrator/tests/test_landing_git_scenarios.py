"""Contract tests for ``_landing_git_scenarios``: the repository it creates commits on its own."""
from __future__ import annotations

from pathlib import Path

import pytest
from _landing_git_scenarios import LandingRepo

pytestmark = pytest.mark.medium

_OUTSIDE_IDENTITY_VARS = (
    'EMAIL',
    'GIT_AUTHOR_NAME',
    'GIT_AUTHOR_EMAIL',
    'GIT_COMMITTER_NAME',
    'GIT_COMMITTER_EMAIL',
)


def test_a_fresh_repo_commits_with_no_identity_from_outside_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    refuse_guessed_identity = tmp_path / 'gitconfig'
    refuse_guessed_identity.write_text('[user]\n\tuseConfigOnly = true\n')
    monkeypatch.setenv('GIT_CONFIG_GLOBAL', str(refuse_guessed_identity))
    monkeypatch.setenv('GIT_CONFIG_SYSTEM', str(refuse_guessed_identity))
    for name in _OUTSIDE_IDENTITY_VARS:
        monkeypatch.delenv(name, raising=False)
    root = tmp_path / 'repo'
    root.mkdir()

    repo = LandingRepo.init(root)
    sha = repo.commit('base', {'a.txt': 'a\n'})

    assert repo.git('cat-file', '-t', sha) == 'commit'
