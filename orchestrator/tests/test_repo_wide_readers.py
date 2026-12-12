"""Tests for ``orchestrator.repo_wide_readers``: which committed test files walk the repo tree (task 8400)."""

from __future__ import annotations

import os
import shutil
from pathlib import Path

import pytest
from _tests_only_repo import commit_all, init_repo

from orchestrator.repo_wide_readers import REPO_WIDE_SIGNATURE, repo_wide_readers

pytestmark = pytest.mark.medium

_PLAIN_TEST = 'def test_plain():\n    assert 1 + 1 == 2\n'

#: Each family's one signature fragment, and a sample carrying that fragment and no other.
_SIGNATURE_SAMPLES: dict[str, tuple[str, str]] = {
    'path glob': ('glob(', "def test_x(root):\n    assert list(root.rglob('*.py'))\n"),
    'glob module': ('glob(', "import glob\n\n\ndef test_x():\n    assert glob.glob('*.py') is not None\n"),
    'os.walk': ('os.walk(', "import os\n\n\ndef test_x():\n    assert list(os.walk('.'))\n"),
    'iterdir': ('.iterdir(', "def test_x(root):\n    assert list(root.iterdir())\n"),
    'os.listdir': ('os.listdir(', "import os\n\n\ndef test_x():\n    assert os.listdir('.')\n"),
    'os.scandir': ('os.scandir(', "import os\n\n\ndef test_x():\n    assert list(os.scandir('.'))\n"),
    'ls-files': ('ls-files', "ARGS = ('ls-files', '-z')\n"),
    'parents index': ('.parents[', "from pathlib import Path\n\nROOT = Path(__file__).parents[1]\n"),
    'REPO_ROOT': ('REPO_ROOT', "from conftest import REPO_ROOT\n"),
    'PROJECT_ROOT': ('PROJECT_ROOT', "from conftest import PROJECT_ROOT\n"),
    'repo_root': ('repo_root', "def test_x(repo_root):\n    assert repo_root\n"),
    'project_root': ('project_root', "def test_x(project_root):\n    assert project_root\n"),
    'git argv list': ("['git'", "import subprocess\n\nsubprocess.run(['git', 'status'])\n"),
    'git argv list, double quotes': ('["git"', 'import subprocess\n\nsubprocess.run(["git", "log"])\n'),
    'git argv tuple': ("('git'", "import subprocess\n\nsubprocess.run(('git', 'log'))\n"),
    'git argv tuple, double quotes': ('("git"', 'import subprocess\n\nsubprocess.run(("git", "log"))\n'),
    'git shell string': ("'git ", "import subprocess\n\nsubprocess.run('git status', shell=True)\n"),
    'git shell string, double quotes': ('"git ', 'import subprocess\n\nsubprocess.run("git status", shell=True)\n'),
}
_WALKER = _SIGNATURE_SAMPLES['os.walk'][1]


def _repo(tmp_path: Path, files: dict[str, str]) -> Path:
    return init_repo(tmp_path / 'repo', {'tests/test_plain.py': _PLAIN_TEST, **files})


def test_the_signature_is_a_tuple_of_fixed_strings():
    assert isinstance(REPO_WIDE_SIGNATURE, tuple)
    assert REPO_WIDE_SIGNATURE
    assert all(isinstance(fragment, str) and fragment for fragment in REPO_WIDE_SIGNATURE)


def test_each_sample_carries_only_its_own_fragment_and_every_fragment_has_a_sample():
    for family, (fragment, text) in _SIGNATURE_SAMPLES.items():
        assert [carried for carried in REPO_WIDE_SIGNATURE if carried in text] == [fragment], family
    assert {fragment for fragment, _text in _SIGNATURE_SAMPLES.values()} == set(REPO_WIDE_SIGNATURE)


@pytest.mark.parametrize('family', sorted(_SIGNATURE_SAMPLES))
def test_a_test_file_carrying_a_signature_family_is_a_reader(tmp_path: Path, family: str):
    repo = _repo(tmp_path, {'tests/test_x.py': _SIGNATURE_SAMPLES[family][1]})

    assert repo_wide_readers(repo, ('tests',)) == frozenset({'tests/test_x.py'})


def test_a_test_file_without_a_signature_is_not_a_reader(tmp_path: Path):
    repo = _repo(tmp_path, {})

    assert repo_wide_readers(repo, ('tests',)) == frozenset()


def test_a_matching_file_outside_the_roots_is_not_listed(tmp_path: Path):
    repo = _repo(tmp_path, {'src/x.py': _WALKER})

    assert repo_wide_readers(repo, ('tests',)) == frozenset()


def test_the_dot_root_is_the_whole_tree(tmp_path: Path):
    repo = _repo(tmp_path, {'src/x.py': _WALKER, 'tests/test_x.py': _WALKER})

    assert repo_wide_readers(repo, ('.',)) == frozenset({'src/x.py', 'tests/test_x.py'})


def test_a_worktree_path_holding_a_space_is_read(tmp_path: Path):
    repo = init_repo(tmp_path / 'my repo', {'tests/test_x.py': _WALKER})

    assert repo_wide_readers(repo, ('tests',)) == frozenset({'tests/test_x.py'})


def test_the_answer_is_the_committed_trees(tmp_path: Path):
    repo = _repo(tmp_path, {})
    (repo / 'tests' / 'test_plain.py').write_text(_WALKER)

    assert repo_wide_readers(repo, ('tests',)) == frozenset()

    commit_all(repo)

    assert repo_wide_readers(repo, ('tests',)) == frozenset({'tests/test_plain.py'})


def test_a_directory_outside_any_repository_answers_none(tmp_path: Path):
    plain = tmp_path / 'plain'
    (plain / 'tests').mkdir(parents=True)
    (plain / 'tests' / 'test_x.py').write_text(_WALKER)

    assert repo_wide_readers(plain, ('tests',)) is None


def test_a_rev_parse_answer_of_an_unexpected_shape_answers_none(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    repo = _repo(tmp_path, {'tests/test_x.py': _WALKER})
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir()
    fake_git = bin_dir / 'git'
    fake_git.write_text('#!/bin/sh\necho one-line-only\n')
    fake_git.chmod(0o755)
    monkeypatch.setenv('PATH', str(bin_dir), prepend=os.pathsep)

    assert repo_wide_readers(repo, ('tests',)) is None


def _logging_git(tmp_path: Path, log: Path) -> Path:
    real_git = shutil.which('git')
    assert real_git is not None
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir()
    wrapper = bin_dir / 'git'
    wrapper.write_text(
        '#!/bin/sh\n'
        f'for arg in "$@"; do printf \'%s\\037\' "$arg"; done >> "{log}"\n'
        f'printf \'\\n\' >> "{log}"\n'
        f'exec "{real_git}" "$@"\n'
    )
    wrapper.chmod(0o755)
    return bin_dir


def _grep_invocations(log: Path) -> int:
    if not log.exists():
        return 0
    return sum('grep' in line.split('\x1f') for line in log.read_text().splitlines())


def test_a_tree_is_grepped_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    repo = _repo(tmp_path, {'tests/test_x.py': _WALKER})
    log = tmp_path / 'git.log'
    bin_dir = _logging_git(tmp_path, log)
    monkeypatch.setenv('PATH', str(bin_dir), prepend=os.pathsep)

    first = repo_wide_readers(repo, ('tests',))
    second = repo_wide_readers(repo, ('tests',))

    assert first == second == frozenset({'tests/test_x.py'})
    assert _grep_invocations(log) == 1

    (repo / 'tests' / 'test_plain.py').write_text(_WALKER)
    commit_all(repo)

    assert repo_wide_readers(repo, ('tests',)) == frozenset({'tests/test_x.py', 'tests/test_plain.py'})
    assert _grep_invocations(log) == 2
