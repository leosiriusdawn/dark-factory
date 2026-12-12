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

_SIGNATURE_SAMPLES = {
    'path glob': "def test_x(root):\n    assert list(root.rglob('*.py'))\n",
    'glob module': "import glob\n\n\ndef test_x():\n    assert glob.glob('*.py') is not None\n",
    'os.walk': "import os\n\n\ndef test_x():\n    assert list(os.walk('.'))\n",
    'iterdir': "def test_x(root):\n    assert list(root.iterdir())\n",
    'os.listdir': "import os\n\n\ndef test_x():\n    assert os.listdir('.')\n",
    'os.scandir': "import os\n\n\ndef test_x():\n    assert list(os.scandir('.'))\n",
    'ls-files': "CMD = 'git ls-files'\n",
    'parents index': "from pathlib import Path\n\nROOT = Path(__file__).parents[1]\n",
    'REPO_ROOT': "from conftest import REPO_ROOT\n",
    'PROJECT_ROOT': "from conftest import PROJECT_ROOT\n",
    'repo_root': "def test_x(repo_root):\n    assert repo_root\n",
    'project_root': "def test_x(project_root):\n    assert project_root\n",
    'git argv list': "import subprocess\n\nsubprocess.run(['git', 'status'])\n",
    'git argv tuple': 'import subprocess\n\nsubprocess.run(("git", "log"))\n',
    'git shell string': 'import subprocess\n\nsubprocess.run("git status", shell=True)\n',
}


def _repo(tmp_path: Path, files: dict[str, str]) -> Path:
    return init_repo(tmp_path / 'repo', {'tests/test_plain.py': _PLAIN_TEST, **files})


def test_the_signature_is_a_tuple_of_fixed_strings():
    assert isinstance(REPO_WIDE_SIGNATURE, tuple)
    assert REPO_WIDE_SIGNATURE
    assert all(isinstance(fragment, str) and fragment for fragment in REPO_WIDE_SIGNATURE)


@pytest.mark.parametrize('family', sorted(_SIGNATURE_SAMPLES))
def test_a_test_file_carrying_a_signature_family_is_a_reader(tmp_path: Path, family: str):
    repo = _repo(tmp_path, {'tests/test_x.py': _SIGNATURE_SAMPLES[family]})

    assert repo_wide_readers(repo, ('tests',)) == frozenset({'tests/test_x.py'})


def test_a_test_file_without_a_signature_is_not_a_reader(tmp_path: Path):
    repo = _repo(tmp_path, {})

    assert repo_wide_readers(repo, ('tests',)) == frozenset()


def test_a_matching_file_outside_the_roots_is_not_listed(tmp_path: Path):
    repo = _repo(tmp_path, {'src/x.py': _SIGNATURE_SAMPLES['os.walk']})

    assert repo_wide_readers(repo, ('tests',)) == frozenset()


def test_the_answer_is_the_committed_trees(tmp_path: Path):
    repo = _repo(tmp_path, {})
    (repo / 'tests' / 'test_plain.py').write_text(_SIGNATURE_SAMPLES['os.walk'])

    assert repo_wide_readers(repo, ('tests',)) == frozenset()

    commit_all(repo)

    assert repo_wide_readers(repo, ('tests',)) == frozenset({'tests/test_plain.py'})


def test_a_directory_outside_any_repository_answers_none(tmp_path: Path):
    plain = tmp_path / 'plain'
    (plain / 'tests').mkdir(parents=True)
    (plain / 'tests' / 'test_x.py').write_text(_SIGNATURE_SAMPLES['os.walk'])

    assert repo_wide_readers(plain, ('tests',)) is None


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
    repo = _repo(tmp_path, {'tests/test_x.py': _SIGNATURE_SAMPLES['os.walk']})
    log = tmp_path / 'git.log'
    bin_dir = _logging_git(tmp_path, log)
    monkeypatch.setenv('PATH', str(bin_dir), prepend=os.pathsep)

    first = repo_wide_readers(repo, ('tests',))
    second = repo_wide_readers(repo, ('tests',))

    assert first == second == frozenset({'tests/test_x.py'})
    assert _grep_invocations(log) == 1

    (repo / 'tests' / 'test_plain.py').write_text(_SIGNATURE_SAMPLES['os.walk'])
    commit_all(repo)

    assert repo_wide_readers(repo, ('tests',)) == frozenset({'tests/test_x.py', 'tests/test_plain.py'})
    assert _grep_invocations(log) == 2
