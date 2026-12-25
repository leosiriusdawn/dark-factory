"""Which test functions a landing modified, read from git: landing_probe/landing_diff.py.

Each case lands a change on a ProbeRepo (``_landing_probe_repo``) as a real
``--no-ff`` merge and reads ``landing_test_diff(repo, first_parent, merge)``.
"""

from __future__ import annotations

import pytest
from _landing_probe_repo import TEST_MOD, ProbeRepo

from orchestrator.landing_probe.landing_diff import (
    LandingTestDiff,
    ModifiedTestFile,
    landing_test_diff,
)

pytestmark = pytest.mark.medium

_TIMEOUT_S = 30.0


def _diff(repo: ProbeRepo, sha: str) -> LandingTestDiff:
    return landing_test_diff(repo.root, f'{sha}^1', sha, timeout_s=_TIMEOUT_S)


@pytest.fixture
def repo(tmp_path) -> ProbeRepo:
    return ProbeRepo(tmp_path / 'repo')


class TestModifiedTestFunctions:
    def test_an_edited_assertion_names_its_function(self, repo):
        sha = repo.land('1', {'tests/test_mod.py': TEST_MOD.replace('assert value() == 1', 'assert value() >= 1')})
        diff = _diff(repo, sha)
        assert diff.modified_files == (
            ModifiedTestFile(old_path='tests/test_mod.py', new_path='tests/test_mod.py', functions=('test_value',)),
        )
        assert diff.modified_function_count == 1
        assert diff.support_files_changed == 0
        assert diff.unparsable_files == ()

    def test_a_docstring_only_edit_modifies_nothing(self, repo):
        sha = repo.land('2', {'tests/test_mod.py': TEST_MOD.replace('value returns one.', 'value is one.')})
        assert _diff(repo, sha).modified_files == ()

    def test_a_pure_move_within_the_file_modifies_nothing(self, repo):
        head, _, tail = TEST_MOD.partition('def test_value():')
        value_fn, sep, rest = ('def test_value():' + tail).partition('\n\n\ndef test_name():')
        moved = head + 'def test_name():' + rest + '\n\n' + value_fn + '\n'
        assert moved != TEST_MOD
        sha = repo.land('3', {'tests/test_mod.py': moved})
        assert _diff(repo, sha).modified_files == ()

    def test_a_renamed_and_edited_file_names_both_paths(self, repo):
        sha = repo.land(
            '4',
            {'tests/test_renamed.py': TEST_MOD.replace("assert name() == 'pkg'", "assert name() != ''")},
            renames={'tests/test_mod.py': 'tests/test_renamed.py'},
        )
        assert _diff(repo, sha).modified_files == (
            ModifiedTestFile(old_path='tests/test_mod.py', new_path='tests/test_renamed.py', functions=('test_name',)),
        )


class TestSupportFiles:
    def test_a_conftest_edit_is_a_support_file(self, repo):
        sha = repo.land('5', {'tests/conftest.py': 'import pytest\n\n\n@pytest.fixture\ndef one():\n    return 2\n'})
        diff = _diff(repo, sha)
        assert diff.modified_files == ()
        assert diff.support_files_changed == 1

    def test_an_added_helper_under_tests_is_a_support_file(self, repo):
        sha = repo.land('6', {'tests/helpers.py': 'X = 1\n'})
        diff = _diff(repo, sha)
        assert diff.modified_files == ()
        assert diff.support_files_changed == 1

    def test_a_deleted_support_file_counts(self, repo):
        sha = repo.land('7', {'tests/conftest.py': None})
        assert _diff(repo, sha).support_files_changed == 1

    def test_a_landing_outside_the_test_tree_is_empty(self, repo):
        sha = repo.land('8', {'src/pkg/mod.py': 'def value():\n    return 2\n\n\ndef name():\n    return "pkg"\n'})
        diff = _diff(repo, sha)
        assert diff == LandingTestDiff(modified_files=(), support_files_changed=0, unparsable_files=())
        assert diff.modified_function_count == 0


class TestUnparsableVersions:
    def test_a_merged_version_that_does_not_parse_is_listed(self, repo):
        sha = repo.land('9', {'tests/test_mod.py': TEST_MOD.replace('def test_name():', 'def test_name(:')})
        diff = _diff(repo, sha)
        assert diff.unparsable_files == ('tests/test_mod.py',)
        assert diff.modified_files == ()

    def test_a_base_version_that_does_not_parse_is_listed(self, tmp_path):
        broken = TEST_MOD.replace('def test_name():', 'def test_name(:')
        repo = ProbeRepo(tmp_path / 'repo', {'tests/test_mod.py': broken})
        sha = repo.land('10', {'tests/test_mod.py': TEST_MOD})
        diff = _diff(repo, sha)
        assert diff.unparsable_files == ('tests/test_mod.py',)
        assert diff.modified_function_count == 0
