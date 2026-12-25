"""GitCli, the schedule's narrow read-only git adapter, against a real repository."""
from __future__ import annotations

import pytest
from _merge_test_schedule_fixtures import SchedRepo

from orchestrator.merge_test_schedule.git_reads import GitCli

pytestmark = pytest.mark.medium

_MISSING = 'f' * 40


@pytest.fixture
def repo(tmp_path) -> SchedRepo:
    return SchedRepo.init(tmp_path / 'repo', {'A/tests/test_a.py': 'def test_a(): pass\n', 'README.md': 'x\n'})


@pytest.fixture
def cli(repo) -> GitCli:
    return GitCli(repo.root, 'main')


class TestResolve:
    def test_main_and_a_sha_resolve_to_the_full_sha(self, repo, cli):
        head = repo.head()
        assert cli.resolve_commit('main') == head
        assert cli.resolve_commit(head[:10]) == head

    def test_an_unknown_rev_is_none(self, cli):
        assert cli.resolve_commit('no-such-branch') is None
        assert cli.resolve_commit(_MISSING) is None

    def test_main_head(self, repo, cli):
        second = repo.commit({'README.md': 'y\n'})
        assert cli.main_head() == second


class TestHistory:
    def test_first_parent_is_newest_first_and_capped(self, repo, cli):
        first = repo.head()
        second = repo.commit({'README.md': 'y\n'})
        third = repo.commit({'README.md': 'z\n'})

        assert cli.first_parent(third, 10) == (third, second, first)
        assert cli.first_parent(third, 2) == (third, second)
        assert cli.first_parent(second, 10) == (second, first)

    def test_merge_base_of_an_off_main_commit(self, repo, cli):
        base = repo.head()
        side = repo.branch_commit({'A/tests/test_side.py': 'def test_s(): pass\n'})
        later = repo.commit({'README.md': 'y\n'})

        assert cli.main_head() == later
        assert cli.merge_base(side, later) == base

    def test_is_ancestor_along_main_and_off_it(self, repo, cli):
        base = repo.head()
        side = repo.branch_commit({'A/tests/test_side.py': 'def test_s(): pass\n'})
        later = repo.commit({'README.md': 'y\n'})

        assert cli.is_ancestor(base, later) is True
        assert cli.is_ancestor(base, side) is True
        assert cli.is_ancestor(later, later) is True
        assert cli.is_ancestor(later, base) is False
        assert cli.is_ancestor(side, later) is False


class TestTrees:
    def test_tree_entries_map_paths_to_blob_ids(self, repo, cli):
        head = repo.commit({'B/tests/test_b.py': 'def test_b(): pass\n'})

        entries = cli.tree_entries(head)

        assert entries is not None
        assert set(entries) == {'A/tests/test_a.py', 'B/tests/test_b.py', 'README.md'}
        for path, blob in entries.items():
            assert blob == repo.rev(f'{head}:{path}')

    def test_changed_paths_include_added_and_deleted(self, repo, cli):
        before = repo.head()
        after = repo.commit({'B/tests/test_b.py': 'def test_b(): pass\n', 'A/tests/test_a.py': None})

        assert cli.changed_paths(before, after) == frozenset({'B/tests/test_b.py', 'A/tests/test_a.py'})
        assert cli.changed_paths(after, after) == frozenset()

    def test_blobs_map_ids_to_bytes(self, repo, cli):
        head = repo.commit({'B/tests/test_b.py': 'def test_b():\n    assert "é"\n'})
        entries = cli.tree_entries(head)
        assert entries is not None
        ids = [entries['A/tests/test_a.py'], entries['B/tests/test_b.py']]

        assert cli.blobs(ids) == {
            ids[0]: b'def test_a(): pass\n',
            ids[1]: 'def test_b():\n    assert "é"\n'.encode(),
        }

    def test_no_ids_is_an_empty_map(self, cli):
        assert cli.blobs([]) == {}


class TestFailuresAreNone:
    def test_a_missing_object(self, repo, cli):
        head = repo.head()
        assert cli.first_parent(_MISSING, 5) is None
        assert cli.tree_entries(_MISSING) is None
        assert cli.changed_paths(head, _MISSING) is None
        assert cli.merge_base(head, _MISSING) is None
        assert cli.is_ancestor(head, _MISSING) is None
        assert cli.blobs([_MISSING]) is None

    def test_a_plain_directory_inside_a_repo_is_not_read_as_that_repo(self, repo):
        inner = repo.root / 'A' / 'tests'
        cli = GitCli(inner, 'main')
        assert cli.resolve_commit('main') is None
        assert cli.main_head() is None
        assert cli.first_parent('main', 5) is None
        assert cli.tree_entries('main') is None
        assert cli.changed_paths('main', 'main') is None
        assert cli.merge_base('main', 'main') is None
        assert cli.is_ancestor('main', 'main') is None
        assert cli.blobs([repo.rev('main:README.md')]) is None

    def test_a_fresh_directory_under_tmp_is_not_a_repo(self, tmp_path):
        plain = tmp_path / 'plain'
        plain.mkdir()
        assert GitCli(plain, 'main').main_head() is None


class TestInheritedRedirection:
    def test_an_inherited_git_dir_naming_another_repo_is_not_followed(self, repo, cli, tmp_path, monkeypatch):
        other = SchedRepo.init(tmp_path / 'other', {'README.md': 'other\n'})
        other.commit({'README.md': 'moved on\n'})
        head = repo.head()
        entries = {path: repo.rev(f'main:{path}') for path in ('A/tests/test_a.py', 'README.md')}
        assert other.head() != head
        monkeypatch.setenv('GIT_DIR', str(other.root / '.git'))
        monkeypatch.setenv('GIT_WORK_TREE', str(other.root))
        monkeypatch.setenv('GIT_INDEX_FILE', str(other.root / '.git' / 'index'))

        assert cli.main_head() == head
        assert cli.tree_entries('main') == entries
