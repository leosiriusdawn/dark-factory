"""The stacking builders of ``_merge_test_schedule_fixtures``: ``SchedRepo.branch_commit(parent=)``,
``SchedRepo.fast_forward`` and ``stacked_tree``.

``branch_commit``'s own contract with the default parent is pinned in ``test_merge_test_schedule_fixtures.py``.
"""
from __future__ import annotations

import pytest
from _merge_test_schedule_fixtures import SchedRepo, stacked_tree
from _scene_git import git

pytestmark = pytest.mark.medium


@pytest.fixture
def repo(tmp_path) -> SchedRepo:
    return SchedRepo.init(tmp_path / 'repo', {'README.md': 'x\n'})


def test_a_chained_branch_commit_has_its_unlanded_parent_and_touches_neither_main_nor_the_index(repo):
    head = repo.head()
    first = repo.branch_commit({'A/a.py': 'a\n'})

    second = repo.branch_commit({'B/b.py': 'b\n'}, parent=first)

    assert repo.head() == head
    assert repo.rev(f'{second}^') == first
    assert git(repo.root, 'ls-tree', '-r', '--name-only', second).splitlines() == ['A/a.py', 'B/b.py', 'README.md']
    assert git(repo.root, 'status', '--porcelain') == ''
    assert git(repo.root, 'ls-files') == 'README.md'


def test_fast_forward_moves_mains_first_parent_line_through_each_chained_commit(repo):
    head = repo.head()
    first = repo.branch_commit({'A/a.py': 'a\n'})
    second = repo.branch_commit({'B/b.py': 'b\n'}, parent=first)

    landed = repo.fast_forward(second)

    assert landed == second == repo.head()
    assert git(repo.root, 'rev-list', '--first-parent', 'main').splitlines() == [second, first, head]
    assert (repo.root / 'B/b.py').read_text() == 'b\n'
    assert git(repo.root, 'status', '--porcelain') == ''


def test_stacked_tree_keeps_each_members_own_merge_commit_over_its_root():
    members = [('req-a', 'a' * 40, False), ('req-b', 'b' * 40, False), ('req-own', 't' * 40, True)]

    tree = stacked_tree('r' * 40, members)

    assert (tree.root_commit, tree.base_commit) == ('r' * 40, 'r' * 40)
    assert [(member.request_id, member.merge_commit, member.own) for member in tree.members] == members
    assert tree.verified_commit == 't' * 40
