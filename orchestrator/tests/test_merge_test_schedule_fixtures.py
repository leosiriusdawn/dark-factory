"""The merge test schedule's real-git scene builder, ``_merge_test_schedule_fixtures.SchedRepo``."""
from __future__ import annotations

import pytest
from _merge_test_schedule_fixtures import SchedRepo
from _scene_git import git

pytestmark = pytest.mark.medium


def test_a_branch_commit_touches_neither_main_nor_the_working_tree_nor_the_index(tmp_path):
    repo = SchedRepo.init(tmp_path / 'repo', {'README.md': 'x\n', 'A/tests/test_a.py': 'def test_a(): pass\n'})
    head = repo.head()
    (repo.root / 'dark-factory-orchestrator.yaml').write_text('project_root: .\n')

    side = repo.branch_commit({'A/tests/test_a.py': 'def test_a(): assert 1\n', 'B/tests/test_b.py': 'b\n'})

    assert repo.head() == head
    assert repo.rev(f'{side}^') == head
    assert git(repo.root, 'ls-tree', '-r', '--name-only', side).splitlines() == [
        'A/tests/test_a.py', 'B/tests/test_b.py', 'README.md',
    ]
    assert git(repo.root, 'show', f'{side}:A/tests/test_a.py') == 'def test_a(): assert 1'
    assert (repo.root / 'A/tests/test_a.py').read_text() == 'def test_a(): pass\n'
    assert not (repo.root / 'B').exists()
    assert git(repo.root, 'status', '--porcelain') == '?? dark-factory-orchestrator.yaml'
