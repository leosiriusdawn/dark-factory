"""``orchestrator task-selector index``: the reverse-import index built at one commit (task 8396)."""
from __future__ import annotations

from pathlib import Path

import pytest
from _git_fixtures import RepoSeed, seed_repo
from click.testing import CliRunner

from orchestrator.cli import main
from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.task_selector_reach import index_dir, latest_index

pytestmark = pytest.mark.medium

_SEED = RepoSeed(
    files=(
        ('pkg/__init__.py', ''),
        ('pkg/core.py', 'X = 1\n'),
        ('tests/test_core.py', 'from pkg import core\n\n\ndef test_it():\n    assert core.X\n'),
    ),
    message='seed',
)


@pytest.fixture
def project(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'project', _SEED)


def _index(project: Path, commit: str):
    return CliRunner().invoke(main, ['task-selector', 'index', '--project-root', str(project), '--commit', commit])


class TestIndex:
    def test_the_index_of_the_named_commit_becomes_the_latest(self, project):
        head = GitCli(project).main_head()
        assert head is not None

        result = _index(project, head)

        assert result.exit_code == 0, result.output
        stored = latest_index(project)
        assert stored is not None
        assert stored.commit == head
        assert stored.reachable_tests(['pkg/core.py']) == {'tests/test_core.py'}

    def test_a_ref_is_resolved_to_the_commit_it_names(self, project):
        result = _index(project, 'main')

        assert result.exit_code == 0, result.output
        stored = latest_index(project)
        assert stored is not None
        assert stored.commit == GitCli(project).main_head()

    def test_an_unresolvable_commit_exits_non_zero_naming_it(self, project):
        result = _index(project, 'no-such-ref')

        assert result.exit_code != 0
        assert 'no-such-ref' in result.output
        assert not index_dir(project).exists()
