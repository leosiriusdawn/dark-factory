"""``orchestrator task-selector``: the reverse-import index built at one commit, and the resume after a demotion (task 8396)."""
from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _git_fixtures import RepoSeed, seed_repo
from click.testing import CliRunner
from shared.project_layout import runs_db

from orchestrator.cli import main
from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.task_selector_governor import DemotionStore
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


def _reaches_this_process(which: int, who: int) -> bool:
    """Whether ``os.setpriority(which, who, ...)`` would change this process's priority; ``who == 0`` names the caller."""
    this_process = {os.PRIO_PROCESS: os.getpid(), os.PRIO_PGRP: os.getpgrp(), os.PRIO_USER: os.getuid()}
    return who in (0, this_process.get(which))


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

    def test_building_an_index_never_renices_the_process_that_invokes_it(self, project, monkeypatch):
        nice_increments: list[int] = []
        priorities_set_on_this_process: list[int] = []

        def nice_at_zero(increment: int) -> int:
            nice_increments.append(increment)
            return 0

        def record_setpriority(which: int, who: int, priority: int) -> None:
            if _reaches_this_process(which, who):
                priorities_set_on_this_process.append(priority)

        monkeypatch.setattr(os, 'nice', nice_at_zero)
        monkeypatch.setattr(os, 'setpriority', record_setpriority)
        head = GitCli(project).main_head()
        assert head is not None

        result = _index(project, head)

        assert result.exit_code == 0, result.output
        assert [increment for increment in nice_increments if increment != 0] == []
        assert priorities_set_on_this_process == []


_RESUME_AFTER_DAYS = 3


@pytest.fixture
def demoted_project(tmp_path: Path) -> Path:
    """A project whose config sets resume_after_days and whose runs.db can hold a demotion."""
    root = tmp_path / 'demoted'
    runs_db(root).parent.mkdir(parents=True)
    (root / 'dark-factory-orchestrator.yaml').write_text(
        f'project_root: {root}\n'
        f'task_test_selector:\n  governor:\n    resume_after_days: {_RESUME_AFTER_DAYS}\n',
    )
    return root


def _resume(project: Path):
    return CliRunner().invoke(main, ['task-selector', 'resume', '--project-root', str(project)])


class TestResume:
    def test_an_old_demotion_is_cleared(self, demoted_project):
        store = DemotionStore(runs_db(demoted_project))
        store.demote('escapes', {}, datetime.now(UTC) - timedelta(days=_RESUME_AFTER_DAYS + 1))

        result = _resume(demoted_project)

        assert result.exit_code == 0, result.output
        assert store.active() is None

    def test_a_young_demotion_is_refused_naming_the_earliest_resume(self, demoted_project):
        store = DemotionStore(runs_db(demoted_project))
        demoted_at = datetime.now(UTC) - timedelta(days=1)
        store.demote('escapes', {}, demoted_at)

        result = _resume(demoted_project)

        assert result.exit_code != 0
        assert (demoted_at + timedelta(days=_RESUME_AFTER_DAYS)).isoformat() in result.output
        assert store.active() is not None
