"""A small pytest project in a git repo whose landings are real merges, for the landing test probe's tests.

Imported by bare module name, like ``_landing_history``. The repo is seeded
through ``_git_fixtures.py::build_repo`` (the reference seeder), then every git
call runs through ``shared.testing_own_time.run_on_own_time`` under the
esc-3072-3 ceiling environment, with a throwaway identity, as
``shared.testing_landing_history.LandingRepo`` does; that class makes only empty
commits, so this one carries its own writes. ``record_landings`` writes the
runs.db events ``shared.quality_series.landings.landings`` reads.
"""

from __future__ import annotations

import contextlib
import sqlite3
import textwrap
from collections.abc import Mapping, Sequence
from pathlib import Path

from _git_fixtures import RepoSeed, build_repo
from _landing_history import create_runs_db
from _orch_helpers import assert_isolated_git_repo, git_env_with_ceiling
from shared.merge_subject import format_merge_subject
from shared.testing_landing_history import GIT_CALL_BUDGET_S, record_merge_done, record_train
from shared.testing_own_time import run_on_own_time

_IDENTITY = (
    '-c', 'user.email=t@e', '-c', 'user.name=t',
    '-c', 'commit.gpgsign=false', '-c', 'core.hooksPath=/dev/null',
)

PYPROJECT = textwrap.dedent(
    """\
    [project]
    name = "probe-target"
    version = "0"

    [tool.pytest.ini_options]
    pythonpath = ["src"]
    """
)

MOD = textwrap.dedent(
    """\
    def value():
        return 1


    def name():
        return 'pkg'
    """
)

CONFTEST = textwrap.dedent(
    """\
    import pytest


    @pytest.fixture
    def one():
        return 1
    """
)

TEST_MOD = textwrap.dedent(
    '''\
    """Tests of pkg.mod."""

    from pkg.mod import name, value


    def test_value():
        """value returns one."""
        assert value() == 1


    def test_name():
        assert name() == 'pkg'


    def test_value_with_fixture(one):
        assert value() == one
    '''
)

DEFAULT_FILES: Mapping[str, str] = {
    'pyproject.toml': PYPROJECT,
    'src/pkg/__init__.py': '',
    'src/pkg/mod.py': MOD,
    'tests/conftest.py': CONFTEST,
    'tests/test_mod.py': TEST_MOD,
}


class ProbeRepo:
    """A git repo at *root* on ``main``, seeded with ``DEFAULT_FILES`` overlaid by *files*."""

    def __init__(self, root: Path, files: Mapping[str, str] | None = None) -> None:
        seeded = {**DEFAULT_FILES, **(files or {})}
        build_repo(root, RepoSeed(files=tuple(sorted(seeded.items())), message='seed'))
        assert_isolated_git_repo(root)
        self.root = root
        self._env = git_env_with_ceiling(root)

    def git(self, *args: str) -> str:
        completed = run_on_own_time(
            ['git', *_IDENTITY, *args], cwd=self.root, env=self._env, budget=GIT_CALL_BUDGET_S,
        )
        completed.check_returncode()
        return completed.stdout.strip()

    def head(self) -> str:
        return self.git('rev-parse', 'HEAD')

    def read(self, path: str) -> str:
        return (self.root / path).read_text(encoding='utf-8')

    def _commit(self, message: str, writes: Mapping[str, str | None], renames: Mapping[str, str]) -> None:
        for old, new in renames.items():
            (self.root / new).parent.mkdir(parents=True, exist_ok=True)
            self.git('mv', old, new)
        for path, text in writes.items():
            target = self.root / path
            if text is None:
                target.unlink()
            else:
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(text, encoding='utf-8')
        self.git('add', '-A')
        self.git('commit', '--allow-empty', '--no-verify', '-m', message)

    def land(
        self, task_id: str, writes: Mapping[str, str | None], renames: Mapping[str, str] | None = None,
    ) -> str:
        """A ``--no-ff`` merge of ``task/<task_id>`` carrying *writes* (None deletes) and *renames*; returns its sha."""
        branch = f'task/{task_id}'
        self.git('checkout', '-q', '-b', branch, 'main')
        self._commit(f'work on {task_id}', writes, renames or {})
        self.git('checkout', '-q', 'main')
        self.git('merge', '--no-ff', '--no-verify', '-m', format_merge_subject(branch, 'main'), branch)
        return self.head()

    def fast_forward_land(
        self, task_id: str, writes: Mapping[str, str | None], renames: Mapping[str, str] | None = None,
    ) -> str:
        """One commit straight on ``main`` carrying *writes* and *renames*; returns its sha."""
        self._commit(f'land {task_id}', writes, renames or {})
        return self.head()


def record_landings(runs_db: Path, landings: Sequence[tuple[str, str, str]]) -> Path:
    """A runs.db at *runs_db* recording each ``(task_id, sha, at)`` as a done merge_finalized event."""
    if not runs_db.exists():
        create_runs_db(runs_db)
    with contextlib.closing(sqlite3.connect(runs_db)) as conn, conn:
        for task_id, sha, at in landings:
            record_merge_done(conn, task_id, sha, at)
    return runs_db


def record_train_landing(runs_db: Path, tip_task: str, members: Sequence[str], sha: str, at: str) -> Path:
    """A runs.db at *runs_db* recording one coalesced train landing whose *members* share *sha*."""
    if not runs_db.exists():
        create_runs_db(runs_db)
    with contextlib.closing(sqlite3.connect(runs_db)) as conn, conn:
        record_train(conn, tip_task, members, sha, at)
    return runs_db
