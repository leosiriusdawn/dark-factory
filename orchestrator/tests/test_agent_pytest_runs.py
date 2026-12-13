"""An agent's own pytest sessions in its worktree reach the verify outcome store.

Each test runs real pytest in a scene worktree under the env the agent spawn
path builds, ingests the record dir, and reads back only through the store's
public readers.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _agent_pytest_scene import (
    SUB_TEST,
    TOP_TEST,
    agent_spawn_env,
    commit_all,
    git,
    make_worktree_repo,
    run_pytest,
    write,
)
from shared.project_layout import verify_outcomes_db

from orchestrator.agent_pytest_runs import ingest_record_dir, open_record_dir
from orchestrator.verify_outcome_store import (
    NodeTotals,
    NonPassingExecution,
    Outcome,
    Stage,
    WorktreeSessionRecord,
    node_totals,
    non_passing,
    worktree_sessions,
)

pytestmark = pytest.mark.medium

_SINCE = datetime(2000, 1, 1, tzinfo=UTC)
_FAILING_TEST = '\n\ndef test_dirty_fails():\n    assert 1 == 2\n'


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    return make_worktree_repo(tmp_path)


@pytest.fixture
def db(tmp_path: Path) -> Path:
    return verify_outcomes_db(tmp_path / 'project')


@pytest.fixture
def record_dir(repo: Path) -> Path:
    opened = open_record_dir(repo)
    assert opened is not None
    return opened


@pytest.fixture
def env(record_dir: Path, repo: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
    return agent_spawn_env(record_dir, monkeypatch, repo)


def _ingest(record_dir: Path, repo: Path, db: Path) -> None:
    ingest_record_dir(
        record_dir, worktree=repo, task_id='42', agent_session_id='sess-1',
        agent_role='implementer', db_path=db,
    )


def _sessions(db: Path) -> list[WorktreeSessionRecord]:
    sessions = worktree_sessions(db, since=_SINCE, until=datetime.now(UTC) + timedelta(days=1))
    assert sessions is not None
    return sessions


def _totals(db: Path, node_id: str) -> list[NodeTotals]:
    today = datetime.now(UTC).date()
    totals = node_totals(db, node_id, since=today - timedelta(days=1), until=today + timedelta(days=1))
    assert totals is not None
    return totals


def _non_passing(db: Path) -> list[NonPassingExecution]:
    rows = non_passing(db, since=_SINCE, until=datetime.now(UTC) + timedelta(days=1))
    assert rows is not None
    return rows


@pytest.mark.large
def test_a_dirty_failing_test_is_recorded_with_the_commit_and_dirty_files(
    repo: Path, db: Path, record_dir: Path, env: dict[str, str],
) -> None:
    with (repo / TOP_TEST).open('a') as handle:
        handle.write(_FAILING_TEST)
    args = ['-q', TOP_TEST]

    assert run_pytest(repo, args, env).returncode == 1
    _ingest(record_dir, repo, db)

    [record] = _sessions(db)
    assert record.task_id == '42'
    assert record.sha == git(repo, 'rev-parse', 'HEAD')
    session = record.session
    assert session.dirty_files == (TOP_TEST,)
    assert session.args == ('-p', 'no:cacheprovider', *args)
    assert (session.agent_role, session.agent_session_id, session.exit_status) == ('implementer', 'sess-1', 1)
    assert (session.invocation_dir, session.rootdir) == ('.', '.')

    [failure] = _non_passing(db)
    assert failure.node_id == f'{TOP_TEST}::test_dirty_fails'
    assert (failure.outcome, failure.stage, failure.exc_type) == (Outcome.FAIL, Stage.WORKTREE, 'AssertionError')
    assert failure.message is not None and '1 == 2' in failure.message
    assert [(t.stage, t.leg, t.executions) for t in _totals(db, f'{TOP_TEST}::test_one')] == [
        (Stage.WORKTREE, '__global__', 1)
    ]
    assert not record_dir.exists()


@pytest.mark.large
def test_a_run_from_a_subdirectory_records_repo_relative_ids_under_its_rootdir_leg(
    repo: Path, db: Path, record_dir: Path, env: dict[str, str],
) -> None:
    assert run_pytest(repo, ['-q'], env, cwd=repo / 'sub' / 'tests').returncode == 0
    _ingest(record_dir, repo, db)

    [record] = _sessions(db)
    assert (record.session.invocation_dir, record.session.rootdir) == ('sub/tests', 'sub')
    assert record.session.dirty_files == ()
    assert [(t.leg, t.executions) for t in _totals(db, f'{SUB_TEST}::test_sub_one')] == [('sub', 1)]


@pytest.mark.large
def test_an_xdist_run_records_each_test_once_under_serial_node_ids(
    repo: Path, db: Path, record_dir: Path, env: dict[str, str],
) -> None:
    names = [f'test_{n}' for n in ('a', 'b', 'c', 'd')]
    write(repo, 'tests/test_four.py', ''.join(f'def {name}():\n    assert True\n\n\n' for name in names))
    commit_all(repo, 'four')

    assert run_pytest(repo, ['-q', '-n', '2', 'tests/test_four.py'], env).returncode == 0
    _ingest(record_dir, repo, db)

    assert len(_sessions(db)) == 1
    for name in names:
        assert [t.executions for t in _totals(db, f'tests/test_four.py::{name}')] == [1]


@pytest.mark.large
def test_a_killed_session_keeps_what_ran_before_the_kill(
    repo: Path, db: Path, record_dir: Path, env: dict[str, str],
) -> None:
    write(repo, 'tests/test_kill.py', (
        'import os\nimport signal\n\n\n'
        'def test_a():\n    assert True\n\n\n'
        'def test_b():\n    assert 1 == 2\n\n\n'
        'def test_c():\n    os.kill(os.getpid(), signal.SIGKILL)\n'
    ))

    assert run_pytest(repo, ['-q', '-p', 'no:randomly', 'tests/test_kill.py'], env).returncode < 0
    _ingest(record_dir, repo, db)

    [record] = _sessions(db)
    assert record.session.exit_status is None
    assert [(t.executions, t.failures) for t in _totals(db, 'tests/test_kill.py::test_a')] == [(1, 0)]
    assert [(r.node_id, r.outcome) for r in _non_passing(db)] == [('tests/test_kill.py::test_b', Outcome.FAIL)]


@pytest.mark.large
def test_a_collection_error_is_an_error_of_the_files_node_id(
    repo: Path, db: Path, record_dir: Path, env: dict[str, str],
) -> None:
    write(repo, 'tests/test_broken.py', 'import df_no_such_module_12334\n')

    assert run_pytest(repo, ['-q', 'tests/test_broken.py'], env).returncode == 2
    _ingest(record_dir, repo, db)

    assert [(r.node_id, r.outcome, r.exc_type) for r in _non_passing(db)] == [
        ('tests/test_broken.py', Outcome.ERROR, 'ModuleNotFoundError')
    ]


@pytest.mark.large
def test_a_session_in_another_repo_is_not_ingested(
    tmp_path: Path, repo: Path, db: Path, record_dir: Path, env: dict[str, str],
) -> None:
    other = make_worktree_repo(tmp_path / 'elsewhere')

    assert run_pytest(other, ['-q'], env).returncode == 0
    assert run_pytest(repo, ['-q', TOP_TEST], env).returncode == 0
    _ingest(record_dir, repo, db)

    [record] = _sessions(db)
    assert record.session.args == ('-p', 'no:cacheprovider', '-q', TOP_TEST)
    assert _totals(db, f'{SUB_TEST}::test_sub_one') == []
