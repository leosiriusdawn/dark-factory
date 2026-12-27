"""An agent's own pytest sessions in its worktree reach the verify outcome store.

Each test runs real pytest in a scene worktree under the env the agent spawn
path builds, ingests the record dir, and reads back only through the store's
public readers.
"""

from __future__ import annotations

import difflib
import importlib.metadata
import json
import logging
import os
import re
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
from shared.agent_pytest_recording import RECORD_DIR_ENV, without_agent_pytest_recording
from shared.project_layout import verify_outcomes_db

from orchestrator.agent_pytest_runs import (
    discard_record_dir,
    ingest_record_dir,
    open_record_dir,
    records_exist,
)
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


def test_an_opened_record_dir_holds_the_recorder_distribution_and_no_records(record_dir: Path) -> None:
    assert len(list(importlib.metadata.distributions(path=[str(record_dir)]))) == 1
    assert list(record_dir.glob('*.jsonl')) == []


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
def test_a_failed_call_then_teardown_is_one_fail_and_a_failed_setup_one_error(
    repo: Path, db: Path, record_dir: Path, env: dict[str, str],
) -> None:
    write(repo, 'tests/test_phases.py', (
        'import pytest\n\n\n'
        '@pytest.fixture\ndef breaks_in_teardown():\n    yield\n    raise RuntimeError("teardown")\n\n\n'
        '@pytest.fixture\ndef breaks_in_setup():\n    raise KeyError("setup")\n\n\n'
        'def test_call_then_teardown(breaks_in_teardown):\n    assert 1 == 2\n\n\n'
        'def test_setup(breaks_in_setup):\n    pass\n'
    ))

    assert run_pytest(repo, ['-q', 'tests/test_phases.py'], env).returncode == 1
    _ingest(record_dir, repo, db)

    assert sorted((r.node_id, r.outcome, r.exc_type) for r in _non_passing(db)) == [
        ('tests/test_phases.py::test_call_then_teardown', Outcome.FAIL, 'AssertionError'),
        ('tests/test_phases.py::test_setup', Outcome.ERROR, 'KeyError'),
    ]
    for name in ('test_call_then_teardown', 'test_setup'):
        assert [t.executions for t in _totals(db, f'tests/test_phases.py::{name}')] == [1]


@pytest.mark.large
def test_a_malformed_session_file_costs_only_itself(
    repo: Path, db: Path, record_dir: Path, env: dict[str, str], caplog: pytest.LogCaptureFixture,
) -> None:
    malformed = record_dir / f'{"0" * 32}.jsonl'
    malformed.write_text(json.dumps({'kind': 'session', 'run_key': 'r', 'toplevel': str(repo)}) + '\n')
    assert run_pytest(repo, ['-q', TOP_TEST], env).returncode == 0

    with caplog.at_level(logging.WARNING, logger='orchestrator.agent_pytest_runs'):
        _ingest(record_dir, repo, db)

    [record] = _sessions(db)
    assert record.session.args == ('-p', 'no:cacheprovider', '-q', TOP_TEST)
    assert any(str(malformed) in message for message in caplog.messages)
    assert malformed.exists()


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


_NESTED_TEST = 'inner/test_inner.py::test_df_nested_distinctive_12334'


def _write_nesting_suite(repo: Path) -> None:
    write(repo, 'inner/test_inner.py', 'def test_df_nested_distinctive_12334():\n    assert True\n')
    write(repo, 'tests/test_nest.py', (
        'import os\nimport subprocess\nimport sys\n\n\n'
        'def test_runs_a_nested_pytest():\n'
        '    repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))\n'
        "    done = subprocess.run([sys.executable, '-m', 'pytest', '-q', '-p', 'no:cacheprovider',\n"
        "                           'inner/test_inner.py'], cwd=repo, env=dict(os.environ))\n"
        '    assert done.returncode == 0\n'
    ))


@pytest.mark.large
def test_a_pytest_nested_in_a_recorded_session_is_not_recorded(
    repo: Path, db: Path, record_dir: Path, env: dict[str, str],
) -> None:
    _write_nesting_suite(repo)

    assert run_pytest(repo, ['-q', 'tests/test_nest.py'], env).returncode == 0
    _ingest(record_dir, repo, db)

    assert len(_sessions(db)) == 1
    assert _totals(db, _NESTED_TEST) == []


@pytest.mark.large
def test_a_pytest_nested_in_a_session_without_the_recorder_is_not_recorded(
    repo: Path, db: Path, record_dir: Path, env: dict[str, str],
) -> None:
    _write_nesting_suite(repo)

    args = ['-q', '-p', 'no:df_agent_pytest_recorder', 'tests/test_nest.py']
    assert run_pytest(repo, args, env).returncode == 0
    _ingest(record_dir, repo, db)

    assert _sessions(db) == []
    assert _totals(db, _NESTED_TEST) == []


@pytest.mark.large
def test_tests_see_the_environment_an_unrecorded_run_gives_them(
    tmp_path: Path, repo: Path, env: dict[str, str],
) -> None:
    seen = tmp_path / 'seen.json'
    write(repo, 'tests/test_env.py', (
        'import json\nimport os\n\n\n'
        'def test_writes_its_environment():\n'
        f'    with open({str(seen)!r}, "w") as handle:\n'
        "        json.dump({'pythonpath': os.environ.get('PYTHONPATH'),\n"
        f"                   'record_env': {RECORD_DIR_ENV!r} in os.environ}}, handle)\n"
    ))

    assert run_pytest(repo, ['-q', 'tests/test_env.py'], without_agent_pytest_recording(env)).returncode == 0
    unrecorded = json.loads(seen.read_text())
    assert run_pytest(repo, ['-q', 'tests/test_env.py'], env).returncode == 0
    assert json.loads(seen.read_text()) == unrecorded


_MIXED = (
    'import pytest\n\n\n'
    'def test_passes():\n    assert True\n\n\n'
    'def test_fails():\n    assert 1 == 2\n\n\n'
    "def test_skips():\n    pytest.skip('not here')\n"
)


def _normalised(text: str) -> str:
    return re.sub(r'in \d+\.\d+s', 'in N.NNs', text)


@pytest.mark.large
def test_exit_code_collection_and_output_are_those_of_an_unrecorded_run(
    repo: Path, env: dict[str, str],
) -> None:
    write(repo, 'tests/test_mixed.py', _MIXED)
    plain = without_agent_pytest_recording(env)

    for args in (['--collect-only', '-q', 'tests/test_mixed.py'], ['-q', '-rA', 'tests/test_mixed.py']):
        recorded, unrecorded = run_pytest(repo, args, env), run_pytest(repo, args, plain)
        assert recorded.returncode == unrecorded.returncode
        assert _normalised(recorded.stdout) == _normalised(unrecorded.stdout)
        assert _normalised(recorded.stderr) == _normalised(unrecorded.stderr)

    recorded, unrecorded = run_pytest(repo, ['tests/test_mixed.py'], env), run_pytest(repo, ['tests/test_mixed.py'], plain)
    changed = [
        line for line in difflib.ndiff(
            _normalised(unrecorded.stdout).splitlines(), _normalised(recorded.stdout).splitlines(),
        )
        if line.startswith(('- ', '+ '))
    ]
    assert len(changed) == 2, changed
    assert all(line[2:].startswith('plugins:') for line in changed), changed
    assert 'df-agent-pytest-recorder' in changed[1]


@pytest.mark.large
@pytest.mark.skipif(os.geteuid() == 0, reason='root writes through a read-only mode')
def test_a_write_failure_is_silent_to_the_agent_and_logged_for_the_orchestrator(
    repo: Path, db: Path, record_dir: Path, env: dict[str, str], caplog: pytest.LogCaptureFixture,
) -> None:
    write(repo, 'tests/test_chmod.py', (
        'import glob\nimport os\n\n\n'
        'def test_first():\n    assert True\n\n\n'
        'def test_second():\n'
        f"    for path in glob.glob(os.path.join({str(record_dir)!r}, '*.jsonl')):\n"
        '        os.chmod(path, 0o444)\n\n\n'
        'def test_third():\n    assert True\n'
    ))
    args = ['-q', 'tests/test_chmod.py']
    unrecorded = run_pytest(repo, args, without_agent_pytest_recording(env))

    recorded = run_pytest(repo, args, env)
    assert recorded.returncode == unrecorded.returncode == 0
    assert _normalised(recorded.stdout) == _normalised(unrecorded.stdout)
    assert recorded.stderr == unrecorded.stderr

    caplog.set_level(logging.WARNING, logger='orchestrator.agent_pytest_runs')
    _ingest(record_dir, repo, db)
    [record] = _sessions(db)
    assert [t.executions for t in _totals(db, 'tests/test_chmod.py::test_first')] == [1]
    warnings = [
        r.getMessage() for r in caplog.records
        if r.name == 'orchestrator.agent_pytest_runs' and r.levelno == logging.WARNING
    ]
    assert any(record.run_key in message and 'Permission denied' in message for message in warnings), warnings


@pytest.mark.large
@pytest.mark.parametrize('way', ['replaced_pythonpath', 'isolated_python'])
def test_an_agent_that_drops_the_recorder_runs_exactly_as_unrecorded(
    way: str, repo: Path, db: Path, record_dir: Path, env: dict[str, str],
) -> None:
    write(repo, 'tests/test_mixed.py', _MIXED)
    args = ['-q', 'tests/test_mixed.py']
    if way == 'replaced_pythonpath':
        dropped = run_pytest(repo, args, {**env, 'PYTHONPATH': '.'})
        unrecorded = run_pytest(repo, args, {**without_agent_pytest_recording(env), 'PYTHONPATH': '.'})
    else:
        dropped = run_pytest(repo, args, env, python_flags=('-I',))
        unrecorded = run_pytest(repo, args, without_agent_pytest_recording(env), python_flags=('-I',))

    assert dropped.returncode == unrecorded.returncode
    assert _normalised(dropped.stdout) == _normalised(unrecorded.stdout)
    _ingest(record_dir, repo, db)
    assert _sessions(db) == []


def test_a_freshly_opened_record_dir_holds_no_records(record_dir: Path) -> None:
    assert records_exist(record_dir) is False


def test_a_session_file_is_a_record(record_dir: Path) -> None:
    (record_dir / f'{"0" * 32}.jsonl').write_text('{}\n')
    assert records_exist(record_dir) is True


def test_a_write_errors_file_alone_is_a_record(record_dir: Path) -> None:
    (record_dir / 'write-errors.jsonl').write_text('{}\n')
    assert records_exist(record_dir) is True


def test_discarding_removes_the_dir_and_its_dist_info_and_tolerates_a_second_call(record_dir: Path) -> None:
    discard_record_dir(record_dir)
    assert not record_dir.exists()
    discard_record_dir(record_dir)


def test_a_record_dir_is_invisible_to_git_in_a_repo_that_does_not_ignore_task(tmp_path: Path) -> None:
    repo = tmp_path / 'plain'
    write(repo, 'README', 'x\n')
    git(repo, 'init', '-q')
    opened = open_record_dir(repo)
    assert opened is not None
    (opened / f'{"0" * 32}.jsonl').write_text('{}\n')
    assert git(repo, 'status', '--porcelain', '--untracked-files=all') == '?? README'


def test_opening_a_record_dir_in_a_missing_worktree_creates_nothing(tmp_path: Path) -> None:
    missing = tmp_path / 'removed-worktree'
    assert open_record_dir(missing) is None
    assert not missing.exists()


def test_discarding_keeps_a_dir_that_holds_more_than_its_dist_info(record_dir: Path) -> None:
    (record_dir / 'unexpected').write_text('')
    discard_record_dir(record_dir)
    assert (record_dir / 'unexpected').exists()
