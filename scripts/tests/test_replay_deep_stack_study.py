"""replay_deep_stack_study indexes exactly the landing merges the merge writer emits."""
from __future__ import annotations

import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from replay_deep_stack_study import load_spans, merge_commit_index
from shared.run_events import EventType
from shared.runs_read.fixture import write_runs_db_fixture

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ['git', '-C', str(repo), *args], check=True, capture_output=True, text=True
    ).stdout.strip()


def _repo(tmp_path: Path) -> Path:
    repo = tmp_path / 'repo'
    subprocess.run(['git', 'init', '-q', '-b', 'main', str(repo)], check=True, capture_output=True)
    _git(repo, 'config', 'user.email', 'replay-study@example.com')
    _git(repo, 'config', 'user.name', 'Replay Study Test')
    _git(repo, 'config', 'commit.gpgsign', 'false')
    _git(repo, 'commit', '-q', '--allow-empty', '--no-verify', '-m', 'seed')
    return repo


def _merge(repo: Path, branch: str, subject: str) -> str:
    _git(repo, 'checkout', '-q', '-B', branch, 'main')
    _git(repo, 'commit', '-q', '--allow-empty', '--no-verify', '-m', f'work on {branch}')
    _git(repo, 'checkout', '-q', 'main')
    _git(repo, 'merge', '-q', '--no-ff', '--no-verify', '-m', subject, branch)
    return _git(repo, 'rev-parse', 'HEAD')


def _commit(repo: Path, *messages: str) -> None:
    flags = [part for message in messages for part in ('-m', message)]
    _git(repo, 'commit', '-q', '--allow-empty', '--no-verify', *flags)


def test_merge_commit_index_holds_only_whole_landing_subjects_oldest_first(tmp_path):
    repo = _repo(tmp_path)
    first_landing = _merge(repo, 'task/5', 'Merge task/5 into main')
    _merge(repo, 'task/5', 'Merge task/5 into main')
    _merge(repo, 'task/7', 'Merge task/7 into main (retry)')
    _commit(repo, 'Revert "Merge task/9 into main"')
    _commit(repo, 'Land eleven', 'Merge task/11 into main')

    assert merge_commit_index(repo) == {'5': first_landing}


_NOW = datetime.now(UTC)


def _row(event_type: EventType, task_id: str | None, hours_ago: float) -> dict[str, object]:
    return {
        'event_type': event_type, 'task_id': task_id,
        'timestamp': (_NOW - timedelta(hours=hours_ago)).isoformat(), 'data': {},
    }


def _queued(task_id: str | None, hours_ago: float) -> dict[str, object]:
    return _row(EventType.merge_queued, task_id, hours_ago)


def _finalized(task_id: str | None, hours_ago: float) -> dict[str, object]:
    return _row(EventType.merge_finalized, task_id, hours_ago)


def _at(hours_ago: float) -> datetime:
    return _NOW - timedelta(hours=hours_ago)


def test_each_queue_pairs_with_its_tasks_next_finalisation_and_spans_sort_by_start(tmp_path):
    """Pairing follows id order; the cutoff applies to a span's start; task-less rows are not spans."""
    db = write_runs_db_fixture(tmp_path / 'runs.db', events=[
        _queued('1', 10), _finalized('1', 9),
        _queued('2', 8), _queued('2', 7), _finalized('2', 6),
        _queued('3', 24 * 3), _finalized('3', 5),
        _queued(None, 4), _finalized(None, 3),
        _queued('1', 12), _finalized('1', 2),
    ])

    spans = load_spans(db, since_days=1)

    assert spans == [('1', _at(12), _at(2)), ('1', _at(10), _at(9)), ('2', _at(8), _at(6))]


def test_a_missing_snapshot_is_refused_by_path_and_not_created(tmp_path):
    missing = tmp_path / 'absent.db'

    with pytest.raises(SystemExit) as refused:
        load_spans(missing, since_days=1)

    assert str(missing) in str(refused.value)
    assert not missing.exists()
