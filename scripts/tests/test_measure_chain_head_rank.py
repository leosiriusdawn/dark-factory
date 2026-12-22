"""measure_chain_head_rank: where the scheduler ranks a high, deep, long-waiting chain head against its window."""

from __future__ import annotations

import json
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import measure_chain_head_rank as rank
import pytest
from shared.task_timestamp import format_task_timestamp

pytestmark = pytest.mark.medium

REPO = Path(__file__).resolve().parents[2]
FIXTURE_DIR = REPO / 'orchestrator' / 'tests' / 'fixtures' / 'scheduler_candidates'
FIXTURE = FIXTURE_DIR / '2026-10-12.json'


@pytest.fixture(autouse=True)
def _restore_orch_config_path(monkeypatch, tmp_path):
    """load_config exports ORCH_CONFIG_PATH; monkeypatch puts it back after each test."""
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(tmp_path / 'unused.yaml'))


def _config(tmp_path: Path, window: int) -> Path:
    path = tmp_path / f'orchestrator-{window}.yaml'
    path.write_text(f'project_root: {tmp_path}\nmax_concurrent_tasks: {window}\n')
    return path


def _measure(capsys, *argv: str) -> tuple[int, dict]:
    code = rank.main(list(argv))
    return code, json.loads(capsys.readouterr().out)


def test_the_fixture_chain_head_ranks_inside_the_window(tmp_path, capsys):
    code, report = _measure(
        capsys, '--source', 'fixture', '--fixture', str(FIXTURE), '--config', str(_config(tmp_path, 36)),
    )

    assert code == 0
    assert (report['source'], report['population'], report['candidates'], report['window']) == (
        'fixture', 'all_pending', 1480, 36,
    )
    assert report['pins_and_boosts_applied'] is False
    assert report['live_unmeasurable'] is None
    head = report['chain_head']
    assert (head['id'], head['tier'], head['transitive_count']) == ('5037', 'high', 23)
    assert head['wait_hours'] >= 48
    assert 1 <= head['rank'] <= 36
    assert report['inside_window'] is True


def test_a_window_of_two_leaves_the_head_outside(tmp_path, capsys):
    code, report = _measure(
        capsys, '--source', 'fixture', '--fixture', str(FIXTURE), '--config', str(_config(tmp_path, 2)),
    )

    assert code == 1, 'the two critical candidates rank ahead of the head'
    assert report['inside_window'] is False
    assert report['window'] == 2


def test_the_default_fixture_is_the_newest_committed_dump(tmp_path, capsys):
    code, report = _measure(capsys, '--source', 'fixture', '--config', str(_config(tmp_path, 36)))

    assert code == 0
    assert Path(report['origin']).parent == FIXTURE_DIR
    assert Path(report['origin']) == sorted(FIXTURE_DIR.glob('*.json'))[-1]


# --- The live store ----------------------------------------------------------

ANCHOR = format_task_timestamp(datetime.now(UTC) - timedelta(hours=100))
H, P, X = 1, 2, 3
CRITICALS = (4, 5)
MEDIUMS = (6, 7, 8)
H_DEPENDENTS = tuple(range(101, 110))
X_DEPENDENTS = tuple(range(201, 213))


def _row(task_id: int, priority: str, status: str = 'pending', anchor: str | None = ANCHOR) -> dict:
    return {'id': task_id, 'status': status, 'priority': priority,
            'metadata': {} if anchor is None else {'pending_since': anchor}}


def _chain_rows() -> list[dict]:
    """H heads 9 waiting dependents; X heads 12 but waits on the in-progress P."""
    return [
        _row(H, 'high'), _row(P, 'medium', status='in-progress'), _row(X, 'high'),
        *(_row(tid, 'critical') for tid in CRITICALS),
        *(_row(tid, 'medium') for tid in MEDIUMS),
        *(_row(tid, 'low') for tid in H_DEPENDENTS + X_DEPENDENTS),
    ]


def _chain_dependencies() -> list[tuple[int, int]]:
    return [(X, P), *((tid, H) for tid in H_DEPENDENTS), *((tid, X) for tid in X_DEPENDENTS)]


def _store(make_tasks_db, rows: list[dict], dependencies: list[tuple[int, int]]) -> Path:
    """A tasks.db with a dependencies table, as test_dump_scheduler_candidate_fixture.py builds one."""
    db = make_tasks_db(rows)
    conn = sqlite3.connect(db)
    conn.execute(
        'CREATE TABLE dependencies (tag TEXT NOT NULL, task_id INTEGER NOT NULL, '
        'depends_on INTEGER NOT NULL, PRIMARY KEY (tag, task_id, depends_on))'
    )
    conn.executemany('INSERT INTO dependencies VALUES (?, ?, ?)', [('master', t, on) for t, on in dependencies])
    conn.commit()
    conn.close()
    return db


@pytest.fixture
def chain_store(make_tasks_db) -> Path:
    return _store(make_tasks_db, _chain_rows(), _chain_dependencies())


def test_the_live_chain_head_is_the_deepest_ready_one(chain_store, tmp_path, capsys):
    code, report = _measure(
        capsys, '--source', 'live', '--db', str(chain_store), '--config', str(_config(tmp_path, 36)),
    )

    assert code == 0
    assert (report['source'], report['population']) == ('live', 'ready_candidates')
    assert report['candidates'] == 1 + len(CRITICALS) + len(MEDIUMS), 'only the ready pending rows'
    head = report['chain_head']
    assert (head['id'], head['transitive_count'], head['rank']) == (str(H), 9, 3), (
        'X is not ready, so it is no head although its D is higher'
    )
    assert report['inside_window'] is True


def test_a_live_head_outside_the_window_exits_one(chain_store, tmp_path, capsys):
    code, report = _measure(
        capsys, '--source', 'live', '--db', str(chain_store), '--config', str(_config(tmp_path, 2)),
    )

    assert code == 1
    assert report['inside_window'] is False
