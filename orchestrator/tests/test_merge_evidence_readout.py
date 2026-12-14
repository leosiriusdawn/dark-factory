"""scripts/merge_evidence_readout.py over events dbs written by the merge lane's own producers.

The readout is loaded by path and driven through ``main``; every figure it
prints is checked against the rows the scene wrote.
"""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _scripts_loader import load_script

from orchestrator.event_store import EventStore, EventType

readout = load_script('merge_evidence_readout.py', '_merge_evidence_readout_under_test')

pytestmark = [pytest.mark.medium]

NO_ROWS_KIND_BY_SECTION = {
    'verifies per landing by day': 'merge_observation',
    'batch sizes': 'merge_observation',
    'red batches': 'red merge_observation',
    'seconds per scanned tree': 'merge_scan',
    'scan queue waits': 'merge_scan',
    'time in scan': 'scan_begun',
    'scans that settled nothing': 'merge_scan',
    'absent on root, present on base': 'merge_scan',
    'rates': 'rule_plan',
    'predicted pass against verdict': 'rule_plan',
    'culprits returned unchanged and passed': 'merge_scan',
    'cleared members later named culprit': 'cleared',
    'verify time torn down behind a red batch, by batch size': 'merge_verify_cancelled',
    'builds cut short': 'chain_build',
    'queue depth by day': 'merge_heartbeat',
    'queue wait by day': 'merge_finalized',
}

SECTION_PREFIX = '-- '
SKIPPED_PREFIX = 'rows skipped, undecodable: '


def sections(out: str) -> dict[str, list[str]]:
    """Each ``-- <title>`` section of the report, in order, with the lines under it."""
    found: dict[str, list[str]] = {}
    current: list[str] | None = None
    for line in out.splitlines():
        if line.startswith(SECTION_PREFIX):
            current = found.setdefault(line.removeprefix(SECTION_PREFIX), [])
        elif current is not None:
            current.append(line)
    return found


def header(out: str) -> list[str]:
    """The report's lines above its first section."""
    lines = out.splitlines()
    first = next(i for i, line in enumerate(lines) if line.startswith(SECTION_PREFIX))
    return lines[:first]


def no_rows_line(kind: str) -> str:
    return f'  no {kind} rows yet'


def run_readout(db: Path, capsys: pytest.CaptureFixture[str], *extra: str, now: datetime | None = None) -> str:
    code = readout.main(['--db', str(db), '--window', '7d', *extra], now=now or datetime.now(UTC))
    captured = capsys.readouterr()
    assert code == 0, captured.err
    return captured.out


def empty_events_db(tmp_path: Path) -> Path:
    path = tmp_path / 'events.db'
    EventStore(path, run_id='empty')
    return path


def ro_count(db: Path) -> int:
    with sqlite3.connect(f'file:{db}?mode=ro', uri=True) as conn:
        return conn.execute('SELECT count(*) FROM events').fetchone()[0]


class TestNoRows:
    def test_every_section_prints_its_no_rows_line_and_no_figure(self, tmp_path, capsys):
        out = run_readout(empty_events_db(tmp_path), capsys)

        assert list(sections(out)) == list(NO_ROWS_KIND_BY_SECTION)
        assert sections(out) == {
            title: [no_rows_line(kind)] for title, kind in NO_ROWS_KIND_BY_SECTION.items()
        }

    def test_the_header_names_the_window_and_the_db(self, tmp_path, capsys):
        db = empty_events_db(tmp_path)
        now = datetime(2026, 12, 14, 12, 0, tzinfo=UTC)

        lines = header(run_readout(db, capsys, now=now))

        assert lines[0] == (
            f'merge evidence readout: window {(now - timedelta(days=7)).isoformat()} .. {now.isoformat()}, '
            f'runs.db {db.resolve()}'
        )
        assert f'{SKIPPED_PREFIX}none' in lines


class TestRim:
    def test_a_missing_db_exits_2_naming_it_and_is_not_created(self, tmp_path, capsys):
        absent = tmp_path / 'absent.db'

        code = readout.main(['--db', str(absent), '--window', '7d'], now=datetime.now(UTC))

        assert code == 2
        assert str(absent.resolve()) in capsys.readouterr().err
        assert not absent.exists()

    @pytest.mark.parametrize('window', ['7x', '0d', '2026-12-14..2026-12-01'])
    def test_a_malformed_window_exits_2(self, tmp_path, capsys, window):
        code = readout.main(['--db', str(empty_events_db(tmp_path)), '--window', window], now=datetime.now(UTC))

        assert code == 2
        assert window in capsys.readouterr().err

    def test_a_run_leaves_the_db_as_it_was(self, tmp_path, capsys):
        db = empty_events_db(tmp_path)
        EventStore(db, run_id='rim').emit(EventType.merge_heartbeat, data={'depth': 2})
        before = db.read_bytes()

        run_readout(db, capsys)

        assert db.read_bytes() == before
        assert ro_count(db) == 1

    def test_an_undecodable_row_is_counted_per_type_and_the_other_sections_still_print(self, tmp_path, capsys):
        """The malformed rows are the decoders' input, not a seeded figure.

        No lane producer writes a row its decoder rejects, so each one is
        written with the store's emit: a merge_observation with no facts and a
        merge_verify_cancelled with an unknown cause.
        """
        db = empty_events_db(tmp_path)
        store = EventStore(db, run_id='rim')
        store.emit(EventType.merge_observation, task_id='t1', data={'observation_id': 'obs-1'})
        store.emit(EventType.merge_verify_cancelled, task_id='t1', data={'cause': 'no_such_cause'})
        store.emit(EventType.merge_verify_cancelled, task_id='t1', data={'cause': 'no_such_cause'})

        out = run_readout(db, capsys)

        assert f'{SKIPPED_PREFIX}merge_observation 1, merge_verify_cancelled 2' in header(out)
        assert sections(out) == {
            title: [no_rows_line(kind)] for title, kind in NO_ROWS_KIND_BY_SECTION.items()
        }
