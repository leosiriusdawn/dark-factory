"""scripts/known_red_end_to_end_check.py: has a real red main been armed and cleared by a passing landing?

The rows are written through the real KnownRedBook, KnownRedStore and EventStore, never by hand, so
renaming a fixed event key breaks this test (task 12435; the polling predicate of task 12445).
"""
from __future__ import annotations

import asyncio
import json
import sqlite3
from pathlib import Path

import known_red_end_to_end_check as check
import pytest
from _predicate_exit import EXIT_ERROR, EXIT_NOT_YET
from orchestrator.event_store import EventStore
from orchestrator.merge_known_red_config import MergeKnownRedConfig
from orchestrator.merge_lane.known_red import (
    ArmEvidence,
    ArmSource,
    ClearReason,
    KnownRedBook,
    unknown_ancestry,
)
from orchestrator.merge_lane.known_red_store import KnownRedStore
from orchestrator.merge_lane.root_control import FileCheck
from shared.merge_evidence import Check, CheckKind

# default_db is anchored on the repository root, so the module reads beyond its imports.
pytestmark = pytest.mark.whole_tree_guard

FIRST_RED = 'a' * 40
LANDING = 'b' * 40
T = FileCheck(Check(CheckKind.TEST, None, 'tests/test_x.py::test_t'), 'pkg/tests/test_x.py')
MISSING = 'no main_known_red cleared event with reason PASSED_AT_LANDING'


def _record(db: Path, *, clear: str | None) -> None:
    """Arm T through a real book on *db*; clear it at a landing, by an operator, or not at all."""
    async def run() -> None:
        book = await KnownRedBook.load(
            tables=KnownRedStore(db), event_store=EventStore(db, run_id='e2e'),
            settings=MergeKnownRedConfig, escalation_queue=None, filer=None, owner_status=None,
            project_root=str(db.parent), is_ancestor=unknown_ancestry,
        )
        await book.arm(
            [T], first_red_sha=FIRST_RED, source=ArmSource.ROOT_CONTROL,
            evidence=ArmEvidence(sha=FIRST_RED, failed_twice=frozenset({T})),
        )
        if clear == 'landing':
            await book.note_moved(LANDING, reported_files=frozenset({T.file}), still_failing=frozenset())
        elif clear == 'operator':
            await book.clear(T, reason=ClearReason.OPERATOR, by='leo', note='env fixed')
    asyncio.run(run())


def _verdict(capsys: pytest.CaptureFixture[str]) -> dict:
    last = capsys.readouterr().out.strip().splitlines()[-1]
    assert len(last) < 400
    return json.loads(last)


def test_a_cleared_at_landing_event_holds(tmp_path, capsys):
    db = tmp_path / 'runs.db'
    _record(db, clear='landing')
    with sqlite3.connect(db) as conn:
        (stamp,) = conn.execute(
            "SELECT timestamp FROM events WHERE event_type = 'main_known_red' ORDER BY id DESC LIMIT 1",
        ).fetchone()

    assert check.main(['--db', str(db)]) == 0

    verdict = _verdict(capsys)
    assert verdict == {
        'check': 'known_red_end_to_end', 'ok': True, 'cleared_passed_at_landing': 1, 'latest': stamp,
        'db': str(db), 'missing': None,
    }


@pytest.mark.parametrize('clear', [None, 'operator'])
def test_no_such_event_yet_is_not_yet(tmp_path, capsys, clear):
    db = tmp_path / 'runs.db'
    _record(db, clear=clear)

    assert check.main(['--db', str(db)]) == EXIT_NOT_YET

    verdict = _verdict(capsys)
    assert (verdict['ok'], verdict['cleared_passed_at_landing'], verdict['missing']) == (False, 0, MISSING)


def test_an_absent_database_is_an_error_naming_the_path(tmp_path, capsys):
    db = tmp_path / 'nowhere' / 'runs.db'

    assert check.main(['--db', str(db)]) == EXIT_ERROR

    verdict = _verdict(capsys)
    assert verdict['ok'] is False
    assert verdict['db'] == str(db)
    assert verdict['missing']


def test_a_file_that_is_not_sqlite_is_an_error(tmp_path, capsys):
    db = tmp_path / 'runs.db'
    db.write_bytes(b'not sqlite at all ' * 100)

    assert check.main(['--db', str(db)]) == EXIT_ERROR

    assert 'database' in _verdict(capsys)['missing']


def test_a_database_with_no_events_table_is_an_error(tmp_path, capsys):
    db = tmp_path / 'runs.db'
    KnownRedStore(db).load()

    assert check.main(['--db', str(db)]) == EXIT_ERROR

    assert 'events' in _verdict(capsys)['missing']


def test_a_bad_argument_is_an_error():
    with pytest.raises(SystemExit) as exited:
        check.main(['--no-such-flag'])

    assert exited.value.code == EXIT_ERROR


def test_the_database_is_opened_read_only(tmp_path, capsys):
    db = tmp_path / 'runs.db'
    _record(db, clear='landing')
    sidecars = {p.name for p in tmp_path.iterdir()}
    before = (db.read_bytes(), db.stat().st_mtime_ns)

    assert check.main(['--db', str(db)]) == 0

    assert (db.read_bytes(), db.stat().st_mtime_ns) == before
    assert {p.name for p in tmp_path.iterdir()} == sidecars
    capsys.readouterr()


def test_a_very_long_path_still_gives_a_short_last_line(tmp_path, capsys):
    deep = tmp_path.joinpath(*(['d' * 60] * 5))  # under SQLite's 512-character path limit
    deep.mkdir(parents=True)
    db = deep / 'runs.db'
    _record(db, clear='landing')

    assert check.main(['--db', str(db)]) == 0

    verdict = _verdict(capsys)
    assert verdict['ok'] is True
    assert '...' in verdict['db']


def test_the_default_database_is_the_repo_runs_db():
    assert check.default_db() == Path(check.__file__).resolve().parents[1] / 'data' / 'orchestrator' / 'runs.db'
