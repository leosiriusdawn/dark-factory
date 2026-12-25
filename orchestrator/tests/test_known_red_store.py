"""The known-red book's two runs.db tables (plans/rotating-merge-test-schedule-prd.md §6.7, K9, K10)."""
from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta

import pytest
from shared.merge_evidence import Check, CheckKind

from orchestrator.merge_lane.known_red import (
    ArmSource,
    ClearReason,
    KnownRed,
    KnownRedLoadError,
    KnownRedWriteError,
)
from orchestrator.merge_lane.known_red_store import KnownRedStore
from orchestrator.merge_lane.root_control import FileCheck

NOW = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)


def _check(name: str, file: str = 'pkg/tests/test_x.py') -> FileCheck:
    relative = file.removeprefix('pkg/')
    return FileCheck(Check(CheckKind.TEST, None, f'{relative}::{name}'), file)


def _entry(check: FileCheck, **changes) -> KnownRed:
    fields = {
        'check': check,
        'collects': True,
        'episode_id': 'ep1',
        'first_red_sha': 'a' * 40,
        'last_green_sha': 'b' * 40,
        'armed_by': ArmSource.ROOT_CONTROL,
        'armed_at': NOW,
        'fix_task_id': None,
        'passed_over': 0,
        'expired_at': None,
    }
    return KnownRed(**{**fields, **changes})


@pytest.fixture
def db(tmp_path):
    return tmp_path / 'runs.db'


def test_a_fresh_store_creates_both_tables_and_loads_empty(db):
    loaded = KnownRedStore(db).load()

    assert loaded.rows == ()
    assert dict(loaded.releases) == {}
    with sqlite3.connect(db) as conn:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    assert {'main_known_red', 'main_known_red_release'} <= tables


def test_an_open_entry_round_trips_every_field(db):
    entry = _entry(
        _check('test_t'), collects=False, fix_task_id='42', passed_over=3, expired_at=NOW + timedelta(hours=24),
        armed_by=ArmSource.PROBE, last_green_sha=None,
    )
    store = KnownRedStore(db)
    written = store.insert_open(entry, search_done_at=NOW, brief_note='the brief', replacements=2)

    (row,) = KnownRedStore(db).load().rows

    assert written is not None
    assert row.entry_id == written.entry_id
    assert row.entry == entry
    assert row.entry.armed_at.tzinfo is not None
    assert (row.search_done_at, row.brief_note, row.replacements) == (NOW, 'the brief', 2)
    assert row.is_open
    assert row.entry.check.module == 'pkg'


def test_a_second_open_row_for_one_check_is_refused(db):
    store = KnownRedStore(db)
    assert store.insert_open(_entry(_check('test_t'))) is not None

    assert store.insert_open(_entry(_check('test_t'), episode_id='ep2')) is None
    assert len(store.load().rows) == 1


def test_an_update_changes_an_open_row_and_never_a_cleared_one(db):
    store = KnownRedStore(db)
    row = store.insert_open(_entry(_check('test_t')))
    assert row is not None

    assert store.update_open(row.entry_id, {'passed_over': 5, 'fix_task_id': '7'}) is True
    store.clear_open('pkg/tests/test_x.py', reason=ClearReason.OPERATOR, by='leo', note='flaky env', at=NOW)

    assert store.update_open(row.entry_id, {'passed_over': 9}) is False
    (reloaded,) = store.load().rows
    assert (reloaded.entry.passed_over, reloaded.entry.fix_task_id) == (5, '7')
    assert not reloaded.is_open


def test_an_update_of_an_unknown_column_is_refused(db):
    store = KnownRedStore(db)
    row = store.insert_open(_entry(_check('test_t')))
    assert row is not None

    with pytest.raises(ValueError, match='file'):
        store.update_open(row.entry_id, {'file': 'other.py'})


def test_the_release_count_is_persisted(db):
    store = KnownRedStore(db)

    assert store.bump_release('r1') == 1
    assert store.bump_release('r1') == 2
    assert KnownRedStore(db).bump_release('r1') == 3
    assert KnownRedStore(db).load().releases == {'r1': 3}


def test_an_operator_clear_closes_every_open_row_of_the_file(db):
    store = KnownRedStore(db)
    for name in ('test_t', 'test_u'):
        store.insert_open(_entry(_check(name)))
    store.insert_open(_entry(_check('test_v', 'pkg/tests/test_y.py'), episode_id='ep2'))

    cleared = store.clear_open('pkg/tests/test_x.py', reason=ClearReason.OPERATOR, by='leo', note='flaky env', at=NOW)

    assert {row.entry.check.test_id for row in cleared} == {'tests/test_x.py::test_t', 'tests/test_x.py::test_u'}
    by_test = {row.entry.check.test_id: row for row in KnownRedStore(db).load().rows}
    for test_id in ('tests/test_x.py::test_t', 'tests/test_x.py::test_u'):
        row = by_test[test_id]
        assert not row.is_open
        assert (row.cleared_at, row.cleared_reason, row.cleared_by, row.cleared_note) == (
            NOW, ClearReason.OPERATOR, 'leo', 'flaky env',
        )
    assert by_test['tests/test_y.py::test_v'].is_open


def test_an_operator_clear_of_one_test_leaves_the_rest_of_the_file(db):
    store = KnownRedStore(db)
    for name in ('test_t', 'test_u'):
        store.insert_open(_entry(_check(name)))

    cleared = store.clear_open(
        'pkg/tests/test_x.py', test_id='tests/test_x.py::test_t', reason=ClearReason.OPERATOR, by='leo',
        note='fixed by hand', at=NOW,
    )

    assert [row.entry.check.test_id for row in cleared] == ['tests/test_x.py::test_t']
    still_open = [row.entry.check.test_id for row in store.load().rows if row.is_open]
    assert still_open == ['tests/test_x.py::test_u']


def test_a_cleared_check_can_open_again(db):
    store = KnownRedStore(db)
    store.insert_open(_entry(_check('test_t')))
    store.clear_open('pkg/tests/test_x.py', reason=ClearReason.OPERATOR, by='leo', note='n', at=NOW)

    assert store.insert_open(_entry(_check('test_t'), episode_id='ep2')) is not None


def test_garbage_bytes_fail_the_load_naming_the_cause(db):
    db.write_bytes(b'this is not a sqlite database at all, just bytes' * 64)

    with pytest.raises(KnownRedLoadError) as err:
        KnownRedStore(db).load()
    assert str(err.value)


@pytest.mark.parametrize('write', [
    lambda store: store.insert_open(_entry(_check('test_t'))),
    lambda store: store.update_open(1, {'passed_over': 1}),
    lambda store: store.bump_release('r1'),
    lambda store: store.clear_open('pkg/tests/test_x.py', reason=ClearReason.OPERATOR, by='leo', note='n', at=NOW),
])
def test_garbage_bytes_fail_every_write_with_the_book_s_own_error(db, write):
    db.write_bytes(b'this is not a sqlite database at all, just bytes' * 64)

    with pytest.raises(KnownRedWriteError, match='DatabaseError'):
        write(KnownRedStore(db))


def test_a_clear_returns_exactly_the_rows_it_closed_with_their_clear(db):
    store = KnownRedStore(db)
    store.insert_open(_entry(_check('test_u')))
    store.insert_open(_entry(_check('test_t')))

    cleared = store.clear_open('pkg/tests/test_x.py', reason=ClearReason.OPERATOR, by='leo', note='n', at=NOW)

    assert [row.entry_id for row in cleared] == [1, 2]
    assert {(row.cleared_at, row.cleared_reason, row.cleared_by, row.cleared_note) for row in cleared} == {
        (NOW, ClearReason.OPERATOR, 'leo', 'n'),
    }
    assert store.clear_open('pkg/tests/test_x.py', reason=ClearReason.OPERATOR, by='leo', note='n', at=NOW) == ()


def test_a_windowed_load_reads_open_recent_and_kept_rows_only(db):
    store = KnownRedStore(db)
    old = NOW - timedelta(hours=48)
    store.insert_open(_entry(_check('test_open'), armed_at=old))
    store.insert_open(_entry(_check('test_old'), armed_at=old))
    store.insert_open(_entry(_check('test_kept'), armed_at=old))
    store.insert_open(_entry(_check('test_recent'), armed_at=NOW - timedelta(hours=1)))
    for name in ('test_old', 'test_kept', 'test_recent'):
        store.clear_open(
            'pkg/tests/test_x.py', test_id=f'tests/test_x.py::{name}', reason=ClearReason.OPERATOR, by='leo',
            note='n', at=NOW,
        )

    loaded = store.load(armed_since=NOW - timedelta(hours=24), keep=[3])

    assert [row.entry.check.test_id.split('::')[1] for row in loaded.rows] == ['test_open', 'test_kept', 'test_recent']
    assert len(store.load().rows) == 4


def test_a_row_of_an_unknown_source_fails_the_load_naming_it(db):
    store = KnownRedStore(db)
    store.insert_open(_entry(_check('test_t')))
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE main_known_red SET armed_by = 'GUESSWORK'")

    with pytest.raises(KnownRedLoadError, match='GUESSWORK'):
        store.load()


def test_every_member_value_is_its_name():
    for enum in (ArmSource, ClearReason):
        assert all(member.value == member.name for member in enum)


def test_the_cause_hint_round_trips_through_insert_update_and_load(db):
    store = KnownRedStore(db)
    written = store.insert_open(_entry(_check('test_t')), cause_hint='c' * 40)
    other = store.insert_open(_entry(_check('test_u')))
    assert written is not None and other is not None
    assert written.cause_hint == 'c' * 40

    assert store.update_open(other.entry_id, {'cause_hint': 'd' * 40}) is True

    rows = {row.entry.check.test_id: row for row in KnownRedStore(db).load().rows}
    assert rows['tests/test_x.py::test_t'].cause_hint == 'c' * 40
    assert rows['tests/test_x.py::test_u'].cause_hint == 'd' * 40


#: main_known_red as task 12435 created it, before the cause_hint column.
_B1_MAIN_KNOWN_RED = """
CREATE TABLE main_known_red (
    entry_id        INTEGER PRIMARY KEY,
    file            TEXT    NOT NULL,
    test_id         TEXT    NOT NULL,
    collects        INTEGER NOT NULL,
    episode_id      TEXT    NOT NULL,
    first_red_sha   TEXT    NOT NULL,
    last_green_sha  TEXT,
    armed_by        TEXT    NOT NULL,
    armed_at        TEXT    NOT NULL,
    fix_task_id     TEXT,
    passed_over     INTEGER NOT NULL DEFAULT 0,
    expired_at      TEXT,
    search_done_at  TEXT,
    brief_note      TEXT,
    cleared_at      TEXT,
    cleared_reason  TEXT,
    cleared_by      TEXT,
    cleared_note    TEXT,
    replacements    INTEGER NOT NULL DEFAULT 0
)
"""


def test_a_table_made_before_the_cause_hint_column_loads_and_takes_one(db):
    with sqlite3.connect(db) as conn:
        conn.execute(_B1_MAIN_KNOWN_RED)
        conn.execute(
            'INSERT INTO main_known_red (file, test_id, collects, episode_id, first_red_sha, armed_by, armed_at) '
            "VALUES ('pkg/tests/test_x.py', 'tests/test_x.py::test_t', 1, 'ep1', ?, 'PROBE', ?)",
            ('a' * 40, NOW.isoformat()),
        )
    conn.close()
    store = KnownRedStore(db)

    (row,) = store.load().rows

    assert row.cause_hint is None
    assert row.entry.episode_id == 'ep1'
    assert store.update_open(row.entry_id, {'cause_hint': 'c' * 40}) is True
    assert store.load().rows[0].cause_hint == 'c' * 40
