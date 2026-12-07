"""strict_event_reads: event-store reads that raise instead of reading as empty (task 3820)."""

from __future__ import annotations

import dataclasses
import re
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path

import pytest

from orchestrator.event_store import EventStore, EventType
from orchestrator.strict_event_reads import (
    EventReadError,
    TaskEvent,
    latest_task_event,
    task_event_reader,
    task_ids_with_event,
)

GATE = EventType.zero_progress_requeue


@pytest.fixture
def db(tmp_path: Path) -> Path:
    return tmp_path / 'runs.db'


def test_each_task_id_from_every_run_is_read_once(db):
    EventStore(db, run_id='earlier-run').emit(GATE, task_id='10', data={})
    current = EventStore(db, run_id='this-run')
    current.emit(GATE, task_id='10', data={})
    current.emit(GATE, task_id='11', data={})
    current.emit(GATE, data={})
    current.emit(EventType.zero_progress_requeue_recovered, task_id='12', data={})

    assert task_ids_with_event(db, GATE) == frozenset({'10', '11'})


def test_a_store_without_matching_rows_reads_as_empty(db):
    EventStore(db, run_id='this-run').emit(EventType.zero_progress_requeue_recovered, task_id='12', data={})

    assert task_ids_with_event(db, GATE) == frozenset()


@pytest.mark.parametrize('spelling', [Path, str])
def test_a_missing_store_raises_naming_it_and_is_not_created(db, spelling):
    with pytest.raises(EventReadError, match=re.escape(str(db))):
        task_ids_with_event(spelling(db), GATE)

    assert list(db.parent.iterdir()) == []


def test_a_corrupt_store_raises(db):
    EventStore(db, run_id='this-run')
    db.write_bytes(b'not a database ' * 64)

    with pytest.raises(EventReadError, match='not a database'):
        task_ids_with_event(db, GATE)


def test_a_store_without_the_events_table_raises(db):
    sqlite3.connect(db).close()

    with pytest.raises(EventReadError, match='no such table'):
        task_ids_with_event(db, GATE)


class TestLatestTaskEvent:
    def test_the_newest_row_of_that_run_and_task_is_read(self, db):
        EventStore(db, run_id='earlier-run').emit(EventType.task_started, task_id='10', data={})
        current = EventStore(db, run_id='this-run')
        before = datetime.now(UTC)
        current.emit(EventType.phase_enter, task_id='10', phase='plan', data={})
        current.emit(EventType.invocation_end, task_id='10', phase='plan', role='architect', data={})
        after = datetime.now(UTC)
        current.emit(EventType.phase_enter, task_id='11', phase='execute', data={})
        EventStore(db, run_id='later-run').emit(EventType.task_started, task_id='10', data={})

        event = latest_task_event(db, 'this-run', '10')

        assert event is not None
        assert (event.event_type, event.phase, event.role) == ('invocation_end', 'plan', 'architect')
        assert event.timestamp.tzinfo is not None
        assert before <= event.timestamp <= after

    def test_the_event_is_frozen(self, db):
        EventStore(db, run_id='this-run').emit(EventType.phase_enter, task_id='10', phase='plan', data={})

        event = latest_task_event(db, 'this-run', '10')

        assert isinstance(event, TaskEvent)
        pytest.raises(dataclasses.FrozenInstanceError, setattr, event, 'phase', 'execute')

    def test_only_reads_the_newest_row_of_that_type(self, db):
        current = EventStore(db, run_id='this-run')
        current.emit(EventType.phase_enter, task_id='10', phase='plan', data={})
        current.emit(EventType.phase_enter, task_id='10', phase='execute', data={})
        current.emit(EventType.invocation_end, task_id='10', phase='execute', role='implementer', data={})

        event = latest_task_event(db, 'this-run', '10', only=EventType.phase_enter)

        assert event is not None
        assert (event.event_type, event.phase, event.role) == ('phase_enter', 'execute', None)

    def test_excluded_types_are_skipped(self, db):
        current = EventStore(db, run_id='this-run')
        current.emit(EventType.phase_enter, task_id='10', phase='review', data={})
        current.emit(EventType.invocation_end, task_id='10', phase='review', role='reviewer', data={})

        event = latest_task_event(db, 'this-run', '10', exclude={EventType.invocation_end})

        assert event is not None
        assert (event.event_type, event.phase) == ('phase_enter', 'review')

    def test_a_task_without_a_row_in_that_run_reads_as_none(self, db):
        EventStore(db, run_id='earlier-run').emit(EventType.phase_enter, task_id='10', phase='plan', data={})
        EventStore(db, run_id='this-run').emit(EventType.phase_enter, task_id='11', phase='plan', data={})

        assert latest_task_event(db, 'this-run', '10') is None

    @pytest.mark.parametrize('spelling', [Path, str])
    def test_a_missing_store_raises_naming_it_and_is_not_created(self, db, spelling):
        with pytest.raises(EventReadError, match=re.escape(str(db))):
            latest_task_event(spelling(db), 'this-run', '10')

        assert list(db.parent.iterdir()) == []

    def test_a_corrupt_store_raises(self, db):
        EventStore(db, run_id='this-run')
        db.write_bytes(b'not a database ' * 64)

        with pytest.raises(EventReadError, match='not a database'):
            latest_task_event(db, 'this-run', '10')

    def test_an_unparseable_timestamp_raises_naming_the_task(self, db):
        EventStore(db, run_id='this-run').emit(EventType.phase_enter, task_id='10', phase='plan', data={})
        with closing(sqlite3.connect(db)) as conn:
            conn.execute("UPDATE events SET timestamp = 'yesterday-ish'")
            conn.commit()

        with pytest.raises(EventReadError, match="task '10'"):
            latest_task_event(db, 'this-run', '10')


class TestTaskEventReader:
    def test_every_read_of_one_reader_answers_from_one_snapshot(self, db):
        store = EventStore(db, run_id='this-run')
        store.emit(EventType.phase_enter, task_id='10', phase='plan', data={})

        with task_event_reader(db) as reader:
            first = reader.latest_task_event('this-run', '10')
            store.emit(EventType.invocation_end, task_id='10', phase='plan', role='architect', data={})
            again = reader.latest_task_event('this-run', '10', exclude={EventType.phase_enter})

        assert first is not None
        assert first.event_type == 'phase_enter'
        assert again is None
        latest = latest_task_event(db, 'this-run', '10')
        assert latest is not None
        assert latest.event_type == 'invocation_end'

    @pytest.mark.parametrize('spelling', [Path, str])
    def test_a_missing_store_raises_naming_it_and_is_not_created(self, db, spelling):
        with pytest.raises(EventReadError, match=re.escape(str(db))), task_event_reader(spelling(db)):
            pass

        assert list(db.parent.iterdir()) == []

    def test_a_corrupt_store_raises_on_read(self, db):
        EventStore(db, run_id='this-run')
        db.write_bytes(b'not a database ' * 64)

        with pytest.raises(EventReadError, match='not a database'), task_event_reader(db) as reader:
            reader.latest_task_event('this-run', '10')
