"""The shared EventStore doubles' own contract (``_recording_event_store``)."""
from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest
from _recording_event_store import EventBellStore

from orchestrator.event_store import EventType


def _rows(db_path: Path) -> list[tuple[str, str | None]]:
    with closing(sqlite3.connect(db_path)) as conn:
        return conn.execute('SELECT event_type, task_id FROM events ORDER BY id').fetchall()


class TestEventBellStoreRingsOnceItsEventIsEmitted:
    @pytest.mark.asyncio
    async def test_a_bell_taken_before_the_emit_rings_and_the_row_is_written(self, tmp_path):
        store = EventBellStore(tmp_path / 'events.db', run_id='run-test')
        stacked = store.bell(EventType.speculative_merge, 'ev-n1')
        assert not stacked.is_set()

        store.emit(EventType.speculative_merge, task_id='ev-n1', data={'base_sha': 'abc'})

        assert stacked.is_set()
        assert _rows(tmp_path / 'events.db') == [('speculative_merge', 'ev-n1')]

    @pytest.mark.asyncio
    async def test_another_task_or_another_event_type_leaves_the_bell_silent(self, tmp_path):
        store = EventBellStore(tmp_path / 'events.db', run_id='run-test')
        stacked = store.bell(EventType.speculative_merge, 'ev-n1')

        store.emit(EventType.speculative_merge, task_id='ev-n', data={'base_sha': 'abc'})
        store.emit(EventType.speculative_discard, task_id='ev-n1', data={'reason': 'previous_failed'})

        assert not stacked.is_set()

    @pytest.mark.asyncio
    async def test_a_bell_first_asked_for_after_the_emit_is_already_rung(self, tmp_path):
        store = EventBellStore(tmp_path / 'events.db', run_id='run-test')

        store.emit(EventType.speculative_merge, task_id='ev-n1', data={'base_sha': 'abc'})

        assert store.bell(EventType.speculative_merge, 'ev-n1').is_set()
