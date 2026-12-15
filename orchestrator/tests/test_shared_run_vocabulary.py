"""The orchestrator emits and classifies through the shared run vocabularies.

Task 9766 moved ``EventType`` into shared/src/shared/run_events.py and
``OutcomeKind`` into shared/src/shared/merge_outcomes.py. The orchestrator keeps
its old import paths, so these tests check that those paths bind the shared
objects themselves, and that an event emitted with the shared enum through a
real ``EventStore`` reads back as the same member. shared may not
import orchestrator, so this check lives on the orchestrator side
(shared/tests/test_run_vocabulary.py holds the moved-not-changed snapshots).
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import shared.merge_outcomes
import shared.run_events
from shared.run_events import EventType as SharedEventType

import orchestrator.event_store
import orchestrator.merge_lane.types
from orchestrator.event_store import EventStore


def test_event_store_event_type_is_the_shared_enum() -> None:
    assert orchestrator.event_store.EventType is shared.run_events.EventType


def test_merge_lane_types_outcome_kind_is_the_shared_enum() -> None:
    assert orchestrator.merge_lane.types.OutcomeKind is shared.merge_outcomes.OutcomeKind


def test_merge_attempt_emitted_through_the_shared_enum_round_trips(tmp_path: Path) -> None:
    db_path = tmp_path / 'e.db'
    event_store = EventStore(db_path, 'run-1')

    event_store.emit(SharedEventType.merge_attempt, task_id='t1', data={'outcome': 'done'})

    conn = sqlite3.connect(str(db_path))
    try:
        rows = conn.execute('SELECT event_type, data FROM events').fetchall()
    finally:
        conn.close()
    assert len(rows) == 1, f'rows={rows}'
    row_event_type, row_data = rows[0]
    assert row_event_type == 'merge_attempt'
    assert SharedEventType(row_event_type) is SharedEventType.merge_attempt
    assert json.loads(row_data) == {'outcome': 'done'}
