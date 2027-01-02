"""Follow-up hold and rider events are recorded ledger rows, outside the reconciliation backlog (task 11406).

Each ``models.reconciliation.LEDGER_EVENT_TYPES`` event restates a task's own followup_hold or rider
records, reports a sweep of them, or refuses a write to a holder, so reconciliation has no work for it. ``EventBuffer.push`` stores it with status
``recorded``: never counted, triggered on, drained or folded, read back by ``peek_recorded``
and swept with drained rows by ``cleanup_drained``.
"""

from __future__ import annotations

import sqlite3
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import pytest_asyncio

from fused_memory.models.reconciliation import (
    LEDGER_EVENT_TYPES,
    EventSource,
    EventType,
    ReconciliationEvent,
)
from fused_memory.recon_state.coalescing import COALESCED_COUNT_KEY
from fused_memory.recon_state.event_buffer import EventBuffer

PROJECT = 'ledger-project'

# Every EventType decided, as test_coalescing.py::_KEY_FOR_FULL_PAYLOAD decides its fold key.
_IS_LEDGER: dict[EventType, bool] = {
    EventType.episode_added: False,
    EventType.memory_added: False,
    EventType.memory_deleted: False,
    EventType.memory_updated: False,
    EventType.task_status_changed: False,
    EventType.task_created: False,
    EventType.task_modified: False,
    EventType.task_deleted: False,
    EventType.deferral_restamped: False,
    EventType.task_text_amended: False,
    EventType.followup_held: True,
    EventType.followup_hold_backfilled: True,
    EventType.followup_holder_protected: True,
    EventType.holder_protected: True,  # the registered holder's twin of followup_holder_protected
    EventType.followup_promoted: True,
    EventType.followup_promotion_deferred: True,
    EventType.rider_released: True,
    EventType.rider_close_failed: True,
    EventType.rider_closed: True,
    EventType.rider_reconciled: True,
}


def _event(
    event_type: EventType,
    payload: dict | None = None,
    *,
    timestamp: datetime | None = None,
    event_id: str | None = None,
) -> ReconciliationEvent:
    return ReconciliationEvent(
        id=event_id or str(uuid.uuid4()),
        type=event_type,
        source=EventSource.agent,
        project_id=PROJECT,
        timestamp=timestamp or datetime.now(UTC),
        payload={'task_id': '7'} if payload is None else payload,
        agent_id=None,
    )


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / 'ledger.db'


@pytest_asyncio.fixture
async def buf(db_path: Path) -> AsyncIterator[EventBuffer]:
    """A tmp-file buffer on which a single counted row would trigger."""
    buffer = EventBuffer(db_path=db_path, buffer_size_threshold=1)
    await buffer.initialize()
    yield buffer
    await buffer.close()


def _arrival_rollup(db_path: Path) -> dict[tuple[str, str, str], int]:
    """event_arrival_hourly as {(project_id, hour_bucket, event_type): count}, read from the file."""
    conn = sqlite3.connect(f'file:{db_path}?mode=ro', uri=True)
    try:
        rows = conn.execute(
            'SELECT project_id, hour_bucket, event_type, event_count FROM event_arrival_hourly'
        ).fetchall()
    finally:
        conn.close()
    return {(project_id, bucket, event_type): count for project_id, bucket, event_type, count in rows}


# ── (a) which types are ledger rows ────────────────────────────────────


def test_every_event_type_is_decided():
    assert set(_IS_LEDGER) == set(EventType)


def test_the_ledger_types_are_the_hold_and_rider_events_and_the_holder_refusals():
    assert {event_type for event_type, ledger in _IS_LEDGER.items() if ledger} == LEDGER_EVENT_TYPES


@pytest.mark.asyncio
@pytest.mark.parametrize('event_type', list(EventType), ids=lambda t: t.value)
async def test_only_a_non_ledger_event_is_counted(buf: EventBuffer, event_type: EventType):
    await buf.push(_event(event_type))
    assert await buf.count_buffered(PROJECT) == (0 if _IS_LEDGER[event_type] else 1)


# ── (b) a recorded row is outside every backlog reader ─────────────────


@pytest.mark.asyncio
async def test_a_recorded_row_never_triggers_drains_or_counts(buf: EventBuffer):
    promoted = _event(EventType.followup_promoted, {'task_id': '42', 'holder': 9, 'by': 'human'})
    await buf.push(promoted)

    assert await buf.should_trigger(PROJECT) == (False, '')
    assert (await buf.get_buffer_stats(PROJECT))['size'] == 0
    assert await buf.peek_buffered(PROJECT, limit=100) == []
    assert await buf.drain(PROJECT, run_id='R1') == []
    assert PROJECT not in await buf.get_active_projects()

    recorded = await buf.peek_recorded(PROJECT, limit=100)
    assert [(event.id, event.type, event.payload) for event in recorded] == [
        (promoted.id, EventType.followup_promoted, {'task_id': '42', 'holder': 9, 'by': 'human'}),
    ]


@pytest.mark.asyncio
async def test_a_redelivered_ledger_event_leaves_one_recorded_row(buf: EventBuffer):
    promoted = _event(EventType.followup_promoted)
    await buf.push(promoted)
    await buf.push(promoted)

    assert [event.id for event in await buf.peek_recorded(PROJECT, limit=100)] == [promoted.id]


# ── (c) cleanup sweeps aged recorded rows into the arrival rollup ──────


@pytest.mark.asyncio
async def test_cleanup_sweeps_aged_recorded_rows_into_the_arrival_rollup(
    buf: EventBuffer, db_path: Path,
):
    hour = datetime.now(UTC) - timedelta(hours=2)
    for _ in range(3):
        await buf.push(_event(EventType.followup_promoted, timestamp=hour))
    await buf.push(_event(EventType.followup_held, timestamp=hour))

    assert await buf.cleanup_drained(max_age_seconds=0) == 4

    assert await buf.peek_recorded(PROJECT, limit=100) == []
    bucket = hour.strftime('%Y-%m-%dT%H')
    assert _arrival_rollup(db_path) == {
        (PROJECT, bucket, 'followup_promoted'): 3,
        (PROJECT, bucket, 'followup_held'): 1,
    }


# ── (d) restore and quarantine leave a recorded row alone ──────────────


@pytest.mark.asyncio
async def test_restoring_a_run_leaves_a_recorded_row_recorded(buf: EventBuffer):
    promoted = _event(EventType.followup_promoted)
    await buf.push(promoted)

    await buf.restore_drained(PROJECT, 'R1', include_unattributed=True)

    assert [event.id for event in await buf.peek_recorded(PROJECT, limit=100)] == [promoted.id]
    assert await buf.count_buffered(PROJECT) == 0


@pytest.mark.asyncio
async def test_quarantining_a_project_leaves_a_recorded_row_recorded(buf: EventBuffer):
    promoted = _event(EventType.followup_promoted)
    await buf.push(promoted)

    await buf.mark_project_dead_letter(PROJECT)

    assert [event.id for event in await buf.peek_recorded(PROJECT, limit=100)] == [promoted.id]
    assert await buf.count_buffered(PROJECT) == 0


# ── push_many: one call, the same outcome as one push per event ────────

_T0 = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)


def _mixed_batch() -> list[ReconciliationEvent]:
    """3 promotions, a creation and a folding status pair for task 5, the pair not adjacent."""
    def at(minutes: int) -> datetime:
        return _T0 + timedelta(minutes=minutes)

    return [
        _event(EventType.task_status_changed,
               {'task_id': '5', 'old_status': 'pending', 'new_status': 'in-progress'}, timestamp=at(0)),
        _event(EventType.followup_promoted, {'task_id': '11'}, timestamp=at(1)),
        _event(EventType.task_created, {'task_id': '12'}, timestamp=at(2)),
        _event(EventType.followup_promoted, {'task_id': '13'}, timestamp=at(3)),
        _event(EventType.task_status_changed,
               {'task_id': '5', 'old_status': 'in-progress', 'new_status': 'review'}, timestamp=at(4)),
        _event(EventType.followup_promoted, {'task_id': '14'}, timestamp=at(5)),
    ]


async def _state(buffer: EventBuffer) -> tuple[list, list, int]:
    return (
        await buffer.peek_buffered(PROJECT, limit=100),
        await buffer.peek_recorded(PROJECT, limit=100),
        await buffer.count_buffered(PROJECT),
    )


@pytest.mark.asyncio
async def test_push_many_leaves_the_state_one_push_per_event_would(buf: EventBuffer, tmp_path: Path):
    batch = _mixed_batch()
    one_by_one = EventBuffer(db_path=tmp_path / 'one_by_one.db', buffer_size_threshold=1)
    await one_by_one.initialize()
    try:
        for event in batch:
            await one_by_one.push(event)
        await buf.push_many(batch)

        assert await _state(buf) == await _state(one_by_one)
    finally:
        await one_by_one.close()

    buffered, recorded, count = await _state(buf)
    assert count == 2
    assert [event.payload['task_id'] for event in recorded] == ['11', '13', '14']
    folded = next(event for event in buffered if event.type == EventType.task_status_changed)
    assert folded.payload[COALESCED_COUNT_KEY] == 2


@pytest.mark.asyncio
async def test_push_many_of_nothing_changes_nothing(buf: EventBuffer):
    await buf.push_many([])

    assert await _state(buf) == ([], [], 0)


@pytest.mark.asyncio
async def test_push_many_redelivered_changes_nothing(buf: EventBuffer):
    batch = _mixed_batch()
    await buf.push_many(batch)
    before = await _state(buf)

    await buf.push_many(batch)

    assert await _state(buf) == before


@pytest.mark.asyncio
async def test_push_many_of_a_release_storm_adds_no_backlog(buf: EventBuffer):
    await buf.push_many([
        _event(EventType.followup_promoted, {'task_id': str(task_id)}) for task_id in range(3_000)
    ])

    assert await buf.count_buffered(PROJECT) == 0
    assert len(await buf.peek_recorded(PROJECT, limit=10_000)) == 3_000
