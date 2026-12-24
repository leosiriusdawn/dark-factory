"""PinJournalProjector: the pin journal projected exactly once into runs.db."""

from __future__ import annotations

import json
import logging
import sqlite3
from collections import Counter
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from escalation.queue import EscalationQueue
from shared.pin_vocab import PinActor
from shared.scheduler_overrides import OverrideStore

from orchestrator.event_store import EventStore
from orchestrator.pin_journal import PIN_JOURNAL_SENTINEL, PinJournalProjector
from orchestrator.sentinel_l1 import open_sentinel_l1s

_T0 = datetime(2026, 9, 1, 12, 0, tzinfo=UTC)
_PROJECT = '/proj'
_PIN_TYPES = (
    'task_pinned', 'task_unpinned', 'pin_queue_reordered', 'pin_owner_changed',
    'pin_journal_checkpoint', 'pin_dispatch_cohort',
)


class _Clock:
    def __init__(self, at: datetime) -> None:
        self.at = at

    def __call__(self) -> datetime:
        return self.at

    def advance(self, delta: timedelta) -> None:
        self.at += delta


class _Rig:
    def __init__(self, tmp_path: Path) -> None:
        self.clock = _Clock(_T0)
        self.store = OverrideStore(tmp_path / 'scheduler_overrides.db', clock=self.clock)
        self.events = EventStore(tmp_path / 'runs.db', 'run-1')
        self.queue = EscalationQueue(tmp_path / 'escalations')
        self.projector = self.new_projector()

    def new_projector(self) -> PinJournalProjector:
        return PinJournalProjector(self.clock, failure_alert_threshold=3)

    async def tick(self, projector: PinJournalProjector | None = None) -> None:
        await (projector or self.projector).tick(
            self.store.journal, self.events, _PROJECT, self.queue,
        )

    def pin_events(self) -> list[dict]:
        placeholders = ', '.join('?' for _ in _PIN_TYPES)
        with closing(sqlite3.connect(self.events.db_path)) as conn:
            rows = conn.execute(
                'SELECT event_type, task_id, timestamp, data FROM events '
                f'WHERE event_type IN ({placeholders}) ORDER BY id',
                _PIN_TYPES,
            ).fetchall()
        return [
            {'event_type': t, 'task_id': task, 'timestamp': ts, 'data': json.loads(d)}
            for t, task, ts, d in rows
        ]

    def of_type(self, event_type: str) -> list[dict]:
        return [e for e in self.pin_events() if e['event_type'] == event_type]

    def transitions(self) -> list[dict]:
        return [e for e in self.pin_events() if 'seq' in e['data']]

    def journal_seqs(self) -> list[int]:
        return [e.seq for e in self.store.journal.pending(_PROJECT, after_seq=0, limit=10_000).entries]


def _sql(db_path: Path, statement: str) -> None:
    with closing(sqlite3.connect(db_path)) as conn:
        conn.execute(statement)
        conn.commit()


@pytest.fixture
def rig(tmp_path: Path) -> _Rig:
    return _Rig(tmp_path)


@pytest.mark.asyncio
class TestProjection:
    async def test_one_event_per_journal_row_plus_a_checkpoint(self, rig: _Rig) -> None:
        rig.store.set_override(_PROJECT, 'A', pinned=True, actor=PinActor.FUSED_MEMORY)
        rig.store.set_override(_PROJECT, 'B', pinned=True)
        rig.store.reorder_pin_queue(_PROJECT, ['B', 'A'])
        rig.store.clear_override(_PROJECT, 'A')
        rig.clock.advance(timedelta(minutes=1))

        await rig.tick()

        got = [
            (e['event_type'], e['task_id'], e['data']['seq'], e['data']['kind'],
             e['data']['after_source'], e['data']['reason'], e['timestamp'])
            for e in rig.transitions()
        ]
        at = _T0.isoformat()
        assert got == [
            ('task_pinned', 'A', 1, 'pinned', 'operator', 'operator_set', at),
            ('task_pinned', 'B', 2, 'pinned', 'operator', 'operator_set', at),
            ('pin_queue_reordered', 'A', 3, 'reordered', 'operator', 'operator_reorder', at),
            ('pin_queue_reordered', 'B', 4, 'reordered', 'operator', 'operator_reorder', at),
            ('task_unpinned', 'A', 5, 'unpinned', None, 'operator_clear', at),
        ]
        (checkpoint,) = rig.of_type('pin_journal_checkpoint')
        assert checkpoint['data']['members'] == [
            {'task_id': 'B', 'source': 'operator', 'pin_order': 1},
        ]
        assert rig.store.journal.sync_state(_PROJECT).synced_seq == 5

    async def test_a_quiet_tick_adds_nothing_and_a_restart_adds_one_checkpoint(
        self, rig: _Rig,
    ) -> None:
        rig.store.set_override(_PROJECT, 'A', pinned=True)
        await rig.tick()
        before = len(rig.pin_events())
        await rig.tick()
        assert len(rig.pin_events()) == before

        rig.clock.advance(timedelta(minutes=1))
        await rig.tick(rig.new_projector())
        assert len(rig.of_type('pin_journal_checkpoint')) == 2
        assert len(rig.transitions()) == 1

    async def test_a_failed_sync_marker_replays_without_duplicates(
        self, rig: _Rig, caplog: pytest.LogCaptureFixture,
    ) -> None:
        rig.store.set_override(_PROJECT, 'A', pinned=True)
        rig.store.set_override(_PROJECT, 'B', pinned=True)
        _sql(
            rig.store.db_path,
            'CREATE TRIGGER no_sync BEFORE UPDATE OF synced_seq ON pin_queue_meta '
            "BEGIN SELECT RAISE(ABORT, 'sync marker down'); END",
        )
        with caplog.at_level(logging.WARNING, logger='orchestrator.pin_journal'):
            await rig.tick()
        assert rig.projector.consecutive_failures == 1
        assert 'sync marker down' in caplog.text
        assert len(rig.transitions()) == 2

        _sql(rig.store.db_path, 'DROP TRIGGER no_sync')
        await rig.tick()

        assert rig.projector.consecutive_failures == 0
        ids = Counter(e['data']['mutation_id'] for e in rig.pin_events())
        assert set(ids.values()) == {1}
        assert len(rig.transitions()) == 2
        assert rig.store.journal.sync_state(_PROJECT).synced_seq == 2

    async def test_each_tick_projects_at_most_the_batch_limit(self, rig: _Rig) -> None:
        ids = [f'T{i:03d}' for i in range(150)]
        for tid in ids:
            rig.store.set_override(_PROJECT, tid, pinned=True)
        rig.store.reorder_pin_queue(_PROJECT, list(reversed(ids)))
        assert len(rig.journal_seqs()) == 300

        await rig.tick()
        assert len(rig.transitions()) == 256
        await rig.tick()
        assert len(rig.transitions()) == 300

    async def test_a_journal_gap_resets_the_marker_and_checkpoints(self, rig: _Rig) -> None:
        rig.store.set_override(_PROJECT, 'A', pinned=True)
        rig.store.set_override(_PROJECT, 'B', pinned=True)
        await rig.tick()
        _sql(rig.store.db_path, f"DELETE FROM pin_transitions WHERE project_root = '{_PROJECT}'")

        await rig.tick()

        checkpoints = rig.of_type('pin_journal_checkpoint')
        assert [c['data']['synced_seq'] for c in checkpoints] == [2, 0]
        assert rig.store.journal.sync_state(_PROJECT).synced_seq == 0

    async def test_dispatch_cohorts_are_projected_and_marked(self, rig: _Rig) -> None:
        rig.store.set_override(_PROJECT, 'A', pinned=True)
        at = _T0 + timedelta(minutes=3)
        rig.store.settle_dispatch(_PROJECT, 'A', dispatched_at=at, actor=PinActor.ORCHESTRATOR)

        await rig.tick()

        (cohort,) = rig.of_type('pin_dispatch_cohort')
        assert (cohort['task_id'], cohort['timestamp']) == ('A', at.isoformat())
        assert (cohort['data']['source'], cohort['data']['pin_order']) == ('operator', 1)
        assert rig.store.journal.pending(_PROJECT, after_seq=0, limit=10).cohorts == ()


@pytest.mark.asyncio
class TestRetention:
    async def test_old_synced_rows_are_pruned_at_most_hourly(self, rig: _Rig) -> None:
        for tid in ('A', 'B', 'C'):
            rig.store.set_override(_PROJECT, tid, pinned=True)
        rig.clock.at = _T0 + timedelta(days=100)

        await rig.tick()
        assert rig.journal_seqs() == [3]

        rig.clock.at = _T0
        rig.store.set_override(_PROJECT, 'D', pinned=True)
        rig.clock.at = _T0 + timedelta(days=100, minutes=10)
        await rig.tick()
        assert rig.journal_seqs() == [3, 4]

        rig.clock.advance(timedelta(hours=2))
        await rig.tick()
        assert rig.journal_seqs() == [4]


@pytest.mark.asyncio
class TestFailureAlert:
    async def test_a_failure_streak_files_one_l1_and_recovery_resolves_it(
        self, rig: _Rig,
    ) -> None:
        rig.store.set_override(_PROJECT, 'A', pinned=True)
        _sql(
            rig.events.db_path,
            'CREATE TRIGGER events_down BEFORE INSERT ON events '
            "BEGIN SELECT RAISE(ABORT, 'events down'); END",
        )
        for _ in range(2):
            await rig.tick()
        assert PIN_JOURNAL_SENTINEL not in open_sentinel_l1s(rig.queue)

        for _ in range(3):
            await rig.tick()
        open_l1s = rig.queue.get_by_task(PIN_JOURNAL_SENTINEL, status='pending')
        assert len(open_l1s) == 1
        assert open_l1s[0].category == 'infra_issue'

        _sql(rig.events.db_path, 'DROP TRIGGER events_down')
        await rig.tick()

        assert rig.queue.get_by_task(PIN_JOURNAL_SENTINEL, status='pending') == []
        assert len(rig.transitions()) == 1


def test_the_sentinel_is_registered() -> None:
    from escalation.models import Sentinel

    assert Sentinel(PIN_JOURNAL_SENTINEL) is Sentinel.PIN_JOURNAL_SYNC
