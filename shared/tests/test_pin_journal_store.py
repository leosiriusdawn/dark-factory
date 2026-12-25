"""PinJournal: the projector's read and sync-marker API over scheduler_overrides.db."""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from shared.pin_vocab import OverrideSource, PinActor, PinCheckpoint, PinMember
from shared.scheduler_overrides import OverrideStore

_T0 = datetime(2026, 9, 1, 12, 0, tzinfo=UTC)


class _Clock:
    def __init__(self, at: datetime) -> None:
        self.at = at

    def __call__(self) -> datetime:
        return self.at


@pytest.fixture
def clock() -> _Clock:
    return _Clock(_T0)


@pytest.fixture
def store(tmp_path: Path, clock: _Clock) -> OverrideStore:
    return OverrideStore(tmp_path / 'scheduler_overrides.db', clock=clock)


def _pin_all(store: OverrideStore, project_root: str, *task_ids: str) -> None:
    for tid in task_ids:
        store.set_override(project_root, tid, pinned=True)


class TestSyncState:
    def test_fresh_store_is_zero(self, store: OverrideStore) -> None:
        assert store.journal.sync_state('proj') == (0, 0)

    def test_reports_max_seq_and_synced_seq(self, store: OverrideStore) -> None:
        _pin_all(store, 'proj', 'A', 'B', 'C')
        store.journal.mark_synced('proj', through_seq=2, cohorts=(), synced_at=_T0)
        state = store.journal.sync_state('proj')
        assert (state.synced_seq, state.max_seq) == (2, 3)


class TestPending:
    def test_entries_above_after_seq_ascending_and_capped(self, store: OverrideStore) -> None:
        _pin_all(store, 'proj', 'A', 'B', 'C', 'D')
        batch = store.journal.pending('proj', after_seq=1, limit=2)
        assert [(e.seq, e.transition.task_id) for e in batch.entries] == [(2, 'B'), (3, 'C')]

    def test_other_projects_are_not_returned(self, store: OverrideStore) -> None:
        _pin_all(store, 'proj', 'A')
        _pin_all(store, '/proj', 'X')
        batch = store.journal.pending('proj', after_seq=0, limit=10)
        assert [e.transition.task_id for e in batch.entries] == ['A']

    def test_unsynced_cohorts_are_capped(self, store: OverrideStore) -> None:
        _pin_all(store, 'proj', 'A', 'B', 'C')
        for minute, tid in enumerate(('A', 'B', 'C')):
            store.settle_dispatch(
                'proj', tid, dispatched_at=_T0 + timedelta(minutes=minute),
                actor=PinActor.ORCHESTRATOR,
            )
        cohorts = store.journal.pending('proj', after_seq=0, limit=2).cohorts
        assert [c.task_id for c in cohorts] == ['A', 'B']


class TestMarkSynced:
    def test_advances_synced_seq_and_stamps_only_the_given_cohorts(
        self, store: OverrideStore,
    ) -> None:
        _pin_all(store, 'proj', 'A', 'B')
        for tid in ('A', 'B'):
            store.settle_dispatch('proj', tid, dispatched_at=_T0, actor=PinActor.ORCHESTRATOR)
        first = store.journal.pending('proj', after_seq=0, limit=10)
        store.journal.mark_synced(
            'proj', through_seq=2, cohorts=first.cohorts[:1], synced_at=_T0,
        )
        assert store.journal.sync_state('proj').synced_seq == 2
        after = store.journal.pending('proj', after_seq=2, limit=10)
        assert after.entries == ()
        assert [c.task_id for c in after.cohorts] == ['B']

    def test_reset_sync_returns_to_zero(self, store: OverrideStore) -> None:
        _pin_all(store, 'proj', 'A')
        store.journal.mark_synced('proj', through_seq=1, cohorts=(), synced_at=_T0)
        store.journal.reset_sync('proj')
        assert store.journal.sync_state('proj').synced_seq == 0


class TestCheckpoint:
    def test_members_in_pin_order_at_the_max_seq(self, store: OverrideStore) -> None:
        _pin_all(store, 'proj', 'A', 'B')
        store.create_watchdog_pin('proj', 'W', ttl_until=_T0 + timedelta(hours=1))
        store.pin_main_health_fix('proj', 'H')
        store.set_override('proj', 'N', boost_tier='high')
        at = _T0 + timedelta(minutes=1)
        checkpoint = store.journal.checkpoint('proj', at=at)
        assert checkpoint == PinCheckpoint(
            project_root='proj',
            synced_seq=store.journal.sync_state('proj').max_seq,
            effective_at=at,
            members=(
                PinMember('H', OverrideSource.MAIN_HEALTH_FIX, 1),
                PinMember('A', OverrideSource.OPERATOR, 2),
                PinMember('B', OverrideSource.OPERATOR, 3),
                PinMember('W', OverrideSource.STARVATION_WATCHDOG, 4),
            ),
        )


def _seqs(store: OverrideStore, project_root: str) -> list[int]:
    return [e.seq for e in store.journal.pending(project_root, after_seq=0, limit=1000).entries]


def _count(db_path: Path, table: str) -> int:
    conn = sqlite3.connect(str(db_path))
    try:
        (n,) = conn.execute(f'SELECT COUNT(*) FROM {table}').fetchone()
        return n
    finally:
        conn.close()


class TestPrune:
    def test_deletes_only_old_synced_rows_and_keeps_the_synced_row(
        self, store: OverrideStore, clock: _Clock,
    ) -> None:
        _pin_all(store, 'proj', 'A', 'B', 'C')
        _pin_all(store, 'other', 'X')
        clock.at = _T0 + timedelta(days=200)
        _pin_all(store, 'proj', 'D')
        store.journal.mark_synced('proj', through_seq=2, cohorts=(), synced_at=clock.at)
        store.journal.mark_synced('other', through_seq=4, cohorts=(), synced_at=clock.at)

        counts = store.journal.prune('proj', before=_T0 + timedelta(days=100))

        assert counts.transitions == 1
        assert _seqs(store, 'proj') == [2, 3, 5]
        assert _seqs(store, 'other') == [4]

    def test_deletes_old_synced_cohorts_and_command_results(
        self, store: OverrideStore, clock: _Clock,
    ) -> None:
        _pin_all(store, 'proj', 'A', 'B')
        for tid in ('A', 'B'):
            store.settle_dispatch('proj', tid, dispatched_at=_T0, actor=PinActor.ORCHESTRATOR)
        cohorts = store.journal.pending('proj', after_seq=0, limit=10).cohorts
        store.journal.mark_synced('proj', through_seq=0, cohorts=cohorts[:1], synced_at=_T0)
        conn = sqlite3.connect(str(store.db_path))
        try:
            conn.executemany(
                'INSERT INTO pin_command_results VALUES (?, ?, ?, ?, ?)',
                [
                    ('old', 'proj', 'd', '{}', _T0.isoformat()),
                    ('new', 'proj', 'd', '{}', (_T0 + timedelta(days=200)).isoformat()),
                    ('elsewhere', 'other', 'd', '{}', _T0.isoformat()),
                ],
            )
            conn.commit()
        finally:
            conn.close()

        counts = store.journal.prune('proj', before=_T0 + timedelta(days=100))

        assert (counts.cohorts, counts.command_results) == (1, 1)
        assert [c.task_id for c in store.journal.pending('proj', after_seq=0, limit=10).cohorts] == ['B']
        assert _count(store.db_path, 'pin_command_results') == 2


class _LockProbingClock:
    """A clock that records, at each reading, whether another writer holds the file's write lock."""

    def __init__(self, db_path: Path, at: datetime) -> None:
        self.db_path = db_path
        self.at = at
        self.lock_held: list[bool] = []

    def __call__(self) -> datetime:
        probe = sqlite3.connect(self.db_path, timeout=0)
        try:
            probe.execute('BEGIN IMMEDIATE')
            probe.execute('ROLLBACK')
            self.lock_held.append(False)
        except sqlite3.OperationalError:
            self.lock_held.append(True)
        finally:
            probe.close()
        return self.at


_WRITES = {
    'set_override': lambda s: s.set_override('proj', 'B', pinned=True),
    'clear_override': lambda s: s.clear_override('proj', 'A'),
    'reorder_pin_queue': lambda s: s.reorder_pin_queue('proj', ['A']),
    'create_watchdog_pin': lambda s: s.create_watchdog_pin(
        'proj', 'W', ttl_until=_T0 + timedelta(hours=1),
    ),
    'release_watchdog_pin': lambda s: s.release_watchdog_pin('proj', 'A'),
    'pin_main_health_fix': lambda s: s.pin_main_health_fix('proj', 'F'),
    'settle_dispatch': lambda s: s.settle_dispatch('proj', 'A', dispatched_at=_T0),
    'clear_terminal': lambda s: s.clear_terminal('proj', {'A': 'done'}),
    'clear_expired': lambda s: s.clear_expired('proj'),
}


class TestEffectiveAt:
    @pytest.mark.parametrize('write', sorted(_WRITES))
    def test_the_clock_is_read_inside_the_write_transaction(
        self, tmp_path: Path, write: str,
    ) -> None:
        db_path = tmp_path / 'scheduler_overrides.db'
        clock = _LockProbingClock(db_path, _T0)
        store = OverrideStore(db_path, clock=clock)
        store.set_override('proj', 'A', pinned=True)
        clock.lock_held.clear()

        _WRITES[write](store)

        assert clock.lock_held, 'the write read no clock'
        assert all(clock.lock_held), clock.lock_held
