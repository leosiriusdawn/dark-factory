"""Tests for the OverrideStore SQLite persistence layer."""

from __future__ import annotations

import sqlite3
import threading
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    from shared.scheduler_overrides import OverrideStore


class TestSchema:
    def test_creates_overrides_table_and_index_with_wal(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        db_path = tmp_path / 'sub' / 'scheduler_overrides.db'
        _store = OverrideStore(db_path)

        # Parent dirs must have been auto-created
        assert db_path.parent.exists()
        assert db_path.exists()

        conn = sqlite3.connect(str(db_path))
        try:
            # Table exists
            names = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
            assert 'overrides' in names

            # Index exists
            index_names = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='index'"
                ).fetchall()
            }
            assert 'idx_overrides_pinned' in index_names

            # WAL mode
            mode = conn.execute('PRAGMA journal_mode').fetchone()[0]
            assert mode == 'wal'
        finally:
            conn.close()


class TestSetGet:
    def test_set_boost_then_get_overrides_returns_row(self, tmp_path: Path) -> None:
        from shared.pin_vocab import OverrideSource
        from shared.scheduler_overrides import OverrideRow, OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override('proj', 'task-A', boost_tier='high')

        result = store.get_overrides('proj')
        assert result == {
            'task-A': OverrideRow(
                boost_tier='high',
                pinned=False,
                pin_order=None,
                reserve_now=False,
                ttl_until=None,
                source=OverrideSource.OPERATOR,
            )
        }

    def test_get_overrides_does_not_return_other_projects(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override('proj-A', 'task-1', boost_tier='low')
        store.set_override('proj-B', 'task-2', boost_tier='critical')

        result_a = store.get_overrides('proj-A')
        assert 'task-1' in result_a
        assert 'task-2' not in result_a

        result_b = store.get_overrides('proj-B')
        assert 'task-2' in result_b
        assert 'task-1' not in result_b

    def test_set_override_rejects_unknown_boost_tier(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        with pytest.raises(ValueError, match='boost_tier'):
            store.set_override('proj', 'A', boost_tier='urgent')

    def test_set_override_accepts_valid_boost_tiers(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        for tier in ('critical', 'high', 'medium', 'low', 'polish'):
            store.set_override('proj', f'task-{tier}', boost_tier=tier)
            result = store.get_overrides('proj')
            assert result[f'task-{tier}'].boost_tier == tier


class TestPinning:
    def test_pin_auto_assigns_pin_order_max_plus_one(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')

        # Pin A and B without explicit pin_order
        store.set_override('proj', 'A', pinned=True)
        store.set_override('proj', 'B', pinned=True)

        overrides = store.get_overrides('proj')
        assert overrides['A'].pin_order == 1
        assert overrides['B'].pin_order == 2

        # Pin C with explicit pin_order=5
        store.set_override('proj', 'C', pinned=True, pin_order=5)
        overrides = store.get_overrides('proj')
        assert overrides['C'].pin_order == 5

        # Pin D without explicit pin_order — should get MAX(5)+1 = 6
        store.set_override('proj', 'D', pinned=True)
        overrides = store.get_overrides('proj')
        assert overrides['D'].pin_order == 6

    def test_pin_order_collision_raises_with_both_ids(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore, PinOrderCollision

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override('proj', 'A', pinned=True, pin_order=3)

        with pytest.raises(PinOrderCollision) as exc_info:
            store.set_override('proj', 'B', pinned=True, pin_order=3)

        msg = str(exc_info.value)
        assert 'A' in msg
        assert 'B' in msg
        assert '3' in msg

        # Store must be left untouched — B was not written
        overrides = store.get_overrides('proj')
        assert 'B' not in overrides

    def test_repin_without_explicit_order_is_idempotent(self, tmp_path: Path) -> None:
        """Regression: re-pinning an already-pinned task must NOT shift its pin_order.

        The auto-assign query previously included the task's OWN row in MAX(),
        so calling set_override(pinned=True) a second time would shift A from 5 → 6.
        """
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        # A is the sole pinned task at pin_order=5.
        store.set_override('proj', 'A', pinned=True, pin_order=5)

        # Re-pin A (e.g. to also add a boost) — pin_order must NOT change.
        store.set_override('proj', 'A', pinned=True, boost_tier='high')

        overrides = store.get_overrides('proj')
        assert overrides['A'].pin_order == 5, (
            'Re-pinning an already-pinned task must preserve its existing pin_order'
        )
        assert overrides['A'].boost_tier == 'high'

    def test_pin_order_without_pinned_raises(self, tmp_path: Path) -> None:
        """pin_order may only be supplied together with pinned=True."""
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')

        # pin_order with no pinned kwarg at all (None)
        with pytest.raises(ValueError, match='pinned=True'):
            store.set_override('proj', 'A', pin_order=5)

        # pin_order with pinned=False
        with pytest.raises(ValueError, match='pinned=True'):
            store.set_override('proj', 'A', pinned=False, pin_order=5)

        # Store is clean — no rows created
        assert store.get_overrides('proj') == {}

    def test_concurrent_auto_pin_assigns_distinct_pin_orders(self, tmp_path: Path) -> None:
        """Two concurrent set_override(pinned=True) calls must produce {1,2}.

        Pre-fix (no BEGIN IMMEDIATE): both threads can read MAX=0 simultaneously
        and both compute pin_order=1, producing a PinOrderCollision or duplicate
        pin_order values.  Post-fix (BEGIN IMMEDIATE): SQLite serializes the two
        write transactions so they assign 1 and 2 respectively.

        This is the end-to-end smoke test; the deterministic proof that the
        write lock is held across the MAX read and the UPSERT is
        TestOverrideStorePragmas.test_write_lock_is_held_between_max_read_and_upsert.
        """
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')

        barrier = threading.Barrier(2)
        errors: list[Exception] = []

        def pin_task(task_id: str) -> None:
            try:
                barrier.wait()  # both threads enter set_override at the same time
                store.set_override('proj', task_id, pinned=True)
            except Exception as exc:
                errors.append(exc)

        t1 = threading.Thread(target=pin_task, args=('A',))
        t2 = threading.Thread(target=pin_task, args=('B',))
        t1.start()
        t2.start()
        t1.join()
        t2.join()

        assert errors == [], f'Unexpected exceptions: {errors}'

        overrides = store.get_overrides('proj')
        assert 'A' in overrides, 'Task A must be present after concurrent pin'
        assert 'B' in overrides, 'Task B must be present after concurrent pin'

        pin_orders = {overrides['A'].pin_order, overrides['B'].pin_order}
        assert pin_orders == {1, 2}, (
            f'Expected distinct pin_orders {{1, 2}}; got {pin_orders}'
        )

    def test_set_override_pinned_false_clears_pin_order(self, tmp_path: Path) -> None:
        """set_override(pinned=False) must also zero out pin_order.

        Docstring contract: 'Passing pinned=False is an explicit write that
        zeroes pinned AND pin_order.'  Pre-fix the COALESCE leaves a stale
        pin_order on the row when no pin_order kwarg is supplied.
        """
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')

        # Setup: pin A with an explicit pin_order
        store.set_override('proj', 'A', pinned=True, pin_order=2)
        overrides = store.get_overrides('proj')
        assert overrides['A'].pinned is True
        assert overrides['A'].pin_order == 2

        # Action: un-pin without supplying a pin_order
        store.set_override('proj', 'A', pinned=False)

        # Assertion: pinned=False AND pin_order=None
        overrides = store.get_overrides('proj')
        assert overrides['A'].pinned is False
        assert overrides['A'].pin_order is None, (
            'pin_order must be cleared when pinned=False is set explicitly'
        )


class TestPinQueue:
    def test_get_pin_queue_returns_pinned_rows_in_pin_order_asc(
        self, tmp_path: Path
    ) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override('proj', 'A', pinned=True, pin_order=3)
        store.set_override('proj', 'B', pinned=True, pin_order=1)
        store.set_override('proj', 'C', pinned=True, pin_order=2)
        # D is boost-only, not pinned
        store.set_override('proj', 'D', boost_tier='high')

        queue = store.get_pin_queue('proj')
        task_ids = [tid for tid, _ in queue]
        assert task_ids == ['B', 'C', 'A']

        # D must not appear in the pin queue
        assert all(tid != 'D' for tid, _ in queue)


class TestClear:
    def test_clear_override_none_deletes_row(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override('proj', 'A', boost_tier='high', pinned=True)

        result = store.clear_override('proj', 'A')
        assert result is True
        assert 'A' not in store.get_overrides('proj')

    def test_clear_override_field_boost_tier_keeps_row(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override('proj', 'A', boost_tier='high', pinned=True)

        result = store.clear_override('proj', 'A', field='boost_tier')
        assert result is True

        overrides = store.get_overrides('proj')
        assert 'A' in overrides
        assert overrides['A'].boost_tier is None
        assert overrides['A'].pinned is True

    def test_clear_override_field_pinned_clears_pin_order_too(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override('proj', 'A', pinned=True, pin_order=2)

        store.clear_override('proj', 'A', field='pinned')

        overrides = store.get_overrides('proj')
        assert 'A' in overrides
        assert overrides['A'].pinned is False
        assert overrides['A'].pin_order is None

    def test_clear_override_missing_row_returns_false(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        result = store.clear_override('proj', 'nonexistent')
        assert result is False

    def test_clear_override_invalid_field_raises_value_error(self, tmp_path: Path) -> None:
        """Regression: clear_override(field='bogus') must raise ValueError.

        Characterizes clear_override's field validation.
        """
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override('proj', 'A', boost_tier='high')

        with pytest.raises(ValueError, match='field must be one of'):
            store.clear_override('proj', 'A', field='bogus')


class TestReorder:
    def test_reorder_pin_queue_rewrites_pin_order(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override('proj', 'A', pinned=True, pin_order=1)
        store.set_override('proj', 'B', pinned=True, pin_order=2)
        store.set_override('proj', 'C', pinned=True, pin_order=3)

        store.reorder_pin_queue('proj', ['C', 'A', 'B'])

        queue = store.get_pin_queue('proj')
        task_ids = [tid for tid, _ in queue]
        assert task_ids == ['C', 'A', 'B']

    def test_reorder_pin_queue_accepts_csv_string(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override('proj', 'A', pinned=True, pin_order=1)
        store.set_override('proj', 'B', pinned=True, pin_order=2)
        store.set_override('proj', 'C', pinned=True, pin_order=3)

        store.reorder_pin_queue('proj', 'C,A,B')

        queue = store.get_pin_queue('proj')
        task_ids = [tid for tid, _ in queue]
        assert task_ids == ['C', 'A', 'B']

    def test_reorder_pin_queue_rejects_missing_or_extra_ids(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override('proj', 'A', pinned=True, pin_order=1)
        store.set_override('proj', 'B', pinned=True, pin_order=2)
        store.set_override('proj', 'C', pinned=True, pin_order=3)

        # Omitting B
        with pytest.raises(ValueError):
            store.reorder_pin_queue('proj', ['C', 'A'])

        # Including a non-pinned / unknown task
        with pytest.raises(ValueError):
            store.reorder_pin_queue('proj', ['C', 'A', 'B', 'D'])

    def test_reorder_pin_queue_rejects_duplicate_ids(self, tmp_path: Path) -> None:
        """Duplicate task IDs in the input must raise ValueError before writing.

        Pre-fix: ['A', 'A', 'B'] passes set-equality against {A,B} (wrong set)
        and writes A→1, A→2 silently.  The duplicate check must fire BEFORE the
        set-equality check so the error message clearly says 'duplicate'.
        """
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override('proj', 'A', pinned=True, pin_order=1)
        store.set_override('proj', 'B', pinned=True, pin_order=2)
        store.set_override('proj', 'C', pinned=True, pin_order=3)

        # List form: duplicate A, only 3 elements so set-equality would be
        # {A,B} != {A,B,C} — but the duplicate check must fire first
        with pytest.raises(ValueError, match='duplicate'):
            store.reorder_pin_queue('proj', ['A', 'A', 'B'])

        # CSV form: same check via string path
        with pytest.raises(ValueError, match='duplicate'):
            store.reorder_pin_queue('proj', 'A,A,B')

        # After both raises, pin_order values must be unchanged
        queue = store.get_pin_queue('proj')
        task_ids = [tid for tid, _ in queue]
        assert task_ids == ['A', 'B', 'C'], 'pin_order must be unchanged after rejected reorder'


class TestSweeps:
    def test_clear_terminal_deletes_named_owners(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override('proj', 'A', boost_tier='high')
        store.set_override('proj', 'B', boost_tier='medium')
        store.set_override('proj', 'C', boost_tier='low')

        cleared = store.clear_terminal('proj', {'A': 'done', 'C': 'done'})
        assert sorted(cleared) == ['A', 'C']

        remaining = store.get_overrides('proj')
        assert list(remaining.keys()) == ['B']

    def test_clear_expired_deletes_past_ttl(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        now = datetime(2026, 5, 14, tzinfo=UTC)
        past = now - timedelta(hours=1)
        future = now + timedelta(hours=1)

        store.set_override('proj', 'A', ttl_until=past)
        store.set_override('proj', 'B', ttl_until=future)
        store.set_override('proj', 'C')  # no TTL

        cleared = store.clear_expired('proj', now)
        assert cleared == ['A']

        remaining = store.get_overrides('proj')
        assert 'A' not in remaining
        assert 'B' in remaining
        assert 'C' in remaining

    def test_clear_expired_handles_non_utc_ttl(self, tmp_path: Path) -> None:
        """TTLs stored with non-UTC offsets must still expire correctly.

        Pre-fix: ttl_until is stored verbatim as ISO string, so lexicographic
        compare of "2026-05-14T05:00:00+05:00" vs "2026-05-14T01:00:00+00:00"
        incorrectly puts the TTL *after* now (05 > 01).

        Post-fix: set_override normalises to UTC before storing, so the stored
        value is "2026-05-14T00:00:00+00:00" and clear_expired correctly sees
        it has expired when now = 01:00 UTC.
        """
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        # +05:00 time that is 00:00 UTC absolute (i.e. already expired vs 01:00 UTC)
        ttl_plus5 = datetime(2026, 5, 14, 5, 0, tzinfo=timezone(timedelta(hours=5)))
        now_utc = datetime(2026, 5, 14, 1, 0, tzinfo=UTC)  # 1 hour later in absolute time

        store.set_override('proj', 'A', ttl_until=ttl_plus5)
        cleared = store.clear_expired('proj', now_utc)
        assert cleared == ['A'], (
            'Entry with ttl_plus5 (==00:00 UTC absolute) must be cleared when now=01:00 UTC'
        )

    def test_set_override_rejects_naive_ttl(self, tmp_path: Path) -> None:
        """set_override must reject naive (tz-unaware) ttl_until datetimes."""
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        with pytest.raises(ValueError, match='timezone'):
            store.set_override('proj', 'B', ttl_until=datetime(2026, 5, 14))

    def test_clear_expired_rejects_naive_now(self, tmp_path: Path) -> None:
        """clear_expired must reject naive (tz-unaware) `now` datetimes.

        Mirrors set_override's ttl_until guard: a naive `now` would be
        silently interpreted as host-local time by .astimezone(UTC),
        producing subtly wrong sweep windows.
        """
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        with pytest.raises(ValueError, match='timezone'):
            store.clear_expired('proj', now=datetime(2026, 5, 14))


class TestExpiredIds:
    """``expired_ids`` names exactly the rows ``clear_expired`` would delete, and deletes none."""

    NOW = datetime(2026, 5, 14, 12, 0, tzinfo=UTC)

    def _store_with_ttls(self, tmp_path: Path):
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override('proj', 'past', boost_tier='high', ttl_until=self.NOW - timedelta(hours=1))
        store.set_override('proj', 'past-offset', boost_tier='high',
                           ttl_until=datetime(2026, 5, 14, 16, 0, tzinfo=timezone(timedelta(hours=5))))
        store.set_override('proj', 'equal', boost_tier='high', ttl_until=self.NOW)
        store.set_override('proj', 'future', boost_tier='high', ttl_until=self.NOW + timedelta(hours=1))
        store.set_override('proj', 'no-ttl', boost_tier='high')
        store.set_override('other', 'other-past', boost_tier='high', ttl_until=self.NOW - timedelta(hours=1))
        return store

    def test_names_exactly_what_clear_expired_then_deletes(self, tmp_path: Path) -> None:
        store = self._store_with_ttls(tmp_path)

        named = store.expired_ids('proj', self.NOW)

        assert named == ['past', 'past-offset']
        assert store.clear_expired('proj', self.NOW) == named

    def test_deletes_nothing(self, tmp_path: Path) -> None:
        store = self._store_with_ttls(tmp_path)
        before = (store.get_overrides('proj'), store.get_overrides('other'))

        store.expired_ids('proj', self.NOW)

        assert (store.get_overrides('proj'), store.get_overrides('other')) == before

    def test_compares_in_utc_whatever_the_callers_offset(self, tmp_path: Path) -> None:
        store = self._store_with_ttls(tmp_path)
        same_instant = self.NOW.astimezone(timezone(timedelta(hours=-7)))

        assert store.expired_ids('proj', same_instant) == store.expired_ids('proj', self.NOW)

    def test_rejects_naive_now_as_clear_expired_does(self, tmp_path: Path) -> None:
        store = self._store_with_ttls(tmp_path)

        with pytest.raises(ValueError, match='timezone'):
            store.expired_ids('proj', datetime(2026, 5, 14))


class TestSeparateDB:
    def test_override_survives_simulated_set_task_status_cycle(
        self, tmp_path: Path
    ) -> None:
        """Regression guard: override rows survive unrelated DB writes.

        This test encodes the invariant that overrides live in a *separate*
        SQLite file from taskmaster state.  If someone ever consolidates the
        storage, this test will fail and force a conscious decision.
        """
        from shared.pin_vocab import OverrideSource
        from shared.scheduler_overrides import OverrideRow, OverrideStore

        db_path = tmp_path / 'scheduler_overrides.db'
        store = OverrideStore(db_path)
        store.set_override('proj', 'A', boost_tier='high', pinned=True)

        # Simulate what set_task_status / a reify cycle does: create or
        # overwrite an unrelated SQLite file in the same directory.
        taskmaster_db = tmp_path / 'taskmaster.db'
        import sqlite3

        conn = sqlite3.connect(str(taskmaster_db))
        conn.execute('CREATE TABLE tasks (id TEXT PRIMARY KEY, status TEXT)')
        conn.execute("INSERT INTO tasks VALUES ('A', 'in_progress')")
        conn.commit()
        conn.close()

        # The override must still be intact.  Re-open from the same path to
        # exercise the connect-per-call pattern rather than any cached state.
        store2 = OverrideStore(db_path)
        overrides = store2.get_overrides('proj')

        assert 'A' in overrides
        row = overrides['A']
        assert row == OverrideRow(
            boost_tier='high',
            pinned=True,
            pin_order=1,
            reserve_now=False,
            ttl_until=None,
            source=OverrideSource.OPERATOR,
        )


_LEGACY_OVERRIDES_SCHEMA = """\
CREATE TABLE overrides (
    project_root  TEXT NOT NULL,
    task_id       TEXT NOT NULL,
    boost_tier    TEXT,
    pinned        INTEGER NOT NULL DEFAULT 0,
    pin_order     INTEGER,
    reserve_now   INTEGER NOT NULL DEFAULT 0,
    ttl_until     TEXT,
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL,
    PRIMARY KEY (project_root, task_id)
);
"""


def _write_legacy_overrides_db(db_path: Path) -> None:
    """A pre-``source`` overrides DB holding one pinned row for task 'L'."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    try:
        conn.executescript(_LEGACY_OVERRIDES_SCHEMA)
        conn.execute(
            'INSERT INTO overrides (project_root, task_id, boost_tier, pinned, '
            'pin_order, reserve_now, ttl_until, created_at, updated_at) '
            "VALUES ('proj', 'L', NULL, 1, 7, 0, NULL, 'then', 'then')"
        )
        conn.commit()
    finally:
        conn.close()


class TestOverrideSource:
    def test_operator_pin_reads_back_operator_owned(self, tmp_path: Path) -> None:
        from shared.pin_vocab import OverrideSource
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override('proj', 'A', pinned=True)

        assert store.get_overrides('proj')['A'].source is OverrideSource.OPERATOR
        [(tid, row)] = store.get_pin_queue('proj')
        assert tid == 'A'
        assert row.source is OverrideSource.OPERATOR

    def test_legacy_db_migrates_to_operator_source(self, tmp_path: Path) -> None:
        from shared.pin_vocab import OverrideSource
        from shared.scheduler_overrides import OverrideStore

        db_path = tmp_path / 'scheduler_overrides.db'
        _write_legacy_overrides_db(db_path)

        store = OverrideStore(db_path)
        row = store.get_overrides('proj')['L']
        assert row.source is OverrideSource.OPERATOR
        assert row.pinned is True
        assert row.pin_order == 7

        OverrideStore(db_path)
        assert OverrideStore(db_path).get_pin_queue('proj') == [('L', row)]

    def test_source_vocabulary_is_closed(self) -> None:
        from enum import StrEnum

        from shared.pin_vocab import OverrideSource

        assert issubclass(OverrideSource, StrEnum)
        assert {s.value for s in OverrideSource} == {
            'operator', 'starvation_watchdog', 'main_health_fix',
        }


def _raw_row(db_path: Path, task_id: str) -> tuple[object, ...] | None:
    conn = sqlite3.connect(str(db_path))
    try:
        return conn.execute(
            'SELECT * FROM overrides WHERE project_root=? AND task_id=?',
            ('proj', task_id),
        ).fetchone()
    finally:
        conn.close()


class TestWatchdogPin:
    def test_create_appends_after_operator_pins(self, tmp_path: Path) -> None:
        from shared.pin_vocab import OverrideSource
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override('proj', 'O1', pinned=True)
        store.set_override('proj', 'O2', pinned=True)
        ttl = datetime(2026, 10, 29, 12, 0, tzinfo=UTC)

        assert store.create_watchdog_pin('proj', 'T', ttl_until=ttl) == 3

        queue = dict(store.get_pin_queue('proj'))
        assert [tid for tid, _ in store.get_pin_queue('proj')] == ['O1', 'O2', 'T']
        assert queue['O1'].pin_order == 1
        assert queue['O2'].pin_order == 2
        watchdog_row = queue['T']
        assert watchdog_row.pinned is True
        assert watchdog_row.source is OverrideSource.STARVATION_WATCHDOG
        assert watchdog_row.ttl_until == ttl

    def test_create_never_touches_an_existing_row(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        db_path = tmp_path / 'scheduler_overrides.db'
        store = OverrideStore(db_path)
        store.set_override('proj', 'T', boost_tier='high')
        before = _raw_row(db_path, 'T')

        created = store.create_watchdog_pin(
            'proj', 'T', ttl_until=datetime(2026, 10, 29, tzinfo=UTC),
        )

        assert created is None
        assert _raw_row(db_path, 'T') == before

    def test_create_rejects_naive_ttl(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        with pytest.raises(ValueError, match='timezone'):
            store.create_watchdog_pin('proj', 'T', ttl_until=datetime(2026, 10, 29))

    def test_release_deletes_only_watchdog_owned_rows(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        ttl = datetime(2026, 10, 29, tzinfo=UTC)
        store.create_watchdog_pin('proj', 'W', ttl_until=ttl)
        store.set_override('proj', 'O', pinned=True)

        assert store.release_watchdog_pin('proj', 'W') is True
        assert 'W' not in store.get_overrides('proj')

        assert store.release_watchdog_pin('proj', 'O') is False
        assert 'O' in store.get_overrides('proj')

    def test_operator_write_takes_ownership_of_a_watchdog_pin(
        self, tmp_path: Path
    ) -> None:
        from shared.pin_vocab import OverrideSource
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.create_watchdog_pin(
            'proj', 'W', ttl_until=datetime(2026, 10, 29, tzinfo=UTC),
        )
        store.set_override('proj', 'W', boost_tier='high')

        assert store.get_overrides('proj')['W'].source is OverrideSource.OPERATOR
        assert store.release_watchdog_pin('proj', 'W') is False
        assert store.get_overrides('proj')['W'].pinned is True

    def test_count_pins_counts_pinned_rows_of_one_source(self, tmp_path: Path) -> None:
        from shared.pin_vocab import OverrideSource
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        ttl = datetime(2026, 10, 29, tzinfo=UTC)
        store.create_watchdog_pin('proj', 'W1', ttl_until=ttl)
        store.create_watchdog_pin('proj', 'W2', ttl_until=ttl)
        store.set_override('proj', 'O1', pinned=True)
        store.set_override('proj', 'B', boost_tier='low')
        store.create_watchdog_pin('other', 'W3', ttl_until=ttl)

        assert store.count_pins('proj', OverrideSource.STARVATION_WATCHDOG) == 2
        assert store.count_pins('proj', OverrideSource.OPERATOR) == 1


def _queue(
    store: OverrideStore, project_root: str = 'proj'
) -> list[tuple[str, int | None]]:
    return [(tid, row.pin_order) for tid, row in store.get_pin_queue(project_root)]


def _rows_without_updated_at(db_path: Path) -> list[tuple[object, ...]]:
    conn = sqlite3.connect(str(db_path))
    try:
        return conn.execute(
            'SELECT project_root, task_id, boost_tier, pinned, pin_order, '
            'reserve_now, ttl_until, created_at, source '
            'FROM overrides ORDER BY project_root, task_id'
        ).fetchall()
    finally:
        conn.close()


class TestMainHealthFixPin:
    def test_empty_queue_pins_the_fix_first_with_reserve_now(
        self, tmp_path: Path
    ) -> None:
        from shared.pin_vocab import OverrideSource
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')

        assert store.pin_main_health_fix('proj', 'H') == 1

        row = store.get_overrides('proj')['H']
        assert row.pinned is True
        assert row.pin_order == 1
        assert row.reserve_now is True
        assert row.ttl_until is None
        assert row.source is OverrideSource.MAIN_HEALTH_FIX

    def test_fix_goes_ahead_of_operator_pins_which_keep_their_settings(
        self, tmp_path: Path
    ) -> None:
        from shared.pin_vocab import OverrideSource
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        ttl = datetime(2026, 12, 1, tzinfo=UTC)
        store.set_override('proj', 'O1', pinned=True, boost_tier='high')
        store.set_override('proj', 'O2', pinned=True, reserve_now=True, ttl_until=ttl)

        assert store.pin_main_health_fix('proj', 'H') == 1

        assert _queue(store) == [('H', 1), ('O1', 2), ('O2', 3)]
        overrides = store.get_overrides('proj')
        assert overrides['O1'].source is OverrideSource.OPERATOR
        assert overrides['O1'].boost_tier == 'high'
        assert overrides['O1'].reserve_now is False
        assert overrides['O1'].ttl_until is None
        assert overrides['O2'].source is OverrideSource.OPERATOR
        assert overrides['O2'].boost_tier is None
        assert overrides['O2'].reserve_now is True
        assert overrides['O2'].ttl_until == ttl

    def test_regrant_keeps_position_and_rearms_reserve_now(
        self, tmp_path: Path
    ) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override('proj', 'O1', pinned=True)
        store.pin_main_health_fix('proj', 'H')
        store.reorder_pin_queue('proj', ['O1', 'H'])
        store.clear_override('proj', 'H', field='reserve_now')

        assert store.pin_main_health_fix('proj', 'H') == 2

        assert _queue(store) == [('O1', 1), ('H', 2)]
        assert store.get_overrides('proj')['H'].reserve_now is True

    def test_immediate_double_grant_changes_nothing_but_updated_at(
        self, tmp_path: Path
    ) -> None:
        from shared.scheduler_overrides import OverrideStore

        db_path = tmp_path / 'scheduler_overrides.db'
        store = OverrideStore(db_path)
        store.set_override('proj', 'O1', pinned=True)
        store.pin_main_health_fix('proj', 'H')
        before = _rows_without_updated_at(db_path)

        assert store.pin_main_health_fix('proj', 'H') == 1

        assert _rows_without_updated_at(db_path) == before

    def test_newest_fix_goes_first(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override('proj', 'O1', pinned=True)
        store.pin_main_health_fix('proj', 'H')

        assert store.pin_main_health_fix('proj', 'H2') == 1

        assert _queue(store) == [('H2', 1), ('H', 2), ('O1', 3)]

    @pytest.mark.parametrize(
        ('boost_tier', 'pinned'),
        [('low', None), (None, True)],
        ids=['boost-only', 'pinned'],
    )
    def test_operator_row_for_the_task_is_never_written(
        self, tmp_path: Path, boost_tier: str | None, pinned: bool | None
    ) -> None:
        from shared.scheduler_overrides import OverrideStore

        db_path = tmp_path / 'scheduler_overrides.db'
        store = OverrideStore(db_path)
        store.set_override('proj', 'O1', pinned=True)
        store.set_override('proj', 'H', boost_tier=boost_tier, pinned=pinned)
        before = _rows_without_updated_at(db_path)
        before_raw = _raw_row(db_path, 'H')

        assert store.pin_main_health_fix('proj', 'H') is None

        assert _raw_row(db_path, 'H') == before_raw
        assert _rows_without_updated_at(db_path) == before

    def test_operator_unpin_of_the_fix_stands(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.pin_main_health_fix('proj', 'H')
        store.clear_override('proj', 'H', field='pinned')

        assert store.pin_main_health_fix('proj', 'H') is None

        row = store.get_overrides('proj')['H']
        assert row.pinned is False
        assert row.pin_order is None

    def test_a_whole_row_clear_of_the_fix_is_granted_again(
        self, tmp_path: Path
    ) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override('proj', 'O1', pinned=True)
        store.pin_main_health_fix('proj', 'H')
        store.clear_override('proj', 'H')

        assert store.pin_main_health_fix('proj', 'H') == 1

        assert [tid for tid, _ in _queue(store)] == ['H', 'O1']

    def test_a_row_of_an_owner_without_a_rule_raises_and_writes_nothing(
        self, tmp_path: Path
    ) -> None:
        from shared.scheduler_overrides import OverrideStore

        db_path = tmp_path / 'scheduler_overrides.db'
        store = OverrideStore(db_path)
        store.set_override('proj', 'O1', pinned=True)
        store.set_override('proj', 'H', pinned=True)
        conn = sqlite3.connect(str(db_path))
        try:
            conn.execute(
                "UPDATE overrides SET source='future_owner' WHERE task_id='H'"
            )
            conn.commit()
        finally:
            conn.close()
        before = _rows_without_updated_at(db_path)

        with pytest.raises(ValueError, match="'future_owner'"):
            store.pin_main_health_fix('proj', 'H')

        assert _rows_without_updated_at(db_path) == before

    def test_watchdog_row_is_taken_over_at_the_head_without_ttl(
        self, tmp_path: Path
    ) -> None:
        from shared.pin_vocab import OverrideSource
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override('proj', 'O1', pinned=True)
        store.create_watchdog_pin(
            'proj', 'H', ttl_until=datetime(2026, 12, 1, tzinfo=UTC),
        )

        assert store.pin_main_health_fix('proj', 'H') == 1

        assert _queue(store) == [('H', 1), ('O1', 2)]
        row = store.get_overrides('proj')['H']
        assert row.ttl_until is None
        assert row.reserve_now is True
        assert row.source is OverrideSource.MAIN_HEALTH_FIX
        assert store.release_watchdog_pin('proj', 'H') is False

    def test_operator_pin_at_order_zero_moves_behind_the_fix(
        self, tmp_path: Path
    ) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override('proj', 'O0', pinned=True, pin_order=0)

        assert store.pin_main_health_fix('proj', 'H') == 0

        assert _queue(store) == [('H', 0), ('O0', 1)]

    def test_other_projects_rows_are_neither_shifted_nor_read(
        self, tmp_path: Path
    ) -> None:
        from shared.scheduler_overrides import OverrideStore

        db_path = tmp_path / 'scheduler_overrides.db'
        store = OverrideStore(db_path)
        store.set_override('other', 'X0', pinned=True, pin_order=0)
        store.set_override('other', 'X1', pinned=True, pin_order=1)
        other_before = store.get_overrides('other')

        assert store.pin_main_health_fix('proj', 'H') == 1

        assert store.get_overrides('other') == other_before
        assert _queue(store, 'other') == [('X0', 0), ('X1', 1)]

    def test_terminal_sweep_deletes_the_fix_row(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.pin_main_health_fix('proj', 'H')

        assert store.clear_terminal('proj', {'H': 'done'}) == ['H']

        assert 'H' not in store.get_overrides('proj')


# ---------------------------------------------------------------------------
# One connection setup (PRD decision 6)
# ---------------------------------------------------------------------------


def _assert_connection_setup(store: OverrideStore) -> None:
    """Open a connection through the store's ``_connect()`` and assert its setup.

    Per-connection pragmas (busy_timeout, synchronous, wal_autocheckpoint,
    journal_size_limit) are not persisted in the DB file, so they can only be
    observed on the connection that set them; that is why this reads the
    private ``_connect()`` every public method uses.  The shared suite runs
    under production durability, so ``synchronous`` reads FULL (2).
    """
    conn = store._connect()
    try:
        assert conn.isolation_level is None
        assert conn.execute('PRAGMA journal_mode').fetchone()[0] == 'wal'
        assert conn.execute('PRAGMA busy_timeout').fetchone()[0] == 30000
        assert conn.execute('PRAGMA synchronous').fetchone()[0] == 2
        assert conn.execute('PRAGMA wal_autocheckpoint').fetchone()[0] == 100
        assert conn.execute('PRAGMA journal_size_limit').fetchone()[0] == 67108864
    finally:
        conn.close()


class TestOverrideStorePragmas:
    """OverrideStore opens every connection one way: autocommit, 30 s busy wait, full triad."""

    def test_init_applies_the_connection_setup(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'overrides.db')
        _assert_connection_setup(store)

    def test_write_lock_is_held_between_max_read_and_upsert(
        self, tmp_path: Path
    ) -> None:
        """No other writer can begin while set_override sits between MAX and UPSERT.

        The ``_after_max_select`` hook runs inside set_override's transaction,
        right after it read MAX(pin_order).  From there a second connection
        tries BEGIN IMMEDIATE without waiting: it must be refused, because a
        concurrent pin landing in that window would read the same MAX and
        collide.  A deferred transaction would hold only a SHARED lock at that
        point and let the second writer in.
        """
        from shared.scheduler_overrides import OverrideStore

        db_path = tmp_path / 'overrides.db'
        store = OverrideStore(db_path)
        refusals: list[str] = []

        def try_competing_writer() -> None:
            other = sqlite3.connect(str(db_path), timeout=0, isolation_level=None)
            try:
                other.execute('BEGIN IMMEDIATE')
                other.execute('ROLLBACK')
            except sqlite3.OperationalError as exc:
                refusals.append(str(exc))
            finally:
                other.close()

        store._after_max_select = try_competing_writer
        store.set_override('proj', 'A', pinned=True)

        assert refusals == ['database is locked']
        assert store.get_overrides('proj')['A'].pin_order == 1

    def test_checkpoint_returns_result_with_busy_zero(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore
        from shared.sqlite_sync_base import CheckpointResult

        store = OverrideStore(tmp_path / 'overrides.db')
        result = store.checkpoint()
        assert isinstance(result, CheckpointResult)
        assert result.busy == 0

    def test_checkpoint_truncates_wal_after_writes(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        db_path = tmp_path / 'overrides.db'
        wal_path = Path(str(db_path) + '-wal')
        store = OverrideStore(db_path)

        # Long-lived writer to accumulate WAL frames without close-checkpoint firing.
        writer = sqlite3.connect(str(db_path))
        try:
            writer.execute('PRAGMA journal_mode=WAL')
            for i in range(5):
                writer.execute(
                    'INSERT OR REPLACE INTO overrides '
                    '(project_root, task_id, pinned, reserve_now, created_at, updated_at) '
                    'VALUES (?, ?, 0, 0, ?, ?)',
                    ('proj', f'task-{i}', '2026-01-01T00:00:00+00:00', '2026-01-01T00:00:00+00:00'),
                )
            writer.commit()
            assert wal_path.exists() and wal_path.stat().st_size > 0
        finally:
            writer.close()

        result = store.checkpoint()
        assert result.busy == 0
        after_size = wal_path.stat().st_size if wal_path.exists() else 0
        assert after_size <= 32


# ---------------------------------------------------------------------------
# Structured errors and the public validation vocabulary
# ---------------------------------------------------------------------------


class TestStructuredErrors:
    def test_pin_order_collision_carries_its_fields(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore, PinOrderCollision

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override('proj', 'A', pinned=True, pin_order=4)

        with pytest.raises(PinOrderCollision) as excinfo:
            store.set_override('proj', 'B', pinned=True, pin_order=4)

        assert excinfo.value.task_id == 'B'
        assert excinfo.value.pin_order == 4
        assert excinfo.value.conflicting_task_id == 'A'
        assert 'B' not in store.get_overrides('proj')

    def test_validation_error_is_a_value_error(self) -> None:
        from shared.scheduler_overrides import OverrideValidationError

        assert issubclass(OverrideValidationError, ValueError)

    def test_bad_boost_tier_names_the_value_and_every_tier(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore, OverrideValidationError
        from shared.task_priorities import PRIORITY_TIERS

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        with pytest.raises(OverrideValidationError) as excinfo:
            store.set_override('proj', 'A', boost_tier='urgent')

        message = str(excinfo.value)
        assert "'urgent'" in message
        for tier in PRIORITY_TIERS:
            assert repr(tier) in message

    def test_pinned_boost_tier_is_refused_naming_pinned_true(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import (
            OverrideStore,
            OverrideValidationError,
            validate_set_override_args,
        )

        with pytest.raises(OverrideValidationError) as bare:
            validate_set_override_args(boost_tier='pinned')
        assert 'set_task_priority_override(pinned=True)' in str(bare.value)

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        with pytest.raises(OverrideValidationError) as excinfo:
            store.set_override('proj', 'A', boost_tier='pinned')

        assert 'set_task_priority_override(pinned=True)' in str(excinfo.value)
        assert 'A' not in store.get_overrides('proj')

    def test_pin_order_without_pinned_is_a_validation_error(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore, OverrideValidationError

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        with pytest.raises(OverrideValidationError, match='pin_order'):
            store.set_override('proj', 'A', pin_order=3)

    def test_bad_clear_field_names_the_field(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore, OverrideValidationError

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        with pytest.raises(OverrideValidationError, match="'bogus'"):
            store.clear_override('proj', 'A', field='bogus')

    def test_naive_ttl_is_a_validation_error(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore, OverrideValidationError

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        with pytest.raises(OverrideValidationError, match='timezone'):
            store.set_override('proj', 'A', boost_tier='high', ttl_until=datetime(2030, 1, 1))

    def test_reorder_duplicates_name_each_duplicate(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore, OverrideValidationError

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        for tid in ('A', 'B', 'C'):
            store.set_override('proj', tid, pinned=True)

        with pytest.raises(OverrideValidationError) as excinfo:
            store.reorder_pin_queue('proj', ['A', 'A', 'B', 'B', 'C'])

        message = str(excinfo.value)
        assert 'duplicate' in message
        assert "(duplicates: ['A', 'B'])" in message

    def test_reorder_set_mismatch_names_supplied_and_expected(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore, OverrideValidationError

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        for tid in ('A', 'B'):
            store.set_override('proj', tid, pinned=True)

        with pytest.raises(OverrideValidationError) as excinfo:
            store.reorder_pin_queue('proj', ['A'])

        message = str(excinfo.value)
        assert 'supplied' in message
        assert 'expected' in message

    def test_valid_clear_fields_is_public(self) -> None:
        from shared.scheduler_overrides import VALID_CLEAR_FIELDS

        assert frozenset({'boost_tier', 'pinned', 'reserve_now', 'ttl'}) == VALID_CLEAR_FIELDS

    def test_reorder_csv_ignores_blank_entries(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        for tid in ('A', 'B', 'C'):
            store.set_override('proj', tid, pinned=True)

        store.reorder_pin_queue('proj', 'C, A, ,B')

        assert [tid for tid, _ in store.get_pin_queue('proj')] == ['C', 'A', 'B']


class TestIfExists:
    def test_absent_file_returns_none_and_touches_nothing(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        db_path = tmp_path / 'missing' / 'scheduler_overrides.db'

        assert OverrideStore.if_exists(db_path) is None
        assert not db_path.exists()
        assert not db_path.parent.exists()

    def test_present_file_returns_a_store_that_reads_its_rows(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        db_path = tmp_path / 'scheduler_overrides.db'
        OverrideStore(db_path).set_override('proj', 'A', boost_tier='high')

        store = OverrideStore.if_exists(db_path)

        assert store is not None
        assert store.get_overrides('proj')['A'].boost_tier == 'high'

    def test_get_overrides_returns_unpinned_rows_too(self, tmp_path: Path) -> None:
        from shared.scheduler_overrides import OverrideStore

        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override('proj', 'pinned', pinned=True)
        store.set_override('proj', 'boosted', boost_tier='low')
        store.set_override('proj', 'reserved', reserve_now=True)

        overrides = store.get_overrides('proj')

        assert set(overrides) == {'pinned', 'boosted', 'reserved'}
        assert overrides['boosted'].pinned is False
        assert overrides['reserved'].reserve_now is True


# ---------------------------------------------------------------------------
# The pin journal: every writer journals its transition in its own transaction
# ---------------------------------------------------------------------------

_JOURNAL_AT = datetime(2026, 12, 24, 12, 0, tzinfo=UTC)


def _journal_store(tmp_path: Path) -> OverrideStore:
    from shared.scheduler_overrides import OverrideStore

    return OverrideStore(tmp_path / 'scheduler_overrides.db', clock=lambda: _JOURNAL_AT)


def _journal(store: OverrideStore, project_root: str = 'proj') -> list:
    return [e.transition for e in store.journal.pending(project_root, after_seq=0, limit=1000).entries]


def _kinds(store: OverrideStore, project_root: str = 'proj') -> list[tuple[str, str, str]]:
    return [(t.task_id, t.kind.value, t.reason.value) for t in _journal(store, project_root)]


class TestJournalSchema:
    def test_the_four_journal_tables_exist_beside_overrides(self, tmp_path: Path) -> None:
        store = _journal_store(tmp_path)
        conn = sqlite3.connect(str(store.db_path))
        try:
            names = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        finally:
            conn.close()
        assert {
            'overrides', 'pin_queue_meta', 'pin_transitions',
            'dispatch_pin_cohorts', 'pin_command_results',
        } <= names


class TestWritersJournal:
    def test_set_override_pin_journals_pinned_with_actor(self, tmp_path: Path) -> None:
        from shared.pin_vocab import OverrideSource, PinActor

        store = _journal_store(tmp_path)
        store.set_override('proj', 'A', pinned=True, actor=PinActor.FUSED_MEMORY)
        (row,) = _journal(store)
        assert (row.task_id, row.kind.value, row.reason.value, row.actor.value) == (
            'A', 'pinned', 'operator_set', 'fused-memory',
        )
        assert (row.after_source, row.after_order) == (OverrideSource.OPERATOR, 1)
        assert row.effective_at == _JOURNAL_AT
        assert row.project_root == 'proj'

    def test_default_actor_is_unattributed(self, tmp_path: Path) -> None:
        store = _journal_store(tmp_path)
        store.set_override('proj', 'A', pinned=True)
        (row,) = _journal(store)
        assert row.actor.value == 'unattributed'

    def test_reorder_journals_one_row_per_moved_task(self, tmp_path: Path) -> None:
        store = _journal_store(tmp_path)
        for tid in ('A', 'B', 'C'):
            store.set_override('proj', tid, pinned=True)
        store.reorder_pin_queue('proj', ['B', 'A', 'C'])
        moved = [r for r in _journal(store) if r.kind.value == 'reordered']
        assert [(r.task_id, r.before_order, r.after_order, r.reason.value) for r in moved] == [
            ('A', 1, 2, 'operator_reorder'), ('B', 2, 1, 'operator_reorder'),
        ]

    def test_clear_pinned_on_operator_row_journals_unpinned(self, tmp_path: Path) -> None:
        store = _journal_store(tmp_path)
        store.set_override('proj', 'A', pinned=True, boost_tier='high')
        store.clear_override('proj', 'A', field='pinned')
        assert _kinds(store)[-1] == ('A', 'unpinned', 'operator_clear')

    def test_watchdog_pin_and_release(self, tmp_path: Path) -> None:
        store = _journal_store(tmp_path)
        store.create_watchdog_pin('proj', 'W', ttl_until=_JOURNAL_AT + timedelta(hours=1))
        store.release_watchdog_pin('proj', 'W')
        rows = _journal(store)
        assert [(r.kind.value, r.reason.value, r.actor.value) for r in rows] == [
            ('pinned', 'watchdog_pin', 'orchestrator'),
            ('unpinned', 'watchdog_release', 'orchestrator'),
        ]

    def test_main_health_fix_grant_journals_pin_and_shifts(self, tmp_path: Path) -> None:
        store = _journal_store(tmp_path)
        store.set_override('proj', 'A', pinned=True)
        store.set_override('proj', 'B', pinned=True)
        store.pin_main_health_fix('proj', 'H')
        assert _kinds(store)[2:] == [
            ('A', 'reordered', 'main_health_fix_grant'),
            ('B', 'reordered', 'main_health_fix_grant'),
            ('H', 'pinned', 'main_health_fix_grant'),
        ]

    def test_main_health_fix_takeover_of_a_watchdog_row_is_owner_changed(
        self, tmp_path: Path,
    ) -> None:
        store = _journal_store(tmp_path)
        store.create_watchdog_pin('proj', 'W', ttl_until=_JOURNAL_AT + timedelta(hours=1))
        store.pin_main_health_fix('proj', 'W')
        assert _kinds(store)[-1] == ('W', 'owner_changed', 'main_health_fix_grant')

    def test_clear_expired_journals_ttl_expired(self, tmp_path: Path) -> None:
        store = _journal_store(tmp_path)
        store.set_override('proj', 'A', pinned=True, ttl_until=_JOURNAL_AT + timedelta(minutes=1))
        store.clear_expired('proj', now=_JOURNAL_AT + timedelta(hours=1))
        assert _kinds(store)[-1] == ('A', 'unpinned', 'ttl_expired')
        assert _journal(store)[-1].actor.value == 'orchestrator'

    def test_clear_terminal_stamps_terminal_status(self, tmp_path: Path) -> None:
        store = _journal_store(tmp_path)
        for tid in ('C', 'D', 'G'):
            store.set_override('proj', tid, pinned=True)
        store.pin_main_health_fix('proj', 'T')
        store.clear_override('proj', 'T', field='pinned')
        deleted = store.clear_terminal(
            'proj', {'D': 'done', 'C': 'cancelled', 'G': None, 'T': 'done'},
        )
        assert deleted == ['C', 'D', 'G', 'T']
        gc = [r for r in _journal(store) if r.reason.value == 'terminal_gc']
        assert [(r.task_id, r.kind.value, r.terminal_status) for r in gc] == [
            ('C', 'terminal_gc', 'cancelled'),
            ('D', 'terminal_gc', 'done'),
            ('G', 'terminal_gc', None),
            ('T', 'tombstone_cleared', 'done'),
        ]


class TestTombstoneJournal:
    def test_operator_clear_of_a_fix_pin_leaves_and_journals_a_tombstone(
        self, tmp_path: Path,
    ) -> None:
        from shared.pin_vocab import OverrideSource

        store = _journal_store(tmp_path)
        store.pin_main_health_fix('proj', 'H')
        store.clear_override('proj', 'H', field='pinned')
        row = store.get_overrides('proj')['H']
        assert (row.pinned, row.source) == (False, OverrideSource.MAIN_HEALTH_FIX)
        last = _journal(store)[-1]
        assert last.kind.value == 'unpinned'
        assert (last.after_source, last.after_order) == (OverrideSource.MAIN_HEALTH_FIX, None)
        revisions = store.revisions('proj')
        journal_len = len(_journal(store))

        assert store.pin_main_health_fix('proj', 'H') is None
        assert len(_journal(store)) == journal_len
        assert store.revisions('proj') == revisions


class TestRevisions:
    def test_fresh_project_is_zero(self, tmp_path: Path) -> None:
        store = _journal_store(tmp_path)
        assert (store.revisions('proj').pin_revision, store.revisions('proj').override_revision) == (0, 0)

    def test_pin_change_bumps_pin_revision_only(self, tmp_path: Path) -> None:
        store = _journal_store(tmp_path)
        store.set_override('proj', 'A', pinned=True)
        revisions = store.revisions('proj')
        assert (revisions.pin_revision, revisions.override_revision) == (1, 0)

    def test_boost_and_reserve_bump_override_revision_only(self, tmp_path: Path) -> None:
        store = _journal_store(tmp_path)
        store.set_override('proj', 'A', boost_tier='high')
        store.set_override('proj', 'A', reserve_now=True)
        store.clear_override('proj', 'A', field='reserve_now')
        revisions = store.revisions('proj')
        assert (revisions.pin_revision, revisions.override_revision) == (0, 3)
        assert _journal(store) == []

    def test_no_op_writes_bump_nothing_and_journal_nothing(self, tmp_path: Path) -> None:
        store = _journal_store(tmp_path)
        store.set_override('proj', 'O', boost_tier='high')
        before = store.revisions('proj')
        assert store.create_watchdog_pin('proj', 'O', ttl_until=_JOURNAL_AT + timedelta(hours=1)) is None
        assert store.pin_main_health_fix('proj', 'O') is None
        assert store.revisions('proj') == before
        assert _journal(store) == []


def _install_journal_down_trigger(db_path: Path) -> None:
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            "CREATE TRIGGER journal_down BEFORE INSERT ON pin_transitions "
            "BEGIN SELECT RAISE(ABORT, 'journal down'); END"
        )
        conn.commit()
    finally:
        conn.close()


class TestJournalAtomicity:
    def test_a_failed_journal_insert_rolls_back_the_pin(self, tmp_path: Path) -> None:
        store = _journal_store(tmp_path)
        _install_journal_down_trigger(store.db_path)
        with pytest.raises(sqlite3.IntegrityError, match='journal down'):
            store.set_override('proj', 'A', pinned=True)
        assert store.get_overrides('proj') == {}

    def test_a_failed_journal_insert_rolls_back_a_reorder(self, tmp_path: Path) -> None:
        store = _journal_store(tmp_path)
        store.set_override('proj', 'A', pinned=True)
        store.set_override('proj', 'B', pinned=True)
        _install_journal_down_trigger(store.db_path)
        with pytest.raises(sqlite3.IntegrityError, match='journal down'):
            store.reorder_pin_queue('proj', ['B', 'A'])
        assert _queue(store, 'proj') == [('A', 1), ('B', 2)]


class TestSettleDispatch:
    def test_watchdog_pin_records_cohort_and_is_released(self, tmp_path: Path) -> None:
        from shared.pin_vocab import DispatchCohort, OverrideSource, PinActor

        store = _journal_store(tmp_path)
        store.set_override('proj', 'A', pinned=True)
        store.create_watchdog_pin('proj', 'W', ttl_until=_JOURNAL_AT + timedelta(hours=1))
        at = _JOURNAL_AT + timedelta(minutes=5)
        assert store.settle_dispatch('proj', 'W', dispatched_at=at, actor=PinActor.ORCHESTRATOR) is True
        assert 'W' not in store.get_overrides('proj')
        assert _kinds(store)[-1] == ('W', 'unpinned', 'dispatch_release')
        cohorts = store.journal.pending('proj', after_seq=0, limit=10).cohorts
        assert cohorts == (DispatchCohort('proj', 'W', at, OverrideSource.STARVATION_WATCHDOG, 2),)

    def test_operator_pin_records_cohort_and_stays(self, tmp_path: Path) -> None:
        from shared.pin_vocab import DispatchCohort, OverrideSource, PinActor

        store = _journal_store(tmp_path)
        store.set_override('proj', 'A', pinned=True)
        journal_len = len(_journal(store))
        assert store.settle_dispatch(
            'proj', 'A', dispatched_at=_JOURNAL_AT, actor=PinActor.ORCHESTRATOR,
        ) is False
        assert store.get_overrides('proj')['A'].pinned is True
        assert len(_journal(store)) == journal_len
        cohorts = store.journal.pending('proj', after_seq=0, limit=10).cohorts
        assert cohorts == (DispatchCohort('proj', 'A', _JOURNAL_AT, OverrideSource.OPERATOR, 1),)

    @pytest.mark.parametrize('main_health_fix', [False, True])
    def test_armed_reserve_now_ends_and_the_rest_of_the_row_stays(
        self, tmp_path: Path, main_health_fix: bool,
    ) -> None:
        store = _journal_store(tmp_path)
        if main_health_fix:
            store.pin_main_health_fix('proj', 'A')
        else:
            store.set_override('proj', 'A', reserve_now=True, boost_tier='high')
        armed = store.get_overrides('proj')['A']
        assert armed.reserve_now is True

        assert store.settle_dispatch('proj', 'A', dispatched_at=_JOURNAL_AT) is False

        settled = store.get_overrides('proj')['A']
        assert settled.reserve_now is False
        assert (settled.source, settled.pinned, settled.pin_order, settled.boost_tier) == (
            armed.source, armed.pinned, armed.pin_order, armed.boost_tier)

    @pytest.mark.parametrize('pinned', [False, None])
    def test_unpinned_or_absent_records_nothing(self, tmp_path: Path, pinned: bool | None) -> None:
        from shared.pin_vocab import PinActor

        store = _journal_store(tmp_path)
        if pinned is not None:
            store.set_override('proj', 'A', boost_tier='high')
        assert store.settle_dispatch(
            'proj', 'A', dispatched_at=_JOURNAL_AT, actor=PinActor.ORCHESTRATOR,
        ) is False
        assert store.journal.pending('proj', after_seq=0, limit=10).cohorts == ()
