"""When the review checkpoint is due, read off run events (task 5343).

Every backlog here is read from a real EventStore on a tmp_path db, with
landings written through the production merge_finalized serializer.
"""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _review_landings import record_landing

from orchestrator.config import ReviewConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.review_cadence import (
    Landing,
    ReviewBacklog,
    ReviewMode,
    ReviewRun,
    read_review_backlog,
)

pytestmark = pytest.mark.medium

_T0 = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


def _run(
    mode: ReviewMode, reviewed_through: int, *,
    review_id: str = 'r', finished_at: datetime = _T0, conclusive: bool = True,
) -> ReviewRun:
    return ReviewRun(
        review_id=review_id,
        mode=mode,
        findings_count=0,
        tasks_filed=0,
        tasks_amended=0,
        cost_usd=0.0,
        reviewed_through=reviewed_through,
        landings_covered=0,
        conclusive=conclusive,
        finished_at=finished_at,
    )


def _record_run(
    store: EventStore, mode: ReviewMode, reviewed_through: int, review_id: str, *, conclusive: bool = True,
) -> int:
    row_id = store.emit(
        EventType.review_checkpoint_run,
        data=_run(mode, reviewed_through, review_id=review_id, conclusive=conclusive).event_data(),
    )
    assert row_id is not None
    return row_id


def _row_time(store: EventStore, row_id: int) -> datetime:
    rows = store.fetch_events_by_type_all_runs(EventType.review_checkpoint_run)
    return datetime.fromisoformat(next(row['timestamp'] for row in rows if row['id'] == row_id))


@pytest.fixture
def store(tmp_path: Path) -> EventStore:
    return EventStore(tmp_path / 'runs.db', 'run-A')


class TestReadReviewBacklog:
    def test_only_done_landings_count(self, store: EventStore) -> None:
        first = record_landing(store, '1', 'sha1')
        for n, state in enumerate(('blocked', 'conflict', 'abandoned', 'superseded'), start=2):
            record_landing(store, str(n), f'sha{n}', state=state)
        last = record_landing(store, '6', 'sha6')

        backlog = read_review_backlog(store)

        assert backlog.unreviewed == (Landing(first, 'sha1'), Landing(last, 'sha6'))
        assert backlog.merges == ('sha1', 'sha6')
        assert backlog.landings_since_full == 2

    def test_a_landing_whose_wip_restore_conflicted_still_counts(self, store: EventStore) -> None:
        """done_wip_recovery advanced main; already_merged advanced nothing."""
        landed = record_landing(store, '1', 'sha1', state='done_wip_recovery')
        record_landing(store, '2', 'sha2', state='already_merged')

        backlog = read_review_backlog(store)

        assert backlog.unreviewed == (Landing(landed, 'sha1'),)
        assert backlog.landings_since_full == 1

    def test_landings_written_by_two_runs_on_one_db_add_up(self, tmp_path: Path) -> None:
        db_path = tmp_path / 'runs.db'
        before_redeploy = EventStore(db_path, 'run-A')
        record_landing(before_redeploy, '1', 'sha1')
        record_landing(before_redeploy, '2', 'sha2')
        after_redeploy = EventStore(db_path, 'run-B')
        record_landing(after_redeploy, '3', 'sha3')
        record_landing(after_redeploy, '4', 'sha4')

        backlog = read_review_backlog(after_redeploy)

        assert backlog.merges == ('sha1', 'sha2', 'sha3', 'sha4')
        assert backlog.landings_since_full == 4

    def test_a_run_row_splits_the_landings_at_its_watermark(self, store: EventStore) -> None:
        record_landing(store, '1', 'sha1')
        covered = record_landing(store, '2', 'sha2')
        during_review = record_landing(store, '3', 'sha3')
        _record_run(store, ReviewMode.FOCUSED, covered, 'r1')
        after_review = record_landing(store, '4', 'sha4')

        backlog = read_review_backlog(store)

        assert backlog.unreviewed == (Landing(during_review, 'sha3'), Landing(after_review, 'sha4'))
        assert backlog.reviewed_through == covered
        assert backlog.covered_through == after_review

    def test_merges_are_the_distinct_known_shas_in_landing_order(self, store: EventStore) -> None:
        record_landing(store, '1', 'a')
        record_landing(store, '2', None)
        record_landing(store, '3', 'b')
        record_landing(store, '4', 'a')

        assert read_review_backlog(store).merges == ('a', 'b')

    def test_covered_through_is_the_newest_run_watermark_when_nothing_is_unreviewed(
        self, store: EventStore,
    ) -> None:
        covered = record_landing(store, '1', 'sha1')
        _record_run(store, ReviewMode.FOCUSED, covered, 'r1')

        backlog = read_review_backlog(store)

        assert backlog.unreviewed == ()
        assert backlog.covered_through == covered

    def test_landings_since_full_count_from_the_newest_full_run_only(
        self, store: EventStore,
    ) -> None:
        first = record_landing(store, '1', 'sha1')
        full_row = _record_run(store, ReviewMode.FULL, first, 'full-1')
        record_landing(store, '2', 'sha2')
        focused_through = record_landing(store, '3', 'sha3')
        _record_run(store, ReviewMode.FOCUSED, focused_through, 'focused-1')
        newest = record_landing(store, '4', 'sha4')

        backlog = read_review_backlog(store)

        assert backlog.landings_since_full == 3
        assert backlog.unreviewed == (Landing(newest, 'sha4'),)
        assert backlog.last_full_at == _row_time(store, full_row)

    def test_a_run_that_was_never_written_still_advances_both_watermarks(
        self, store: EventStore,
    ) -> None:
        record_landing(store, '1', 'sha1')
        covered = record_landing(store, '2', 'sha2')
        lost = _run(ReviewMode.FULL, covered, review_id='lost')

        backlog = read_review_backlog(store, also_ran=(lost,))

        assert backlog.unreviewed == ()
        assert backlog.landings_since_full == 0
        assert backlog.last_full_at == lost.finished_at
        assert backlog.covered_through == covered

    def test_a_run_both_written_and_held_in_process_counts_once(self, store: EventStore) -> None:
        covered = record_landing(store, '1', 'sha1')
        _record_run(store, ReviewMode.FULL, covered, 'r1')
        newer = record_landing(store, '2', 'sha2')

        backlog = read_review_backlog(store, also_ran=(_run(ReviewMode.FULL, covered, review_id='r1'),))

        assert backlog.unreviewed == (Landing(newer, 'sha2'),)
        assert backlog.landings_since_full == 1

    def test_two_runs_sharing_a_review_id_both_count(self, store: EventStore) -> None:
        first = record_landing(store, '1', 'sha1')
        _record_run(store, ReviewMode.FULL, first, 'same-second')
        record_landing(store, '2', 'sha2')
        focused_through = record_landing(store, '3', 'sha3')
        _record_run(store, ReviewMode.FOCUSED, focused_through, 'same-second')

        backlog = read_review_backlog(store)

        assert backlog.landings_since_full == 2
        assert backlog.unreviewed == ()
        assert backlog.last_full_at is not None

    def test_with_no_run_every_done_landing_is_unreviewed(self, store: EventStore) -> None:
        ids = [record_landing(store, str(n), f'sha{n}') for n in range(3)]

        backlog = read_review_backlog(store)

        assert [landing.event_id for landing in backlog.unreviewed] == ids
        assert backlog.landings_since_full == 3
        assert backlog.last_full_at is None
        assert backlog.reviewed_through == 0

    def test_an_inconclusive_focused_run_leaves_its_landings_unreviewed(self, store: EventStore) -> None:
        reviewed = record_landing(store, '1', 'sha1')
        _record_run(store, ReviewMode.FOCUSED, reviewed, 'reported')
        carried = record_landing(store, '2', 'sha2')
        _record_run(store, ReviewMode.FOCUSED, carried, 'cut-off', conclusive=False)
        later = record_landing(store, '3', 'sha3')

        backlog = read_review_backlog(store)

        assert backlog.unreviewed == (Landing(carried, 'sha2'), Landing(later, 'sha3'))
        assert backlog.merges == ('sha2', 'sha3')
        assert backlog.landings_since_run == 1
        assert backlog.reviewed_through == reviewed
        assert backlog.covered_through == later

    def test_with_only_an_inconclusive_run_nothing_is_reviewed(self, store: EventStore) -> None:
        carried = record_landing(store, '1', 'sha1')
        _record_run(store, ReviewMode.FOCUSED, carried, 'cut-off', conclusive=False)

        backlog = read_review_backlog(store)

        assert backlog.unreviewed == (Landing(carried, 'sha1'),)
        assert backlog.landings_since_run == 0
        assert backlog.reviewed_through == 0

    def test_an_inconclusive_full_run_restarts_the_full_gates_but_not_the_scope(
        self, store: EventStore,
    ) -> None:
        carried = record_landing(store, '1', 'sha1')
        full_row = _record_run(store, ReviewMode.FULL, carried, 'cut-off', conclusive=False)
        later = record_landing(store, '2', 'sha2')

        backlog = read_review_backlog(store)

        assert backlog.last_full_at == _row_time(store, full_row)
        assert backlog.landings_since_full == 1
        assert backlog.unreviewed == (Landing(carried, 'sha1'), Landing(later, 'sha2'))

    @pytest.mark.parametrize('mode', list(ReviewMode))
    def test_a_later_conclusive_run_clears_the_carried_landings(
        self, store: EventStore, mode: ReviewMode,
    ) -> None:
        carried = record_landing(store, '1', 'sha1')
        _record_run(store, ReviewMode.FOCUSED, carried, 'cut-off', conclusive=False)
        covered = record_landing(store, '2', 'sha2')
        _record_run(store, mode, covered, 'reported')

        backlog = read_review_backlog(store)

        assert backlog.unreviewed == ()
        assert backlog.reviewed_through == covered

    def test_a_row_written_before_conclusive_existed_counts_as_conclusive(self, store: EventStore) -> None:
        covered = record_landing(store, '1', 'sha1')
        data = _run(ReviewMode.FOCUSED, covered).event_data()
        del data['conclusive']
        store.emit(EventType.review_checkpoint_run, data=data)

        backlog = read_review_backlog(store)

        assert backlog.unreviewed == ()
        assert backlog.reviewed_through == covered

    def test_an_unreadable_store_raises(self, store: EventStore) -> None:
        store.db_path.write_bytes(b'not a database' * 64)
        for sidecar in ('-wal', '-shm'):
            Path(f'{store.db_path}{sidecar}').unlink(missing_ok=True)

        with pytest.raises(sqlite3.DatabaseError):
            read_review_backlog(store)


def _backlog(
    *, unreviewed: int, since_full: int, since_run: int | None = None, last_full_at: datetime | None = None,
) -> ReviewBacklog:
    return ReviewBacklog(
        unreviewed=tuple(Landing(n + 1, f'sha{n}') for n in range(unreviewed)),
        landings_since_run=unreviewed if since_run is None else since_run,
        landings_since_full=since_full,
        last_full_at=last_full_at,
        reviewed_through=0,
    )


def _review(*, full: bool = True) -> ReviewConfig:
    return ReviewConfig(
        interval=5,
        full_review_on_complete=full,
        full_review_min_interval_secs=3600.0,
        full_review_min_tasks=20,
    )


class TestReviewBacklogDue:
    def test_focused_is_due_at_exactly_interval_unreviewed_landings(self) -> None:
        review = _review(full=False)

        assert _backlog(unreviewed=4, since_full=4).due(review, _T0) is None
        assert _backlog(unreviewed=5, since_full=5).due(review, _T0) is ReviewMode.FOCUSED

    def test_landings_carried_over_from_an_inconclusive_run_do_not_make_focused_due(self) -> None:
        review = _review(full=False)

        assert _backlog(unreviewed=9, since_run=4, since_full=9).due(review, _T0) is None
        assert _backlog(unreviewed=10, since_run=5, since_full=10).due(review, _T0) is ReviewMode.FOCUSED

    def test_full_is_due_with_no_full_run_once_enough_landings(self) -> None:
        review = _review()

        assert _backlog(unreviewed=0, since_full=19).due(review, _T0) is None
        assert _backlog(unreviewed=0, since_full=20).due(review, _T0) is ReviewMode.FULL

    def test_full_is_due_once_the_last_full_run_is_old_enough(self) -> None:
        old = _T0 - timedelta(seconds=3600)

        assert _backlog(unreviewed=0, since_full=20, last_full_at=old).due(_review(), _T0) is ReviewMode.FULL

    def test_full_wins_when_both_are_due(self) -> None:
        assert _backlog(unreviewed=20, since_full=20).due(_review(), _T0) is ReviewMode.FULL

    def test_full_is_never_due_when_full_review_on_complete_is_off(self) -> None:
        review = _review(full=False)

        assert _backlog(unreviewed=0, since_full=100).due(review, _T0) is None
        assert _backlog(unreviewed=100, since_full=100).due(review, _T0) is ReviewMode.FOCUSED

    def test_the_time_gate_is_closed_just_after_a_full_run(self) -> None:
        finished = datetime.now(UTC)
        backlog = _backlog(unreviewed=0, since_full=20, last_full_at=finished)
        review = _review()

        assert backlog.due(review, finished) is None
        assert backlog.due(review, finished + timedelta(seconds=3599)) is None
        assert backlog.due(review, finished + timedelta(seconds=3600)) is ReviewMode.FULL
