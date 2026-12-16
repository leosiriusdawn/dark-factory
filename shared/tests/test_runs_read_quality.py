"""Tests for shared/src/shared/runs_read/quality.py (S22 rho1, contract C5).

The quality queries are the per-landing sources shared.quality_series reads.
Each store here is built with quality_series_fixtures.RunsDbBuilder and every
query runs through run_query on the builder's connection, as the quality
series runs them on its caller's connection.
"""
from __future__ import annotations

from datetime import datetime
from pathlib import Path

import pytest
from quality_series_fixtures import RunsDbBuilder, at_hour

from shared.runs_read.quality import (
    LandingEvent,
    TrainMemberLanding,
    attributed_train_landings,
    coalesced_train_landings,
    done_merge_landings,
    unrecognised_train_event_ids,
)
from shared.runs_read.query import run_query

pytestmark = pytest.mark.medium

_SHA_A = 'a' * 40
_SHA_B = 'b' * 40
_SHA_C = 'c' * 40


@pytest.fixture
def db(tmp_path: Path):
    builder = RunsDbBuilder(tmp_path / 'runs.db')
    yield builder
    builder.close()


def _aware(at: datetime) -> bool:
    return at.utcoffset() is not None


class TestDoneMergeLandings:
    def test_one_landing_per_done_merge_with_a_sha(self, db):
        db.merge_done(at_hour(1), '101', _SHA_A)
        db.merge_state(at_hour(2), '102', 'superseded', superseded_by='coalesce-x')
        db.merge_state(at_hour(3), '103', 'blocked')
        db.merge_done(at_hour(4), '104', _SHA_B)

        rows = run_query(db.conn, done_merge_landings())

        assert [(r.task_id, r.merge_sha, r.at) for r in rows] == [
            ('101', _SHA_A, at_hour(1)), ('104', _SHA_B, at_hour(4)),
        ]
        assert all(isinstance(r, LandingEvent) for r in rows)
        assert all(_aware(r.at) and isinstance(r.task_id, str) for r in rows)
        assert rows[0].event_id < rows[1].event_id

    def test_a_naive_event_timestamp_is_refused_naming_it(self, db):
        db.event('2026-10-27T10:00:00', 'merge_finalized', '101',
                 {'state': 'done', 'merge_sha': _SHA_A})

        with pytest.raises(ValueError) as excinfo:
            run_query(db.conn, done_merge_landings())

        assert '2026-10-27T10:00:00' in str(excinfo.value)
        assert 'offset' in str(excinfo.value)


class TestCoalescedTrainLandings:
    def test_one_landing_per_member_with_its_position_and_the_train_size(self, db):
        db.train_merged(at_hour(5), '105', ['103', '104', '105'], _SHA_C, _SHA_A)

        rows = run_query(db.conn, coalesced_train_landings())

        assert [(r.task_id, r.position, r.train_size, r.merge_sha) for r in rows] == [
            ('103', 0, 3, _SHA_C), ('104', 1, 3, _SHA_C), ('105', 2, 3, _SHA_C),
        ]
        assert all(isinstance(r, TrainMemberLanding) for r in rows)
        assert len({r.event_id for r in rows}) == 1
        assert all(r.at == at_hour(5) and _aware(r.at) for r in rows)

    def test_an_attributed_train_event_is_not_a_coalesced_one(self, db):
        db.train_attributed(at_hour(5), '107', 'coalesce-x', _SHA_B)

        assert run_query(db.conn, coalesced_train_landings()) == []


class TestAttributedTrainLandings:
    def test_an_attributed_member_lands_under_its_own_sha(self, db):
        db.train_attributed(at_hour(6), '107', 'coalesce-x', _SHA_B)
        db.train_merged(at_hour(7), '105', ['103', '105'], _SHA_C, _SHA_A)

        rows = run_query(db.conn, attributed_train_landings())

        assert [(r.task_id, r.merge_sha, r.at) for r in rows] == [('107', _SHA_B, at_hour(6))]
        assert isinstance(rows[0], LandingEvent)


class TestUnrecognisedTrainEventIds:
    def test_lists_train_events_with_neither_payload_ascending(self, db):
        db.train_merged(at_hour(1), '105', ['103', '105'], _SHA_C, _SHA_A)
        db.event(at_hour(2), 'train_merged', '110', {'train_id': 'odd'})
        db.train_attributed(at_hour(3), '107', 'coalesce-x', _SHA_B)
        db.event(at_hour(4), 'train_merged', '111', {'member_task_ids': []})

        ids = run_query(db.conn, unrecognised_train_event_ids())

        assert ids == [2, 4]

    def test_recognised_events_only_answer_empty(self, db):
        db.train_merged(at_hour(1), '105', ['103', '105'], _SHA_C, _SHA_A)
        db.train_attributed(at_hour(3), '107', 'coalesce-x', _SHA_B)

        assert run_query(db.conn, unrecognised_train_event_ids()) == []
