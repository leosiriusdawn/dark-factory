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
from quality_series_fixtures import RunsDbBuilder, at_hour, save_attempts_of_one_invocation

from shared.runs_read.quality import (
    AttemptCost,
    DispatchResult,
    LandingEvent,
    ReturnedInvocation,
    ReviewResult,
    TaskInstant,
    TrainMemberLanding,
    TurnsReport,
    VerifyResult,
    attributed_train_landings,
    coalesced_train_landings,
    dispatch_results,
    done_merge_landings,
    first_categorised_block_at,
    first_invocation_started_at,
    first_merge_verify_at,
    first_review_completed_at,
    first_turns_report_at,
    invocation_attempt_costs,
    invocation_turns,
    merge_verify_results,
    post_merge_rejections,
    returned_invocations,
    review_results,
    unrecognised_train_event_ids,
)
from shared.runs_read.query import run_query

pytestmark = pytest.mark.medium

_SHA_A = 'a' * 40
_SHA_B = 'b' * 40
_SHA_C = 'c' * 40
_IMPLEMENTER_ROLES = ('implementer', 'simple_task')
_ATTRIBUTED_WRITERS = pytest.mark.parametrize(
    'attributed_writer', ['train_attributed', 'train_attributed_before_8597'],
)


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

    @_ATTRIBUTED_WRITERS
    def test_an_attributed_train_event_is_not_a_coalesced_one(self, db, attributed_writer):
        getattr(db, attributed_writer)(at_hour(5), '107', 'coalesce-x', _SHA_B)

        assert run_query(db.conn, coalesced_train_landings()) == []


class TestAttributedTrainLandings:
    @_ATTRIBUTED_WRITERS
    def test_an_attributed_member_lands_under_its_own_sha(self, db, attributed_writer):
        getattr(db, attributed_writer)(at_hour(6), '107', 'coalesce-x', _SHA_B)
        db.train_merged(at_hour(7), '105', ['103', '105'], _SHA_C, _SHA_A)

        rows = run_query(db.conn, attributed_train_landings())

        assert [(r.task_id, r.merge_sha, r.at) for r in rows] == [('107', _SHA_B, at_hour(6))]
        assert isinstance(rows[0], LandingEvent)


@_ATTRIBUTED_WRITERS
class TestUnrecognisedTrainEventIds:
    def test_lists_train_events_with_neither_payload_ascending(self, db, attributed_writer):
        db.train_merged(at_hour(1), '105', ['103', '105'], _SHA_C, _SHA_A)
        db.event(at_hour(2), 'train_merged', '110', {'train_id': 'odd'})
        getattr(db, attributed_writer)(at_hour(3), '107', 'coalesce-x', _SHA_B)
        db.event(at_hour(4), 'train_merged', '111', {'member_task_ids': []})

        ids = run_query(db.conn, unrecognised_train_event_ids())

        assert ids == [2, 4]

    def test_recognised_events_only_answer_empty(self, db, attributed_writer):
        db.train_merged(at_hour(1), '105', ['103', '105'], _SHA_C, _SHA_A)
        getattr(db, attributed_writer)(at_hour(3), '107', 'coalesce-x', _SHA_B)

        assert run_query(db.conn, unrecognised_train_event_ids()) == []


_TIMELINES = {
    'post_merge_rejections': post_merge_rejections,
    'merge_verify_results': merge_verify_results,
    'review_results': review_results,
    'invocation_turns': lambda ids: invocation_turns(ids, roles=_IMPLEMENTER_ROLES),
    'dispatch_results': dispatch_results,
    'invocation_attempt_costs': invocation_attempt_costs,
    'returned_invocations': returned_invocations,
}


def _store_with_one_row_per_timeline(db: RunsDbBuilder, task_id: str) -> None:
    db.merge_blocked(at_hour(1), task_id, 'post_merge_verify', 'red after merge')
    db.merge_verify(at_hour(2), task_id, _SHA_A, passed=True)
    db.review_completed(at_hour(3), task_id, cycle=1, has_blocking=False)
    db.invocation_end(at_hour(4), task_id, 'implementer', turns=9)
    db.task_result(task_id, 'run-1', 'done', at_hour(5))
    db.invocation(task_id, 'implementer', 1.5, at_hour(6))


class TestTimelinesAreScopedToTheNamedTasks:
    @pytest.mark.parametrize('name', sorted(_TIMELINES))
    def test_only_the_named_tasks_rows_come_back(self, db, name):
        _store_with_one_row_per_timeline(db, '301')
        _store_with_one_row_per_timeline(db, '302')

        rows = run_query(db.conn, _TIMELINES[name](['301']))

        assert [r.task_id for r in rows] == ['301']

    @pytest.mark.parametrize('name', sorted(_TIMELINES))
    def test_a_bare_str_of_task_ids_is_refused_naming_it(self, name):
        with pytest.raises(TypeError, match="'301'"):
            _TIMELINES[name]('301')

    @pytest.mark.parametrize('name', sorted(_TIMELINES))
    def test_more_ids_than_the_old_variable_limit_still_answer(self, db, name):
        _store_with_one_row_per_timeline(db, '301')
        ids = {str(n) for n in range(1000, 2500)} | {'301'}

        rows = run_query(db.conn, _TIMELINES[name](ids))

        assert [r.task_id for r in rows] == ['301']


class TestPostMergeRejections:
    def test_only_post_merge_verify_blocks_are_rejections(self, db):
        db.merge_blocked(at_hour(1), '301', 'post_merge_verify', 'red after merge')
        db.merge_blocked(at_hour(2), '301', 'conflict', 'rebase conflict')

        rows = run_query(db.conn, post_merge_rejections(['301']))

        assert rows == [TaskInstant('301', at_hour(1))]
        assert rows[0].at.utcoffset() is not None


class TestMergeVerifyResults:
    def test_each_verify_is_typed(self, db):
        db.merge_verify(at_hour(1), '301', _SHA_A, passed=False)
        db.merge_verify(at_hour(2), '301', _SHA_A, passed=True)

        rows = run_query(db.conn, merge_verify_results(['301']))

        assert rows == [VerifyResult('301', at_hour(1), False), VerifyResult('301', at_hour(2), True)]
        assert all(isinstance(r.passed, bool) for r in rows)


class TestReviewResults:
    def test_each_review_is_typed(self, db):
        db.review_completed(at_hour(1), '301', cycle=1, has_blocking=True)
        db.review_completed(at_hour(2), '301', cycle=2, has_blocking=False)

        rows = run_query(db.conn, review_results(['301']))

        assert rows == [
            ReviewResult('301', at_hour(1), 1, True), ReviewResult('301', at_hour(2), 2, False),
        ]
        assert all(isinstance(r.blocking, bool) and isinstance(r.cycle, int) for r in rows)


class TestInvocationTurns:
    def test_turns_of_the_given_roles_only(self, db):
        db.invocation_end(at_hour(1), '301', 'implementer', turns=40, capped_reason='turns')
        db.invocation_end(at_hour(2), '301', 'simple_task', turns=12)
        db.invocation_end(at_hour(3), '301', 'architect', turns=30)
        db.invocation_end(at_hour(4), '301', 'implementer', turns=None)

        rows = run_query(db.conn, invocation_turns(['301'], roles=_IMPLEMENTER_ROLES))

        assert rows == [
            TurnsReport('301', at_hour(1), 40, 'turns'),
            TurnsReport('301', at_hour(2), 12, None),
        ]

    def test_an_empty_roles_collection_is_refused(self):
        with pytest.raises(ValueError, match='roles'):
            invocation_turns(['301'], roles=())

    def test_a_bare_str_of_roles_is_refused_naming_it(self):
        with pytest.raises(TypeError, match="'implementer'"):
            invocation_turns(['301'], roles='implementer')


class TestDispatchResults:
    def test_rows_with_a_completion_time_carry_the_charter_column(self, tmp_path):
        db = RunsDbBuilder(tmp_path / 'runs.db', with_charter_class=True)
        db.task_result('301', 'run-1', 'blocked', at_hour(1), execute_iterations=3,
                       block_reason='Plan files not touched by branch',
                       charter_class='stale_charter')
        db.task_result('301', 'run-2', 'done', None)
        db.task_result('301', 'run-3', 'done', '')
        db.task_result('301', 'run-4', 'done', at_hour(2), execute_iterations=2)

        rows = run_query(db.conn, dispatch_results(['301']))
        db.close()

        assert rows == [
            DispatchResult('301', at_hour(1), 'blocked', 3, 'stale_charter',
                           'Plan files not touched by branch'),
            DispatchResult('301', at_hour(2), 'done', 2, None, None),
        ]

    def test_a_store_without_the_charter_column_answers_none_through_the_fallback(self, db):
        db.task_result('301', 'run-1', 'blocked', at_hour(1), execute_iterations=1,
                       block_reason='Architect reported task already done')

        rows = run_query(db.conn, dispatch_results(['301']))

        assert rows == [
            DispatchResult('301', at_hour(1), 'blocked', 1, None,
                           'Architect reported task already done'),
        ]

    def test_rows_tied_on_completion_time_come_back_in_insertion_order(self, tmp_path):
        """rows.py::_charter_class takes a window's last classified row, so ties keep rowid order."""
        db = RunsDbBuilder(tmp_path / 'runs.db', with_charter_class=True)
        db.task_result('301', 'run-1', 'blocked', at_hour(1), charter_class='stale_charter')
        db.task_result('301', 'run-2', 'blocked', at_hour(1), charter_class='scope_drift')

        rows = run_query(db.conn, dispatch_results(['301']))
        db.close()

        assert [row.charter_class for row in rows] == ['stale_charter', 'scope_drift']

    def test_a_null_execute_iterations_stays_none(self, db):
        db.conn.execute(
            "INSERT INTO task_results (run_id, task_id, project_id, outcome, completed_at,"
            " execute_iterations) VALUES ('run-1', '301', 'p', 'done', ?, NULL)",
            (at_hour(1).isoformat(),),
        )

        (row,) = run_query(db.conn, dispatch_results(['301']))

        assert row.execute_iterations is None


class TestInvocationClasses:
    """S20 C7: one query sums every attempt, the other keeps the returned attempt."""

    def test_attempt_costs_are_every_attempt(self, db):
        save_attempts_of_one_invocation(db.path, task_id='301')

        rows = run_query(db.conn, invocation_attempt_costs(['301']))

        assert len(rows) == 3
        assert all(isinstance(r, AttemptCost) and r.role == 'implementer' for r in rows)
        assert sum(r.cost_usd for r in rows) == pytest.approx(2.0)
        assert all(r.started_at.utcoffset() is not None for r in rows)

    def test_returned_invocations_are_the_returned_attempt_only(self, db):
        save_attempts_of_one_invocation(db.path, task_id='301')

        rows = run_query(db.conn, returned_invocations(['301']))

        assert rows == [ReturnedInvocation('301', at_hour(13.3), 'implementer')]

    def test_a_pre_attempt_store_answers_every_row_as_returned(self, db):
        db.invocation('301', 'implementer', 1.0, at_hour(1))
        db.invocation('301', 'architect', 0.5, at_hour(2))

        rows = run_query(db.conn, returned_invocations(['301']))

        assert rows == [
            ReturnedInvocation('301', at_hour(1), 'implementer'),
            ReturnedInvocation('301', at_hour(2), 'architect'),
        ]


_EPOCHS = {
    'first_categorised_block_at': first_categorised_block_at,
    'first_merge_verify_at': first_merge_verify_at,
    'first_review_completed_at': first_review_completed_at,
    'first_turns_report_at': first_turns_report_at,
    'first_invocation_started_at': first_invocation_started_at,
}


class TestEpochs:
    @pytest.mark.parametrize('name', sorted(_EPOCHS))
    def test_an_empty_store_has_no_epoch(self, db, name):
        assert run_query(db.conn, _EPOCHS[name]()) is None

    def test_the_first_categorised_block_of_any_category(self, db):
        db.event(at_hour(1), 'merge_blocked', '301', {'reason': 'old, uncategorised'})
        db.event(at_hour(2), 'merge_blocked', '301', {'reason': 'null', 'category': None})
        db.merge_blocked(at_hour(4), '301', 'post_merge_verify', 'red')
        db.merge_blocked(at_hour(3), '302', 'conflict', 'conflict')

        assert run_query(db.conn, first_categorised_block_at()) == at_hour(3)

    def test_the_first_merge_verify(self, db):
        db.merge_verify(at_hour(5), '301', _SHA_A, passed=True)
        db.merge_verify(at_hour(4), '302', _SHA_A, passed=False)

        assert run_query(db.conn, first_merge_verify_at()) == at_hour(4)

    def test_the_first_review(self, db):
        db.review_completed(at_hour(5), '301', cycle=1, has_blocking=False)
        db.review_completed(at_hour(4), '302', cycle=1, has_blocking=True)

        assert run_query(db.conn, first_review_completed_at()) == at_hour(4)

    def test_the_first_turns_report_of_any_role(self, db):
        db.invocation_end(at_hour(1), '301', 'implementer', turns=None)
        db.invocation_end(at_hour(3), '301', 'implementer', turns=5)
        db.invocation_end(at_hour(2), '302', 'architect', turns=8)

        epoch = run_query(db.conn, first_turns_report_at())

        assert epoch == at_hour(2)
        assert epoch is not None and epoch.utcoffset() is not None

    def test_the_first_invocation_start(self, db):
        db.invocation('301', 'implementer', 1.0, at_hour(6))
        db.invocation('302', 'architect', 1.0, at_hour(5))

        assert run_query(db.conn, first_invocation_started_at()) == at_hour(5)
