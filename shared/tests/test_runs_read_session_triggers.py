"""Tests for shared/src/shared/runs_read/session_triggers.py: which sessions a
recorded event, escalation, merge request or review cycle caused, and a task's
spend split by trigger kind. Each runs.db is written with write_runs_db_fixture
and read through read_runs_db."""
from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TypeVar

import pytest

from shared.run_events import EventType
from shared.runs_read.fixture import write_runs_db_fixture
from shared.runs_read.query import Read, RunsQuery, read_runs_db
from shared.runs_read.session_triggers import (
    SessionTokens,
    SpendTotals,
    TriggeredSession,
    sessions_caused_by_escalation,
    sessions_caused_by_event,
    sessions_caused_by_merge_request,
    sessions_caused_by_review_cycle,
    task_spend_by_trigger,
)
from shared.session_trigger import SessionCause, SessionTrigger, SpawnSite, TriggerKind

pytestmark = pytest.mark.medium

T = TypeVar("T")
K = TriggerKind
_BASE = datetime(2026, 12, 1, tzinfo=UTC)

RED = SessionCause(K.TASK_VERIFY_RED, event_id=10).at(SpawnSite.DEBUGGER)
OTHER_RED = SessionCause(K.TASK_VERIFY_RED, event_id=11).at(SpawnSite.DEBUGGER)
FIRST = SessionCause(K.FIRST_ATTEMPT).at(SpawnSite.IMPLEMENTER_ITERATION)
REPLAN_1 = SessionCause(K.REVIEW_ISSUES, review_cycle=1, event_id=20).at(
    SpawnSite.ARCHITECT_REPLAN
)
AFTER_REPLAN_1 = SessionCause(K.REVIEW_ISSUES, review_cycle=1, event_id=20).at(
    SpawnSite.IMPLEMENTER_ITERATION
)
AMEND_2 = SessionCause(K.REVIEW_ISSUES, review_cycle=2).at(SpawnSite.IMPLEMENTER_AMEND)
ESC_1 = SessionCause(K.ESCALATION, escalation_ids=("esc-1",)).at(SpawnSite.STEWARD)
ESC_1_2 = SessionCause(K.ESCALATION, escalation_ids=("esc-1", "esc-2")).at(
    SpawnSite.IMPLEMENTER_ESCALATION_RESUME
)
ESC_3 = SessionCause(K.ESCALATION, escalation_ids=("esc-3",)).at(SpawnSite.STEWARD)
MERGE_RED_1 = SessionCause(K.MERGE_RED, merge_request_id="req-1", event_id=30).at(
    SpawnSite.STEWARD
)
CONFLICT_1 = SessionCause(K.CONFLICT, merge_request_id="req-1").at(SpawnSite.MERGER_CONFLICT)
MERGE_RED_2 = SessionCause(K.MERGE_RED, merge_request_id="req-2").at(SpawnSite.STEWARD)
UNCLASSIFIED = SessionCause(K.UNCLASSIFIED).at(SpawnSite.DRY_RUN_UNBLOCK)


def _read(db: Path, query: RunsQuery[T]) -> T:
    result = read_runs_db(db, query)
    assert isinstance(result, Read), result
    return result.value


def _tokens(base: int) -> dict[str, int]:
    return {
        "input_tokens": base,
        "output_tokens": base + 1,
        "cache_read_tokens": base + 2,
        "cache_create_tokens": base + 3,
    }


def _session(
    index: int,
    trigger: SessionTrigger | dict[str, object] | None,
    *,
    task_id: str = "7",
    role: str = "implementer",
    cost: float = 1.0,
    duration: int = 1000,
    tokens: dict[str, int] | None = None,
    event_type: EventType = EventType.invocation_end,
) -> dict[str, object]:
    data: dict[str, object] = {"session_id": f"sess-{index}", **(tokens or {})}
    if isinstance(trigger, SessionTrigger):
        data["trigger"] = trigger.to_event_data()
    elif trigger is not None:
        data["trigger"] = trigger
    return {
        "id": index,
        "timestamp": (_BASE + timedelta(seconds=index)).isoformat(),
        "task_id": task_id,
        "event_type": event_type,
        "role": role,
        "cost_usd": cost,
        "duration_ms": duration,
        "data": data,
    }


def _db(tmp_path: Path, *rows: dict[str, object]) -> Path:
    return write_runs_db_fixture(tmp_path / "runs.db", events=rows)


def test_sessions_caused_by_an_event_are_the_invocation_ends_naming_it(tmp_path):
    db = _db(
        tmp_path,
        _session(1, FIRST),
        _session(2, RED, role="debugger", cost=2.5, duration=4200, tokens=_tokens(100)),
        _session(3, OTHER_RED, role="debugger"),
        _session(4, RED, event_type=EventType.phase_enter),
        _session(5, None),
    )

    sessions = _read(db, sessions_caused_by_event(10))

    assert sessions == (
        TriggeredSession(
            event_id=2,
            task_id="7",
            role="debugger",
            timestamp=_BASE + timedelta(seconds=2),
            trigger=RED,
            cost_usd=2.5,
            duration_ms=4200,
            tokens=SessionTokens(
                input_tokens=100,
                output_tokens=101,
                cache_read_tokens=102,
                cache_create_tokens=103,
            ),
        ),
    )


def test_a_session_whose_row_reports_no_tokens_carries_none(tmp_path):
    db = _db(tmp_path, _session(1, RED, role="debugger"))

    (session,) = _read(db, sessions_caused_by_event(10))

    assert session.tokens is None


def test_sessions_caused_by_an_escalation_match_inside_the_id_array(tmp_path):
    db = _db(
        tmp_path,
        _session(1, ESC_1, role="steward"),
        _session(2, ESC_1_2),
        _session(3, ESC_3, role="steward"),
        _session(4, FIRST),
    )

    assert [s.event_id for s in _read(db, sessions_caused_by_escalation("esc-2"))] == [2]
    assert [s.event_id for s in _read(db, sessions_caused_by_escalation("esc-1"))] == [1, 2]
    assert _read(db, sessions_caused_by_escalation("esc-9")) == ()


def test_sessions_caused_by_a_merge_request_match_its_request_id(tmp_path):
    db = _db(
        tmp_path,
        _session(1, MERGE_RED_1, role="steward"),
        _session(2, CONFLICT_1, role="merger"),
        _session(3, MERGE_RED_2, role="steward"),
    )

    sessions = _read(db, sessions_caused_by_merge_request("req-1"))

    assert [(s.event_id, s.trigger) for s in sessions] == [(1, MERGE_RED_1), (2, CONFLICT_1)]


def test_sessions_caused_by_a_review_cycle_are_that_tasks_review_issue_rows_of_that_cycle(
    tmp_path,
):
    other_task_cycle_1 = SessionCause(K.REVIEW_ISSUES, review_cycle=1).at(
        SpawnSite.IMPLEMENTER_AMEND
    )
    db = _db(
        tmp_path,
        _session(1, REPLAN_1, role="architect"),
        _session(2, AFTER_REPLAN_1),
        _session(3, AMEND_2),
        _session(4, other_task_cycle_1, task_id="8"),
        _session(5, FIRST),
    )

    assert [s.event_id for s in _read(db, sessions_caused_by_review_cycle("7", 1))] == [1, 2]
    assert [s.event_id for s in _read(db, sessions_caused_by_review_cycle("7", 2))] == [3]
    assert [s.event_id for s in _read(db, sessions_caused_by_review_cycle("8", 1))] == [4]


def test_task_spend_splits_by_kind_with_resumes_under_their_cause_and_legacy_rows_apart(
    tmp_path,
):
    db = _db(
        tmp_path,
        _session(1, FIRST, cost=1.0, duration=100, tokens=_tokens(10)),
        _session(2, FIRST, cost=2.0, duration=200),
        _session(3, RED, role="debugger", cost=4.0, duration=400, tokens=_tokens(20)),
        _session(4, AFTER_REPLAN_1, cost=8.0, duration=800, tokens=_tokens(30)),
        _session(
            5, AFTER_REPLAN_1.resumed("sess-4"), cost=16.0, duration=1600, tokens=_tokens(40)
        ),
        _session(6, UNCLASSIFIED, role="unblock_auto", cost=32.0, duration=3200),
        _session(7, None, cost=64.0, duration=6400, tokens=_tokens(50)),
        _session(8, FIRST, task_id="8", cost=128.0, duration=12800),
        _session(9, FIRST, event_type=EventType.phase_exit, cost=256.0),
    )

    spend = _read(db, task_spend_by_trigger("7"))

    assert spend.task_id == "7"
    assert dict(spend.by_kind) == {
        K.FIRST_ATTEMPT: SpendTotals(
            sessions=2,
            cost_usd=3.0,
            duration_ms=300,
            input_tokens=10,
            output_tokens=11,
            cache_read_tokens=12,
            cache_create_tokens=13,
            sessions_without_tokens=1,
        ),
        K.TASK_VERIFY_RED: SpendTotals(
            sessions=1,
            cost_usd=4.0,
            duration_ms=400,
            input_tokens=20,
            output_tokens=21,
            cache_read_tokens=22,
            cache_create_tokens=23,
        ),
        K.REVIEW_ISSUES: SpendTotals(
            sessions=2,
            cost_usd=24.0,
            duration_ms=2400,
            input_tokens=70,
            output_tokens=72,
            cache_read_tokens=74,
            cache_create_tokens=76,
        ),
        K.UNCLASSIFIED: SpendTotals(
            sessions=1, cost_usd=32.0, duration_ms=3200, sessions_without_tokens=1
        ),
    }
    assert spend.not_recorded == SpendTotals(
        sessions=1,
        cost_usd=64.0,
        duration_ms=6400,
        input_tokens=50,
        output_tokens=51,
        cache_read_tokens=52,
        cache_create_tokens=53,
    )


def test_a_task_with_no_sessions_spends_nothing(tmp_path):
    db = _db(tmp_path, _session(1, FIRST, task_id="8"))

    spend = _read(db, task_spend_by_trigger("7"))

    assert dict(spend.by_kind) == {}
    assert spend.not_recorded == SpendTotals()


_RULE_BREAKING_TRIGGER = {**FIRST.to_event_data(), "event_id": 10}


@pytest.mark.parametrize(
    "query",
    [sessions_caused_by_event(10), task_spend_by_trigger("7")],
    ids=["caused-by", "spend"],
)
def test_a_trigger_breaking_a_per_kind_rule_makes_the_decode_raise(tmp_path, query):
    db = _db(tmp_path, _session(1, _RULE_BREAKING_TRIGGER))

    with pytest.raises(ValueError, match="events row 1"):
        read_runs_db(db, query)


def test_a_trigger_that_is_not_an_object_makes_the_decode_raise(tmp_path):
    db = _db(tmp_path, _session(1, None), _session(2, FIRST))
    db_bad = write_runs_db_fixture(
        tmp_path / "bad.db",
        events=[{**_session(1, None), "data": {"trigger": "first_attempt"}}],
    )

    assert _read(db, task_spend_by_trigger("7")).not_recorded.sessions == 1
    with pytest.raises(ValueError, match="events row 1"):
        read_runs_db(db_bad, task_spend_by_trigger("7"))


def _untyped(builder, *args):
    """Call *builder* with arguments whose static types the caller does not vouch for."""
    return builder(*args)


@pytest.mark.parametrize(
    ("builder", "args", "error"),
    [
        (sessions_caused_by_event, (0,), ValueError),
        (sessions_caused_by_event, ("10",), TypeError),
        (sessions_caused_by_event, (True,), TypeError),
        (sessions_caused_by_escalation, ("",), ValueError),
        (sessions_caused_by_escalation, (["esc-1"],), TypeError),
        (sessions_caused_by_merge_request, ("",), ValueError),
        (sessions_caused_by_merge_request, (7,), TypeError),
        (sessions_caused_by_review_cycle, ("7", 0), ValueError),
        (sessions_caused_by_review_cycle, ("", 1), ValueError),
        (sessions_caused_by_review_cycle, ("7", "1"), TypeError),
        (task_spend_by_trigger, ("",), ValueError),
        (task_spend_by_trigger, (["7"],), TypeError),
    ],
)
def test_arguments_are_validated_when_the_query_is_built(builder, args, error):
    with pytest.raises(error):
        _untyped(builder, *args)
