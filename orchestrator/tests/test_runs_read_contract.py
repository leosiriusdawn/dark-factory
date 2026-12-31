"""shared.runs_read against the real runs.db producers (S22 beta, contract C5, INV-13).

The read model lives in shared and cannot import the orchestrator's DDL, so the
guard against drift is here, producer-side: one tmp runs.db is written through
the real EventStore, RunStore, CostStore and flake ledger, and every exported
query constructor of shared.runs_read must answer Read over it with typed
values. Every query must also answer Read over the fleet's schema floor
(orchestrator/tests/fixtures/runs_db_schema_floor.sql), and the fixture
writer's (column, declared type) pairs and its (table, index, columns)
triples must be subsets of the real store's.

A query module added under shared.runs_read must add its constructors' rows
to ``_ROWS``; an exported constructor with no row fails
``test_every_exported_query_constructor_has_a_row``.

Sync on purpose: orchestrator's pytest-asyncio mode is strict, so CostStore is
driven with asyncio.run.
"""
from __future__ import annotations

import asyncio
import contextlib
import importlib
import inspect
import pkgutil
import sqlite3
import sys
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Generic, TypeVar, get_origin, get_type_hints

import pytest
import shared.runs_read
from shared.chain_telemetry import ChainShare, ChainTelemetry
from shared.cost_store import CostStore
from shared.merge_outcomes import OutcomeKind
from shared.pin_vocab import OverrideSource, PinActor, PinTransitionKind
from shared.run_events import EventType
from shared.runs_read.events import (
    EventRow,
    MalformedEventRow,
    NewestEvents,
    events_of_any_type,
    events_of_types,
    first_event_at,
    latest_event_per_task,
    newest_event_rows_per_task,
    newest_events_per_type,
    tasks_with_event,
)
from shared.runs_read.fixture import write_runs_db_fixture
from shared.runs_read.flake import (
    FlakeLedgerSpan,
    FlakeObservation,
    FlakeTestOccurrence,
    first_flake_observed_at,
    flake_ledger_span,
    flake_test_occurrences,
    flake_verdicts,
)
from shared.runs_read.markers import (
    ConfigReloadRow,
    ModelIdFirstUse,
    RoutingDecisionRow,
    RunCodeSha,
    config_reloads,
    model_id_first_uses,
    routing_decisions,
    run_code_shas,
)
from shared.runs_read.merge_lane import (
    MergeAttemptRow,
    MergeVerifyActivity,
    TrainThroughputCounts,
    chain_telemetry_in_window,
    merge_attempts_in_window,
    merge_verify_activity_in_window,
    train_lifecycle_events,
    train_throughput_counts,
)
from shared.runs_read.pin_history import (
    PinBlockedRow,
    PinCheckpointRow,
    PinDispatchCohortRow,
    PinTransitionRow,
    latest_pin_blocked_by_task,
    pin_coverage_checkpoint,
    pin_dispatch_cohorts_in_window,
    pin_transitions_in_window,
)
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
from shared.runs_read.query import Read, RunsQuery, parse_producer_timestamp, read_runs_db
from shared.runs_read.scheduler import SchedulerStateRow, scheduler_state_rows
from shared.runs_read.session_triggers import (
    TriggeredSession,
    TriggerSpend,
    sessions_caused_by_escalation,
    sessions_caused_by_event,
    sessions_caused_by_merge_request,
    sessions_caused_by_review_cycle,
    task_spend_by_trigger,
)
from shared.runs_read.task_results import (
    TaskResultRow,
    done_results_by_day,
    latest_done_result_per_task,
    review_cycle_totals,
    task_results_in_window,
)
from shared.scheduler_overrides import OverrideStore
from shared.session_trigger import SessionCause, SpawnSite, TriggerKind
from shared.train_merged import TrainLandingKind

from orchestrator.event_store import EventStore, emit_train_merged
from orchestrator.flake_ledger import (
    FlakeCallSite,
    FlakeSuppression,
    FlakeVerdict,
    ensure_schema,
    record_flake_occurrence,
)
from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane.batch_rule import Candidate, Caps, Kind, plan_members
from orchestrator.merge_lane.dead_base_ledger import DeadBaseKiller, DeadBaseSite, VoidPoint
from orchestrator.merge_lane.observation import ChainBuild, skipped_facts, write_merge_observation
from orchestrator.merge_lane.rule_rates import start_rates
from orchestrator.merge_lane.verify_cancellation import (
    VerifyCancel,
    VerifyCancelCause,
    VerifyDurationWindow,
    merge_verify_cancelled_data,
)
from orchestrator.merge_verify_facts import (
    BaseRelation,
    ChainMembers,
    MergeVerifyDispatchFacts,
    RunnerReason,
)
from orchestrator.pause_policy import PauseClass
from orchestrator.pin_journal import PinJournalProjector
from orchestrator.run_reports import TaskReport
from orchestrator.run_store import RunStore
from orchestrator.workflow_types import WorkflowOutcome

pytestmark = pytest.mark.medium

_FLOOR = Path(__file__).resolve().parent / "fixtures" / "runs_db_schema_floor.sql"
_RUN_ID = "run-c"
_PROJECT = "project-c"
_TASK = "4242"
_LONG_AGO = datetime(2000, 1, 1, tzinfo=UTC)
_FAR_AHEAD = datetime(2100, 1, 1, tzinfo=UTC)
_PIN_ROOT = "/project-c"
_PIN_SYNCED_AT = datetime(2026, 6, 2, 12, tzinfo=UTC)
_PIN_DISPATCHED_AT = datetime(2026, 6, 2, 11, tzinfo=UTC)
_EMITTED = (EventType.task_started, EventType.task_completed)
_PAUSE_REASON = "halted by contract"
_DONE_SHA = "d" * 40
_TRAIN_SHA = "e" * 40
_ATTRIBUTED_SHA = "f" * 40
_TRAIN_MEMBER = "4243"
_TRAIN_ID = "train-4242"
_CODE_SHA = "c" * 40
_DISCARDED_MODEL_ID = "claude-opus-discarded"
_RETURNED_MODEL_ID = "claude-opus-returned"
_RELOAD_CHANGE = {"effort.reviewer": {"old": "high", "new": "xhigh"}}
_MERGE_DURATION_MS = 4321
_TASK_COMPLETED_AT = datetime(2026, 6, 1, 12, tzinfo=UTC)
_ESCALATION_ID = "esc-4242-1"
_TRIGGER = SessionCause(TriggerKind.ESCALATION, escalation_ids=(_ESCALATION_ID,)).at(
    SpawnSite.IMPLEMENTER_ESCALATION_RESUME,
)
"""The contract task's completion time: fixed, so its day does not depend on the clock."""


T = TypeVar("T")


@dataclass(frozen=True)
class _Row(Generic[T]):
    """One exported constructor: how to build its query, and what the real store must answer.

    Generic so pyright checks that each row's *check_real* takes the value its
    *build* query decodes to; only the ``_ROWS`` table erases it to Any.
    """

    build: Callable[[], RunsQuery[T]]
    check_real: Callable[[T], None]


def _check_events(rows: list[EventRow]) -> None:
    assert [r.event_type for r in rows] == list(_EMITTED)
    assert all(isinstance(r.event_type, EventType) for r in rows)
    assert all(r.run_id == _RUN_ID and r.task_id == _TASK for r in rows)
    assert all(r.timestamp.tzinfo is not None for r in rows)
    assert dict(rows[1].data) == {"outcome": "done"}
    assert rows[0].phase == "execute"
    assert rows[1].phase is None


def _check_every_event(rows: list[EventRow]) -> None:
    """Every row the producers wrote, newest first; the two task events among them."""
    ids = [r.id for r in rows]
    assert ids == sorted(ids, reverse=True)
    assert all(isinstance(r.event_type, EventType) for r in rows)
    assert all(r.timestamp.tzinfo is not None for r in rows)
    emitted = [r.event_type for r in rows if r.event_type in _EMITTED]
    assert emitted == list(reversed(_EMITTED))


def _check_newest_events_per_type(newest: NewestEvents) -> None:
    assert [r.event_type for r in newest.rows] == list(_EMITTED)
    assert all(r.task_id == _TASK for r in newest.rows)
    assert dict(newest.totals) == {EventType.task_started: 1, EventType.task_completed: 1}


def _check_latest_event_per_task(latest: Mapping[str, datetime]) -> None:
    assert list(latest) == [_TASK]
    assert latest[_TASK].tzinfo is not None


def _check_tasks_with_event(tasks: frozenset[str]) -> None:
    assert tasks == frozenset({_TASK})


def _check_merge_attempts(rows: list[MergeAttemptRow]) -> None:
    (row,) = rows
    assert row.outcome is OutcomeKind.done
    assert (row.task_id, row.run_id, row.train_id) == (_TASK, _RUN_ID, None)
    assert row.duration_ms == _MERGE_DURATION_MS
    assert row.timestamp.tzinfo is not None


def _check_train_lifecycle_events(rows: list[EventRow]) -> None:
    assert [r.event_type for r in rows] == [EventType.train_merged] * 2
    assert [r.id for r in rows] == sorted((r.id for r in rows), reverse=True)
    assert rows[1].data["member_task_ids"] == [_TASK, _TRAIN_MEMBER]


def _check_train_throughput_counts(counts: TrainThroughputCounts) -> None:
    assert counts == TrainThroughputCounts(
        trains_landed=1, tasks_landed_via_trains=2, solo_done=1,
        train_cas_retries=0, solo_cas_retries=0,
    )


def _check_chain_telemetry(telemetry: ChainTelemetry) -> None:
    assert telemetry.deep_verifies == 1
    assert telemetry.items_landed_via_chain == 1
    assert telemetry.chain_share == ChainShare(eligible_dispatches=1, build_fallbacks=1)


def _check_merge_verify_activity(activity: MergeVerifyActivity) -> None:
    (verify,) = activity.verifies
    assert (verify.task_id, verify.runner, verify.passed, verify.duration_ms) == (
        _TASK, "verify-c", True, 1234,
    )
    assert (verify.runner_reason, verify.base_relation) == ("prefer_remote_free", "main")
    assert verify.chain_task_ids == (_TASK, _TRAIN_MEMBER)
    assert verify.chain_items == 2 and verify.deep
    assert verify.timestamp.tzinfo is not None
    (cancel,) = activity.cancels
    assert (cancel.cause, cancel.elapsed_ms, cancel.host) == ("cascade", 1500, "verify-c")
    (void,) = activity.voids
    assert (void.item_commit, void.killer_site) == (_DONE_SHA, "head_failed")
    assert (activity.verify_total, activity.cancel_total, activity.void_total) == (1, 1, 1)


def _check_task_results(rows: list[TaskResultRow]) -> None:
    (row,) = rows
    assert isinstance(row, TaskResultRow)
    assert (row.run_id, row.task_id, row.project_id) == (_RUN_ID, _TASK, _PROJECT)
    assert row.outcome == "done"
    assert row.completed_at.tzinfo is not None


def _check_latest_done_result_per_task(latest: Mapping[str, datetime] | None) -> None:
    assert latest is not None
    assert list(latest) == [_TASK]
    assert latest[_TASK].tzinfo is not None


def _check_done_results_by_day(counts: Mapping[str, int]) -> None:
    assert dict(counts) == {_TASK_COMPLETED_AT.date().isoformat(): 1}


def _check_review_cycle_totals(totals: Mapping[str, int | None]) -> None:
    assert dict(totals) == {_TASK: 0}
    assert type(totals[_TASK]) is int


def _check_scheduler_state_rows(rows: list[SchedulerStateRow]) -> None:
    (row,) = rows
    assert isinstance(row, SchedulerStateRow)
    assert (row.project_id, row.pause_reason) == (_PROJECT, _PAUSE_REASON)
    assert isinstance(row.pause_at, str)
    assert row.pause_class == "operator"


def _check_done_merge_landings(rows: list[LandingEvent]) -> None:
    (row,) = rows
    assert (row.task_id, row.merge_sha) == (_TASK, _DONE_SHA)
    assert row.at.tzinfo is not None


def _check_coalesced_train_landings(rows: list[TrainMemberLanding]) -> None:
    assert [(r.task_id, r.position, r.train_size) for r in rows] == [
        (_TASK, 0, 2), (_TRAIN_MEMBER, 1, 2),
    ]
    assert all(isinstance(r.task_id, str) for r in rows)
    assert all(r.merge_sha == _TRAIN_SHA and r.at.tzinfo is not None for r in rows)
    assert len({r.event_id for r in rows}) == 1


def _check_attributed_train_landings(rows: list[LandingEvent]) -> None:
    (row,) = rows
    assert (row.task_id, row.merge_sha) == (_TASK, _ATTRIBUTED_SHA)
    assert row.at.tzinfo is not None


def _check_unrecognised_train_event_ids(ids: list[int]) -> None:
    assert ids == []


def _check_post_merge_rejections(rows: list[TaskInstant]) -> None:
    (row,) = rows
    assert row.task_id == _TASK and row.at.tzinfo is not None


def _check_merge_verify_results(rows: list[VerifyResult]) -> None:
    (row,) = rows
    assert (row.task_id, row.passed) == (_TASK, True)
    assert row.at.tzinfo is not None


def _check_review_results(rows: list[ReviewResult]) -> None:
    (row,) = rows
    assert (row.task_id, row.cycle, row.blocking) == (_TASK, 1, False)
    assert row.at.tzinfo is not None


def _check_invocation_turns(rows: list[TurnsReport]) -> None:
    (row,) = rows
    assert (row.task_id, row.turns, row.capped_reason) == (_TASK, 7, None)
    assert row.at.tzinfo is not None


def _check_dispatch_results(rows: list[DispatchResult]) -> None:
    (row,) = rows
    assert (row.task_id, row.outcome, row.charter_class) == (_TASK, "done", None)
    assert isinstance(row.execute_iterations, int)
    assert row.completed_at.tzinfo is not None


def _check_invocation_attempt_costs(rows: list[AttemptCost]) -> None:
    assert [(r.task_id, r.role) for r in rows] == [(_TASK, "implementer")] * 2
    assert sum(r.cost_usd for r in rows) == pytest.approx(0.75)
    assert all(r.started_at.tzinfo is not None for r in rows)


def _check_returned_invocations(rows: list[ReturnedInvocation]) -> None:
    (row,) = rows
    assert (row.task_id, row.role) == (_TASK, "implementer")
    assert row.started_at.tzinfo is not None


def _check_triggered_session(sessions: tuple[TriggeredSession, ...]) -> None:
    (session,) = sessions
    assert (session.task_id, session.role, session.trigger) == (_TASK, "implementer", _TRIGGER)
    assert session.timestamp.tzinfo is not None


def _check_no_triggered_session(sessions: tuple[TriggeredSession, ...]) -> None:
    assert sessions == ()


def _check_task_spend_by_trigger(spend: TriggerSpend) -> None:
    assert spend.task_id == _TASK
    assert set(spend.by_kind) == {TriggerKind.ESCALATION}
    assert (spend.by_kind[TriggerKind.ESCALATION].sessions, spend.not_recorded.sessions) == (1, 0)


def _check_epoch(at: datetime | None) -> None:
    assert at is not None and at.tzinfo is not None


def _check_flake_verdicts(rows: list[FlakeObservation]) -> None:
    (row,) = rows
    assert (row.task_id, row.verdict) == (_TASK, "passes_in_isolation")
    assert row.observed_at.tzinfo is not None


_FLAKE_TEST_ID = "tests/test_a.py::test_one"
"""The one test the real flake ledger's row names (record_flake_occurrence below)."""


def _check_flake_test_occurrences(rows: list[FlakeTestOccurrence]) -> None:
    (row,) = rows
    assert row.test_id == _FLAKE_TEST_ID
    assert isinstance(row.id, int)
    assert row.observed_at.tzinfo is not None


def _check_flake_ledger_span(span: FlakeLedgerSpan) -> None:
    assert span.count == 1
    assert span.first_at is not None and span.first_at.tzinfo is not None
    assert span.first_at == span.last_at


def _check_routing_decisions(rows: list[RoutingDecisionRow]) -> None:
    (row,) = rows
    assert (row.role, row.source_layer, row.model, row.rule_id) == (
        "implementer", "config", "opus", None,
    )
    assert isinstance(row.timestamp, str)
    assert parse_producer_timestamp(row.timestamp).tzinfo is not None


def _check_config_reloads(rows: list[ConfigReloadRow]) -> None:
    (row,) = rows
    assert row.report is not None
    assert row.report["applied"] == _RELOAD_CHANGE


def _check_run_code_shas(rows: list[RunCodeSha]) -> None:
    assert [(r.run_id, r.code_sha) for r in rows] == [(_RUN_ID, _CODE_SHA)]


def _check_model_id_first_uses(rows: list[ModelIdFirstUse]) -> None:
    assert [(r.alias, r.model_id) for r in rows] == [("opus", _RETURNED_MODEL_ID)]


def _check_pin_transitions(rows: list[PinTransitionRow]) -> None:
    assert [(r.task_id, r.transition.kind) for r in rows] == [
        ("P1", PinTransitionKind.PINNED), ("P2", PinTransitionKind.PINNED),
        ("P1", PinTransitionKind.REORDERED), ("P2", PinTransitionKind.REORDERED),
        ("P2", PinTransitionKind.UNPINNED), ("P1", PinTransitionKind.TERMINAL_GC),
    ]
    assert [r.seq for r in rows] == [1, 2, 3, 4, 5, 6]
    assert all(r.mutation_id and r.source is OverrideSource.OPERATOR for r in rows)
    assert rows[-1].transition.terminal_status == "done"
    assert rows[0].transition.actor is PinActor.FUSED_MEMORY


def _check_pin_cohorts(rows: list[PinDispatchCohortRow]) -> None:
    (row,) = rows
    assert (row.cohort.task_id, row.cohort.source, row.cohort.pin_order) == ("P1", OverrideSource.OPERATOR, 2)
    assert row.cohort.dispatched_at == _PIN_DISPATCHED_AT


def _check_pin_blocked(latest: Mapping[str, PinBlockedRow]) -> None:
    assert list(latest) == ["P3"]
    assert (latest["P3"].pin_order, latest["P3"].head) == (1, True)
    assert [b.owner for b in latest["P3"].blockers] == ["P9"]


def _check_pin_checkpoint(row: PinCheckpointRow | None) -> None:
    assert row is not None
    assert (row.checkpoint.synced_seq, row.checkpoint.members) == (6, ())
    assert row.checkpoint.effective_at == _PIN_SYNCED_AT


def _check_newest_pin_blocked(rows: list[EventRow]) -> None:
    assert [(r.event_type, r.task_id) for r in rows] == [(EventType.pin_blocked, "P3")]


_ROWS: dict[str, _Row[Any]] = {
    "shared.runs_read.pin_history.pin_transitions_in_window": _Row(
        build=lambda: pin_transitions_in_window(since=_LONG_AGO, until=_FAR_AHEAD, limit=50),
        check_real=_check_pin_transitions,
    ),
    "shared.runs_read.pin_history.pin_dispatch_cohorts_in_window": _Row(
        build=lambda: pin_dispatch_cohorts_in_window(since=_LONG_AGO, until=_FAR_AHEAD, limit=50),
        check_real=_check_pin_cohorts,
    ),
    "shared.runs_read.pin_history.latest_pin_blocked_by_task": _Row(
        build=lambda: latest_pin_blocked_by_task(["P3"], since=_LONG_AGO, limit=10),
        check_real=_check_pin_blocked,
    ),
    "shared.runs_read.pin_history.pin_coverage_checkpoint": _Row(
        build=lambda: pin_coverage_checkpoint(as_of=_FAR_AHEAD),
        check_real=_check_pin_checkpoint,
    ),
    "shared.runs_read.events.newest_event_rows_per_task": _Row(
        build=lambda: newest_event_rows_per_task(
            EventType.pin_blocked, task_ids=["P3"], since=_LONG_AGO, limit=5,
        ),
        check_real=_check_newest_pin_blocked,
    ),
    "shared.runs_read.events.events_of_types": _Row(
        build=lambda: events_of_types(_EMITTED),
        check_real=_check_events,
    ),
    "shared.runs_read.events.events_of_any_type": _Row(
        build=lambda: events_of_any_type(newest_first=True),
        check_real=_check_every_event,
    ),
    "shared.runs_read.events.newest_events_per_type": _Row(
        build=lambda: newest_events_per_type(
            [EventType.task_started, EventType.task_completed], per_type=1, since=_LONG_AGO,
        ),
        check_real=_check_newest_events_per_type,
    ),
    "shared.runs_read.events.latest_event_per_task": _Row(
        build=lambda: latest_event_per_task(
            EventType.task_completed, since=_LONG_AGO, outcome="done",
        ),
        check_real=_check_latest_event_per_task,
    ),
    "shared.runs_read.events.tasks_with_event": _Row(
        build=lambda: tasks_with_event(EventType.task_started),
        check_real=_check_tasks_with_event,
    ),
    "shared.runs_read.events.first_event_at": _Row(
        build=first_event_at, check_real=_check_epoch,
    ),
    "shared.runs_read.merge_lane.merge_attempts_in_window": _Row(
        build=lambda: merge_attempts_in_window(since=_LONG_AGO),
        check_real=_check_merge_attempts,
    ),
    "shared.runs_read.merge_lane.train_lifecycle_events": _Row(
        build=lambda: train_lifecycle_events(since=_LONG_AGO, limit=50),
        check_real=_check_train_lifecycle_events,
    ),
    "shared.runs_read.merge_lane.train_throughput_counts": _Row(
        build=lambda: train_throughput_counts(since=_LONG_AGO),
        check_real=_check_train_throughput_counts,
    ),
    "shared.runs_read.merge_lane.chain_telemetry_in_window": _Row(
        build=lambda: chain_telemetry_in_window(since=_LONG_AGO),
        check_real=_check_chain_telemetry,
    ),
    "shared.runs_read.merge_lane.merge_verify_activity_in_window": _Row(
        build=lambda: merge_verify_activity_in_window(since=_LONG_AGO, per_type=5),
        check_real=_check_merge_verify_activity,
    ),
    "shared.runs_read.task_results.task_results_in_window": _Row(
        build=lambda: task_results_in_window(since=_LONG_AGO),
        check_real=_check_task_results,
    ),
    "shared.runs_read.task_results.latest_done_result_per_task": _Row(
        build=latest_done_result_per_task,
        check_real=_check_latest_done_result_per_task,
    ),
    "shared.runs_read.task_results.done_results_by_day": _Row(
        build=done_results_by_day,
        check_real=_check_done_results_by_day,
    ),
    "shared.runs_read.scheduler.scheduler_state_rows": _Row(
        build=scheduler_state_rows,
        check_real=_check_scheduler_state_rows,
    ),
    "shared.runs_read.task_results.review_cycle_totals": _Row(
        build=lambda: review_cycle_totals([_TASK]),
        check_real=_check_review_cycle_totals,
    ),
    "shared.runs_read.quality.done_merge_landings": _Row(
        build=done_merge_landings,
        check_real=_check_done_merge_landings,
    ),
    "shared.runs_read.quality.coalesced_train_landings": _Row(
        build=coalesced_train_landings,
        check_real=_check_coalesced_train_landings,
    ),
    "shared.runs_read.quality.attributed_train_landings": _Row(
        build=attributed_train_landings,
        check_real=_check_attributed_train_landings,
    ),
    "shared.runs_read.quality.unrecognised_train_event_ids": _Row(
        build=unrecognised_train_event_ids,
        check_real=_check_unrecognised_train_event_ids,
    ),
    "shared.runs_read.quality.post_merge_rejections": _Row(
        build=lambda: post_merge_rejections([_TASK]),
        check_real=_check_post_merge_rejections,
    ),
    "shared.runs_read.quality.merge_verify_results": _Row(
        build=lambda: merge_verify_results([_TASK]),
        check_real=_check_merge_verify_results,
    ),
    "shared.runs_read.quality.review_results": _Row(
        build=lambda: review_results([_TASK]),
        check_real=_check_review_results,
    ),
    "shared.runs_read.quality.invocation_turns": _Row(
        build=lambda: invocation_turns([_TASK], roles=("implementer",)),
        check_real=_check_invocation_turns,
    ),
    "shared.runs_read.quality.dispatch_results": _Row(
        build=lambda: dispatch_results([_TASK]),
        check_real=_check_dispatch_results,
    ),
    "shared.runs_read.quality.invocation_attempt_costs": _Row(
        build=lambda: invocation_attempt_costs([_TASK]),
        check_real=_check_invocation_attempt_costs,
    ),
    "shared.runs_read.quality.returned_invocations": _Row(
        build=lambda: returned_invocations([_TASK]),
        check_real=_check_returned_invocations,
    ),
    "shared.runs_read.quality.first_categorised_block_at": _Row(
        build=first_categorised_block_at, check_real=_check_epoch,
    ),
    "shared.runs_read.quality.first_merge_verify_at": _Row(
        build=first_merge_verify_at, check_real=_check_epoch,
    ),
    "shared.runs_read.quality.first_review_completed_at": _Row(
        build=first_review_completed_at, check_real=_check_epoch,
    ),
    "shared.runs_read.quality.first_turns_report_at": _Row(
        build=first_turns_report_at, check_real=_check_epoch,
    ),
    "shared.runs_read.quality.first_invocation_started_at": _Row(
        build=first_invocation_started_at, check_real=_check_epoch,
    ),
    "shared.runs_read.markers.routing_decisions": _Row(
        build=lambda: routing_decisions(after=0, limit=None),
        check_real=_check_routing_decisions,
    ),
    "shared.runs_read.markers.config_reloads": _Row(
        build=config_reloads, check_real=_check_config_reloads,
    ),
    "shared.runs_read.markers.run_code_shas": _Row(
        build=run_code_shas, check_real=_check_run_code_shas,
    ),
    "shared.runs_read.markers.model_id_first_uses": _Row(
        build=model_id_first_uses, check_real=_check_model_id_first_uses,
    ),
    "shared.runs_read.flake.flake_verdicts": _Row(
        build=lambda: flake_verdicts([_TASK]),
        check_real=_check_flake_verdicts,
    ),
    "shared.runs_read.flake.first_flake_observed_at": _Row(
        build=first_flake_observed_at, check_real=_check_epoch,
    ),
    "shared.runs_read.flake.flake_test_occurrences": _Row(
        build=flake_test_occurrences, check_real=_check_flake_test_occurrences,
    ),
    "shared.runs_read.flake.flake_ledger_span": _Row(
        build=flake_ledger_span, check_real=_check_flake_ledger_span,
    ),
    "shared.runs_read.session_triggers.sessions_caused_by_escalation": _Row(
        build=lambda: sessions_caused_by_escalation(_ESCALATION_ID),
        check_real=_check_triggered_session,
    ),
    "shared.runs_read.session_triggers.sessions_caused_by_event": _Row(
        build=lambda: sessions_caused_by_event(1), check_real=_check_no_triggered_session,
    ),
    "shared.runs_read.session_triggers.sessions_caused_by_merge_request": _Row(
        build=lambda: sessions_caused_by_merge_request("req-4242"),
        check_real=_check_no_triggered_session,
    ),
    "shared.runs_read.session_triggers.sessions_caused_by_review_cycle": _Row(
        build=lambda: sessions_caused_by_review_cycle(_TASK, 1),
        check_real=_check_no_triggered_session,
    ),
    "shared.runs_read.session_triggers.task_spend_by_trigger": _Row(
        build=lambda: task_spend_by_trigger(_TASK), check_real=_check_task_spend_by_trigger,
    ),
}


def _return_hint(fn: Callable[..., object]) -> object:
    """typing.get_type_hints of *fn*'s RETURN annotation alone.

    A parameter annotated with a TYPE_CHECKING-only name (query.py's
    aiosqlite.Connection) is unresolvable at runtime; resolving every
    annotation would raise NameError on it, so only the return one is resolved.
    """

    def probe() -> None: ...

    probe.__annotations__ = {"return": fn.__annotations__.get("return")}
    return get_type_hints(probe, globalns=vars(sys.modules[fn.__module__])).get("return")


def _exported_query_constructors() -> set[str]:
    found: set[str] = set()
    for info in pkgutil.iter_modules(shared.runs_read.__path__):
        module = importlib.import_module(f"shared.runs_read.{info.name}")
        for name, obj in vars(module).items():
            if name.startswith("_") or not inspect.isfunction(obj):
                continue
            if obj.__module__ != module.__name__:
                continue
            if get_origin(_return_hint(obj)) is RunsQuery:
                found.add(f"{module.__name__}.{obj.__qualname__}")
    return found


def _write_pin_events(db: Path, events: EventStore) -> None:
    """Pin events as production writes them: a real OverrideStore, one projector tick, the pin phase."""
    overrides = OverrideStore(db.parent / "scheduler_overrides.db")
    for task_id in ("P1", "P2"):
        overrides.set_override(_PIN_ROOT, task_id, pinned=True, actor=PinActor.FUSED_MEMORY)
    overrides.reorder_pin_queue(_PIN_ROOT, ["P2", "P1"])
    overrides.clear_override(_PIN_ROOT, "P2")
    overrides.settle_dispatch(_PIN_ROOT, "P1", dispatched_at=_PIN_DISPATCHED_AT)
    overrides.clear_terminal(_PIN_ROOT, {"P1": "done"})
    asyncio.run(
        PinJournalProjector(lambda: _PIN_SYNCED_AT).tick(overrides.journal, events, _PIN_ROOT, None),
    )
    assert events.emit(
        EventType.pin_blocked, task_id="P3",
        data={
            "task_id": "P3", "pin_order": 1, "head": True,
            "blockers": [{"module": "m/src", "owner": "P9", "kind": "held"}],
        },
    ) is not None


def _write_through_the_real_producers(db: Path) -> Path:
    now = datetime.now(UTC).isoformat()

    events = EventStore(db, _RUN_ID)
    assert events.emit(EventType.task_started, task_id=_TASK, phase="execute") is not None
    assert events.emit(EventType.task_completed, task_id=_TASK, data={"outcome": "done"}) is not None
    assert events.emit(
        EventType.merge_finalized, task_id=_TASK,
        data={"state": "done", "merge_sha": _DONE_SHA, "landed_via_chain": 1},
    ) is not None
    assert events.emit(
        EventType.merge_attempt, task_id=_TASK, phase="merge",
        data={"outcome": OutcomeKind.done}, duration_ms=_MERGE_DURATION_MS,
    ) is not None
    assert emit_train_merged(
        events, task_id=_TASK, train_id=_TRAIN_ID, member_task_ids=[_TASK, _TRAIN_MEMBER],
        merge_commit_sha=_TRAIN_SHA, kind=TrainLandingKind.UNION,
    ) is not None
    assert emit_train_merged(
        events, task_id=_TASK, train_id=_TRAIN_ID, member_task_ids=[_TASK],
        merge_commit_sha=_ATTRIBUTED_SHA, kind=TrainLandingKind.ATTRIBUTED,
    ) is not None
    assert events.emit(
        EventType.merge_blocked, task_id=_TASK,
        data={"reason": "red after merge", "category": "post_merge_verify"},
    ) is not None
    assert events.emit(
        EventType.merge_verify, task_id=_TASK,
        data={
            "runner": "verify-c", "passed": True, "duration_ms": 1234, "chain_items": 2,
            **MergeVerifyDispatchFacts(
                runner_reason=RunnerReason.PREFER_REMOTE_FREE,
                base_relation=BaseRelation.MAIN,
                members=ChainMembers(request_ids=("r1", "r2"), task_ids=(_TASK, _TRAIN_MEMBER)),
            ).event_fields(),
        },
    ) is not None
    assert write_merge_observation(
        events, task_id=_TASK, request_id="r1", merge_commit=_DONE_SHA, tree=None,
        facts=skipped_facts(host="local"),
        rule_plan=plan_members(
            Candidate("r1", Kind.NEW), [Candidate("r2", Kind.NEW)],
            start_rates(MergeEvidenceConfig()), caps=Caps(max_fresh=12, max_total=24), scanning=False,
        ),
        chain_build=ChainBuild(reserved=2, built=1, truncated_reason=None),
    ) is not None
    assert events.emit(
        EventType.merge_verify_cancelled, task_id=_TASK,
        data=merge_verify_cancelled_data(
            VerifyCancel(VerifyCancelCause.CASCADE, started_at=0.0, host="verify-c", batch_size=2),
            now=1.5, window=VerifyDurationWindow(maxlen=4),
        ),
    ) is not None
    assert events.emit(
        EventType.verdict_voided, task_id=_TASK,
        data={
            "dead_link": _TRAIN_SHA, "reason": "chain_dead", "point": VoidPoint.DISPATCH.value,
            "item_commit": _DONE_SHA,
            "killer": DeadBaseKiller(DeadBaseSite.HEAD_FAILED, _TASK).to_wire(),
        },
    ) is not None
    assert events.emit(
        EventType.review_completed, task_id=_TASK,
        data={"cycle": 1, "has_blocking_issues": False},
    ) is not None
    assert events.emit(
        EventType.invocation_end, task_id=_TASK, role="implementer",
        data={"turns": 7, "trigger": _TRIGGER.to_event_data()},
    ) is not None
    assert events.emit(
        EventType.routing_decision, task_id=_TASK, role="implementer",
        data={
            "model": "opus", "effort": "high", "budget_usd": 5.0, "max_turns": 40,
            "source_layer": "config", "rule_id": None, "prompt_digest": "a" * 64,
        },
    ) is not None
    assert events.emit(
        EventType.config_reload,
        data={
            "reloaded": True, "applied": _RELOAD_CHANGE, "restart_required": {},
            "unchanged": 0, "error": None,
        },
    ) is not None

    _write_pin_events(db, events)

    runs = RunStore(db)
    runs.start_run(_RUN_ID, _PROJECT, now, code_sha=_CODE_SHA)
    runs.save_task_result(
        _RUN_ID,
        TaskReport(
            _TASK, "contract task", WorkflowOutcome.DONE,
            completed_at=_TASK_COMPLETED_AT.isoformat(),
        ),
        _PROJECT,
    )
    runs.save_scheduler_pause(
        project_id=_PROJECT,
        reason=_PAUSE_REASON,
        pause_at_iso=now,
        set_by_run_id=_RUN_ID,
        pause_class=PauseClass.OPERATOR,
    )

    async def write_costs() -> None:
        store = CostStore(db)
        await store.open()
        try:
            for attempt, cost_usd, model_id in (
                (1, 0.25, _DISCARDED_MODEL_ID), (2, 0.5, _RETURNED_MODEL_ID),
            ):
                await store.save_invocation(
                    run_id=_RUN_ID, task_id=_TASK, project_id=_PROJECT,
                    account_name="max-c", model="opus", role="implementer", cost_usd=cost_usd,
                    input_tokens=1, output_tokens=2, cache_read_tokens=3, cache_create_tokens=4,
                    duration_ms=10, capped=False, started_at=now, completed_at=now,
                    invocation_id="inv-c", attempt=attempt, returned=attempt == 2,
                    model_id=model_id,
                )
            await store.save_account_event(
                account_name="max-c", event_type="cap_hit", project_id=_PROJECT,
                run_id=_RUN_ID, details="{}", created_at=now,
            )
        finally:
            await store.close()

    asyncio.run(write_costs())

    ensure_schema(db)
    record_flake_occurrence(
        db,
        _PROJECT,
        FlakeSuppression(
            verdict=FlakeVerdict.passes_in_isolation,
            test_ids=(_FLAKE_TEST_ID,),
            observed_at=now,
            call_site=FlakeCallSite.merge_gate,
            runner="local",
            psi_cpu_some10=None,
            unconfirmable_reason=None,
        ),
        merge_sha=None,
        task_id=_TASK,
    )
    return db


@pytest.fixture
def real_store(tmp_path: Path) -> Path:
    return _write_through_the_real_producers(tmp_path / "real" / "runs.db")


@pytest.fixture
def floor_store(tmp_path: Path) -> Path:
    db = tmp_path / "floor" / "runs.db"
    db.parent.mkdir()
    with contextlib.closing(sqlite3.connect(db)) as conn:
        conn.executescript(_FLOOR.read_text())
    return db


def _columns(db: Path, table: str) -> set[tuple[str, str]]:
    with contextlib.closing(sqlite3.connect(db)) as conn:
        return {(row[1], row[2]) for row in conn.execute(f"PRAGMA table_info({table})")}


def test_every_exported_query_constructor_has_a_row():
    exported = _exported_query_constructors()

    assert exported, "found no exported RunsQuery constructor in shared.runs_read"
    assert not exported - set(_ROWS), f"exported constructors with no row: {sorted(exported - set(_ROWS))}"
    assert not set(_ROWS) - exported, f"rows naming no exported constructor: {sorted(set(_ROWS) - exported)}"


@pytest.mark.parametrize("name", sorted(_ROWS))
def test_every_query_reads_the_real_producers_store_with_typed_values(real_store, name):
    result = read_runs_db(real_store, _ROWS[name].build())

    assert isinstance(result, Read), result
    _ROWS[name].check_real(result.value)


@pytest.mark.parametrize("name", sorted(_ROWS))
def test_every_query_reads_the_schema_floor(floor_store, name):
    result = read_runs_db(floor_store, _ROWS[name].build())

    assert isinstance(result, Read), result


def test_the_fixture_writers_columns_are_the_real_stores(real_store, tmp_path):
    fixture = write_runs_db_fixture(tmp_path / "fixture" / "runs.db")
    with contextlib.closing(sqlite3.connect(fixture)) as conn:
        tables = [
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
            )
        ]

    assert tables
    for table in tables:
        extra = _columns(fixture, table) - _columns(real_store, table)
        assert not extra, f"fixture {table} has (column, type) pairs the real store lacks: {sorted(extra)}"


def _indexes(db: Path) -> set[tuple[str, str, tuple[str, ...]]]:
    """Every explicitly created index of *db* as (table, name, columns)."""
    with contextlib.closing(sqlite3.connect(db)) as conn:
        named = conn.execute(
            "SELECT tbl_name, name FROM sqlite_master WHERE type = 'index' AND sql IS NOT NULL"
        ).fetchall()
        return {
            (table, name, tuple(row[2] for row in conn.execute(f"PRAGMA index_info({name})")))
            for table, name in named
        }


def test_the_fixture_writers_indexes_are_the_real_stores(real_store, tmp_path):
    fixture = write_runs_db_fixture(tmp_path / "fixture" / "runs.db")

    created = _indexes(fixture)

    assert created
    extra = created - _indexes(real_store)
    assert not extra, f"fixture indexes (table, name, columns) the real store lacks: {sorted(extra)}"


@pytest.mark.parametrize("data", ["{not json", "[1]"])
def test_chain_telemetry_names_a_row_whose_data_is_not_a_json_object(real_store, data):
    with contextlib.closing(sqlite3.connect(real_store)) as conn:
        (row_id,) = conn.execute(
            "SELECT id FROM events WHERE event_type = ?", (EventType.merge_verify.value,)
        ).fetchone()
        conn.execute("UPDATE events SET data = ? WHERE id = ?", (data, row_id))
        conn.commit()

    with pytest.raises(MalformedEventRow) as excinfo:
        read_runs_db(real_store, chain_telemetry_in_window(since=_LONG_AGO))

    assert f"events row {row_id}:" in str(excinfo.value)
