"""Queries over runs.db's task_results table (contract C5).

:data:`COUNTED_OUTCOMES` is the counted reading of
shared/src/shared/task_transitions.py::WORKFLOW_OUTCOMES, moved here from
dashboard performance.py's _READING_BY_OUTCOME. The uncounted set is derived
from the two, and :func:`task_results_in_window` filters it OUT rather than
filtering the counted set IN, so an outcome a newer orchestrator writes stays
counted (performance.py::_reading_of reads an unknown outcome as a block).

task_results.charter_class (task 8462) is missing from older stores, so the
window query declares it in ``requires_columns`` with a ``NULL AS
charter_class`` fallback (D4b).

:func:`review_cycle_totals` is the per-task SUM(review_cycles) aggregate the
client feed's review counts read
(client-feed/src/client_feed/sources/events.py::read_review_counts).

A completion time that is not ISO-8601 carrying its offset raises ValueError
naming the row: the read model's one timestamp rule,
shared/src/shared/runs_read/query.py::parse_producer_timestamp.

Two reads count done completions, :data:`DONE_OUTCOME` rows with a completion
time:

- :func:`latest_done_result_per_task` is each task's newest done completion,
  the dashboard task activity's completions
  (dashboard/src/dashboard/data/task_activity.py). A store with no
  task_results table, or one lacking a column it reads, answers None through
  its D4b fallback rather than reading as unreadable;
- :func:`done_results_by_day` counts them by completion date, the escalation
  analytics' done-per-day
  (dashboard/src/dashboard/data/escalation_analytics.py).

Stdlib-only, plus shared.task_transitions.
"""
from __future__ import annotations

import sqlite3
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType

from shared.runs_read.query import (
    TASK_ID_IN_JSON_ARRAY,
    RunsQuery,
    parse_producer_timestamp,
    producer_timestamp,
    require_aware,
    task_ids_param,
)
from shared.task_transitions import WORKFLOW_OUTCOMES

DONE_OUTCOME = "done"
"""The task_results outcome of a task that completed done; checked against
WORKFLOW_OUTCOMES at import as a member of COUNTED_OUTCOMES."""

COUNTED_OUTCOMES: frozenset[str] = frozenset(
    {DONE_OUTCOME, "merge-deferred", "requeued", "planned", "blocked", "escalated"}
)

_NOT_WORKFLOW_OUTCOMES = sorted(COUNTED_OUTCOMES - WORKFLOW_OUTCOMES)
if _NOT_WORKFLOW_OUTCOMES:
    raise RuntimeError(
        f"COUNTED_OUTCOMES names outcomes outside WORKFLOW_OUTCOMES: {_NOT_WORKFLOW_OUTCOMES}"
    )

_UNCOUNTED_OUTCOMES: tuple[str, ...] = tuple(sorted(WORKFLOW_OUTCOMES - COUNTED_OUTCOMES))


@dataclass(frozen=True)
class TaskResultRow:
    """One task_results row. A NULL numeric column is None, never 0 (D5)."""

    run_id: str
    project_id: str
    task_id: str
    title: str | None
    outcome: str
    cost_usd: float | None
    steward_cost_usd: float | None
    steward_invocations: int | None
    duration_ms: int | None
    agent_invocations: int | None
    execute_iterations: int | None
    verify_attempts: int | None
    review_cycles: int | None
    completed_at: datetime
    block_reason: str | None
    block_phase: str | None
    charter_class: str | None


_COLUMNS_BEFORE_CHARTER = (
    "run_id, project_id, task_id, title, outcome, cost_usd, steward_cost_usd, "
    "steward_invocations, duration_ms, agent_invocations, execute_iterations, "
    "verify_attempts, review_cycles, completed_at, block_reason, block_phase"
)


def _completed_at(where: str, raw: str) -> datetime:
    """*raw* through the read model's one timestamp rule; *where* names the row."""
    try:
        return parse_producer_timestamp(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"{where}: completed_at {raw!r} is not ISO-8601 carrying its offset"
        ) from exc


def _decode_task_results(rows: Sequence[sqlite3.Row]) -> list[TaskResultRow]:
    return [
        TaskResultRow(
            run_id=row["run_id"],
            project_id=row["project_id"],
            task_id=row["task_id"],
            title=row["title"],
            outcome=row["outcome"],
            cost_usd=row["cost_usd"],
            steward_cost_usd=row["steward_cost_usd"],
            steward_invocations=row["steward_invocations"],
            duration_ms=row["duration_ms"],
            agent_invocations=row["agent_invocations"],
            execute_iterations=row["execute_iterations"],
            verify_attempts=row["verify_attempts"],
            review_cycles=row["review_cycles"],
            completed_at=_completed_at(
                f"task_results row run {row['run_id']} task {row['task_id']}",
                row["completed_at"],
            ),
            block_reason=row["block_reason"],
            block_phase=row["block_phase"],
            charter_class=row["charter_class"],
        )
        for row in rows
    ]


def task_results_in_window(
    *,
    since: datetime,
    until: datetime | None = None,
    project_id: str | None = None,
    counted_only: bool = True,
) -> RunsQuery[list[TaskResultRow]]:
    """Task results with ``since <= completed_at < until``, ordered by completed_at, task_id.

    Rows with a NULL or empty completed_at are never returned. *project_id*
    restricts to one project. With *counted_only*, the uncounted outcomes
    (WORKFLOW_OUTCOMES - COUNTED_OUTCOMES) are dropped; any other outcome,
    including one outside the vocabulary, is kept.
    """
    require_aware("since", since)
    require_aware("until", until)
    clauses = ["completed_at IS NOT NULL", "completed_at != ''", "completed_at >= ?"]
    params: list[object] = [producer_timestamp(since)]
    if until is not None:
        clauses.append("completed_at < ?")
        params.append(producer_timestamp(until))
    if project_id is not None:
        clauses.append("project_id = ?")
        params.append(project_id)
    if counted_only:
        clauses.append(f"outcome NOT IN ({', '.join('?' for _ in _UNCOUNTED_OUTCOMES)})")
        params.extend(_UNCOUNTED_OUTCOMES)
    tail = f" FROM task_results WHERE {' AND '.join(clauses)} ORDER BY completed_at, task_id"
    without_charter = RunsQuery(
        sql=f"SELECT {_COLUMNS_BEFORE_CHARTER}, NULL AS charter_class{tail}",
        params=tuple(params),
        decode=_decode_task_results,
    )
    return RunsQuery(
        sql=f"SELECT {_COLUMNS_BEFORE_CHARTER}, charter_class{tail}",
        params=tuple(params),
        decode=_decode_task_results,
        requires_columns={"task_results": frozenset({"charter_class"})},
        fallback=without_charter,
    )


def _decode_review_cycle_totals(rows: Sequence[sqlite3.Row]) -> Mapping[str, int | None]:
    return MappingProxyType({str(row["task_id"]): row["total"] for row in rows})


def review_cycle_totals(task_ids: Collection[str]) -> RunsQuery[Mapping[str, int | None]]:
    """SUM(review_cycles) over every run of each requested task, read-only.

    A requested task with no task_results row is absent; one whose every
    review_cycles is NULL maps to None, never 0 (D5). A bare str is refused.
    """
    return RunsQuery(
        sql=(
            "SELECT task_id, SUM(review_cycles) AS total FROM task_results"
            f" WHERE {TASK_ID_IN_JSON_ARRAY} GROUP BY task_id"
        ),
        params=(task_ids_param(task_ids),),
        decode=_decode_review_cycle_totals,
    )


_DONE_COMPLETION = (
    "outcome = ? AND completed_at IS NOT NULL AND completed_at != ''"
)
"""The WHERE fragment both done-completion reads share; its ``?`` binds DONE_OUTCOME."""


def _decode_latest_done(rows: Sequence[sqlite3.Row]) -> Mapping[str, datetime] | None:
    return MappingProxyType({
        str(row["task_id"]): _completed_at(
            f"task_results latest done row for task {row['task_id']}", row["latest_at"],
        )
        for row in rows
    })


def _no_task_results(rows: Sequence[sqlite3.Row]) -> Mapping[str, datetime] | None:
    return None


def latest_done_result_per_task() -> RunsQuery[Mapping[str, datetime] | None]:
    """Each task's newest done completion time, over every run.

    None when the store has no task_results table or one lacking task_id,
    outcome or completed_at: the D4b fallback, so the caller can read its
    completions elsewhere rather than read the store as unreadable.
    """
    return RunsQuery(
        sql=(
            "SELECT task_id, MAX(completed_at) AS latest_at FROM task_results"
            f" WHERE {_DONE_COMPLETION} GROUP BY task_id"
        ),
        params=(DONE_OUTCOME,),
        decode=_decode_latest_done,
        requires_columns={"task_results": frozenset({"task_id", "outcome", "completed_at"})},
        fallback=RunsQuery(
            sql="SELECT NULL AS task_id, NULL AS latest_at WHERE 0",
            params=(),
            decode=_no_task_results,
        ),
    )


def _decode_by_day(rows: Sequence[sqlite3.Row]) -> Mapping[str, int]:
    return MappingProxyType({row["day"]: row["done"] for row in rows if row["day"] is not None})


def done_results_by_day() -> RunsQuery[Mapping[str, int]]:
    """``{date(completed_at): count}`` of done completions, over every run.

    A completion time SQLite's ``date()`` cannot read is left out.
    """
    return RunsQuery(
        sql=(
            "SELECT date(completed_at) AS day, COUNT(*) AS done FROM task_results"
            f" WHERE {_DONE_COMPLETION} GROUP BY date(completed_at)"
        ),
        params=(DONE_OUTCOME,),
        decode=_decode_by_day,
    )
