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
    producer_timestamp,
    require_aware,
    task_ids_param,
)
from shared.task_transitions import WORKFLOW_OUTCOMES

COUNTED_OUTCOMES: frozenset[str] = frozenset(
    {"done", "merge-deferred", "requeued", "planned", "blocked", "escalated"}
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
            completed_at=datetime.fromisoformat(row["completed_at"]),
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
