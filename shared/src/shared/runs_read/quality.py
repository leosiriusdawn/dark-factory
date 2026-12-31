"""Queries for the per-landing quality sources over runs.db (contract C5, S22 rho1).

shared/src/shared/quality_series/landings.py and ::rows read runs.db only
through these constructors, run with run_query on the caller's connection.
The landing queries carry the event payload predicates that define a landing;
the two train payload fragments are shared by the train queries and the
unrecognised-train query, so a payload is recognised in one place.

Decoders are pure. Every timestamp goes through parse_producer_timestamp, so
a row's time is aware or the read fails naming the text.

The per-landing source timelines take the task ids they answer for and bind
them as ONE JSON-array parameter
(shared/src/shared/runs_read/query.py::TASK_ID_IN_JSON_ARRAY), so an id set
has no SQL variable limit. Each timeline is
ordered by rowid, the order the reader's stable sort keeps for tied times.

The invocations table is read in two S20 C7 classes, one query each:
:func:`invocation_attempt_costs` (sum-only, every attempt) and
:func:`returned_invocations` (row-as-invocation, the returned attempt).

Stdlib-only, plus shared.run_events for the event vocabulary and
shared.invocation_attempts for the returned-attempt filter.
"""
from __future__ import annotations

import sqlite3
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from datetime import datetime

from shared.invocation_attempts import returned_attempt_predicate
from shared.run_events import EventType
from shared.runs_read.query import (
    TASK_ID_IN_JSON_ARRAY,
    RunsQuery,
    decode_first_timestamp,
    parse_producer_timestamp,
    task_ids_param,
)

__all__ = [
    'AttemptCost',
    'DispatchResult',
    'LandingEvent',
    'ReturnedInvocation',
    'ReviewResult',
    'TaskInstant',
    'TrainMemberLanding',
    'TurnsReport',
    'VerifyResult',
    'attributed_train_landings',
    'coalesced_train_landings',
    'dispatch_results',
    'done_merge_landings',
    'first_categorised_block_at',
    'first_invocation_started_at',
    'first_merge_verify_at',
    'first_review_completed_at',
    'first_turns_report_at',
    'invocation_attempt_costs',
    'invocation_turns',
    'merge_verify_results',
    'post_merge_rejections',
    'returned_invocations',
    'review_results',
    'unrecognised_train_event_ids',
]


@dataclass(frozen=True)
class LandingEvent:
    """One event that recorded *task_id* landing under *merge_sha* at *at* (aware)."""

    event_id: int
    at: datetime
    task_id: str
    merge_sha: str


@dataclass(frozen=True)
class TrainMemberLanding:
    """One member of a coalesced train: its *position* in member_task_ids, of *train_size*."""

    event_id: int
    at: datetime
    merge_sha: str
    position: int
    task_id: str
    train_size: int


_COALESCED_TRAIN = """
json_type(data, '$.member_task_ids') = 'array'
AND json_array_length(data, '$.member_task_ids') > 0
AND json_extract(data, '$.merge_commit_sha') IS NOT NULL
AND json_extract(data, '$.verdict') IS NULL
"""

_ATTRIBUTED_SHA = "COALESCE(json_extract(data, '$.merge_commit_sha'), json_extract(data, '$.merge_sha'))"
"""The commit an attributed member landed in; rows written before task 8597 spell it merge_sha."""

_ATTRIBUTED_TRAIN = f"""
json_extract(data, '$.verdict') = 'attributed'
AND {_ATTRIBUTED_SHA} IS NOT NULL
"""


def _decode_landing_events(rows: Sequence[sqlite3.Row]) -> list[LandingEvent]:
    return [
        LandingEvent(
            event_id=int(row['id']),
            at=parse_producer_timestamp(row['timestamp']),
            task_id=str(row['task_id']),
            merge_sha=str(row['merge_sha']),
        )
        for row in rows
    ]


def _decode_train_members(rows: Sequence[sqlite3.Row]) -> list[TrainMemberLanding]:
    return [
        TrainMemberLanding(
            event_id=int(row['id']),
            at=parse_producer_timestamp(row['timestamp']),
            merge_sha=str(row['merge_sha']),
            position=int(row['position']),
            task_id=str(row['task_id']),
            train_size=int(row['train_size']),
        )
        for row in rows
    ]


def _decode_ids(rows: Sequence[sqlite3.Row]) -> list[int]:
    return [int(row['id']) for row in rows]


def done_merge_landings() -> RunsQuery[list[LandingEvent]]:
    """merge_finalized events whose state is 'done' and whose merge_sha is set, by id."""
    return RunsQuery(
        sql="""
SELECT id, timestamp, task_id, json_extract(data, '$.merge_sha') AS merge_sha
  FROM events
 WHERE event_type = ?
   AND json_extract(data, '$.state') = 'done'
   AND json_extract(data, '$.merge_sha') IS NOT NULL
 ORDER BY id
""",
        params=(EventType.merge_finalized.value,),
        decode=_decode_landing_events,
    )


def coalesced_train_landings() -> RunsQuery[list[TrainMemberLanding]]:
    """One row per member_task_ids entry of a coalesced train_merged, by event id then position."""
    return RunsQuery(
        sql=f"""
SELECT events.id AS id, events.timestamp AS timestamp,
       json_extract(data, '$.merge_commit_sha') AS merge_sha,
       member.key AS position, member.value AS task_id,
       json_array_length(data, '$.member_task_ids') AS train_size
  FROM events, json_each(events.data, '$.member_task_ids') AS member
 WHERE event_type = ? AND {_COALESCED_TRAIN}
 ORDER BY events.id, member.key
""",
        params=(EventType.train_merged.value,),
        decode=_decode_train_members,
    )


def attributed_train_landings() -> RunsQuery[list[LandingEvent]]:
    """train_merged events of a solo-passing member (verdict 'attributed'), by id."""
    return RunsQuery(
        sql=f"""
SELECT id, timestamp, task_id, {_ATTRIBUTED_SHA} AS merge_sha
  FROM events
 WHERE event_type = ? AND {_ATTRIBUTED_TRAIN}
 ORDER BY id
""",
        params=(EventType.train_merged.value,),
        decode=_decode_landing_events,
    )


def unrecognised_train_event_ids() -> RunsQuery[list[int]]:
    """Ids, ascending, of train_merged events carrying neither the coalesced nor the attributed payload."""
    return RunsQuery(
        sql=f"""
SELECT id
  FROM events
 WHERE event_type = ?
   AND NOT COALESCE(({_COALESCED_TRAIN}), 0)
   AND NOT COALESCE(({_ATTRIBUTED_TRAIN}), 0)
 ORDER BY id
""",
        params=(EventType.train_merged.value,),
        decode=_decode_ids,
    )


@dataclass(frozen=True)
class TaskInstant:
    """An event of *task_id* at *at* whose only datum is that it happened."""

    task_id: str
    at: datetime


@dataclass(frozen=True)
class VerifyResult:
    task_id: str
    at: datetime
    passed: bool


@dataclass(frozen=True)
class ReviewResult:
    task_id: str
    at: datetime
    cycle: int
    blocking: bool


@dataclass(frozen=True)
class TurnsReport:
    """An invocation_end that reported its *turns*; *capped_reason* as the producer wrote it."""

    task_id: str
    at: datetime
    turns: int
    capped_reason: str | None


@dataclass(frozen=True)
class DispatchResult:
    """One task_results row with a completion time.

    *execute_iterations* is None when the column is NULL; *charter_class* is
    None when the row has none or the store predates the column.
    """

    task_id: str
    completed_at: datetime
    outcome: str
    execute_iterations: int | None
    charter_class: str | None
    block_reason: str | None


@dataclass(frozen=True)
class AttemptCost:
    """One invocations row (an attempt): what it cost."""

    task_id: str
    started_at: datetime
    role: str
    cost_usd: float


@dataclass(frozen=True)
class ReturnedInvocation:
    """One invocation: the attempt whose result its caller got."""

    task_id: str
    started_at: datetime
    role: str




def _decode_instants(rows: Sequence[sqlite3.Row]) -> list[TaskInstant]:
    return [TaskInstant(str(row['task_id']), parse_producer_timestamp(row['at'])) for row in rows]


def _decode_verifies(rows: Sequence[sqlite3.Row]) -> list[VerifyResult]:
    return [
        VerifyResult(str(row['task_id']), parse_producer_timestamp(row['at']), bool(row['passed']))
        for row in rows
    ]


def _decode_reviews(rows: Sequence[sqlite3.Row]) -> list[ReviewResult]:
    return [
        ReviewResult(
            str(row['task_id']), parse_producer_timestamp(row['at']),
            int(row['cycle']), bool(row['blocking']),
        )
        for row in rows
    ]


def _decode_turns(rows: Sequence[sqlite3.Row]) -> list[TurnsReport]:
    return [
        TurnsReport(
            str(row['task_id']), parse_producer_timestamp(row['at']),
            int(row['turns']), row['capped_reason'],
        )
        for row in rows
    ]


def _decode_dispatches(rows: Sequence[sqlite3.Row]) -> list[DispatchResult]:
    return [
        DispatchResult(
            task_id=str(row['task_id']),
            completed_at=parse_producer_timestamp(row['completed_at']),
            outcome=row['outcome'],
            execute_iterations=(
                None if row['execute_iterations'] is None else int(row['execute_iterations'])
            ),
            charter_class=row['charter_class'],
            block_reason=row['block_reason'],
        )
        for row in rows
    ]


def _decode_attempt_costs(rows: Sequence[sqlite3.Row]) -> list[AttemptCost]:
    return [
        AttemptCost(
            str(row['task_id']), parse_producer_timestamp(row['started_at']),
            row['role'], float(row['cost_usd']),
        )
        for row in rows
    ]


def _decode_returned(rows: Sequence[sqlite3.Row]) -> list[ReturnedInvocation]:
    return [
        ReturnedInvocation(
            str(row['task_id']), parse_producer_timestamp(row['started_at']), row['role'],
        )
        for row in rows
    ]


def post_merge_rejections(task_ids: Collection[str]) -> RunsQuery[list[TaskInstant]]:
    """The named tasks' merge_blocked events of category 'post_merge_verify', by id."""
    return RunsQuery(
        sql=f"""
SELECT task_id, timestamp AS at FROM events
 WHERE event_type = ? AND json_extract(data, '$.category') = 'post_merge_verify'
   AND {TASK_ID_IN_JSON_ARRAY}
 ORDER BY id
""",
        params=(EventType.merge_blocked.value, task_ids_param(task_ids)),
        decode=_decode_instants,
    )


def merge_verify_results(task_ids: Collection[str]) -> RunsQuery[list[VerifyResult]]:
    """The named tasks' merge_verify events and whether each passed, by id."""
    return RunsQuery(
        sql=f"""
SELECT task_id, timestamp AS at, json_extract(data, '$.passed') AS passed FROM events
 WHERE event_type = ? AND {TASK_ID_IN_JSON_ARRAY}
 ORDER BY id
""",
        params=(EventType.merge_verify.value, task_ids_param(task_ids)),
        decode=_decode_verifies,
    )


def review_results(task_ids: Collection[str]) -> RunsQuery[list[ReviewResult]]:
    """The named tasks' review_completed events: cycle and whether it blocked, by id."""
    return RunsQuery(
        sql=f"""
SELECT task_id, timestamp AS at, json_extract(data, '$.cycle') AS cycle,
       json_extract(data, '$.has_blocking_issues') AS blocking
  FROM events
 WHERE event_type = ? AND {TASK_ID_IN_JSON_ARRAY}
 ORDER BY id
""",
        params=(EventType.review_completed.value, task_ids_param(task_ids)),
        decode=_decode_reviews,
    )


def invocation_turns(
    task_ids: Collection[str], *, roles: Collection[str]
) -> RunsQuery[list[TurnsReport]]:
    """The named tasks' invocation_end events of *roles* that reported turns, by id."""
    if isinstance(roles, str):
        raise TypeError(
            f"roles must be a collection of roles, got the str {roles!r}; "
            f"pass [{roles!r}] for one role"
        )
    chosen = [str(role) for role in roles]
    if not chosen:
        raise ValueError('invocation_turns needs at least one role in roles')
    return RunsQuery(
        sql=f"""
SELECT task_id, timestamp AS at, json_extract(data, '$.turns') AS turns,
       json_extract(data, '$.capped_reason') AS capped_reason
  FROM events
 WHERE event_type = ?
   AND role IN ({', '.join('?' for _ in chosen)})
   AND json_extract(data, '$.turns') IS NOT NULL
   AND {TASK_ID_IN_JSON_ARRAY}
 ORDER BY id
""",
        params=(EventType.invocation_end.value, *chosen, task_ids_param(task_ids)),
        decode=_decode_turns,
    )


_DISPATCH_COLUMNS = 'task_id, completed_at, outcome, execute_iterations, block_reason'
_DISPATCH_WHERE = (
    f"FROM task_results WHERE completed_at IS NOT NULL AND completed_at != '' AND {TASK_ID_IN_JSON_ARRAY}"
    ' ORDER BY rowid'
)


def dispatch_results(task_ids: Collection[str]) -> RunsQuery[list[DispatchResult]]:
    """The named tasks' task_results rows with a completion time, by rowid.

    task_results.charter_class (task 8462) is missing from older stores, so it
    is a declared requirement with a ``NULL AS charter_class`` fallback (D4b).
    """
    params = (task_ids_param(task_ids),)
    without_charter = RunsQuery(
        sql=f'SELECT {_DISPATCH_COLUMNS}, NULL AS charter_class {_DISPATCH_WHERE}',
        params=params,
        decode=_decode_dispatches,
    )
    return RunsQuery(
        sql=f'SELECT {_DISPATCH_COLUMNS}, charter_class {_DISPATCH_WHERE}',
        params=params,
        decode=_decode_dispatches,
        requires_columns={'task_results': frozenset({'charter_class'})},
        fallback=without_charter,
    )


def invocation_attempt_costs(task_ids: Collection[str]) -> RunsQuery[list[AttemptCost]]:
    """Every invocations row of the named tasks, by id: S20 C7 class sum-only.

    A discarded attempt was still spent, so a cost sum adds every row. Never
    count these rows as invocations: :func:`returned_invocations` is that class.
    """
    return RunsQuery(
        sql=f'SELECT task_id, started_at, role, cost_usd FROM invocations WHERE {TASK_ID_IN_JSON_ARRAY}'
            ' ORDER BY id',
        params=(task_ids_param(task_ids),),
        decode=_decode_attempt_costs,
    )


_RETURNED_REQUIRES = frozenset({'returned'})
"""The invocations columns the returned-attempt variant both reads and declares."""


def returned_invocations(task_ids: Collection[str]) -> RunsQuery[list[ReturnedInvocation]]:
    """The named tasks' invocations, one row each, by id: S20 C7 class row-as-invocation.

    Each is the attempt the caller got (shared/src/shared/invocation_attempts.py
    ::returned_attempt_predicate). A store older than invocations.returned
    holds only returned attempts, so its fallback keeps every row.
    """
    params = (task_ids_param(task_ids),)

    def variant(columns: frozenset[str]) -> str:
        return (
            'SELECT task_id, started_at, role FROM invocations'
            f' WHERE {returned_attempt_predicate(columns)} AND {TASK_ID_IN_JSON_ARRAY} ORDER BY id'
        )

    every_row = RunsQuery(sql=variant(frozenset()), params=params, decode=_decode_returned)
    return RunsQuery(
        sql=variant(_RETURNED_REQUIRES),
        params=params,
        decode=_decode_returned,
        requires_columns={'invocations': _RETURNED_REQUIRES},
        fallback=every_row,
    )


def first_categorised_block_at() -> RunsQuery[datetime | None]:
    """The first merge_blocked of ANY category; None when no block carries one.

    Any category, so a project that never had a post-merge rejection reads 0
    rejections per landing from then on, not unknown.
    """
    return RunsQuery(
        sql="SELECT MIN(timestamp) AS first_at FROM events WHERE event_type = ?"
            " AND json_extract(data, '$.category') IS NOT NULL",
        params=(EventType.merge_blocked.value,),
        decode=decode_first_timestamp,
    )


def first_merge_verify_at() -> RunsQuery[datetime | None]:
    """The first merge_verify event; None when there is none."""
    return RunsQuery(
        sql='SELECT MIN(timestamp) AS first_at FROM events WHERE event_type = ?',
        params=(EventType.merge_verify.value,),
        decode=decode_first_timestamp,
    )


def first_review_completed_at() -> RunsQuery[datetime | None]:
    """The first review_completed event; None when there is none."""
    return RunsQuery(
        sql='SELECT MIN(timestamp) AS first_at FROM events WHERE event_type = ?',
        params=(EventType.review_completed.value,),
        decode=decode_first_timestamp,
    )


def first_turns_report_at() -> RunsQuery[datetime | None]:
    """The first invocation_end of any role that reported turns; None when there is none."""
    return RunsQuery(
        sql="SELECT MIN(timestamp) AS first_at FROM events WHERE event_type = ?"
            " AND json_extract(data, '$.turns') IS NOT NULL",
        params=(EventType.invocation_end.value,),
        decode=decode_first_timestamp,
    )


def first_invocation_started_at() -> RunsQuery[datetime | None]:
    """The earliest invocations.started_at; None when the table is empty."""
    return RunsQuery(
        sql='SELECT MIN(started_at) AS first_at FROM invocations',
        params=(),
        decode=decode_first_timestamp,
    )
