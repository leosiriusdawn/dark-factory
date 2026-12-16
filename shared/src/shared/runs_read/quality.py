"""Queries for the per-landing quality sources over runs.db (contract C5, S22 rho1).

shared/src/shared/quality_series/landings.py and ::rows read runs.db only
through these constructors, run with run_query on the caller's connection.
The landing queries carry the event payload predicates that define a landing;
the two train payload fragments are shared by the train queries and the
unrecognised-train query, so a payload is recognised in one place.

Decoders are pure. Every timestamp goes through parse_producer_timestamp, so
a row's time is aware or the read fails naming the text.

Stdlib-only, plus shared.run_events for the event vocabulary.
"""
from __future__ import annotations

import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime

from shared.run_events import EventType
from shared.runs_read.query import RunsQuery, parse_producer_timestamp

__all__ = [
    'LandingEvent',
    'TrainMemberLanding',
    'attributed_train_landings',
    'coalesced_train_landings',
    'done_merge_landings',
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
"""

_ATTRIBUTED_TRAIN = """
json_extract(data, '$.verdict') = 'attributed'
AND json_extract(data, '$.merge_sha') IS NOT NULL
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
SELECT id, timestamp, task_id, json_extract(data, '$.merge_sha') AS merge_sha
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
