"""The merge lane's verifies, completed and cancelled, as one typed record."""
from __future__ import annotations

import bisect
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any, Generic, TypeVar

import _checkout as _checkout
from _report_stats import parse_instant
from orchestrator.merge_lane.verify_cancellation import (
    VerifyCancelCause,
    read_merge_verify_cancelled,
)

ValueT = TypeVar('ValueT')
Event = Mapping[str, Any]


class Verdict(StrEnum):
    """How a completed verify ended."""

    GREEN = 'green'
    RED = 'red'


Ending = Verdict | VerifyCancelCause


@dataclass(frozen=True)
class VerifyRun:
    """One verify, from its start to its verdict or its cancel.

    ``merge_commit`` is None on a cancel, whose row names no commit, and
    ``host`` is None where neither the row nor a lease names one.
    """

    request_ids: tuple[str, ...]
    merge_commit: str | None
    started_at: datetime
    ended_at: datetime
    ending: Ending
    host: str | None

    @property
    def secs(self) -> float:
        return (self.ended_at - self.started_at).total_seconds()


def first_queued(queued: Iterable[Event]) -> dict[str, datetime]:
    """Each request's first ``merge_queued`` instant; a restart recovery enqueues a request again under its id."""
    first: dict[str, datetime] = {}
    for at, _task_id, request_id in _enqueued(queued):
        first[request_id] = min(at, first.get(request_id, at))
    return first


def read_verify_runs(
    verifies: Iterable[Event], cancels: Iterable[Event], *, queued: Iterable[Event], heartbeats: Iterable[Event],
) -> tuple[VerifyRun, ...]:
    """The runs of ``merge_lane_throughput.load_events`` rows, oldest end first; a row with no usable duration has none.

    A ``merge_verify_cancelled`` row names a task and no request, so *queued*
    says which of the task's requests it ran for, and *heartbeats* which host
    it ran on where the row records none. It names the batch's owner only, so
    a cancelled batch's followers are not in ``request_ids``.
    """
    requests, leases = _requests_by_task(queued), _lease_timeline(heartbeats)
    completed = (_completed_run(event) for event in verifies)
    ended_early = (_cancelled_run(event, requests, leases) for event in cancels)
    return tuple(sorted(
        (run for run in (*completed, *ended_early) if run is not None), key=lambda run: run.ended_at,
    ))


class _Timeline(Generic[ValueT]):
    """Values in time order, read by instant."""

    def __init__(self, stamped: Iterable[tuple[datetime, ValueT]]) -> None:
        ordered = sorted(stamped, key=lambda pair: pair[0])
        self._times = [at for at, _value in ordered]
        self._values = [value for _at, value in ordered]

    def last_at_or_before(self, at: datetime) -> ValueT | None:
        index = bisect.bisect_right(self._times, at)
        return self._values[index - 1] if index else None

    def between(self, start: datetime, end: datetime) -> Sequence[ValueT]:
        """The values stamped in [*start*, *end*]."""
        return self._values[bisect.bisect_left(self._times, start):bisect.bisect_right(self._times, end)]


def _enqueued(queued: Iterable[Event]) -> Iterable[tuple[datetime, str | None, str]]:
    for event in queued:
        at, request_id = parse_instant(event['timestamp']), event['data'].get('request_id')
        if at is not None and isinstance(request_id, str):
            yield at, event['task_id'], request_id


def _requests_by_task(queued: Iterable[Event]) -> Mapping[str | None, _Timeline[str]]:
    by_task: dict[str | None, list[tuple[datetime, str]]] = defaultdict(list)
    for at, task_id, request_id in _enqueued(queued):
        by_task[task_id].append((at, request_id))
    return {task_id: _Timeline(stamped) for task_id, stamped in by_task.items()}


def _lease_timeline(heartbeats: Iterable[Event]) -> _Timeline[Sequence[Event]]:
    return _Timeline(
        (at, (event['data'].get('occupancy') or {}).get('leases') or ())
        for event in heartbeats if (at := parse_instant(event['timestamp'])) is not None
    )


def _completed_run(event: Event) -> VerifyRun | None:
    data, ended_at, duration_ms = event['data'], parse_instant(event['timestamp']), event['data'].get('duration_ms')
    if ended_at is None or isinstance(duration_ms, bool) or not isinstance(duration_ms, (int, float)):
        return None
    return VerifyRun(
        request_ids=tuple(data.get('chain_request_ids') or ()), merge_commit=data.get('merge_sha'),
        started_at=ended_at - timedelta(milliseconds=duration_ms), ended_at=ended_at,
        ending=Verdict.GREEN if data.get('passed') else Verdict.RED, host=data.get('runner'),
    )


def _cancelled_run(
    event: Event, requests: Mapping[str | None, _Timeline[str]], leases: _Timeline[Sequence[Event]],
) -> VerifyRun | None:
    ended_at = parse_instant(event['timestamp'])
    try:
        cancel = read_merge_verify_cancelled(event['data'])
    except ValueError:
        return None
    if ended_at is None or cancel.elapsed_ms is None:
        return None
    started_at = ended_at - timedelta(milliseconds=cancel.elapsed_ms)
    enqueued = requests.get(event['task_id'])
    request_id = None if enqueued is None else enqueued.last_at_or_before(started_at)
    return VerifyRun(
        request_ids=() if request_id is None else (request_id,), merge_commit=None,
        started_at=started_at, ended_at=ended_at, ending=cancel.cause,
        host=cancel.host or _leased_host(leases.between(started_at, ended_at), request_id),
    )


def _leased_host(beats: Iterable[Sequence[Event]], request_id: str | None) -> str | None:
    """The host most of *beats*' leases of *request_id* name."""
    hosts = Counter(
        lease['host'] for leases in beats for lease in leases
        if request_id is not None and lease.get('request_id') == request_id
    )
    return hosts.most_common(1)[0][0] if hosts else None
