"""The settle at merge entry: from finished to submitted (plans/start-on-queued-work-prd.md section 5.6).

A task whose stack-base ledger record names an edge settles in its merge phase
before it may submit: it asks of each edge where that work is, waits,
re-stacks or cuts as the answers say, replays its own commits onto main once
nothing it was built on is live, and verifies once more.  This module holds
that logic; ``orchestrator/src/orchestrator/workflow.py::TaskWorkflow`` and
the harness only call into it.

Ports are narrow protocols: this module never imports the harness, the
workflow or the scheduler.

INV-15: the settle keeps no state beyond one merge phase.  Its in-memory
state (the moment it was built on its edges, its streak of unknown answers,
the escalations it filed) is dropped on purpose at a restart: PRD 5.8 sends a
waiting task back to pending with its branch and record, and its next start
asks again from the ledger.  Owner: task 12590.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Protocol

from shared.early_start_mark import has_early_start_mark

from orchestrator.attempt_register import AttemptId, AttemptState
from orchestrator.branch_stack import (
    BaseEdge,
    BaseEdgesRead,
    StackBaseRead,
    StackRecordState,
)
from orchestrator.event_store import EventType
from orchestrator.landed_question import (
    BuiltOnStart,
    LandedAnswer,
    RecordedLanding,
    answer_landed_question,
)
from orchestrator.lock_table import Edge

if TYPE_CHECKING:
    from orchestrator.git_ops import GitOps

logger = logging.getLogger(__name__)

__all__ = [
    'EdgeAnswer',
    'EdgeState',
    'SettleEntry',
    'SettleEntryState',
    'answer_edges',
    'built_on_start',
    'read_settle_entry',
]

#: merge_finalized states that put a task's work on main.
_LANDING_STATES = frozenset({'done', 'already_merged'})


class SettleLedger(Protocol):
    async def read(self, full_branch: str) -> StackBaseRead: ...

    async def edges_of(self, base: str) -> BaseEdgesRead: ...


class SettleRegister(Protocol):
    def state(self, attempt: AttemptId) -> AttemptState: ...

    def resubmitted_since(self, attempt: AttemptId, moment: int) -> bool: ...


class DispatchedRows(Protocol):
    def fetch_events_by_type_all_runs(
        self, event_type: str | EventType, *, task_id: str | None = None,
    ) -> list[dict]: ...


class LandingRows(Protocol):
    def latest_merge_finalized(
        self,
        request_id: str | None = None,
        branch: str | None = None,
        task_id: str | None = None,
        *,
        cross_run: bool = False,
        fire_safe: bool = True,
    ) -> dict | None: ...


class SettleEntryState(StrEnum):
    #: No record, or a record whose base has no edges: today's merge phase.
    NOT_STACKED = 'not_stacked'
    #: A record whose base has edges: the settle applies.
    STACKED = 'stacked'
    #: The ledger could not be read for a task that carries the early-start mark.
    UNREADABLE = 'unreadable'


@dataclass(frozen=True)
class SettleEntry:
    """What the merge phase reads at its top: whether the settle applies, and to what."""

    state: SettleEntryState
    base: str | None = None
    edges: frozenset[BaseEdge] = frozenset()
    detail: str = ''

    def __post_init__(self) -> None:
        stacked = self.state is SettleEntryState.STACKED
        if stacked != (self.base is not None and bool(self.edges)):
            raise ValueError(f'a {self.state} settle entry cannot have base {self.base} and {len(self.edges)} edges')

    @property
    def applies(self) -> bool:
        return self.state is not SettleEntryState.NOT_STACKED


async def read_settle_entry(
    ledger: SettleLedger, full_branch: str, *, task_metadata: Mapping[str, Any] | None,
) -> SettleEntry:
    """The ledger is the source of truth; the early-start mark only tells an unreadable read apart (PRD 5.3).

    An unreadable read settles, as an unknown round, only a task that carries
    the mark: a git fault must never stall an ordinary task's merge, and a
    task with edges must never submit on a read that failed.
    """
    record = await ledger.read(full_branch)
    if record.state is StackRecordState.RECORDED and record.base is not None:
        edges = await ledger.edges_of(record.base)
        if edges.state is StackRecordState.RECORDED:
            return SettleEntry(SettleEntryState.STACKED, record.base, edges.edges)
        if edges.state is StackRecordState.ABSENT:
            return SettleEntry(SettleEntryState.NOT_STACKED)
        detail = f'the edges of base {record.base} of {full_branch} are unreadable: {edges.detail}'
    elif record.state is StackRecordState.ABSENT:
        return SettleEntry(SettleEntryState.NOT_STACKED)
    else:
        detail = f'the stack-base record of {full_branch} is unreadable: {record.detail}'
    if has_early_start_mark(task_metadata):
        return SettleEntry(SettleEntryState.UNREADABLE, detail=detail)
    logger.warning('%s; the task carries no early-start mark, so its merge phase is today\'s', detail)
    return SettleEntry(SettleEntryState.NOT_STACKED, detail=detail)


class EdgeState(StrEnum):
    """Where the work of one edge is, in the order PRD 5.6 step 1 asks."""

    LANDED_AS_BUILT_ON = 'landed_as_built_on'
    LANDED_CHANGED = 'landed_changed'
    #: Live, and its attempt is working.
    LIVE_WORKING = 'live_working'
    #: Live, sealed, and not submitted again since this task was built on it (or again on the same tip).
    LIVE_IN_ORDER = 'live_in_order'
    #: Live, sealed, and submitted again on a new tip since this task was built on it.
    LIVE_RESUBMITTED = 'live_resubmitted'
    DROPPED_OUT = 'dropped_out'
    UNKNOWN = 'unknown'


@dataclass(frozen=True)
class EdgeAnswer:
    """*edge*'s answer; *attempt* is the built-on attempt when the lock table names one, *tip* the branch's current tip for LIVE_RESUBMITTED."""

    edge: BaseEdge
    state: EdgeState
    attempt: AttemptId | None = None
    tip: str | None = None
    detail: str = ''

    def __post_init__(self) -> None:
        if (self.state is EdgeState.LIVE_RESUBMITTED) != (self.tip is not None):
            raise ValueError(f'a {self.state} answer for task {self.edge.task} cannot have tip {self.tip}')


def _epoch(timestamp: object) -> float | None:
    if not isinstance(timestamp, str):
        return None
    try:
        return datetime.fromisoformat(timestamp).timestamp()
    except ValueError:
        return None


def built_on_start(rows: DispatchedRows, task_id: str, base: str | None) -> BuiltOnStart | None:
    """The start that built *task_id* on *base*: main and the time of its early_start_dispatched row; None when no row names it."""
    if base is None:
        return None
    for row in reversed(rows.fetch_events_by_type_all_runs(EventType.early_start_dispatched, task_id=task_id)):
        data = row.get('data') or {}
        if data.get('base') != base:
            continue
        at = _epoch(row.get('timestamp'))
        main = data.get('main')
        if at is None or not isinstance(main, str):
            return None
        try:
            return BuiltOnStart(main, at)
        except ValueError:
            return None
    return None


def _landings(rows: LandingRows, task_id: str) -> tuple[RecordedLanding, ...]:
    """The edge task's latest landing across runs; raises when the read fails, so a failure is never "not landed"."""
    row = rows.latest_merge_finalized(task_id=task_id, cross_run=True, fire_safe=False)
    if row is None or row.get('state') not in _LANDING_STATES:
        return ()
    at = _epoch(row.get('finished_at'))
    if at is None:
        raise ValueError(f'the landing row of task {task_id} has no readable time: {row.get("finished_at")!r}')
    commit = row.get('merge_sha')
    return (RecordedLanding(at, commit if isinstance(commit, str) and commit else None),)


async def _answer_one(
    edge: BaseEdge,
    *,
    git_ops: GitOps,
    start: BuiltOnStart,
    landings: LandingRows,
    register: SettleRegister,
    attempts: Mapping[str, AttemptId],
    built_at: int,
) -> EdgeAnswer:
    try:
        recorded = _landings(landings, edge.task)
    except Exception as exc:
        return EdgeAnswer(edge, EdgeState.UNKNOWN, detail=f'the landings of task {edge.task} are unreadable: {exc}')
    verdict = await answer_landed_question(git_ops, tip=edge.tip, start=start, landings=recorded)
    if verdict.answer is LandedAnswer.LANDED_AS_BUILT_ON:
        return EdgeAnswer(edge, EdgeState.LANDED_AS_BUILT_ON)
    if verdict.answer is LandedAnswer.LANDED_CHANGED:
        return EdgeAnswer(edge, EdgeState.LANDED_CHANGED, detail=verdict.detail)
    if verdict.answer is LandedAnswer.UNKNOWN:
        return EdgeAnswer(edge, EdgeState.UNKNOWN, detail=verdict.detail)
    attempt = attempts.get(edge.task)
    if attempt is None:
        return EdgeAnswer(edge, EdgeState.DROPPED_OUT, detail=f'no live attempt of task {edge.task} is built on')
    state = register.state(attempt)
    if state is AttemptState.ENDED:
        return EdgeAnswer(edge, EdgeState.DROPPED_OUT, attempt)
    if state is AttemptState.WORKING:
        return EdgeAnswer(edge, EdgeState.LIVE_WORKING, attempt)
    if not register.resubmitted_since(attempt, built_at):
        return EdgeAnswer(edge, EdgeState.LIVE_IN_ORDER, attempt)
    branch = f'{git_ops.config.branch_prefix}{edge.task}'
    tip = await git_ops.resolve_branch_sha(branch)
    if tip is None:
        return EdgeAnswer(edge, EdgeState.UNKNOWN, attempt, detail=f'{branch} does not resolve')
    if tip == edge.tip:
        return EdgeAnswer(edge, EdgeState.LIVE_IN_ORDER, attempt)
    return EdgeAnswer(edge, EdgeState.LIVE_RESUBMITTED, attempt, tip=tip)


async def answer_edges(
    entry: SettleEntry,
    *,
    git_ops: GitOps,
    start: BuiltOnStart | None,
    landings: LandingRows,
    register: SettleRegister,
    built_on: Sequence[Edge],
    built_at: int,
) -> tuple[EdgeAnswer, ...]:
    """One answer per edge of *entry*, by task id.

    Git and the landing rows are asked first, then the register: work that is
    on main has landed even while its attempt is live (PRD 5.6 step 1).
    *built_on* is the lock table's edges of the settling attempt; *built_at*
    the register moment it was built on them (its claim, or its last
    re-stack).  No *start* answers every edge UNKNOWN.
    """
    edges = sorted(entry.edges, key=lambda edge: edge.task)
    if start is None:
        return tuple(
            EdgeAnswer(edge, EdgeState.UNKNOWN, detail=f'no early_start_dispatched row names base {entry.base}')
            for edge in edges
        )
    attempts = {edge.built_on.task_id: edge.built_on for edge in built_on}
    return tuple([
        await _answer_one(
            edge, git_ops=git_ops, start=start, landings=landings, register=register,
            attempts=attempts, built_at=built_at,
        )
        for edge in edges
    ])
