"""The settle at merge entry: from finished to submitted (plans/start-on-queued-work-prd.md section 5.6).

A task whose stack-base ledger record names an edge settles in its merge phase
before it may submit: it asks of each edge where that work is, waits,
re-stacks or cuts as the answers say, moves its own work onto main (replay, or
a carry for a branch that merged main) once nothing it was built on is live,
and verifies once more.  This module holds
that logic; ``orchestrator/src/orchestrator/workflow.py::TaskWorkflow`` and
the harness only call into it.

Ports are narrow protocols: this module never imports the harness, the
workflow or the scheduler.

INV-15: the settle keeps no state beyond one merge phase.  Its in-memory
state (the moment it was built on its edges, its streak of unknown answers,
the escalations it filed) is dropped on purpose at a restart: PRD 5.8 sends a
waiting task back to pending with its branch and record, and its next start
asks again from the ledger (PRD 5.8, restart row "'Waiting at merge entry'
and its escalation: dropped").  Owner: task 11063, the scheduler's register
of restart-surviving state, which lists each plan's declared drops (PRD
section 11, seam row for tasks 11062/11063).
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from escalation.models import Escalation

from orchestrator.attempt_register import AttemptId, AttemptState
from orchestrator.branch_stack import (
    BaseEdge,
    BaseEdgesRead,
    StackBaseLedger,
    StackBaseRead,
    StackRecordState,
    restack_own_delta,
)
from orchestrator.branch_stack import EdgeKind as BaseEdgeKind
from orchestrator.dispatch_base import MergerDisposition
from orchestrator.event_store import EventType
from orchestrator.landed_question import (
    BuiltOnStart,
    LandedAnswer,
    RecordedLanding,
    answer_landed_question,
)
from orchestrator.lock_table import Edge
from orchestrator.main_health_fix_owner import is_main_health_fix
from orchestrator.own_work_replay import (
    CarryEvidence,
    CarryEvidenceKind,
    CarryOutcome,
    OwnWorkReplay,
    ReplayOutcome,
    abort_own_work_replay,
    carry_resolved_tree_onto_main,
    continue_own_work_replay,
    read_carry_evidence,
    replay_own_work_onto_main,
)
from orchestrator.queued_work_launch import first_enqueued_at
from orchestrator.requeue_cause import RequeueCause
from orchestrator.stack_base_builder import (
    BaseOriginUnreadable,
    BaseRefusal,
    BaseRefusalReason,
    BaseTip,
    build_base,
    read_base_origin,
)

if TYPE_CHECKING:
    from escalation.queue import EscalationQueue

    from orchestrator.config import OrchestratorConfig
    from orchestrator.git_ops import GitOps
    from orchestrator.ref_ledger import GitRunner

logger = logging.getLogger(__name__)

__all__ = [
    'EdgeAnswer',
    'EdgeState',
    'HaltedLanePort',
    'HaltedLaneRequest',
    'HaltedLanes',
    'SETTLE_AGENT_ROLE',
    'SETTLE_BLOCK_REASON_PREFIX',
    'UNKNOWN_CATEGORY',
    'WAIT_CATEGORY',
    'Blocked',
    'NotStacked',
    'QueuedWorkSettle',
    'Requeued',
    'Returned',
    'SettleVerdict',
    'Settled',
    'SettleVerifyRed',
    'VerifyRed',
    'SettleEntry',
    'SettleEntryState',
    'answer_edges',
    'built_on_start',
    'classify_settle_entry',
    'close_settle_alarms',
    'halted_lane_port_for',
    'read_settle_entry',
    'recorded_landings',
    'wait_for_change_or_timeout',
]

#: merge_finalized states that put a task's work on main.
_LANDING_STATES = frozenset({'done', 'already_merged'})


class SettleLedger(Protocol):
    async def read(self, full_branch: str) -> StackBaseRead: ...

    async def edges_of(self, base: str) -> BaseEdgesRead: ...


class SettleRegister(Protocol):
    def state(self, attempt: AttemptId) -> AttemptState: ...

    def resubmitted_since(self, attempt: AttemptId, moment: int) -> bool: ...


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
    """Where a branch stands against the stack-base ledger: the one home of that decision (classify_settle_entry)."""

    #: No record, or an unreadable read for a task without the early-start mark: today's merge phase.
    NOT_STACKED = 'not_stacked'
    #: A record whose base names no edge (a train base, say), or whose edges
    #: an unmarked task cannot read: today's merge phase, but the branch is
    #: still built on its recorded base, so no whole-branch rebase.
    RECORDED_WITHOUT_EDGES = 'recorded_without_edges'
    #: A record whose base has edges: the settle applies.
    STACKED = 'stacked'
    #: The ledger could not be read for a task that carries the early-start mark.
    UNREADABLE = 'unreadable'


#: The states whose branch carries a stack-base record.
_RECORDED_STATES = frozenset({SettleEntryState.RECORDED_WITHOUT_EDGES, SettleEntryState.STACKED})


@dataclass(frozen=True)
class SettleEntry:
    """What the merge phase reads at its top: whether the settle applies, and to what."""

    state: SettleEntryState
    base: str | None = None
    edges: frozenset[BaseEdge] = frozenset()
    detail: str = ''

    def __post_init__(self) -> None:
        stacked = self.state is SettleEntryState.STACKED
        recorded = self.state in _RECORDED_STATES
        if stacked != bool(self.edges) or recorded != (self.base is not None):
            raise ValueError(f'a {self.state} settle entry cannot have base {self.base} and {len(self.edges)} edges')

    @property
    def applies(self) -> bool:
        """The settle runs: the base has edges, or a marked task's read failed (an unknown round)."""
        return self.state in (SettleEntryState.STACKED, SettleEntryState.UNREADABLE)

    @property
    def withholds_whole_branch_rebase(self) -> bool:
        """No whole-branch rebase: the branch is built on a recorded base, or a marked task's read failed."""
        return self.state is not SettleEntryState.NOT_STACKED


def classify_settle_entry(record: StackBaseRead, edges: BaseEdgesRead | None, *, marked: bool) -> SettleEntry:
    """The ledger is the source of truth; the early-start mark only tells an unreadable read apart (PRD 5.3).

    *edges* is the read of the recorded base's edges, None when *record*
    names no base.  An unreadable read settles, as an unknown round, only a
    task that carries the mark (*marked*): a git fault must never stall an
    ordinary task's merge, and a task with edges must never submit on a read
    that failed.
    """
    if record.state is StackRecordState.RECORDED and record.base is not None:
        if edges is None:
            raise ValueError(f'the edges of recorded base {record.base} were not read')
        if edges.state is StackRecordState.RECORDED:
            return SettleEntry(SettleEntryState.STACKED, record.base, edges.edges)
        if edges.state is StackRecordState.ABSENT:
            return SettleEntry(SettleEntryState.RECORDED_WITHOUT_EDGES, record.base)
        detail = f'the edges of base {record.base} are unreadable: {edges.detail}'
        if marked:
            return SettleEntry(SettleEntryState.UNREADABLE, detail=detail)
        return SettleEntry(SettleEntryState.RECORDED_WITHOUT_EDGES, record.base, detail=detail)
    if record.state is StackRecordState.ABSENT:
        return SettleEntry(SettleEntryState.NOT_STACKED)
    detail = f'the stack-base record is unreadable: {record.detail}'
    if marked:
        return SettleEntry(SettleEntryState.UNREADABLE, detail=detail)
    return SettleEntry(SettleEntryState.NOT_STACKED, detail=detail)


async def read_settle_entry(ledger: SettleLedger, full_branch: str, *, marked: bool) -> SettleEntry:
    """Read *full_branch*'s record, and its base's edges, and classify them (classify_settle_entry)."""
    record = await ledger.read(full_branch)
    edges = await ledger.edges_of(record.base) if record.state is StackRecordState.RECORDED and record.base else None
    entry = classify_settle_entry(record, edges, marked=marked)
    if entry.detail and not entry.applies:
        logger.warning(
            '%s: %s; the task carries no early-start mark, so its merge phase is today\'s',
            full_branch, entry.detail,
        )
    return entry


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
    """*edge*'s answer; *attempt* is the built-on attempt when the lock table names one, *tip* the branch's current tip for LIVE_RESUBMITTED.

    *landing* is the commit the edge task's recorded landing names, for a
    landed answer whose row names one: the carry needs it for an edge whose
    task landed rebased (task 14988).
    """

    edge: BaseEdge
    state: EdgeState
    attempt: AttemptId | None = None
    tip: str | None = None
    detail: str = ''
    landing: str | None = None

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


async def built_on_start(run: GitRunner, repo_root: Path, entry: SettleEntry) -> BuiltOnStart | BaseOriginUnreadable:
    """The start that built the branch on its recorded base, read from the base commit (``stack_base_builder.py::read_base_origin``)."""
    if entry.state is not SettleEntryState.STACKED or entry.base is None:
        raise ValueError(f'the start of a {entry.state} settle entry cannot be read: {entry.detail or "no detail"}')
    origin = await read_base_origin(run, repo_root, entry.base, merges=len(entry.edges))
    if isinstance(origin, BaseOriginUnreadable):
        return origin
    try:
        return BuiltOnStart(origin.main, origin.built_at)
    except ValueError as exc:
        return BaseOriginUnreadable(entry.base, str(exc))


def recorded_landings(rows: LandingRows, task_id: str) -> tuple[RecordedLanding, ...]:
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
        recorded = recorded_landings(landings, edge.task)
    except Exception as exc:
        return EdgeAnswer(edge, EdgeState.UNKNOWN, detail=f'the landings of task {edge.task} are unreadable: {exc}')
    verdict = await answer_landed_question(git_ops, tip=edge.tip, start=start, landings=recorded)
    landing = next((landed.commit for landed in recorded if landed.commit is not None), None)
    if verdict.answer is LandedAnswer.LANDED_AS_BUILT_ON:
        return EdgeAnswer(edge, EdgeState.LANDED_AS_BUILT_ON, landing=landing)
    if verdict.answer is LandedAnswer.LANDED_CHANGED:
        return EdgeAnswer(edge, EdgeState.LANDED_CHANGED, detail=verdict.detail, landing=landing)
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
    start: BuiltOnStart | BaseOriginUnreadable,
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
    re-stack).  An unreadable *start* answers every edge UNKNOWN, naming the
    base and why.

    Raises ValueError for an entry that is not STACKED: edges are asked only
    of a stacked entry, so an entry with no edges never reads as "nothing to
    wait for".
    """
    if entry.state is not SettleEntryState.STACKED:
        raise ValueError(f'the edges of a {entry.state} settle entry cannot be asked: {entry.detail or "no detail"}')
    edges = sorted(entry.edges, key=lambda edge: edge.task)
    if isinstance(start, BaseOriginUnreadable):
        return tuple(
            EdgeAnswer(edge, EdgeState.UNKNOWN, detail=f'the start of base {entry.base} is unreadable: {start.detail}')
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


class SettleAttempts(SettleRegister, Protocol):
    @property
    def moment(self) -> int: ...

    def current(self, task_id: str) -> AttemptId | None: ...

    def seal(self, attempt: AttemptId) -> None: ...

    def work(self, attempt: AttemptId) -> None: ...

    def wait_for_change(self, after: int) -> Awaitable[int]: ...


@runtime_checkable
class SettleScheduler(Protocol):
    """What the settle needs of the scheduler; ``Scheduler`` is one, a workflow's narrower test doubles are not."""

    @property
    def attempts(self) -> SettleAttempts: ...

    def built_on_of(self, task_id: str) -> tuple[Edge, ...]: ...

    def keep_edges(self, task_id: str, kept: Collection[AttemptId]) -> tuple[Edge, ...]: ...

    def note_uncounted_requeue(self, task_id: str) -> None: ...

    async def get_task(self, task_id: str, /) -> dict | None: ...


class SettleEvents(LandingRows, Protocol):
    def emit(self, event_type: EventType, *, task_id: str | None = ..., data: dict | None = ...) -> Any: ...


#: The merge-conflict agent at the settle: resolves a paused replay's conflicts in place and stages them, or declines.
MergerPort = Callable[[OwnWorkReplay], Awaitable[MergerDisposition]]

#: Waits for *change* at most *timeout* seconds; True when it came first.  It cancels *change* otherwise.
WaitPort = Callable[[Awaitable[int], float], Awaitable[bool]]


class HaltedLaneRequest(Protocol):
    """A merge request waiting undecided in a halted lane: what the alarm names.  ``merge_lane/types.py::MergeRequest`` is one."""

    @property
    def request_id(self) -> str: ...

    @property
    def lane(self) -> str: ...


class HaltedLanes(Protocol):
    """The merge lanes' halted-lane read; ``merge_lane/worker.py::SpeculativeMergeWorker`` is one."""

    def halted_lane_waiter(self, task_id: str) -> HaltedLaneRequest | None: ...


#: The undecided request of a task waiting in a halted lane's buffer, or None
#: (``orchestrator/src/orchestrator/merge_lane/intake_buffers.py::MergeIntake.halted_lane_waiter``).
HaltedLanePort = Callable[[str], HaltedLaneRequest | None]


def halted_lane_port_for(task: Mapping[str, Any], lanes: HaltedLanes | None) -> HaltedLanePort | None:
    """The lanes' read for a main-health fix only: a lane its heal halted is unhalted only when the fix lands (docs/main-health-fix-run-slot-reserve.md section 6)."""
    if lanes is None or not is_main_health_fix(task):
        return None
    return lanes.halted_lane_waiter


async def wait_for_change_or_timeout(change: Awaitable[int], timeout: float) -> bool:
    """The production wait port: the register's change notification, bounded by *timeout* seconds."""
    try:
        await asyncio.wait_for(change, timeout)
    except TimeoutError:
        return False
    return True


#: How an edge ended in early_start_settled: it landed, or it was cut.
_SETTLED_OUTCOME = {
    EdgeState.LANDED_AS_BUILT_ON: 'landed_as_built_on',
    EdgeState.LANDED_CHANGED: 'landed_changed',
    EdgeState.DROPPED_OUT: 'cut',
}

#: Who files and closes the settle's two alarms (non-gating L1s, PRD 5.6 step 2).
SETTLE_AGENT_ROLE = 'harness-queued-work-settle'
#: The wait past ``early_start.merge_entry_alert_secs``.
WAIT_CATEGORY = 'merge_request_stuck'
#: ``early_start.unknown_streak_alert`` unknown rounds in a row.
UNKNOWN_CATEGORY = 'landing_detector_git_error'


def _resolve_alarm(escalations: EscalationQueue, esc_id: str, resolution: str) -> bool:
    try:
        escalations.resolve(esc_id, resolution, resolved_by=SETTLE_AGENT_ROLE)
    except Exception:
        logger.warning('Could not close settle alarm %s', esc_id, exc_info=True)
        return False
    return True


def close_settle_alarms(escalations: EscalationQueue | None, task_id: str | None = None) -> list[str]:
    """Resolve every pending alarm the settle filed (for *task_id* when given); the start-up row of PRD 5.8 for the wait.

    A queue that fails is logged and never raises.
    """
    if escalations is None:
        return []
    try:
        pending = (
            escalations.get_by_task(task_id, status='pending', agent_role=SETTLE_AGENT_ROLE)
            if task_id is not None
            else [esc for esc in escalations.get_pending() if esc.agent_role == SETTLE_AGENT_ROLE]
        )
    except Exception:
        logger.warning('Could not read the settle alarms', exc_info=True)
        return []
    return [
        esc.id for esc in pending
        if _resolve_alarm(escalations, esc.id, f'Task {esc.task_id} is no longer waiting at merge entry: the orchestrator restarted.')
    ]


#: The prefix of every block reason the settle gives.
SETTLE_BLOCK_REASON_PREFIX = 'The settle at merge entry stopped'


@dataclass(frozen=True)
class Settled:
    """The task's own work is on main and its record is dropped: the merge phase runs from its top.

    *carried_from* is the tip a branch that merged main was carried from as
    one commit of its resolved tree (task 14699); None when its own commits
    were replayed.
    """

    edges: tuple[EdgeAnswer, ...]
    restacks: int
    waited_secs: float
    conflict_resolved: bool
    verify_rerun: bool
    carried_from: str | None = None

    def event_data(self) -> dict[str, Any]:
        return {
            'edges': [
                {'task_id': answer.edge.task, 'kind': answer.edge.kind.value, 'outcome': _SETTLED_OUTCOME[answer.state]}
                for answer in self.edges
            ],
            'restacks': self.restacks,
            'waited_secs': self.waited_secs,
            'conflict_resolved': self.conflict_resolved,
            'verify_rerun': self.verify_rerun,
            'own_work': 'carried' if self.carried_from else 'replayed',
            'carried_from': self.carried_from,
        }


@dataclass(frozen=True)
class VerifyRed:
    """The verify after the replay (or after a re-stack) is red: the task does not submit and goes back to its debug loop (PRD 5.6 step 5).

    *restacked_onto* is the new stack base a re-stack replayed the own commits onto (the ledger names it), None after the replay onto main.
    """

    restacked_onto: str | None

    @property
    def after_restack(self) -> bool:
        return self.restacked_onto is not None


class SettleVerifyRed(Exception):
    """The merge phase's way back to the debug loop on a :class:`VerifyRed` verdict (PRD 5.6 step 5).

    Raised only by the workflow's settle call site and caught by its merge
    tail, which re-enters the execute-verify-review loop and then the merge
    phase from its top; so the way back exists only for a task that settles.
    """

    def __init__(self, verdict: VerifyRed) -> None:
        stage = 'a re-stack' if verdict.after_restack else 'the replay onto main'
        super().__init__(f'the verify after {stage} at merge entry is red')
        self.verdict = verdict


@dataclass(frozen=True)
class Blocked:
    """The settle cannot go on: the task is blocked with an escalation naming *reason*."""

    reason: str


@dataclass(frozen=True)
class Requeued:
    """The task returns to pending with its work and record, as a requeue that does not count (its *cause*)."""

    cause: RequeueCause
    detail: str


@dataclass(frozen=True)
class Returned:
    """A dependency *edge* dropped out: the task returns to pending, a requeue that does not count, its work and record kept."""

    edge: BaseEdge


@dataclass(frozen=True)
class NotStacked:
    """The ledger, read again after an unreadable entry, names no edge: today's merge phase applies, as read_settle_entry decides at merge entry."""

    detail: str = ''


SettleVerdict = Settled | VerifyRed | Blocked | Requeued | Returned | NotStacked


#: The answers that let the task wait sealed: every edge live and in order.
_IN_ORDER = frozenset({EdgeState.LIVE_IN_ORDER})
#: The answers of an attempt that has not ended.
_LIVE = frozenset({EdgeState.LIVE_WORKING, EdgeState.LIVE_IN_ORDER, EdgeState.LIVE_RESUBMITTED})


def _dropped_dependency(answers: tuple[EdgeAnswer, ...]) -> EdgeAnswer | None:
    """A dependency edge that dropped out outranks every other answer."""
    return next(
        (
            answer for answer in answers
            if answer.state is EdgeState.DROPPED_OUT and answer.edge.kind is BaseEdgeKind.DEPENDENCY
        ),
        None,
    )


def _needs_restack(answers: tuple[EdgeAnswer, ...]) -> bool:
    """Nothing unknown or working, and a live edge was resubmitted on a new tip or a lock edge dropped out beside a live one."""
    states = {answer.state for answer in answers}
    if states & {EdgeState.UNKNOWN, EdgeState.LIVE_WORKING}:
        return False
    if EdgeState.LIVE_RESUBMITTED in states:
        return True
    return EdgeState.DROPPED_OUT in states and bool(states & _LIVE)
#: The answers that leave something to wait for.
_WAITING = frozenset({EdgeState.LIVE_WORKING, EdgeState.LIVE_IN_ORDER, EdgeState.LIVE_RESUBMITTED, EdgeState.UNKNOWN})


def _name_live_edge(answer: EdgeAnswer) -> str:
    """How the wait alarms name a live edge they wait on."""
    serial = answer.attempt.serial if answer.attempt is not None else 'unknown'
    return f'task {answer.edge.task} attempt {serial} ({answer.state.value})'


@dataclass
class _SettleRun:
    """What one run() of the settle carries, from its first ask to its verdict: one wait at merge entry.

    A settle can run more than once (the workflow's way back after a
    VerifyRed calls run() again on the same settle), and each run is its own
    wait: it leaves the pre-enqueue window at its first wait or verify
    (:meth:`QueuedWorkSettle._leave_window_once`), announces its wait, counts
    its unknown streak, and files and closes its alarms.
    """

    #: This run's wait, which the wait alarm reads.
    waited_secs: float = 0.0
    left_window: bool = False
    announced_waiting: bool = False
    unknown_streak: int = 0
    filed_unknown: bool = False
    filed_wait: bool = False
    #: A halted-lane read raised this run; later failures are not logged again.
    logged_lane_read_failure: bool = False
    alarm_ids: list[str] = field(default_factory=list)


class QueuedWorkSettle:
    """One settle of *task_id* at merge entry (PRD 5.6): ask, act, wait; then settle onto main."""

    def __init__(
        self,
        task_id: str,
        entry: SettleEntry,
        *,
        read_entry: Callable[[], Awaitable[SettleEntry]],
        worktree: Path,
        git_ops: GitOps,
        run: GitRunner,
        scheduler: SettleScheduler,
        events: SettleEvents,
        escalations: EscalationQueue | None,
        config: OrchestratorConfig,
        verify: Callable[[], Awaitable[bool]],
        merger: MergerPort,
        wait: WaitPort = wait_for_change_or_timeout,
        leave_pre_enqueue_window: Callable[[], Awaitable[None]],
        monotonic: Callable[[], float],
        wall_clock: Callable[[], float] = time.time,
        halted_lane_waiter: HaltedLanePort | None = None,
    ) -> None:
        self._task_id = task_id
        self._entry = entry
        self._read_entry = read_entry
        self._worktree = worktree
        self._git_ops = git_ops
        self._run = run
        self._scheduler = scheduler
        self._events = events
        self._escalations = escalations
        self._config = config
        self._verify = verify
        self._merger = merger
        self._wait = wait
        self._leave_pre_enqueue_window = leave_pre_enqueue_window
        self._monotonic = monotonic
        #: The settle's whole wait at merge entry, over every run; early_start_settled reports it.
        self._waited_secs = 0.0
        self._restacks = 0
        #: The final answers of edges a re-stack left out of the new base because they had landed or
        #: were cut; early_start_settled reports them beside the last round's answers.
        self._left_out_by_restacks: list[EdgeAnswer] = []
        #: The register moment the task was last built on its edges (a re-stack); None for its claim.
        self._built_at: int | None = None
        self._wall_clock = wall_clock
        #: A main-health fix's read of the merge requests waiting in a halted lane (halted_lane_port_for); None otherwise.
        self._halted_lane_waiter = halted_lane_waiter

    @property
    def _full_branch(self) -> str:
        return f'{self._git_ops.config.branch_prefix}{self._task_id}'

    @property
    def _ledger(self) -> StackBaseLedger:
        return StackBaseLedger(self._git_ops.project_root, self._run)

    @property
    def _register(self) -> SettleAttempts:
        return self._scheduler.attempts

    def _own_attempt(self) -> AttemptId:
        attempt = self._register.current(self._task_id)
        if attempt is None:
            raise RuntimeError(f'task {self._task_id} settles with no live attempt')
        return attempt

    async def _ask(self, built_at: int) -> tuple[EdgeAnswer, ...]:
        start = await built_on_start(self._run, self._git_ops.project_root, self._entry)
        return await answer_edges(
            self._entry,
            git_ops=self._git_ops,
            start=start,
            landings=self._events,
            register=self._register,
            built_on=self._scheduler.built_on_of(self._task_id),
            built_at=built_at,
        )

    async def run(self) -> SettleVerdict:
        """Settle the task; this run's alarms are closed however it ends, a cancelled slot included."""
        this_run = _SettleRun()
        try:
            return await self._settle(this_run)
        finally:
            self._close_alarms(this_run)

    async def _settle(self, this_run: _SettleRun) -> SettleVerdict:
        attempt = self._own_attempt()
        built_at = attempt.serial if self._built_at is None else self._built_at
        while True:
            moment = self._register.moment
            if self._entry.state is SettleEntryState.UNREADABLE:
                entry = await self._read_entry()
                if not entry.applies:
                    return NotStacked(entry.detail)
                if entry.state is SettleEntryState.UNREADABLE:
                    # An unknown round: nothing moves and nothing is asked.  No
                    # wait alarm either: it names the live attempts waited on,
                    # and none are known.
                    self._note_unknown(this_run, entry.detail)
                    self._register.work(attempt)
                    # The settle's own move is no news.
                    await self._wait_once(this_run, self._register.moment)
                    continue
                # STACKED: adopt it; its start is read from its base.
                self._entry = entry
            answers = await self._ask(built_at)
            dropped_dependency = _dropped_dependency(answers)
            if dropped_dependency is not None:
                return self._return(dropped_dependency)
            self._note_round(this_run, answers)
            if not any(answer.state in _WAITING for answer in answers):
                return await self._onto_main(this_run, attempt, answers)
            if _needs_restack(answers):
                restacked = await self._restack(this_run, attempt, answers)
                if isinstance(restacked, int):
                    built_at = restacked
                    continue
                if restacked is not None:
                    return restacked
                self._note_unknown(this_run, 'a git or ledger fault while the settle re-stacked')
                moment = self._register.moment
            else:
                quiet = self._register.moment == moment
                self._hold(this_run, attempt, answers)
                if quiet:
                    # Only the settle's own move changed the register since it asked: that is no news.
                    moment = self._register.moment
            # Synchronous with _hold: the alarm exists once early_start_waiting does.
            self._check_halted_lane_alarm(this_run, answers)
            await self._wait_once(this_run, moment)
            self._check_wait_alarm(this_run, answers)

    def _note_round(self, this_run: _SettleRun, answers: tuple[EdgeAnswer, ...]) -> None:
        unknown = next((answer for answer in answers if answer.state is EdgeState.UNKNOWN), None)
        if unknown is None:
            this_run.unknown_streak = 0
        else:
            self._note_unknown(this_run, f'task {unknown.edge.task}: {unknown.detail}')

    def _note_unknown(self, this_run: _SettleRun, detail: str) -> None:
        """One more unknown round; at ``early_start.unknown_streak_alert`` in a row (read live), one escalation per run."""
        this_run.unknown_streak += 1
        if this_run.unknown_streak < self._config.early_start.unknown_streak_alert or this_run.filed_unknown:
            return
        this_run.filed_unknown = True
        filed = self._file_alarm(
            UNKNOWN_CATEGORY,
            f'Task {self._task_id} has had {this_run.unknown_streak} unknown answers in a row at merge entry',
            f'The settle at merge entry could not tell where the work task {self._task_id} is built on '
            f'is, {this_run.unknown_streak} rounds in a row. Last: {detail}. It keeps asking every '
            f'early_start.settle_poll_secs and does not submit meanwhile.',
        )
        if filed is not None:
            this_run.alarm_ids.append(filed)

    def _check_wait_alarm(self, this_run: _SettleRun, answers: tuple[EdgeAnswer, ...]) -> None:
        """The wait alarm's time arm: this run's wait past ``early_start.merge_entry_alert_secs`` (read live), one escalation naming the live attempts waited on.

        Its other arm, :meth:`_check_halted_lane_alarm`, shares ``filed_wait``, so a run files one wait alarm.
        """
        if this_run.filed_wait or this_run.waited_secs < self._config.early_start.merge_entry_alert_secs:
            return
        this_run.filed_wait = True
        owners = [_name_live_edge(answer) for answer in answers if answer.state in _LIVE]
        filed = self._file_alarm(
            WAIT_CATEGORY,
            f'Task {self._task_id} has waited {this_run.waited_secs / 3600:.1f}h at merge entry',
            f'Task {self._task_id} has waited {this_run.waited_secs:.0f}s at merge entry on the work it is '
            f'built on: {"; ".join(owners) or "no live attempt"}. The wait holds its slot and files and '
            'stays; it ends when that work lands, is submitted again or drops out.',
        )
        if filed is not None:
            this_run.alarm_ids.append(filed)

    def _halted_lane_waiters(
        self, this_run: _SettleRun, answers: tuple[EdgeAnswer, ...],
    ) -> list[tuple[EdgeAnswer, HaltedLaneRequest]]:
        """Each live edge whose task has an undecided merge request in a halted lane.

        A read that raises counts as none, and is logged once per run: the
        time arm stays the backstop.
        """
        if self._halted_lane_waiter is None:
            return []
        waiters = []
        for answer in answers:
            if answer.state not in _LIVE:
                continue
            try:
                request = self._halted_lane_waiter(answer.edge.task)
            except Exception:
                if not this_run.logged_lane_read_failure:
                    this_run.logged_lane_read_failure = True
                    logger.warning(
                        'Task %s: could not read whether task %s waits in a halted merge lane '
                        '(logged once per wait at merge entry)',
                        self._task_id, answer.edge.task, exc_info=True,
                    )
                continue
            if request is not None:
                waiters.append((answer, request))
        return waiters

    def _check_halted_lane_alarm(self, this_run: _SettleRun, answers: tuple[EdgeAnswer, ...]) -> None:
        """The wait alarm's halted-lane arm: filed at once when a main-health fix waits on a request in a halted lane (task 14732)."""
        if this_run.filed_wait:
            return
        waiters = self._halted_lane_waiters(this_run, answers)
        if not waiters:
            return
        this_run.filed_wait = True
        named = [
            f'{_name_live_edge(answer)}, a {answer.edge.kind.value} edge: merge request {request.request_id} '
            f'in the halted {request.lane} lane'
            for answer, request in waiters
        ]
        filed = self._file_alarm(
            WAIT_CATEGORY,
            f'Main-health fix {self._task_id} waits at merge entry on a merge request in a halted merge lane',
            f'Main-health fix {self._task_id} waits at merge entry on work whose merge request waits undecided '
            f'in a halted merge lane: {"; ".join(named)}. If that lane was halted for this fix\'s heal, it is '
            'unhalted only when this fix lands, and the wait cannot end on its own; if it was halted for another '
            'reason, the wait lasts until that lane resumes and the request is decided. Cancel or requeue the '
            'named merge request: its attempt then drops '
            'out, and the fix cuts that lock edge and replays onto main (plans/start-on-queued-work-prd.md '
            '5.6 step 2), or returns to pending on a dependency edge. Nothing preempts the held lock of the '
            'task it waits on.',
        )
        if filed is not None:
            this_run.alarm_ids.append(filed)

    def _file_alarm(self, category: str, summary: str, detail: str) -> str | None:
        """File one non-gating L1 alarm; its escalation id, or None when nothing was filed."""
        if self._escalations is None:
            logger.warning('%s (no escalation queue): %s', summary, detail)
            return None
        try:
            esc = Escalation(
                id=self._escalations.make_id(self._task_id),
                task_id=self._task_id,
                agent_role=SETTLE_AGENT_ROLE,
                severity='blocking',
                category=category,
                summary=summary[:200],
                detail=detail,
                suggested_action='investigate_and_retry',
                level=1,
            )
            self._escalations.submit(esc)
        except Exception:
            logger.warning('Task %s: could not file the settle alarm %r', self._task_id, summary, exc_info=True)
            return None
        self._events.emit(EventType.escalation_created, task_id=self._task_id, data={
            'escalation_id': esc.id, 'category': category, 'severity': esc.severity, 'level': esc.level,
            'reason': f'queued-work-settle-{category}',
        })
        logger.warning('Filed L1 %s: %s', esc.id, summary)
        return esc.id

    def _close_alarms(self, this_run: _SettleRun) -> None:
        if self._escalations is None:
            return
        for esc_id in this_run.alarm_ids:
            _resolve_alarm(self._escalations, esc_id, f'The settle of task {self._task_id} at merge entry ended.')

    async def _restack(
        self, this_run: _SettleRun, attempt: AttemptId, answers: tuple[EdgeAnswer, ...],
    ) -> int | SettleVerdict | None:
        """PRD 5.6 step 2: build a fresh base from main and every live edge's current tip, replay the own commits onto it, verify.

        Answers the register moment the task is now built on its edges at, a
        verdict that ends the settle, or None for an unknown round (a git or
        ledger fault: nothing moved, ask again).
        """
        self._register.work(attempt)
        live = [answer for answer in answers if answer.state in _LIVE]
        now = self._wall_clock()
        tips = []
        for answer in live:
            tip = answer.tip or answer.edge.tip
            task = await self._scheduler.get_task(answer.edge.task)
            tips.append(BaseTip(BaseEdge(answer.edge.task, tip, answer.edge.kind), first_enqueued_at(answer.edge.task, task, now)))
        await self._git_ops.commit(self._worktree, f'WIP of task {self._task_id} before its settle re-stacks it')
        built = await build_base(self._run, self._git_ops.project_root, main=self._git_ops.config.main_branch, tips=tips)
        if isinstance(built, BaseRefusal):
            if built.reason is BaseRefusalReason.TIPS_DO_NOT_MERGE:
                return self._requeue(f'the tips {self._full_branch} is built on no longer merge together: {built.detail}')
            logger.warning('Task %s: the settle could not build a base (%s): %s', self._task_id, built.reason.value, built.detail)
            return None
        record = await self._ledger.read(self._full_branch)
        if record.state is not StackRecordState.RECORDED or record.base is None:
            logger.warning('Task %s: the settle could not read its stack-base record: %s', self._task_id, record.detail)
            return None
        result = await restack_own_delta(
            self._run, self._worktree, ledger=self._ledger, branch=self._full_branch,
            onto=built.commit, record=record, upstream=record.base,
        )
        if result.requeues:
            return self._requeue(result.failure_message())
        if result.blocks:
            return Blocked(f'{SETTLE_BLOCK_REASON_PREFIX}: {result.failure_message()}')
        self._restacks += 1
        self._left_out_by_restacks.extend(answer for answer in answers if answer.state in _SETTLED_OUTCOME)
        self._entry = SettleEntry(SettleEntryState.STACKED, built.commit, built.edges)
        self._scheduler.keep_edges(self._task_id, [answer.attempt for answer in live if answer.attempt is not None])
        built_at = self._built_at = self._register.moment
        if not await self._verify_outside_window(this_run):
            return VerifyRed(restacked_onto=built.commit)
        return built_at

    async def _abort(self, paused: OwnWorkReplay, why: str) -> Blocked:
        """Abort the paused replay, leaving the branch on its old tip and the record as it was, and block naming the conflict (PRD 5.6 step 3)."""
        aborted = await abort_own_work_replay(self._run, paused)
        reason = (
            f'{SETTLE_BLOCK_REASON_PREFIX}: the replay of {self._full_branch} onto main paused at a conflict in '
            f'{", ".join(paused.conflicted_paths) or "unlisted paths"} and was aborted: {why}'
        )
        if aborted.outcome is not ReplayOutcome.ABORTED:
            reason += f'; the abort ended {aborted.outcome.value}: {aborted.detail}'
        return Blocked(reason)

    def _return(self, answer: EdgeAnswer) -> Returned:
        """A dependency dropped out: back to pending with the branch and record untouched (PRD 5.6 step 2, row 23)."""
        edge = answer.edge
        self._events.emit(
            EventType.early_start_returned, task_id=self._task_id, data={'dependency': edge.task, 'tip': edge.tip},
        )
        self._scheduler.note_uncounted_requeue(self._task_id)
        logger.info('Task %s: its dependency %s dropped out; it returns to pending', self._task_id, edge.task)
        return Returned(edge)

    def _requeue(self, detail: str) -> Requeued:
        """The task returns to pending with its work and record, a requeue that does not count (noted toward the storm escape)."""
        self._scheduler.note_uncounted_requeue(self._task_id)
        logger.info('Task %s: the settle returns it to pending: %s', self._task_id, detail)
        return Requeued(RequeueCause.QUEUED_WORK_RESTACK_CONFLICT, detail)

    def _hold(self, this_run: _SettleRun, attempt: AttemptId, answers: tuple[EdgeAnswer, ...]) -> None:
        """Sealed only while every edge is live and in order (PRD 5.2); working otherwise."""
        if all(answer.state in _IN_ORDER for answer in answers):
            self._register.seal(attempt)
            self._announce_waiting(this_run, answers)
        else:
            self._register.work(attempt)

    def _announce_waiting(self, this_run: _SettleRun, answers: tuple[EdgeAnswer, ...]) -> None:
        """early_start_waiting, once per run: each run is one wait at merge entry."""
        if this_run.announced_waiting:
            return
        this_run.announced_waiting = True
        self._events.emit(EventType.early_start_waiting, task_id=self._task_id, data={
            'attempts': [
                {
                    'task_id': answer.edge.task,
                    'serial': answer.attempt.serial if answer.attempt is not None else None,
                    'kind': answer.edge.kind.value,
                    'tip': answer.edge.tip,
                }
                for answer in answers
            ],
        })

    async def _leave_window_once(self, this_run: _SettleRun) -> None:
        """Leave the pre-enqueue window at this run's first wait or verify (task 15057).

        Once per run: each merge entry (a later one after the way back
        included) wrote its stamps again.  The strand sweep's threshold
        excludes a wait and a task-role verify, so neither may run inside the
        window it times (OPERATIONS.md § 'A merge phase stranded before
        enqueue (`merge_phase_stranded`, task 4589)').  A run with neither
        stays inside it, so the sweep still times that quick path.
        """
        if not this_run.left_window:
            this_run.left_window = True
            await self._leave_pre_enqueue_window()

    async def _verify_outside_window(self, this_run: _SettleRun) -> bool:
        """The settle's verify, run outside the pre-enqueue window; the only caller of the verify port."""
        await self._leave_window_once(this_run)
        return await self._verify()

    async def _wait_once(self, this_run: _SettleRun, moment: int) -> None:
        """Until the register changes after *moment*, or ``early_start.settle_poll_secs`` (read live) pass, outside the pre-enqueue window."""
        await self._leave_window_once(this_run)
        began = self._monotonic()
        try:
            await self._wait(self._register.wait_for_change(moment), self._config.early_start.settle_poll_secs)
        finally:
            waited = self._monotonic() - began
            this_run.waited_secs += waited
            self._waited_secs += waited

    async def _onto_main(self, this_run: _SettleRun, attempt: AttemptId, answers: tuple[EdgeAnswer, ...]) -> SettleVerdict:
        """PRD 5.6 steps 3 and 4: commit what is uncommitted, move the own work onto main, verify once more unless nothing changed.

        A branch that merged main above its base is carried onto that main
        with its resolved tree; any other is replayed (task 14699).  A branch
        whose merge of main cannot be read is blocked, not replayed.
        """
        self._register.work(attempt)
        await self._git_ops.commit(self._worktree, f'WIP of task {self._task_id} before its settle onto main')
        evidence = await read_carry_evidence(
            self._run, self._worktree, ledger=self._ledger, branch=self._full_branch,
            main_ref=self._git_ops.config.main_branch,
            edge_landings={answer.edge.task: answer.landing for answer in answers if answer.landing is not None},
        )
        match evidence.kind:
            case CarryEvidenceKind.NO_MAIN_MERGE:
                return await self._replay_onto_main(this_run, answers)
            case CarryEvidenceKind.REJECTED:
                return Blocked(
                    f'{SETTLE_BLOCK_REASON_PREFIX}: {self._full_branch} merged main, and its resolved tree '
                    f'cannot be carried onto main: {evidence.detail}',
                )
            case CarryEvidenceKind.UNDETERMINED:
                return Blocked(
                    f'{SETTLE_BLOCK_REASON_PREFIX}: the own work of {self._full_branch} above its recorded '
                    f'base could not be read, so it was neither replayed nor carried onto main: '
                    f'{evidence.detail}',
                )
            case CarryEvidenceKind.CARRIABLE | CarryEvidenceKind.CARRIED:
                return await self._carry_onto_main(this_run, evidence, answers)

    async def _replay_onto_main(self, this_run: _SettleRun, answers: tuple[EdgeAnswer, ...]) -> SettleVerdict:
        """Replay the own commits onto main, handing each pause to the merger."""
        replay = await replay_own_work_onto_main(
            self._run, self._worktree, ledger=self._ledger, branch=self._full_branch,
            main_ref=self._git_ops.config.main_branch,
        )
        conflict_resolved = False
        merges = 0
        while replay.outcome is ReplayOutcome.PAUSED:
            if merges >= self._config.max_merge_retries:
                return await self._abort(replay, f'it paused more than max_merge_retries ({merges}) times')
            merges += 1
            disposition = await self._merger(replay)
            if not disposition.resolved:
                return await self._abort(replay, disposition.detail or disposition.reason)
            conflict_resolved = True
            replay = await continue_own_work_replay(self._run, replay, ledger=self._ledger)
        if replay.outcome is not ReplayOutcome.COMPLETED:
            return Blocked(
                f'{SETTLE_BLOCK_REASON_PREFIX}: the replay of {self._full_branch} onto main ended '
                f'{replay.outcome.value}: {replay.detail or ", ".join(replay.conflicted_paths)}',
            )
        return await self._settled(this_run, answers, conflict_resolved=conflict_resolved)

    async def _carry_onto_main(
        self, this_run: _SettleRun, evidence: CarryEvidence, answers: tuple[EdgeAnswer, ...],
    ) -> SettleVerdict:
        """Carry the resolved tree of a branch that merged main onto that main.

        Every edge of this round must have landed as built on, though the git
        evidence already holds every edge's work on that main: the landing rows
        and git are two sources, and either refuses alone (heuristic 10).
        """
        unlanded = [answer for answer in answers if answer.state is not EdgeState.LANDED_AS_BUILT_ON]
        if unlanded:
            return Blocked(
                f'{SETTLE_BLOCK_REASON_PREFIX}: {self._full_branch} merged main, and not every edge it is '
                f'built on landed as built on: '
                + ', '.join(f'task {answer.edge.task} {answer.state.value}' for answer in unlanded),
            )
        carry = await carry_resolved_tree_onto_main(
            self._run, evidence, ledger=self._ledger, main_ref=self._git_ops.config.main_branch,
        )
        if carry.outcome is not CarryOutcome.COMPLETED:
            return Blocked(
                f'{SETTLE_BLOCK_REASON_PREFIX}: the carry of {self._full_branch} onto main ended '
                f'{carry.outcome.value}: {carry.detail}',
            )
        carried_from = evidence.old_tip if evidence.kind is CarryEvidenceKind.CARRIABLE else evidence.carried_from
        return await self._settled(this_run, answers, conflict_resolved=False, carried_from=carried_from)

    async def _settled(
        self, this_run: _SettleRun, answers: tuple[EdgeAnswer, ...], *,
        conflict_resolved: bool, carried_from: str | None = None,
    ) -> SettleVerdict:
        """The own work is on main: keep no edge, record the settle, and verify unless nothing changed (PRD 5.6 step 4)."""
        self._scheduler.keep_edges(self._task_id, ())
        edges = (*self._left_out_by_restacks, *answers)
        verify_rerun = conflict_resolved or not all(answer.state is EdgeState.LANDED_AS_BUILT_ON for answer in edges)
        settled = Settled(
            edges=edges, restacks=self._restacks, waited_secs=self._waited_secs,
            conflict_resolved=conflict_resolved, verify_rerun=verify_rerun, carried_from=carried_from,
        )
        self._events.emit(EventType.early_start_settled, task_id=self._task_id, data=settled.event_data())
        if verify_rerun and not await self._verify_outside_window(this_run):
            return VerifyRed(restacked_onto=None)
        return settled
