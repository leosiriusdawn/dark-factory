"""A later start of a task with a ledger record (plans/start-on-queued-work-prd.md 5.8, "A later start").

A task that goes back to pending keeps its branch, its stack-base record and
its early-start mark: a restart, a refused or abandoned start, a requeue.  At
its next start, before the launch re-stacks it, it asks of each DEPENDENCY
edge its old record names where that work is:

- landed (either way), or its task's CURRENT attempt is sealed (after a
  restart, its recovered request): covered, the new base covers it;
- not landed and its task is done or cancelled: it will never land, so the
  task is re-cut fresh off main by an automatic ruling
  (``recut_ruling.py::built_on_dependency_ruling``);
- not landed and its task is unfinished and unsealed: the start waits (an
  uncounted requeue);
- unreadable: unknown (an uncounted requeue, until :class:`UnknownStreaks`
  counts one past ``early_start.requeue_streak_alert`` in a row).

LOCK edges are never asked: the claim rebuilds them from the keys held now.
An entry that is not stacked proceeds untouched (invariant 12).  The landed
question is T6's (``queued_work_settle.py``), so the settle and the later
start cannot disagree on whether work landed.  The harness asks this through
``harness.py::Harness._ask_later_start`` just before the re-cut ruling gate.

Ports are narrow protocols: this module never imports the harness, the
workflow or the scheduler.

INV-15 (a), restored: the edges a later start asks are restored from the
stack-base ledger (``branch_stack.py::StackBaseLedger.edges_of`` of the
branch's recorded base), and the first-enqueue time from
``metadata.retry_ledger.merge_first_enqueued_at``
(``queued_work_launch.py::first_enqueued_at``), which an executed re-cut
clears (``recut_ruling.py::first_enqueue_cleared``).  Rows 34 and 36 in
``orchestrator/tests/test_restart_start_on_queued_work.py`` restart through a
fresh scheduler.

INV-15 (c), dropped (plans/start-on-queued-work-prd.md 5.8): the row of
unknowns in a row (:class:`UnknownStreaks`, held by the scheduler,
``scheduler.py::Scheduler.observe_later_start``) is dropped at a restart.  The
row then starts again from zero, so a task gets up to
``early_start.requeue_streak_alert`` more uncounted unknowns before one
counts.  The row also starts from zero whenever the scheduler clears the
task's requeue history (``scheduler.py::Scheduler.clear_requeue_count``, e.g.
a human resolution of an exhausted cap), and once the task store reports the
task done or cancelled
(``scheduler.py::Scheduler._end_finished_tracked_state``), so a reopened task
starts from zero.  Owner: task 12591 (T7).
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Protocol

from shared.task_statuses import TaskStatus

from orchestrator.attempt_register import AttemptState, AttemptView
from orchestrator.branch_stack import BaseEdge, EdgeKind, StackBaseLedger
from orchestrator.landed_question import BuiltOnStart, LandedAnswer, answer_landed_question
from orchestrator.queued_work_settle import (
    LandingRows,
    SettleEntry,
    SettleEntryState,
    built_on_start,
    read_settle_entry,
    recorded_landings,
)
from orchestrator.requeue_cause import RequeueCause
from orchestrator.stack_base_builder import BaseOriginUnreadable

if TYPE_CHECKING:
    from orchestrator.git_ops import GitOps
    from orchestrator.ref_ledger import GitRunner

logger = logging.getLogger(__name__)

__all__ = [
    'DependencyAnswer',
    'LaterStartRequeue',
    'LaterStartVerdict',
    'Proceed',
    'Recut',
    'Requeue',
    'UnknownStreaks',
    'ask_later_start',
    'dependency_answer',
    'dependency_edges_to_ask',
    'later_start_verdict',
    'requeue_cause_of',
]


class DependencyAnswer(StrEnum):
    COVERED = 'covered'
    NEVER_LANDS = 'never_lands'
    WAITS = 'waits'
    UNKNOWN = 'unknown'


class LaterStartRequeue(StrEnum):
    UNKNOWN = 'unknown'
    DEPENDENCY_UNSEALED = 'dependency_unsealed'


_REQUEUE_CAUSES: Mapping[LaterStartRequeue, RequeueCause] = {
    LaterStartRequeue.UNKNOWN: RequeueCause.QUEUED_WORK_LATER_START_UNKNOWN,
    LaterStartRequeue.DEPENDENCY_UNSEALED: RequeueCause.QUEUED_WORK_LATER_START_WAITS,
}


def requeue_cause_of(reason: LaterStartRequeue, *, counted: bool = False) -> RequeueCause:
    """The requeue cause a later start's requeue carries: uncounted, unless *counted* (:class:`UnknownStreaks`)."""
    if counted:
        return RequeueCause.QUEUED_WORK_LATER_START_UNKNOWN_PERSISTS
    return _REQUEUE_CAUSES[reason]


@dataclass(frozen=True)
class Proceed:
    """Start: nothing the old record names stands in the way."""


@dataclass(frozen=True)
class Recut:
    """Re-cut the task fresh off main: *edge*'s work will never land."""

    edge: BaseEdge


@dataclass(frozen=True)
class Requeue:
    """Do not start now: back to pending, uncounted."""

    reason: LaterStartRequeue
    detail: str = ''


LaterStartVerdict = Proceed | Recut | Requeue


class UnknownStreaks:
    """Later starts that answered unknown in a row, per task: the bound the storm escape cannot give (PRD 5.4, 5.8).

    The storm escape ends at its task's next start, and the scheduler counts
    a start at dispatch (``scheduler.py::Scheduler._settle_queued_work_on_start``),
    before the slot asks the later-start question.  So a task whose question
    keeps answering unknown would open and close its escape, and the
    escape's escalation, at every claim, unbounded.  This row survives those
    starts.  Each later start's FINAL verdict is folded in once, through
    :meth:`observe`: a Proceed or a Recut gets past the question and ends
    the row; an unknown lengthens it; a start that waits on an unsealed
    dependency neither lengthens nor ends it.  Once the row is longer than
    *threshold* (``early_start.requeue_streak_alert``, passed per observe so
    a reload applies), the requeue counts against the requeue cap, whose
    exhaustion blocks the task with an escalation that holds.
    :meth:`forget` ends the row from outside a later start; :attr:`tasks`
    names the tasks with a row, so their holder can end those that finish.
    """

    def __init__(self) -> None:
        self._counts: dict[str, int] = {}

    def observe(self, task_id: str, verdict: LaterStartVerdict, threshold: int) -> bool:
        """Fold one later start's final *verdict* into *task_id*'s row; True when it is an unknown past *threshold* in a row, so its requeue counts."""
        if not isinstance(verdict, Requeue):
            self._counts.pop(task_id, None)
            return False
        if verdict.reason is not LaterStartRequeue.UNKNOWN:
            return False
        count = self._counts.get(task_id, 0) + 1
        self._counts[task_id] = count
        return count > threshold

    def forget(self, task_id: str) -> None:
        """End *task_id*'s row: its next unknown is the first in a row."""
        self._counts.pop(task_id, None)

    @property
    def tasks(self) -> frozenset[str]:
        """The tasks with a row: an unknown observed and not yet ended."""
        return frozenset(self._counts)


_FINISHED: frozenset[str] = frozenset({TaskStatus.DONE, TaskStatus.CANCELLED})


def dependency_answer(
    landed: LandedAnswer, attempt_state: AttemptState | None, status: str | None,
) -> DependencyAnswer:
    """One dependency edge's answer, from the landed question, its task's current attempt state and its status (None: unreadable)."""
    if landed in (LandedAnswer.LANDED_AS_BUILT_ON, LandedAnswer.LANDED_CHANGED):
        return DependencyAnswer.COVERED
    if landed is LandedAnswer.UNKNOWN:
        return DependencyAnswer.UNKNOWN
    if attempt_state is AttemptState.SEALED:
        return DependencyAnswer.COVERED
    if status is None:
        return DependencyAnswer.UNKNOWN
    if status in _FINISHED:
        return DependencyAnswer.NEVER_LANDS
    return DependencyAnswer.WAITS


def later_start_verdict(answers: Iterable[tuple[BaseEdge, DependencyAnswer]]) -> LaterStartVerdict:
    """Any edge that never lands re-cuts (the first by task id); else any unknown, then any waiting, requeues; else proceed."""
    ordered = sorted(answers, key=lambda pair: pair[0].task)
    never = [edge for edge, answer in ordered if answer is DependencyAnswer.NEVER_LANDS]
    if never:
        return Recut(never[0])
    for answer, reason in (
        (DependencyAnswer.UNKNOWN, LaterStartRequeue.UNKNOWN),
        (DependencyAnswer.WAITS, LaterStartRequeue.DEPENDENCY_UNSEALED),
    ):
        tasks = [edge.task for edge, given in ordered if given is answer]
        if tasks:
            return Requeue(reason, f'dependencies {", ".join(tasks)} answer {answer.value}')
    return Proceed()


def dependency_edges_to_ask(entry: SettleEntry) -> tuple[BaseEdge, ...] | Requeue:
    """The DEPENDENCY edges of a STACKED entry, by task id; an UNREADABLE entry answers Requeue(UNKNOWN); any other asks none."""
    if entry.state is SettleEntryState.UNREADABLE:
        return Requeue(LaterStartRequeue.UNKNOWN, entry.detail)
    if entry.state is not SettleEntryState.STACKED:
        return ()
    return tuple(sorted(
        (edge for edge in entry.edges if edge.kind is EdgeKind.DEPENDENCY), key=lambda edge: edge.task,
    ))


class LaterStartScheduler(Protocol):
    """What the later start reads of the scheduler; ``Scheduler`` is one."""

    @property
    def attempts(self) -> AttemptView: ...

    async def get_statuses(
        self, ids: list[str] | None = ...,
    ) -> tuple[dict[str, str], Exception | None]: ...


class LaterStartRows(LandingRows, Protocol):
    """The event-store rows the landed question reads: each edge task's landing."""


async def ask_later_start(
    task_id: str,
    *,
    git_ops: GitOps,
    run: GitRunner,
    scheduler: LaterStartScheduler,
    rows: LaterStartRows | None,
) -> LaterStartVerdict:
    """Ask PRD 5.8's later-start question of *task_id*'s branch. Never raises.

    The caller asks this only of a task carrying the early-start mark, which
    a launch writes once it has recorded a stack base (PRD 5.3).  The one
    gate is ``harness.py::Harness._ask_later_start``, so every other dispatch
    reads no git and starts exactly as before (invariant 12).  A marked task
    whose ledger cannot be read answers unknown, as the settle's entry does
    (``queued_work_settle.py::classify_settle_entry``).  With no *rows* every
    dependency edge answers unknown.
    """
    try:
        full_branch = f'{git_ops.config.branch_prefix}{task_id}'
        entry = await read_settle_entry(StackBaseLedger(git_ops.project_root, run), full_branch, marked=True)
    except Exception as exc:
        logger.warning('Task %s: reading its stack-base record at a later start raised', task_id, exc_info=True)
        return Requeue(LaterStartRequeue.UNKNOWN, f'the stack-base record of task {task_id} is unreadable: {exc!r}')
    edges = dependency_edges_to_ask(entry)
    if isinstance(edges, Requeue) or not edges:
        return edges if isinstance(edges, Requeue) else Proceed()
    statuses = await _statuses(scheduler, [edge.task for edge in edges])
    start = await _read_built_on_start(task_id, entry, git_ops=git_ops, run=run)
    answers = [
        (edge, await _answer(task_id, edge, start, git_ops=git_ops, scheduler=scheduler, rows=rows, statuses=statuses))
        for edge in edges
    ]
    return later_start_verdict(answers)


async def _read_built_on_start(
    task_id: str, entry: SettleEntry, *, git_ops: GitOps, run: GitRunner,
) -> BuiltOnStart | BaseOriginUnreadable:
    """The start that built *task_id* on its recorded base, read from the base
    commit; never raises.  *entry* is STACKED, so it names its base."""
    base = entry.base
    assert base is not None, f'a stacked entry names its base, got {entry!r}'
    try:
        return await built_on_start(run, git_ops.project_root, entry)
    except Exception as exc:
        logger.warning('Task %s: reading the start of base %s at a later start raised', task_id, base, exc_info=True)
        return BaseOriginUnreadable(base, repr(exc))


async def _statuses(scheduler: LaterStartScheduler, ids: Sequence[str]) -> Mapping[str, str]:
    """The edge tasks' statuses in one read; empty (every status unreadable) when the read fails."""
    try:
        statuses, error = await scheduler.get_statuses(list(ids))
    except Exception:
        logger.warning('Reading the statuses of dependencies %s at a later start raised', list(ids), exc_info=True)
        return {}
    if error is not None:
        logger.warning('Reading the statuses of dependencies %s at a later start failed: %r', list(ids), error)
        return {}
    return statuses


async def _answer(
    task_id: str,
    edge: BaseEdge,
    start: BuiltOnStart | BaseOriginUnreadable,
    *,
    git_ops: GitOps,
    scheduler: LaterStartScheduler,
    rows: LaterStartRows | None,
    statuses: Mapping[str, str],
) -> DependencyAnswer:
    if rows is None:
        logger.warning('Task %s: no event store, so dependency %s answers unknown at a later start', task_id, edge.task)
        return DependencyAnswer.UNKNOWN
    if isinstance(start, BaseOriginUnreadable):
        logger.warning(
            'Task %s: the start of base %s is unreadable (%s); dependency %s answers unknown',
            task_id, start.base, start.detail, edge.task,
        )
        return DependencyAnswer.UNKNOWN
    try:
        landings = recorded_landings(rows, edge.task)
        landed = await answer_landed_question(git_ops, tip=edge.tip, start=start, landings=landings)
    except Exception:
        logger.warning(
            'Task %s: asking whether dependency %s landed raised; it answers unknown', task_id, edge.task,
            exc_info=True,
        )
        return DependencyAnswer.UNKNOWN
    attempt = scheduler.attempts.current(edge.task)
    state = None if attempt is None else scheduler.attempts.state(attempt)
    answer = dependency_answer(landed.answer, state, statuses.get(edge.task))
    logger.info(
        'Task %s later start: dependency %s is %s (landed %s, attempt %s, status %s)',
        task_id, edge.task, answer.value, landed.answer.value, state, statuses.get(edge.task),
    )
    return answer
