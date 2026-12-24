"""Whether, and on what attempts, a pending task may start on queued work: the decision and what it remembers.

``plans/start-on-queued-work-prd.md`` sections 5.3 to 5.5.  It holds three things:

- the decision itself, :func:`plan_built_on` and :func:`dependency_start_refusal`,
  pure functions of the frozen facts the scheduler gathers at its claim and its
  read step;
- the in-memory stores the scheduler owns and consults across passes:
  :class:`RememberedRefusals`; :class:`RequeueStreaks`, the storm escape's
  count; and :class:`StormEscapes`, the escape with its escalation;
- :func:`storm_escape_l1`, the escalation a storm escape files, and the
  sentinel it is filed under;
- :class:`RefusalStreakPause`, the feature's self-pause after faults in a
  row, with :func:`pause_l1` and :func:`pause_sentinel`.

Nothing here reads the lock table, the register or the task store: the
scheduler passes in what each call needs, and the escalation queue is reached
only through the callables a :class:`StormEscapes` is built with.

INV-15 (c), dropped (plans/start-on-queued-work-prd.md 5.8): the stores here,
:class:`RememberedRefusals`, :class:`RequeueStreaks`, :class:`StormEscapes`
and :class:`RefusalStreakPause`, and the scheduler's per-task last-refusal
map (``scheduler.py::Scheduler._queued_work_refusals``), are dropped at a
restart: the set is tried once more and a streak starts again.  Owners: task
12588 (T4) and task 12589 (T5).  An open storm-escape or pause escalation is
closed at start-up by ``resolve_orphaned`` (task 12881).  A task confirmed to
conflict with main alone is not among the dropped stores: it is restored from
its git-ref ledger by
``orchestrator/src/orchestrator/queued_work_main_conflicts.py::MainConflicts``
(task 14698), and reaches the claim as ``ClaimFacts.ordinary_only``.
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from shared.built_on_edge import EdgeKind
from shared.task_fields import train_id

from orchestrator.attempt_register import AttemptId, AttemptRegister, AttemptState
from orchestrator.delivered_checks import ChecksAtCommit
from orchestrator.lock_table import Edge
from orchestrator.sentinel_l1 import SentinelL1

__all__ = [
    'BuiltOnPlan',
    'ClaimFacts',
    'ORDINARY_ONLY_REASONS',
    'PlannedEdge',
    'QueuedWorkRefusal',
    'RefusalStreakPause',
    'RememberedRefusals',
    'RequeueStreaks',
    'SealedHolder',
    'StormEscapes',
    'UnfinishedDependency',
    'dependency_start_refusal',
    'pause_l1',
    'pause_sentinel',
    'plan_built_on',
    'storm_escape_l1',
    'storm_escape_sentinel',
    'storm_escape_task',
]


class QueuedWorkRefusal(StrEnum):
    """Why a pending task did not start on queued work."""

    DEPENDENCY_NOT_SEALED = 'dependency_not_sealed'
    DEPENDENCY_SCRIPT_CHECK = 'dependency_script_check'
    DEPENDENCY_CHECK_FAILED = 'dependency_check_failed'
    DEPENDENCY_CHECK_UNREAD = 'dependency_check_unread'
    NOT_CODE_TASK = 'not_code_task'
    HAS_MILESTONE = 'has_milestone'
    TRAIN_MEMBER = 'train_member'
    BUILT_ON_REQUESTER = 'built_on_requester'
    HOLDS_KEYS = 'holds_keys'
    OWN_ATTEMPT_SEALED = 'own_attempt_sealed'
    STORM_ESCAPE = 'storm_escape'
    MAIN_REPLAY_CONFLICT = 'main_replay_conflict'
    REMEMBERED_REFUSAL = 'remembered_refusal'
    EARLY_START_OFF = 'early_start_off'
    EARLY_START_PAUSED = 'early_start_paused'


#: The reasons a requester is offered only ordinary starts (PRD 5.4): its
#: uncounted requeues reached the storm threshold, or its own commits are
#: confirmed to conflict with main alone.
ORDINARY_ONLY_REASONS = frozenset({
    QueuedWorkRefusal.STORM_ESCAPE, QueuedWorkRefusal.MAIN_REPLAY_CONFLICT,
})


def _require_ordinary_only_reason(reason: QueuedWorkRefusal | None) -> None:
    if reason is not None and reason not in ORDINARY_ONLY_REASONS:
        raise ValueError(f'{reason} is not a reason to offer only ordinary starts')


@dataclass(frozen=True)
class PlannedEdge:
    built_on: AttemptId
    kind: EdgeKind


@dataclass(frozen=True)
class BuiltOnPlan:
    """The attempts a start is built on, ordered by attempt; an ordinary start is built on none."""

    edges: tuple[PlannedEdge, ...] = ()

    @property
    def ordinary(self) -> bool:
        return not self.edges

    @property
    def attempts(self) -> frozenset[AttemptId]:
        return frozenset(edge.built_on for edge in self.edges)

    def edges_from(self, attempt: AttemptId) -> tuple[Edge, ...]:
        return tuple(Edge(attempt, edge.built_on, edge.kind) for edge in self.edges)


@dataclass(frozen=True)
class SealedHolder:
    """A sealed holder of a requested key that refuses a start not built on it."""

    attempt: AttemptId
    leads_to_requester: bool


@dataclass(frozen=True)
class UnfinishedDependency:
    """An unfinished dependency of the requester, with its live attempt and that attempt's state, if any."""

    task_id: str
    attempt: AttemptId | None
    state: AttemptState | None
    leads_to_requester: bool


@dataclass(frozen=True)
class ClaimFacts:
    """What the scheduler knows about one pending task at its claim.  *ordinary_only*
    is why it is offered only ordinary starts, if it is (:data:`ORDINARY_ONLY_REASONS`)."""

    requester: str
    sealed_holders: tuple[SealedHolder, ...] = ()
    dependencies: tuple[UnfinishedDependency, ...] = ()
    holds_keys: bool = False
    train_member: bool = False
    ordinary_only: QueuedWorkRefusal | None = None
    requester_sealed: bool = False
    switch_on: bool = True
    paused: bool = False

    def __post_init__(self) -> None:
        _require_ordinary_only_reason(self.ordinary_only)
        named = [holder.attempt.task_id for holder in self.sealed_holders]
        named += [dependency.task_id for dependency in self.dependencies]
        if self.requester in named:
            raise ValueError(f'task {self.requester!r} cannot be built on its own attempt')


def plan_built_on(
    facts: ClaimFacts,
    *,
    remembered: Callable[[frozenset[AttemptId]], bool] = lambda _attempts: False,
) -> BuiltOnPlan | QueuedWorkRefusal:
    """What *facts.requester*'s start is built on, or why it may not start on queued work.

    A requester whose own live attempt the count reads as sealed may not
    start at all: its work is still queued, and the count would read its new
    attempt in another column than the one the plan was made in.  Each
    unfinished dependency must be sealed, and gets a DEPENDENCY edge; each
    other sealed holder gets a LOCK edge.  Nothing it is built on may lead
    back to it (invariant 14).  A start built on anything is refused while
    the switch reads off at the claim, ahead of any other reason, then while
    the feature is paused after faults in a row, and for a train member, a task already holding keys, a task offered
    only ordinary starts (its *ordinary_only* reason), and a set of attempts *remembered* as refused; an ordinary
    start never is.
    """
    if facts.requester_sealed:
        return QueuedWorkRefusal.OWN_ATTEMPT_SEALED
    if any(dependency.state is not AttemptState.SEALED for dependency in facts.dependencies):
        return QueuedWorkRefusal.DEPENDENCY_NOT_SEALED
    if any(holder.leads_to_requester for holder in facts.sealed_holders) or any(
        dependency.leads_to_requester for dependency in facts.dependencies
    ):
        return QueuedWorkRefusal.BUILT_ON_REQUESTER
    kinds = {holder.attempt: EdgeKind.LOCK for holder in facts.sealed_holders}
    kinds.update({
        dependency.attempt: EdgeKind.DEPENDENCY
        for dependency in facts.dependencies
        if dependency.attempt is not None
    })
    plan = BuiltOnPlan(tuple(PlannedEdge(attempt, kinds[attempt]) for attempt in sorted(kinds)))
    if plan.ordinary:
        return plan
    if not facts.switch_on:
        return QueuedWorkRefusal.EARLY_START_OFF
    if facts.paused:
        return QueuedWorkRefusal.EARLY_START_PAUSED
    if facts.train_member:
        return QueuedWorkRefusal.TRAIN_MEMBER
    if facts.holds_keys:
        return QueuedWorkRefusal.HOLDS_KEYS
    if facts.ordinary_only is not None:
        return facts.ordinary_only
    if remembered(plan.attempts):
        return QueuedWorkRefusal.REMEMBERED_REFUSAL
    return plan


def dependency_start_refusal(
    task: Mapping[str, Any],
    sealed_dependencies: Collection[str],
    tip_checks: Mapping[str, ChecksAtCommit],
    *,
    deterministic: bool,
    ordinary_only: QueuedWorkRefusal | None = None,
) -> QueuedWorkRefusal | None:
    """Why *task* may not start on its *sealed_dependencies*, or None when it may (PRD 5.3, 5.4).

    It must be a code task with no milestone outside any train, every
    sealed dependency's checks must read PASSED at its branch tip in
    *tip_checks*, and it must not be offered only ordinary starts: its
    *ordinary_only* reason, if any (:data:`ORDINARY_ONLY_REASONS`), is the
    refusal.  First match wins.
    """
    _require_ordinary_only_reason(ordinary_only)
    if deterministic:
        return QueuedWorkRefusal.NOT_CODE_TASK
    if (task.get('metadata') or {}).get('milestone'):
        return QueuedWorkRefusal.HAS_MILESTONE
    if train_id(task) is not None:
        return QueuedWorkRefusal.TRAIN_MEMBER
    verdicts = [tip_checks.get(dependency) for dependency in sealed_dependencies]
    if ChecksAtCommit.SCRIPT_KIND in verdicts:
        return QueuedWorkRefusal.DEPENDENCY_SCRIPT_CHECK
    if ChecksAtCommit.FAILED in verdicts:
        return QueuedWorkRefusal.DEPENDENCY_CHECK_FAILED
    if any(verdict is not ChecksAtCommit.PASSED for verdict in verdicts):
        return QueuedWorkRefusal.DEPENDENCY_CHECK_UNREAD
    return ordinary_only


@dataclass(frozen=True)
class _Remembered:
    reason: StrEnum
    moment: int
    retry_at: float | None


class RememberedRefusals:
    """Refused starts, each kept until one attempt it was built on changes state (PRD 5.5).

    Keyed by (task, set of attempts): a different set is a different start.
    A transient refusal also lapses at its ``retry_at``.  In memory only;
    dropped at a restart (PRD 5.8).
    """

    def __init__(self) -> None:
        self._entries: dict[tuple[str, frozenset[AttemptId]], _Remembered] = {}

    def __len__(self) -> int:
        return len(self._entries)

    def remember(
        self,
        task_id: str,
        attempts: frozenset[AttemptId],
        reason: StrEnum,
        *,
        moment: int,
        retry_at: float | None = None,
    ) -> None:
        self._entries[(task_id, attempts)] = _Remembered(reason, moment, retry_at)

    def refusal(
        self,
        task_id: str,
        attempts: frozenset[AttemptId],
        *,
        register: AttemptRegister,
        now: float,
    ) -> StrEnum | None:
        """The remembered reason while it still holds, else None; an entry that no longer holds is dropped."""
        key = (task_id, attempts)
        entry = self._entries.get(key)
        if entry is None:
            return None
        if _still_holds(entry, attempts, register=register, now=now):
            return entry.reason
        del self._entries[key]
        return None

    def forget(self, task_id: str) -> None:
        self._entries = {key: entry for key, entry in self._entries.items() if key[0] != task_id}


def _still_holds(
    entry: _Remembered, attempts: frozenset[AttemptId], *, register: AttemptRegister, now: float,
) -> bool:
    if entry.retry_at is not None and now >= entry.retry_at:
        return False
    return all(
        register.state(attempt) is AttemptState.SEALED
        and not register.resubmitted_since(attempt, entry.moment)
        for attempt in attempts
    )


class RequeueStreaks:
    """The storm escape (PRD 5.4): uncounted requeues in a row, and the tasks they escaped.

    A task whose streak reaches the threshold is escaped, offered only
    ordinary starts until it next starts.  A counted requeue breaks the row;
    a start does not, unless it ends an escape.  The threshold is passed per
    note, so a reload applies.  In memory only; dropped at a restart (PRD 5.8).
    """

    def __init__(self) -> None:
        self._counts: dict[str, int] = {}
        self._escaped: set[str] = set()

    def note(self, task_id: str, threshold: int) -> bool:
        """Count one uncounted requeue; True exactly when it escapes the task."""
        count = self._counts.get(task_id, 0) + 1
        self._counts[task_id] = count
        if task_id in self._escaped or count < threshold:
            return False
        self._escaped.add(task_id)
        return True

    def break_row(self, task_id: str) -> None:
        """A counted requeue: the row starts again, and an escape stays."""
        if task_id not in self._escaped:
            self._counts.pop(task_id, None)

    def started(self, task_id: str) -> bool:
        """The task started; True when that ended its escape, which also clears its count.

        A start while not escaped keeps the row, because an abandoned start is
        itself start-then-requeue (PRD 5.4, row 15).
        """
        if task_id not in self._escaped:
            return False
        self._escaped.discard(task_id)
        self._counts.pop(task_id, None)
        return True

    def escaped(self, task_id: str) -> bool:
        return task_id in self._escaped

    @property
    def escaped_tasks(self) -> frozenset[str]:
        return frozenset(self._escaped)

    def streak(self, task_id: str) -> int:
        """The uncounted requeues of *task_id* in its current row."""
        return self._counts.get(task_id, 0)

    def forget(self, task_id: str) -> bool:
        """Drop the task's row and escape; True exactly when it dropped an escape."""
        self._counts.pop(task_id, None)
        if task_id not in self._escaped:
            return False
        self._escaped.discard(task_id)
        return True


class StormEscapes:
    """The storm escape with its escalation: one is open exactly while its task is escaped (PRD 5.4).

    *escalate* files an escalation and *resolve* resolves the one under a
    sentinel; both are the scheduler's.  An escape ends at its task's next
    start, when the caller forgets the task, and at a restart, which drops
    every escape (PRD 5.8): :meth:`resolve_orphaned` closes what the
    previous process left open.
    """

    _STARTED = 'The task started, which ends its storm escape (plans/start-on-queued-work-prd.md 5.4).'
    _ORPHANED = (
        'A restart dropped the task\'s storm escape, which is kept in memory only '
        '(plans/start-on-queued-work-prd.md 5.8).'
    )

    def __init__(
        self,
        *,
        escalate: Callable[[SentinelL1], None],
        resolve: Callable[[str, str], None],
    ) -> None:
        self._streaks = RequeueStreaks()
        self._escalate = escalate
        self._resolve = resolve

    def note(self, task_id: str, threshold: int) -> None:
        """Count one uncounted requeue; escalate when it escapes the task."""
        if self._streaks.note(task_id, threshold):
            self._escalate(storm_escape_l1(task_id, self._streaks.streak(task_id)))

    def break_row(self, task_id: str) -> None:
        self._streaks.break_row(task_id)

    def started(self, task_id: str) -> None:
        if self._streaks.started(task_id):
            self._resolve(storm_escape_sentinel(task_id), self._STARTED)

    def forget(self, task_id: str, why: str) -> None:
        """Drop the task's row and escape, resolving the escape's escalation with *why*."""
        if self._streaks.forget(task_id):
            self._resolve(storm_escape_sentinel(task_id), why)

    def escaped(self, task_id: str) -> bool:
        return self._streaks.escaped(task_id)

    @property
    def escaped_tasks(self) -> frozenset[str]:
        return self._streaks.escaped_tasks

    def resolve_orphaned(self, open_sentinels: Iterable[str]) -> None:
        """Resolve each open storm-escape escalation among *open_sentinels* whose task is not escaped."""
        for sentinel in open_sentinels:
            task_id = storm_escape_task(sentinel)
            if task_id is not None and not self._streaks.escaped(task_id):
                self._resolve(sentinel, self._ORPHANED)


_STORM_ESCAPE_PREFIX = '__queued_work_requeue_storm__:'


def storm_escape_sentinel(task_id: str) -> str:
    """The sentinel of *task_id*'s storm-escape escalation: one per task."""
    return f'{_STORM_ESCAPE_PREFIX}{task_id}'


def storm_escape_task(sentinel: str) -> str | None:
    """The task whose storm-escape escalation *sentinel* names, or None for any other sentinel."""
    task_id = sentinel.removeprefix(_STORM_ESCAPE_PREFIX)
    return task_id if task_id and task_id != sentinel else None


def storm_escape_l1(task_id: str, streak: int) -> SentinelL1:
    """The escalation filed when *streak* uncounted requeues in a row escape *task_id* (PRD 5.4)."""
    return SentinelL1(
        sentinel=storm_escape_sentinel(task_id),
        target_task_id=task_id,
        category='risk_identified',
        summary=f'Task {task_id} went back to pending without a count {streak} times in a row',
        detail=(
            f'Task {task_id} is offered only ordinary starts, never a start on queued work, '
            'until it next starts.  This escalation is resolved when that escape ends: at '
            'that start, when its requeue history is cleared, when it is done or cancelled, '
            'or at a restart (plans/start-on-queued-work-prd.md 5.4).'
        ),
        suggested_action='find_why_its_starts_on_queued_work_keep_going_back_to_pending',
    )


class RefusalStreakPause:
    """The feature's self-pause: starts on queued work abandoned for a fault, in a row across tasks (PRD 5.4).

    The first time the row reaches its threshold, starts on queued work pause
    with one escalation and one event; ordinary starts go on.  A launched start
    restarts the row; an expected refusal does not move it.  The pause ends
    when a pass or a claim sees the switch off, and at a restart, which drops
    it (PRD 5.8): :meth:`resolve_orphaned` closes what the previous process
    left open.  *escalate*, *resolve* and *emit_paused* are the scheduler's.
    """

    _RESUMED = 'early_start.enabled was seen off, which ends the pause (plans/start-on-queued-work-prd.md 5.4).'
    _ORPHANED = (
        'A restart dropped the pause of starts on queued work, which is kept in memory only '
        '(plans/start-on-queued-work-prd.md 5.8).'
    )

    def __init__(
        self,
        *,
        escalate: Callable[[SentinelL1], None],
        resolve: Callable[[str, str], None],
        emit_paused: Callable[[int, int, tuple[str, ...]], None],
    ) -> None:
        self._escalate = escalate
        self._resolve = resolve
        self._emit_paused = emit_paused
        self._reasons: list[str] = []
        self._paused = False

    def fault(self, reason: StrEnum, threshold: int) -> None:
        """Count one start abandoned for a fault; pause at *threshold*, once."""
        self._reasons.append(reason.value)
        if self._paused or len(self._reasons) < threshold:
            return
        self._paused = True
        reasons = tuple(self._reasons)
        self._emit_paused(len(reasons), threshold, reasons)
        self._escalate(pause_l1(len(reasons), reasons))

    def launched(self) -> None:
        self._reasons.clear()

    def observe_switch(self, enabled: bool) -> None:
        """See ``early_start.enabled``: seeing it off restarts the row and ends the pause, resolving its escalation."""
        if enabled:
            return
        self._reasons.clear()
        if self._paused:
            self._paused = False
            self._resolve(pause_sentinel(), self._RESUMED)

    @property
    def paused(self) -> bool:
        """Whether starts on queued work are paused."""
        return self._paused

    def resolve_orphaned(self, open_sentinels: Iterable[str]) -> None:
        """Resolve the open pause escalation among *open_sentinels* while this process is not paused."""
        if pause_sentinel() in open_sentinels and not self._paused:
            self._resolve(pause_sentinel(), self._ORPHANED)


_PAUSE_SENTINEL = '__queued_work_paused__'


def pause_sentinel() -> str:
    """The sentinel of the self-pause's escalation: one per project."""
    return _PAUSE_SENTINEL


def pause_l1(streak: int, reasons: tuple[str, ...]) -> SentinelL1:
    """The escalation filed when *streak* starts on queued work in a row were abandoned for a fault (PRD 5.4)."""
    return SentinelL1(
        sentinel=pause_sentinel(),
        category='infra_issue',
        summary=f'Starts on queued work paused after {streak} abandoned for a fault in a row',
        detail=(
            f'The last {streak} starts on queued work were abandoned for a fault: '
            f'{", ".join(reasons)}.  Every task is now offered only ordinary starts.  '
            'To resume, switch early_start.enabled off for at least one scheduler pass, '
            'then on again, or restart the orchestrator '
            '(plans/start-on-queued-work-prd.md 5.4).'
        ),
        suggested_action='find_the_fault_then_switch_early_start_off_for_a_pass_and_on_again',
    )
