"""Which producer requeued a task: the structured cause of a REQUEUED exit.

The value travels TerminalReport -> TaskReport -> Scheduler.record_requeue ->
RequeueRecord, and the requeue that trips the cap lands on the
retry_cap_exhausted escalation's ``retry_cap_trip`` facts. Consumers read the
cause from there instead of parsing the free-text requeue reason (INV-2).

``RequeueCause`` is a ``StrEnum``, so every member IS its string value and
serialises as plain JSON.
"""

from __future__ import annotations

from enum import StrEnum


class RequeueCause(StrEnum):
    """The producer that requeued the task."""

    WARM_LANE_POOL_EXHAUSTED = 'warm_lane_pool_exhausted'
    """Every warm lane was assigned when the task asked for one."""

    WARM_LANE_DISK_PRESSURE = 'warm_lane_disk_pressure'
    """The lane seed refused for disk pressure (also a bare WarmLaneRequeue)."""

    WARM_LANE_POOL_HARD_DOWN = 'warm_lane_pool_hard_down'
    """The warm-lane pool was unusable as a whole."""

    WARM_LANE_LOCK_CONTENTION = 'warm_lane_lock_contention'
    """Another live consumer held the lane lock, so the seed refused."""

    WARM_LANE_SOFT_PRESSURE = 'warm_lane_soft_pressure'
    """The soft disk floor deferred a fresh allocation."""

    WARM_LANE_LOCK_TIMEOUT = 'warm_lane_lock_timeout'
    """The seed lost the bounded lane-lock wait."""

    WARM_LANE_STEAL_FAILED = 'warm_lane_steal_failed'
    """The reclaim-on-exhaustion steal path found no usable lane."""

    WARM_LANE_RESEED_CONTAMINATED = 'warm_lane_reseed_contaminated'
    """A reseeded lane still carried a prior occupant's commits."""

    RESTACK_CONFLICT = 'restack_conflict'
    """Re-stacking onto the predecessor's new tip hit a conflict."""

    MODULE_LOCK_CONFLICT = 'module_lock_conflict'
    """Another task held a module lock the plan needs."""

    PROVIDER_SERVER_ERROR = 'provider_server_error'
    """An agent invocation failed with a provider server-side error.

    Includes a review round whose every reviewer failed with a provider 5xx.
    """

    REVIEWER_TRANSIENT = 'reviewer_transient'
    """A requeue-eligible review panel that was not all provider 5xx.

    Decided by orchestrator/src/orchestrator/reviewer_failure.py::triage_reviewer_errors.
    """

    ARCHITECT_BLOCKING_DEPENDENCY = 'architect_blocking_dependency'
    """The architect named an unfinished task this one must wait for."""

    REJOIN_STAMP_UNCONSUMED = 'rejoin_stamp_unconsumed'
    """The task store did not land the consume of a ``merge_rejoin`` stamp."""

    TASK_TEXT_AMENDED = 'task_text_amended'
    """At merge submission the live task text did not match the plan's fingerprint, or the plan had none, so the run went back to PLAN's revalidation."""

    TASK_TEXT_UNREADABLE = 'task_text_unreadable'
    """The merge-submission re-check could not read the live task text."""

    QUEUED_WORK_START_ABANDONED = 'queued_work_start_abandoned'
    """A start on queued work was abandoned before its first agent ran (plans/start-on-queued-work-prd.md 5.5)."""

    QUEUED_WORK_RETURNED = 'queued_work_returned'
    """A dependency the task was built on dropped out while it waited at merge entry (plans/start-on-queued-work-prd.md 5.6)."""

    QUEUED_WORK_RESTACK_CONFLICT = 'queued_work_restack_conflict'
    """The settle at merge entry could not re-stack the task: its own commits conflict with the new base, or the tips no longer merge (plans/start-on-queued-work-prd.md 5.6)."""

    QUEUED_WORK_LATER_START_UNKNOWN = 'queued_work_later_start_unknown'
    """A later start could not tell where a dependency its branch is built on stands (plans/start-on-queued-work-prd.md 5.8)."""

    QUEUED_WORK_LATER_START_WAITS = 'queued_work_later_start_waits'
    """A later start found a dependency its branch is built on neither landed nor sealed (plans/start-on-queued-work-prd.md 5.8)."""

    QUEUED_WORK_LATER_START_UNKNOWN_PERSISTS = 'queued_work_later_start_unknown_persists'
    """A later start answered unknown more than ``early_start.requeue_streak_alert`` times in a row; this one counts (queued_work_later_start.py::UnknownStreaks)."""

    REMOTE_ATTEMPT_UNRESOLVED = 'remote_attempt_unresolved'
    """An earlier attempt on another machine may still act on the task, so no agent was launched (plans/remote-agent-workers-prd.md §2)."""

    RIDER_CARRIES_UNSETTLED = 'rider_carries_unsettled'
    """At merge the task store had not confirmed a release, a stamp or the lookup of the riders the task carries (plans/followup-riders-prd.md 4.5)."""

    UNCLASSIFIED = 'unclassified'
    """A REQUEUED exit whose producer stamps no cause."""

    @property
    def counts_toward_no_progress(self) -> bool:
        """Whether this requeue feeds the zero-progress alert; a requeue that does not count (UNCOUNTED_REQUEUE_CAUSES) does not."""
        return self not in UNCOUNTED_REQUEUE_CAUSES


#: Requeues that do not count (plans/start-on-queued-work-prd.md section 1): the
#: task was not tried, or was sent back by the work it is built on. The same
#: holds while a remote attempt of the task is unresolved. They feed
#: neither the requeue cap nor the no-progress alert; Scheduler.note_uncounted_requeue
#: is their backstop. A re-stack conflict raised at a start (RESTACK_CONFLICT)
#: still feeds the alert; one raised by the settle has its own cause.
UNCOUNTED_REQUEUE_CAUSES: frozenset[RequeueCause] = frozenset({
    RequeueCause.QUEUED_WORK_START_ABANDONED,
    RequeueCause.QUEUED_WORK_RETURNED,
    RequeueCause.QUEUED_WORK_RESTACK_CONFLICT,
    RequeueCause.QUEUED_WORK_LATER_START_UNKNOWN,
    RequeueCause.QUEUED_WORK_LATER_START_WAITS,
    RequeueCause.REMOTE_ATTEMPT_UNRESOLVED,
})
