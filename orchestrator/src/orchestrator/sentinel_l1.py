"""A monitor-filed L1 keyed by a synthetic sentinel task id, one open per episode.

The shape a scheduler storm escape files (PRD INV-4), and any other monitor
that files under its own ``agent_role``: resolving and listing take the same
role, so one monitor never closes or claims another's L1.  ``has_open_l1`` keeps
one open L1 per sentinel, so a condition re-checked every tick never stacks
duplicates.  The filer that sees its condition clear resolves the L1 with
``resolve_sentinel_l1``.  A human may resolve it too; if the condition still
holds, the next check files a fresh one.  ``open_sentinel_l1s`` lists the
sentinels with an open L1, exactly those ``resolve_sentinel_l1`` would close,
so a filer whose memory a restart dropped can find what it left open.  Filing,
resolving and listing are all
best-effort: a missing queue (bare-Scheduler unit tests) is a warning on
filing, a no-op on resolving and an empty listing, and any queue failure is
logged and swallowed, so none can abort the tick that noticed the condition.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING

from escalation.models import Escalation, EvidenceEntry, TaskMetaGcFailureFacts, is_sentinel_subject

if TYPE_CHECKING:
    from escalation.queue import EscalationQueue

logger = logging.getLogger(__name__)

SENTINEL_L1_ROLE: str = 'orchestrator-scheduler'
_LEVEL = 1


@dataclass(frozen=True)
class SentinelL1:
    sentinel: str
    category: str
    summary: str
    detail: str
    suggested_action: str
    task_meta_gc_failure: TaskMetaGcFailureFacts | None = None
    agent_role: str = SENTINEL_L1_ROLE
    workflow_state: str | None = None
    evidence: tuple[EvidenceEntry, ...] = ()
    # The store task a restart or abandon ruled on the filed record acts on
    # (escalation/src/escalation/ruling_target.py::ruling_target).
    target_task_id: str | None = None

    def __post_init__(self) -> None:
        if self.target_task_id is not None and is_sentinel_subject(self.target_task_id):
            raise ValueError(
                f'SentinelL1 {self.sentinel!r}: target_task_id {self.target_task_id!r} is itself '
                'a sentinel, not a store task'
            )


def file_sentinel_l1(queue: EscalationQueue | None, l1: SentinelL1) -> None:
    """File *l1* at level 1 unless one is already open for its sentinel; never raises."""
    if queue is None:
        logger.warning('%s: %s — no escalation_queue is wired, not filing', l1.sentinel, l1.summary)
        return
    try:
        if queue.has_open_l1(l1.sentinel):
            return
        esc = Escalation(
            id=queue.make_id(l1.sentinel),
            task_id=l1.sentinel,
            agent_role=l1.agent_role,
            severity='blocking',
            category=l1.category,
            summary=l1.summary[:200],
            detail=l1.detail,
            suggested_action=l1.suggested_action,
            level=_LEVEL,
            task_meta_gc_failure=l1.task_meta_gc_failure,
            workflow_state=l1.workflow_state,
            evidence=list(l1.evidence),
            target_task_id=l1.target_task_id,
        )
        queue.submit(esc)
        logger.warning('Filed L1 %s escalation %s', l1.sentinel, esc.id)
    except Exception:
        logger.warning('Failed to file %s escalation', l1.sentinel, exc_info=True)


def resolve_sentinel_l1(
    queue: EscalationQueue | None,
    sentinel: str,
    resolution: str,
    *,
    agent_role: str = SENTINEL_L1_ROLE,
) -> None:
    """Resolve each open L1 *agent_role* filed under *sentinel*, its condition cleared; never raises."""
    if queue is None:
        return
    try:
        for esc in queue.get_by_task(sentinel, status='pending', level=_LEVEL, agent_role=agent_role):
            queue.resolve(esc.id, resolution, resolved_by=agent_role)
            logger.info('Auto-resolved L1 %s escalation %s', sentinel, esc.id)
    except Exception:
        logger.warning('Failed to resolve %s escalation', sentinel, exc_info=True)


def open_sentinel_l1s(queue: EscalationQueue | None, *, agent_role: str = SENTINEL_L1_ROLE) -> frozenset[str]:
    """The sentinel of each open L1 *agent_role* filed; empty without a queue, never raises."""
    if queue is None:
        return frozenset()
    try:
        return frozenset(
            esc.task_id for esc in queue.get_pending()
            if esc.level == _LEVEL and esc.agent_role == agent_role
        )
    except Exception:
        logger.warning('Failed to list open sentinel escalations', exc_info=True)
        return frozenset()
