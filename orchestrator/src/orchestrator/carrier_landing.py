"""Settles the task row of a merge-deferred task whose unawaited request landed, or was found landed.

A hand-carried task is parked merge-deferred, and its branch is submitted
through the ``merge_request`` MCP tool. No workflow awaits that request, so
nothing else marks the task done when it lands (task 13019). The merge lane
tells :class:`CarrierLandingCloser` about each such landing through its
``UnawaitedLandingSink`` port (``merge_lane/intake_buffers.py::_tell_unawaited_landing``),
and the closer writes the done the waiting workflow would have written.

The closer acts only on a task that is merge-deferred and that no workflow
holds (``Scheduler.is_actively_held``). That keeps it apart from three other
done-writers: a workflow, which owns its own outcome; a train's callbacks; and
``recovered_merge_owner.py::RecoveredMergeOwner``, which acts on in-progress and
pending rows. Once the closer marks a task done, the abandoned merge-deferred
sweep (``merge_deferred_recovery.py``) no longer lists it.
"""

from __future__ import annotations

import enum
import logging
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

from shared.task_statuses import TaskStatus

from orchestrator.delivered_checks import gate_mark_done_on_delivered_checks
from orchestrator.merge_lane import UnawaitedLanding
from orchestrator.merge_lane.landed_outbox import MergeProvenance
from orchestrator.merge_lane.landing_evidence import (
    branch_work_landed,
    file_unattributed_landing_escalation,
    found_on_main_note,
)
from orchestrator.recovered_merge_owner import ScheduleCoro
from orchestrator.scheduler import StaleEvidenceRejection

if TYPE_CHECKING:
    from escalation.queue import EscalationQueue

    from orchestrator.config import DeliveredChecksConfig
    from orchestrator.git_ops import GitOps

logger = logging.getLogger(__name__)

__all__ = ['AGENT_ROLE', 'GATE_SOURCE', 'CarrierLandingCloser', 'CarrierSettled', 'CarrierTasks']

AGENT_ROLE = 'harness-carrier-landing'
GATE_SOURCE = 'carrier-landing'


class CarrierSettled(enum.StrEnum):
    """What :meth:`CarrierLandingCloser.settle` did with one landing."""

    MARKED_DONE = 'marked_done'
    NOT_PARKED = 'not_parked'
    WORKFLOW_HELD = 'workflow_held'
    STATUS_UNREADABLE = 'status_unreadable'
    UNATTRIBUTED = 'unattributed'
    CHECKS_WITHHELD = 'checks_withheld'
    STALE_EVIDENCE = 'stale_evidence'
    WRITE_REFUSED = 'write_refused'
    """The done-write, or a read it needed, raised; the row is as it was."""


class CarrierTasks(Protocol):
    """What settling needs of the task store; the Scheduler is one."""

    async def get_status(self, task_id: str, /) -> str | None: ...
    async def get_task(self, task_id: str, /) -> dict | None: ...
    def is_actively_held(self, task_id: str, /) -> bool: ...
    async def mark_done(
        self, task_id: str, /, *, kind: str, sha: str, note: str | None = ...,
    ) -> None: ...


class StaleEvidenceRecorder(Protocol):
    """Where a stale-evidence refusal is recorded; ``provenance_conflict.py::ProvenanceConflictSink`` is one."""

    def record_from_rejection(self, exc: StaleEvidenceRejection, *, gate_source: str) -> object: ...


@dataclass(frozen=True)
class CarrierLandingCloser:
    """The harness's ``UnawaitedLandingSink``: marks a parked carrier done when its request lands.

    - ``LANDED``: the lane advanced main to ``merge_sha``, so the closer writes
      ``kind='merged'`` with that commit. It infers nothing, as a workflow's own
      merged write does not.
    - ``ALREADY_ON_MAIN``: the lane merged nothing, so the commit is inferred by
      patch-id (``landing_evidence.py::branch_work_landed``). An attributable
      landing passes the delivered-checks gate and is written
      ``kind='found_on_main'``. An unattributable one files a
      ``provenance_unattributed`` escalation, and the task stays parked.

    After a done-write the task's landed-outbox row is consumed. The
    delivered-checks gate is armed while *delivered_checks* is given,
    *project_root* is given and ``delivered_checks.enabled`` is true, the
    rule ``merge_lane/worker.py::reconcile_landed_row`` uses. Both
    ``enabled`` and ``check_timeout_secs`` are read at settle time from the
    live config sub-model, so a hot reload of either reaches a running closer.
    """

    tasks: CarrierTasks
    git_ops: GitOps
    escalations: EscalationQueue | None
    provenance_conflict_sink: StaleEvidenceRecorder | None
    schedule: ScheduleCoro
    consume_landed_row: Callable[[str], None] = MergeProvenance.consume
    project_root: str | Path | None = None
    delivered_checks: DeliveredChecksConfig | None = None

    def note_unawaited_landing(self, landing: UnawaitedLanding) -> None:
        """Schedule :meth:`settle` for *landing*. Called from a done-callback, so it never raises."""
        try:
            self.schedule(self.settle(landing), label=f'carrier-landing task {landing.task_id}')
        except Exception:
            logger.warning(
                'Task %s: could not schedule settling the landing of merge request %s',
                landing.task_id, landing.request_id, exc_info=True,
            )

    async def settle(self, landing: UnawaitedLanding) -> CarrierSettled:
        tid = landing.task_id
        try:
            settled = await self._settle(landing)
        except StaleEvidenceRejection as exc:
            self._record_stale(exc)
            settled = CarrierSettled.STALE_EVIDENCE
        except Exception:
            logger.warning(
                'Task %s: settling the %s landing of merge request %s raised; '
                'the task row is as it was', tid, landing.kind.value, landing.request_id,
                exc_info=True,
            )
            return CarrierSettled.WRITE_REFUSED
        if settled is CarrierSettled.MARKED_DONE:
            self._consume(tid)
        level = logging.INFO if settled in _QUIET else logging.WARNING
        logger.log(
            level, 'Task %s: %s landing of merge request %s settled: %s',
            tid, landing.kind.value, landing.request_id, settled.value,
        )
        return settled

    async def _settle(self, landing: UnawaitedLanding) -> CarrierSettled:
        tid = landing.task_id
        status = await self.tasks.get_status(tid)
        if status is None:
            return CarrierSettled.STATUS_UNREADABLE
        if status != TaskStatus.MERGE_DEFERRED:
            return CarrierSettled.NOT_PARKED
        if self.tasks.is_actively_held(tid):
            return CarrierSettled.WORKFLOW_HELD
        # merge_sha is set exactly when the kind is LANDED (UnawaitedLanding.__post_init__).
        if landing.merge_sha is None:
            return await self._found_on_main(landing)
        await self.tasks.mark_done(
            tid, kind='merged', sha=landing.merge_sha,
            note=f'carrier landing: merge request {landing.request_id} landed '
                 'with no workflow awaiting it',
        )
        return CarrierSettled.MARKED_DONE

    async def _found_on_main(self, landing: UnawaitedLanding) -> CarrierSettled:
        tid = landing.task_id
        task = await self.tasks.get_task(tid)
        metadata: dict[str, Any] = dict((task or {}).get('metadata') or {})
        verdict = await branch_work_landed(
            self.git_ops, tid, landing.branch,
            branch_tip_sha=await self.git_ops.resolve_branch_sha(landing.branch),
            metadata=metadata,
            pattern_template=self.git_ops.config.commit_citation_pattern,
        )
        if not verdict.accepted or verdict.evidence_sha is None:
            file_unattributed_landing_escalation(
                self.escalations, tid, landing.branch, verdict, agent_role=AGENT_ROLE,
            )
            return CarrierSettled.UNATTRIBUTED
        if await self._checks_withheld(tid, task, metadata):
            return CarrierSettled.CHECKS_WITHHELD
        await self.tasks.mark_done(
            tid, kind='found_on_main', sha=verdict.evidence_sha,
            note=found_on_main_note(
                f'carrier landing: merge request {landing.request_id} found the '
                'branch already on main', verdict,
            ),
        )
        return CarrierSettled.MARKED_DONE

    async def _checks_withheld(
        self, tid: str, task: dict | None, metadata: dict[str, Any],
    ) -> bool:
        """True when the armed delivered-checks gate withholds the found_on_main write.

        An unreadable task row withholds it too, while armed: its declared
        checks are unknown, and a hollow done is the failure the gate exists
        to stop.
        """
        checks = self.delivered_checks
        if checks is None or self.project_root is None or not checks.enabled:
            return False
        if task is None:
            return True
        block = await gate_mark_done_on_delivered_checks(
            tid, metadata,
            project_root=self.project_root,
            check_timeout_secs=checks.check_timeout_secs,
            enabled=checks.enabled,
            site=GATE_SOURCE,
            git_ops=self.git_ops,
            log=logger,
        )
        return block is not None

    def _record_stale(self, exc: StaleEvidenceRejection) -> None:
        if self.provenance_conflict_sink is None:
            return
        try:
            self.provenance_conflict_sink.record_from_rejection(exc, gate_source=GATE_SOURCE)
        except Exception:
            logger.warning(
                'Task %s: recording the stale-evidence refusal raised', exc.task_id,
                exc_info=True,
            )

    def _consume(self, tid: str) -> None:
        try:
            self.consume_landed_row(tid)
        except Exception:
            logger.warning(
                'Task %s is done, but consuming its landed-outbox row raised', tid,
                exc_info=True,
            )


_QUIET: frozenset[CarrierSettled] = frozenset({
    CarrierSettled.MARKED_DONE, CarrierSettled.NOT_PARKED, CarrierSettled.WORKFLOW_HELD,
})
