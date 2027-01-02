"""Settles the task row of a merge-deferred task whose unawaited request landed, or was found landed.

A hand-carried task is parked merge-deferred, and its branch is submitted
through the ``merge_request`` MCP tool. No workflow awaits that request, so
nothing else marks the task done when it lands (task 13019). The merge lane
tells :class:`CarrierLandingCloser` about each such landing through its
``UnawaitedLandingSink`` port (``merge_lane/intake_buffers.py::_tell_unawaited_landing``),
and the closer writes the done the waiting workflow would have written.

Each landing is kept in a durable journal
(``unsettled_landings.py::UnsettledLandings``) until it settles. A landing
whose task row could not be read, whose evidence git could not give or whose
done-write was refused stays there, and is settled again every
:data:`RETRY_INTERVAL_SECS` and at the next process's start (task 15904).

The closer closes only a task that is merge-deferred and that no workflow
holds (``Scheduler.is_workflow_held``). That keeps it apart from three other
done-writers: a workflow, which owns its own outcome; a train's callbacks; and
``recovered_merge_owner.py::RecoveredMergeOwner``, which marks only in-progress
and pending rows done. The file hold a merge submitted for the carrier takes
(task 10214) is no workflow, so it does not stop the close; that owner ends
the hold. Once the closer marks a task done, the abandoned merge-deferred
sweep (``merge_deferred_recovery.py``) no longer lists it.

A task already done by a landing that is still journaled is a close that
stopped partway, such as a done-write that was applied but never answered. The
closer repeats that write to finish it.
"""

from __future__ import annotations

import asyncio
import enum
import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

from escalation.models import Escalation
from shared.task_read import TaskAbsent, TaskRead, TaskReadFailed
from shared.task_statuses import TaskStatus
from shared.task_submit import looks_like_task_id

from orchestrator.delivered_checks import gate_mark_done_on_delivered_checks
from orchestrator.merge_deferred_recovery import MERGE_DEFERRED_ABANDONED_CATEGORY
from orchestrator.merge_lane import UnawaitedLanding, UnawaitedLandingKind
from orchestrator.merge_lane.landed_outbox import MergeProvenance
from orchestrator.merge_lane.landing_evidence import (
    LandingReason,
    LandingVerdict,
    branch_work_landed,
    found_on_main_note,
)
from orchestrator.recovered_merge_owner import ScheduleCoro
from orchestrator.scheduler import StaleEvidenceRejection
from orchestrator.unsettled_landings import UnsettledLanding, UnsettledLandings

if TYPE_CHECKING:
    from escalation.queue import EscalationQueue

    from orchestrator.config import DeliveredChecksConfig, RecoveryEmissionConfig
    from orchestrator.git_ops import GitOps

logger = logging.getLogger(__name__)

__all__ = [
    'AGENT_ROLE', 'ALARM_AFTER', 'GATE_SOURCE', 'RETRIED_REASONS', 'RETRY_INTERVAL_SECS',
    'UNATTRIBUTED_CATEGORY', 'UNCLOSED_REASONS',
    'CarrierLandingCloser', 'CarrierSettled', 'CarrierTasks',
]

AGENT_ROLE = 'harness-carrier-landing'
GATE_SOURCE = 'carrier-landing'
UNATTRIBUTED_CATEGORY = 'provenance_unattributed'

#: How often a journaled landing is settled again. At most ten tries an hour: each
#: try git cannot answer counts towards recovery_emission.landing_git_error_rate_per_hour
#: (default 10), so one landing whose branch is gone never raises the detector-storm L1 alone.
RETRY_INTERVAL_SECS: float = 450.0

#: How long a landing may stay unsettled before one info L1 says so.
ALARM_AFTER = timedelta(minutes=30)


class CarrierSettled(enum.StrEnum):
    """What :meth:`CarrierLandingCloser.settle` did with one landing."""

    MARKED_DONE = 'marked_done'
    NOT_PARKED = 'not_parked'
    """No merge-deferred task to settle: the row has another status, or the request's ``task_id`` names no task.

    A row done by this landing while it was still journaled is MARKED_DONE instead
    (:meth:`CarrierLandingCloser._finish_done`).
    """
    WORKFLOW_HELD = 'workflow_held'
    STATUS_UNREADABLE = 'status_unreadable'
    UNATTRIBUTED = 'unattributed'
    """The branch's work is on main by patch-id, but nothing attributes it to the task (``no_attribution``)."""
    EVIDENCE_UNREADABLE = 'evidence_unreadable'
    """git could not answer the landing-evidence question (``git_error``); this says nothing about the task."""
    LANDING_REFUTED = 'landing_refuted'
    """The lane answered already_merged, but the patch-id detector found none of the branch's work on main."""
    CHECKS_WITHHELD = 'checks_withheld'
    STALE_EVIDENCE = 'stale_evidence'
    WRITE_REFUSED = 'write_refused'
    """The done-write, or a read it needed, raised. The store may still have applied the write."""


class CarrierTasks(Protocol):
    """What settling needs of the task store; the Scheduler is one."""

    async def read_task(self, task_id: str, /) -> TaskRead: ...
    def is_workflow_held(self, task_id: str, /) -> bool: ...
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

    After a done-write the task's landed-outbox row is consumed. An outcome in
    :data:`RETRIED_REASONS` keeps the landing in *unsettled* for the next
    :meth:`retry_unsettled` pass, and once it has been there for
    :data:`ALARM_AFTER` files one ``info`` L1, which the closer resolves when
    the landing settles. Every other outcome is final and removes the landing.
    A final outcome in :data:`UNCLOSED_REASONS` files one ``info`` L1, so a
    landed carrier the closer left ``merge-deferred`` is not silent. An info
    record never pins, so the abandoned-member sweep can still recover an
    unheld carrier. One landing is settled at a time, so a fresh note and a
    retry pass never both write the same done.

    The delivered-checks gate is armed while *delivered_checks* is given,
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
    unsettled: UnsettledLandings
    consume_landed_row: Callable[[str], None] = MergeProvenance.consume
    project_root: str | Path | None = None
    delivered_checks: DeliveredChecksConfig | None = None
    recovery_emission: RecoveryEmissionConfig | None = None
    """The live sub-model whose git_error storm thresholds the landing detector reads."""
    _settling: asyncio.Lock = field(default_factory=asyncio.Lock, init=False, repr=False, compare=False)

    def note_unawaited_landing(self, landing: UnawaitedLanding) -> None:
        """Journal *landing* and schedule :meth:`settle` for it. Called from a done-callback, so it never raises."""
        settling = self.settle(landing)
        try:
            self.unsettled.note(landing)
            self.schedule(settling, label=f'carrier-landing task {landing.task_id}')
        except Exception:
            settling.close()
            logger.warning(
                'Task %s: could not schedule settling the landing of merge request %s; '
                'a later pass retries it', landing.task_id, landing.request_id, exc_info=True,
            )

    def resume_unsettled(self) -> None:
        """Schedule one :meth:`retry_unsettled` pass when an earlier process left a landing unsettled."""
        if self.unsettled.all():
            self.schedule(self.retry_unsettled(), label='carrier-landing resume')

    async def retry_unsettled(self) -> None:
        """Settle every journaled landing once more."""
        for entry in self.unsettled.all():
            await self.settle(entry.landing)

    async def settle(self, landing: UnawaitedLanding) -> CarrierSettled:
        async with self._settling:
            # Not held: new, or settled by another pass since the caller listed it.
            unfinished = self.unsettled.holds(landing)
            entry = self.unsettled.note(landing)
            settled = await self._attempt(landing, unfinished=unfinished)
            self._dispose(entry, settled)
        level = logging.INFO if settled in _QUIET else logging.WARNING
        logger.log(
            level, 'Task %s: %s landing of merge request %s settled: %s',
            landing.task_id, landing.kind.value, landing.request_id, settled.value,
        )
        return settled

    async def _attempt(self, landing: UnawaitedLanding, *, unfinished: bool) -> CarrierSettled:
        try:
            return await self._settle(landing, unfinished=unfinished)
        except StaleEvidenceRejection as exc:
            self._record_stale(exc)
            return CarrierSettled.STALE_EVIDENCE
        except Exception:
            logger.warning(
                'Task %s: settling the %s landing of merge request %s raised; '
                'a later pass retries it', landing.task_id, landing.kind.value,
                landing.request_id, exc_info=True,
            )
            return CarrierSettled.WRITE_REFUSED

    def _dispose(self, entry: UnsettledLanding, settled: CarrierSettled) -> None:
        """Act on one attempt's outcome. A final one leaves the journal last, so a crash before that repeats it."""
        if settled in RETRIED_REASONS:
            self._file_if_overdue(entry, settled)
            return
        landing = entry.landing
        # Before any record of the final outcome: _file skips a category already open.
        self._close_overdue_record(entry, settled)
        if settled is CarrierSettled.MARKED_DONE:
            self._consume(landing.task_id)
        elif settled in UNCLOSED_REASONS:
            self._file_unclosed(landing, settled)
        self.unsettled.settled(landing)

    async def _settle(self, landing: UnawaitedLanding, *, unfinished: bool) -> CarrierSettled:
        tid = landing.task_id
        if not looks_like_task_id(tid):
            return CarrierSettled.NOT_PARKED
        read = await self.tasks.read_task(tid)
        if isinstance(read, TaskAbsent):
            return CarrierSettled.NOT_PARKED
        if isinstance(read, TaskReadFailed):
            logger.warning('Task %s: could not be read: %s', tid, read.reason)
            return CarrierSettled.STATUS_UNREADABLE
        status = read.task.get('status')
        if not isinstance(status, str):
            logger.warning('Task %s: its row carries no status (%r)', tid, status)
            return CarrierSettled.STATUS_UNREADABLE
        if status not in (TaskStatus.MERGE_DEFERRED, TaskStatus.DONE):
            return CarrierSettled.NOT_PARKED
        if self.tasks.is_workflow_held(tid):
            return CarrierSettled.WORKFLOW_HELD
        if status == TaskStatus.DONE:
            return await self._finish_done(landing, read.task) if unfinished else CarrierSettled.NOT_PARKED
        if landing.kind is UnawaitedLandingKind.ALREADY_ON_MAIN:
            return await self._found_on_main(landing, read.task)
        assert landing.merge_sha is not None
        await self.tasks.mark_done(
            tid, kind='merged', sha=landing.merge_sha,
            note=f'carrier landing: merge request {landing.request_id} landed '
                 'with no workflow awaiting it',
        )
        return CarrierSettled.MARKED_DONE

    async def _finish_done(
        self, landing: UnawaitedLanding, task: Mapping[str, Any],
    ) -> CarrierSettled:
        """Repeat the done *landing* already has, when the row carries one.

        A done-write the store applied but never answered raises before
        ``Scheduler.mark_done`` resets the landing-scoped metadata, and a process
        can stop before the landed row is consumed. The store takes a repeat of
        the row's own provenance as a repair, so the repeat finishes both.
        """
        provenance = (task.get('metadata') or {}).get('done_provenance')
        if not isinstance(provenance, Mapping) or not _is_done_of(landing, provenance):
            return CarrierSettled.NOT_PARKED
        await self.tasks.mark_done(
            landing.task_id, kind=provenance['kind'], sha=provenance['commit'],
            note=provenance.get('note'),
        )
        return CarrierSettled.MARKED_DONE

    async def _found_on_main(
        self, landing: UnawaitedLanding, task: Mapping[str, Any],
    ) -> CarrierSettled:
        tid = landing.task_id
        metadata: dict[str, Any] = dict(task.get('metadata') or {})
        verdict = await branch_work_landed(
            self.git_ops, tid, landing.branch,
            branch_tip_sha=await self.git_ops.resolve_branch_sha(landing.branch),
            metadata=metadata,
            pattern_template=self.git_ops.config.commit_citation_pattern,
            escalation_queue=self.escalations,
            recovery_emission=self.recovery_emission,
        )
        if not verdict.accepted or verdict.evidence_sha is None:
            return self._rejected(landing, verdict)
        if await self._checks_withheld(tid, metadata):
            return CarrierSettled.CHECKS_WITHHELD
        await self.tasks.mark_done(
            tid, kind='found_on_main', sha=verdict.evidence_sha,
            note=found_on_main_note(
                f'carrier landing: merge request {landing.request_id} found the '
                'branch already on main', verdict,
            ),
        )
        return CarrierSettled.MARKED_DONE

    async def _checks_withheld(self, tid: str, metadata: dict[str, Any]) -> bool:
        """True when the armed delivered-checks gate withholds the found_on_main write."""
        checks = self.delivered_checks
        if checks is None or self.project_root is None or not checks.enabled:
            return False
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

    def _rejected(self, landing: UnawaitedLanding, verdict: LandingVerdict) -> CarrierSettled:
        """What a rejected landing-evidence *verdict* settles as; only ``no_attribution`` files a provenance record."""
        if verdict.reason == LandingReason.git_error:
            return CarrierSettled.EVIDENCE_UNREADABLE
        if verdict.reason != LandingReason.no_attribution:
            return CarrierSettled.LANDING_REFUTED
        self._file(
            landing.task_id,
            category=UNATTRIBUTED_CATEGORY,
            severity='blocking',
            suggested_action='investigate_unattributed_landing_evidence',
            summary=(
                f'Task {landing.task_id}: carrier merge request {landing.request_id} found '
                f'branch {landing.branch!r} on main, but nothing attributes it (no_attribution)'
            ),
            detail=(
                f'The merge lane answered merge request {landing.request_id} already_merged. '
                f'landing_evidence.py::branch_work_landed then found the work of branch '
                f'{landing.branch!r} on main by patch-id, but no commit there cites task '
                f'{landing.task_id}, so its found_on_main commit cannot be attributed.\n\n'
                f'reason: {verdict.reason}\nprobe: {verdict.probe}\n\n{_HELD_DISPOSITION}'
            ),
            citation_sha=verdict.probe.get('citation'),
        )
        return CarrierSettled.UNATTRIBUTED

    def _file_unclosed(self, landing: UnawaitedLanding, settled: CarrierSettled) -> None:
        """File the info L1 that says a landed carrier was left as it was."""
        tid, reached = landing.task_id, _reached_main(landing)
        self._file(
            tid,
            category=MERGE_DEFERRED_ABANDONED_CATEGORY,
            severity='info',
            suggested_action='stamp_carrier_done_by_hand',
            summary=f'Task {tid}: carrier merge request {landing.request_id} {reached}, but the task was not marked done ({settled.value})',
            detail=(
                f'Merge request {landing.request_id} for branch {landing.branch!r} {reached}, '
                f'and no workflow awaits it. The carrier-landing closer did not mark task '
                f'{tid} done: {settled.value}, because {UNCLOSED_REASONS[settled]}.\n\n'
                'Re-read the task. If it is still merge-deferred under a '
                'metadata.merge_carrier_hold, nothing else will close it: if its '
                'work is on main, stamp it done by hand with the commit that carries it '
                'and set merge_carrier_hold false; if not, set it pending. Without the '
                'hold, the abandoned merge-deferred sweep re-drives it after two passes. '
                'This record never pins the task. Runbook: OPERATIONS.md, "A carrier is '
                'marked done when its request lands".'
            ),
        )

    def _file_if_overdue(self, entry: UnsettledLanding, settled: CarrierSettled) -> None:
        """File the one info L1 of a landing still unsettled after :data:`ALARM_AFTER`."""
        if entry.record_id is not None or self.unsettled.age(entry) < ALARM_AFTER:
            return
        landing = entry.landing
        tid, reached = landing.task_id, _reached_main(landing)
        record_id = self._file(
            tid,
            category=MERGE_DEFERRED_ABANDONED_CATEGORY,
            severity='info',
            suggested_action='check_task_store_and_git_health',
            summary=f'Task {tid}: carrier merge request {landing.request_id} {reached}, but the task is still not marked done ({settled.value})',
            detail=(
                f'Merge request {landing.request_id} for branch {landing.branch!r} {reached}, '
                f'and no workflow awaits it. The carrier-landing closer has tried to settle '
                f'task {tid} every {RETRY_INTERVAL_SECS / 60:g} minutes since '
                f'{entry.noted_at.isoformat(timespec="seconds")}. The last try ended '
                f'{settled.value}, because {RETRIED_REASONS[settled]}.\n\n'
                'The closer keeps trying, and resolves this record itself once the landing '
                'settles. If the task store and git are healthy and it stays open, stamp '
                'the task done by hand with the commit that carries its work and set '
                'metadata.merge_carrier_hold false; the next try then closes this record. '
                'This record never pins the task. Runbook: OPERATIONS.md, "A carrier is '
                'marked done when its request lands".'
            ),
        )
        if record_id is not None:
            self.unsettled.record_filed(entry, record_id)

    def _close_overdue_record(self, entry: UnsettledLanding, settled: CarrierSettled) -> None:
        """Best-effort: resolve the overdue record *entry* names, if it has one."""
        if entry.record_id is None or self.escalations is None:
            return
        try:
            self.escalations.resolve(
                entry.record_id,
                f'The landing of merge request {entry.landing.request_id} settled: {settled.value}.',
                resolved_by=AGENT_ROLE,
                # An unnamed action reads as 'resume', and the harness would re-pend the task.
                resolution_action='close_only',
            )
        except Exception:
            logger.warning(
                'Task %s: resolving the overdue-landing record %s raised',
                entry.landing.task_id, entry.record_id, exc_info=True,
            )

    def _file(
        self, tid: str, *, category: str, severity: str, suggested_action: str,
        summary: str, detail: str, citation_sha: str | None = None,
    ) -> str | None:
        """Best-effort: file one L1 on *tid*, unless one of *category* is already open. The id filed, or None."""
        queue = self.escalations
        if queue is None:
            logger.warning('Task %s: no escalation queue, so nothing filed: %s', tid, summary)
            return None
        try:
            if queue.has_open_l1(tid, category=category):
                return None
            return queue.submit(Escalation(
                id=queue.make_id(tid), task_id=tid, agent_role=AGENT_ROLE, level=1,
                severity=severity, category=category, suggested_action=suggested_action,
                summary=summary[:200], detail=detail, citation_sha=citation_sha,
            ))
        except Exception:
            logger.warning('Task %s: filing the %s escalation raised', tid, category, exc_info=True)
            return None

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


def _is_done_of(landing: UnawaitedLanding, provenance: Mapping[str, Any]) -> bool:
    """Whether a done row's *provenance* is the one settling *landing* writes."""
    kind, commit = provenance.get('kind'), provenance.get('commit')
    if landing.kind is UnawaitedLandingKind.LANDED:
        return kind == 'merged' and commit == landing.merge_sha
    return kind == 'found_on_main' and isinstance(commit, str)


def _reached_main(landing: UnawaitedLanding) -> str:
    return 'landed' if landing.kind is UnawaitedLandingKind.LANDED else 'was found already on main'


_QUIET: frozenset[CarrierSettled] = frozenset({
    CarrierSettled.MARKED_DONE, CarrierSettled.NOT_PARKED, CarrierSettled.WORKFLOW_HELD,
})

#: Why each outcome says nothing final about the landing, which stays journaled and is retried.
RETRIED_REASONS: dict[CarrierSettled, str] = {
    CarrierSettled.STATUS_UNREADABLE: 'its status could not be read, so whether it is parked is unknown',
    CarrierSettled.EVIDENCE_UNREADABLE: 'git could not answer the landing-evidence question (git_error)',
    CarrierSettled.WRITE_REFUSED: 'the done-write, or a read it needed, raised',
}

#: Why each final outcome left a parked carrier as it was; each files an info L1.
#: UNATTRIBUTED and STALE_EVIDENCE are absent: each already has its own record.
UNCLOSED_REASONS: dict[CarrierSettled, str] = {
    CarrierSettled.LANDING_REFUTED: (
        "the patch-id detector found none of the branch's work on main "
        '(not_landed, no_op_landing or degenerate_branch)'
    ),
    CarrierSettled.CHECKS_WITHHELD: (
        "its declared metadata.delivered_checks do not hold on main, so the done-write "
        'was withheld'
    ),
}

#: What became of a carrier whose landing could not be attributed.
_HELD_DISPOSITION = (
    'The task was NOT marked done, and no agent is dispatched for it. It stays '
    'merge-deferred: no workflow holds it, and this open escalation keeps the '
    "abandoned merge-deferred sweep off it. If the branch's work is on main, "
    'stamp the task done by hand with the commit that carries it and set '
    'metadata.merge_carrier_hold false. If it is not, set the task pending so it '
    'is implemented. Resolve this escalation once decided.'
)
