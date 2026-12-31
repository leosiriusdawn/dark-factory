"""The write-triage rollout's status and watch findings, from durable state only (PRD write-triage-shadow §§5–6, leaf η).

:func:`read_status` reads the evidence store (``services/triage_store.py``),
the control store (``services/triage_control_store.py``) and the audit ledger
(``maintenance/triage_audit_ledger.py``), never in-process controller state, so
the server, the operator CLI (``fused-memory/scripts/triage_rollout.py``) and
the watchdog's ``watch`` all answer the same with the worker up or down. A
store that cannot answer is itself a finding, never an exception.

:func:`watch_findings` is pure over the record, and :data:`SEVERITY` is the one
table of which finding alerts. :func:`audit_due` is the one home of the audit
schedule the watchdog acts on. Operations: ``OPERATIONS.md`` §"Write-triage
rollout controller (PRD write-triage-shadow η)".
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Final

from fused_memory.config.triage_audit import TriageAuditConfig
from fused_memory.config.triage_rollout import TriageRolloutConfig
from fused_memory.maintenance.triage_audit_ledger import (
    AuditLedger,
    AuditLedgerFault,
    AuditLedgerUnavailable,
    RunOutcome,
    RunRecord,
)
from fused_memory.maintenance.triage_reader_proof import recently_proven
from fused_memory.maintenance.triage_readers import ReaderId
from fused_memory.server.triage_candidate import CANDIDATE_POLICY_DIGEST
from fused_memory.services.triage_control_store import TriageControlStore, TriageControlUnavailable
from fused_memory.services.triage_controls import Beat, FaultRecord, Pulse, StopFlag
from fused_memory.services.triage_evidence import (
    EpochState,
    GapReason,
    Phase,
    PhaseChange,
    TriageLimits,
)
from fused_memory.services.triage_store import (
    TriageStore,
    TriageStoreUnavailable,
    UnavailableReason,
)

STATUS_VERSION: Final = 1

#: The live phases: an epoch in one of them is supervised and may own writes.
LIVE_PHASES: Final = frozenset({Phase.BASELINE, Phase.SHADOW, Phase.CANARY, Phase.FULL})

#: The PRODUCER beat's detail keys, written by ``server/triage_worker.py``.
PRODUCER_RUNNING: Final = 'running'
PRODUCER_ATTEMPTS: Final = 'attempts'
PRODUCER_JOURNAL_ADDS: Final = 'journal_adds'


class RendererVerdict(StrEnum):
    """One unit's renderer verdict, in the vocabulary of
    ``orchestrator/src/orchestrator/fleet_heartbeat.py::RendererWitnessVerdict``.

    The watchdog sends each unit's raw witness, a version or one of
    :data:`UNVERSIONED_WITNESSES`, and fused-memory judges a version against
    ``triage_audit.renderer_version`` (:func:`renderer_verdict_of`). Only
    CURRENT lets a PROMOTE proceed (:func:`blocked_renderers`).
    """

    CURRENT = 'current'
    ABSENT = 'absent'
    OUTDATED = 'outdated'
    UNREFRESHED = 'unrefreshed'
    MALFORMED = 'malformed'


#: The witnesses that carry no version, so no required version changes them.
UNVERSIONED_WITNESSES: Final = frozenset({
    RendererVerdict.ABSENT, RendererVerdict.UNREFRESHED, RendererVerdict.MALFORMED,
})

#: The RENDERERS beat's detail keys: ``{unit: renderer verdict}``, and the version they were judged against.
RENDERER_UNITS: Final = 'units'
RENDERER_REQUIRED: Final = 'required_version'
RENDERER_CURRENT: Final = RendererVerdict.CURRENT.value


def renderer_verdict_of(witness: int | RendererVerdict, required_version: int) -> RendererVerdict:
    """The verdict on one unit's *witness*: a version at or above *required_version* is CURRENT, below it OUTDATED.

    An unversioned witness passes through unchanged. This is fused-memory's
    one home of the comparison, the last two branches of
    ``orchestrator/src/orchestrator/fleet_heartbeat.py::renderer_verdict``. A
    judged verdict (CURRENT, OUTDATED) is not a witness: ValueError.
    """
    if isinstance(witness, RendererVerdict):
        if witness not in UNVERSIONED_WITNESSES:
            raise ValueError(f'{witness.value!r} is a verdict, not a witness')
        return witness
    return RendererVerdict.OUTDATED if witness < required_version else RendererVerdict.CURRENT

#: How many audit runs and transitions one status reads.
_RUNS_READ: Final = 8
_TRANSITIONS_SHOWN: Final = 8

#: The store names a STORE_UNAVAILABLE finding carries as its subject.
STORE_EVIDENCE: Final = 'write_triage'
STORE_CONTROL: Final = 'write_triage_control'
STORE_AUDIT: Final = 'write_triage_audit'


class Severity(StrEnum):
    ALERT = 'alert'
    NOTICE = 'notice'


class WatchFinding(StrEnum):
    INERT = 'inert'
    STORE_UNAVAILABLE = 'store_unavailable'
    WORKER_STALE = 'worker_stale'
    PRODUCER_ABSENT = 'producer_absent'
    ZERO_WRITES = 'zero_writes'
    QUEUE_PRESSURE = 'queue_pressure'
    EXPIRED_HOLDS = 'expired_holds'
    AUDIT_STALE = 'audit_stale'
    #: Its subject is a blind reader with no proof the day-seven gate would accept; BASELINE only.
    READERS_UNPROVEN = 'readers_unproven'
    AWAITING_DEPLOYMENT = 'awaiting_deployment'
    COMMISSIONING_OVERDUE = 'commissioning_overdue'
    RELEASE_MISMATCH = 'release_mismatch'
    POLICY_MISMATCH = 'policy_mismatch'
    STOPPED = 'stopped'
    FAULTED = 'faulted'
    RENDERER_BLOCKED = 'renderer_blocked'


#: The one table of which finding alerts an operator and which is only shown.
SEVERITY: Final[Mapping[WatchFinding, Severity]] = MappingProxyType({
    WatchFinding.INERT: Severity.NOTICE,
    WatchFinding.STORE_UNAVAILABLE: Severity.ALERT,
    WatchFinding.WORKER_STALE: Severity.ALERT,
    WatchFinding.PRODUCER_ABSENT: Severity.ALERT,
    WatchFinding.ZERO_WRITES: Severity.NOTICE,
    WatchFinding.QUEUE_PRESSURE: Severity.NOTICE,
    WatchFinding.EXPIRED_HOLDS: Severity.ALERT,
    WatchFinding.AUDIT_STALE: Severity.ALERT,
    WatchFinding.READERS_UNPROVEN: Severity.ALERT,
    WatchFinding.AWAITING_DEPLOYMENT: Severity.NOTICE,
    WatchFinding.COMMISSIONING_OVERDUE: Severity.ALERT,
    WatchFinding.RELEASE_MISMATCH: Severity.ALERT,
    WatchFinding.POLICY_MISMATCH: Severity.ALERT,
    WatchFinding.STOPPED: Severity.NOTICE,
    WatchFinding.FAULTED: Severity.ALERT,
    WatchFinding.RENDERER_BLOCKED: Severity.NOTICE,
})


@dataclass(frozen=True, slots=True)
class Finding:
    finding: WatchFinding
    subject: str | None = None

    @property
    def severity(self) -> Severity:
        return SEVERITY[self.finding]

    def as_record(self) -> dict[str, Any]:
        return {'finding': self.finding.value, 'severity': self.severity.value, 'subject': self.subject}


#: Why one durable store could not answer.
StoreFault = UnavailableReason | AuditLedgerFault


@dataclass(frozen=True, slots=True)
class RolloutStatus:
    """One durable reading of the rollout; text-free, versioned by :data:`STATUS_VERSION`."""

    now: datetime
    config: TriageRolloutConfig
    audit_config: TriageAuditConfig
    pending_capacity: int
    epoch: EpochState | None = None
    watermarks: Mapping[str, int] = field(default_factory=dict)
    pending_count: int | None = None
    gaps: Mapping[str, int] = field(default_factory=dict)
    transitions: tuple[PhaseChange, ...] = ()
    stop: StopFlag | None = None
    faults: tuple[FaultRecord, ...] = ()
    beats: Mapping[Pulse, Beat] = field(default_factory=dict)
    release_first_seen: datetime | None = None
    audit_runs: tuple[RunRecord, ...] = ()
    #: When each reader was last proven in a BASELINE epoch; ``None`` in any other, or when the ledger could not say.
    reader_proofs: Mapping[ReaderId, datetime] | None = None
    undelivered_alerts: int = 0
    #: Each store that could not answer, by name, with its reason, in the order found.
    unavailable: Mapping[str, StoreFault] = field(default_factory=dict)

    def unavailable_reasons(self) -> dict[str, str]:
        return {name: reason.value for name, reason in self.unavailable.items()}

    @property
    def live(self) -> bool:
        return self.epoch is not None and self.epoch.phase in LIVE_PHASES

    @property
    def audit_deadline_seconds(self) -> float:
        return self.audit_config.run_deadline_seconds

    def beat_fresh(self, pulse: Pulse) -> bool:
        beat = self.beats.get(pulse)
        expiry = timedelta(seconds=self.config.heartbeat_expiry_seconds)
        return beat is not None and self.now - beat.at <= expiry

    def as_record(self) -> dict[str, Any]:
        epoch = self.epoch
        return {
            'status_version': STATUS_VERSION,
            'now': self.now.isoformat(),
            'enabled': self.config.enabled,
            'suspended': self.config.suspend_overrides,
            'release_id': self.config.release_id,
            'release_first_seen': _iso(self.release_first_seen),
            'epoch': None if epoch is None else {
                'epoch_id': epoch.epoch_id,
                'phase': epoch.phase.value,
                'version': epoch.version,
                'policy_digest': epoch.policy_digest,
                'release_id': epoch.release_id,
                'phase_started_at': epoch.phase_started_at.isoformat(),
                'armed_at': epoch.armed_at.isoformat(),
            },
            'watermarks': dict(self.watermarks),
            'pending_count': self.pending_count,
            'pending_capacity': self.pending_capacity,
            'gaps': dict(self.gaps),
            'transitions': [
                {
                    'version': change.version, 'from_phase': change.from_phase.value,
                    'to_phase': change.to_phase.value, 'cause': change.cause.value,
                    'at': change.at.isoformat(), 'report_id': change.report_id,
                }
                for change in self.transitions
            ],
            'report_ids': [change.report_id for change in self.transitions if change.report_id],
            'stop': None if self.stop is None else {
                'epoch_id': self.stop.epoch_id, 'cause': self.stop.cause.value,
                'reason': self.stop.reason.value, 'at': self.stop.at.isoformat(),
                'report_id': self.stop.report_id,
            },
            'faults': [
                {
                    'fault': record.fault.value, 'first_at': record.first_at.isoformat(),
                    'last_at': record.last_at.isoformat(), 'count': record.count,
                }
                for record in self.faults
            ],
            'beats': {
                pulse.value: {'at': beat.at.isoformat(), 'detail': dict(beat.detail)}
                for pulse, beat in sorted(self.beats.items())
            },
            'audit_runs': [
                {
                    'run_id': run.run_id, 'started_at': run.started_at.isoformat(),
                    'finished_at': _iso(run.finished_at),
                    'outcome': None if run.outcome is None else run.outcome.value,
                }
                for run in self.audit_runs
            ],
            'audit_due': audit_due(self),
            'audit_deadline_seconds': self.audit_deadline_seconds,
            'undelivered_alerts': self.undelivered_alerts,
            'unavailable': list(self.unavailable),
            'unavailable_reasons': self.unavailable_reasons(),
            'findings': [finding.as_record() for finding in watch_findings(self)],
        }


def _iso(at: datetime | None) -> str | None:
    return None if at is None else at.isoformat()


async def _evidence(store: TriageStore) -> dict[str, Any]:
    epoch = await store.current_epoch()
    read: dict[str, Any] = {'epoch': epoch, 'pending_count': await store.pending_count()}
    if epoch is not None:
        read['watermarks'] = {
            source.value: position for source, position in (await store.watermarks(epoch.epoch_id)).items()
        }
        read['gaps'] = {
            reason.value: count for reason, count in (await store.gap_counts(epoch.epoch_id)).items()
        }
        read['transitions'] = (await store.transitions(epoch.epoch_id))[-_TRANSITIONS_SHOWN:]
    return read


async def _controls(
    control: TriageControlStore, epoch: EpochState | None, release_id: str | None,
) -> dict[str, Any]:
    read: dict[str, Any] = {
        'stop': await control.stop_flag(),
        'beats': await control.beats(),
        'undelivered_alerts': sum(
            1 for alert in await control.alerts(limit=64) if alert.delivered_at is None
        ),
    }
    if epoch is not None:
        read['faults'] = await control.faults(epoch.epoch_id)
    if release_id is not None:
        # Read only: the first sighting is recorded by ``watch`` (note_release), never by a status read.
        read['release_first_seen'] = await control.release_first_seen(release_id)
    return read


def _audit(ledger: AuditLedger, epoch: EpochState | None) -> dict[str, Any]:
    read: dict[str, Any] = {'audit_runs': ledger.last_runs(limit=_RUNS_READ)}
    if epoch is not None and epoch.phase is Phase.BASELINE:
        read['reader_proofs'] = ledger.reader_proofs(epoch.epoch_id)
    return read


async def read_status(
    store: TriageStore,
    control: TriageControlStore,
    audit_ledger: AuditLedger | None,
    rollout_config: TriageRolloutConfig,
    audit_config: TriageAuditConfig,
    now: datetime,
    *,
    limits: TriageLimits | None = None,
) -> RolloutStatus:
    """The rollout as its durable stores record it at *now*; an unavailable store is named, never raised."""
    read: dict[str, Any] = {}
    unavailable: dict[str, StoreFault] = {}
    try:
        read.update(await _evidence(store))
    except TriageStoreUnavailable as exc:
        unavailable[STORE_EVIDENCE] = exc.reason
    try:
        read.update(await _controls(control, read.get('epoch'), rollout_config.release_id))
    except TriageControlUnavailable as exc:
        unavailable[STORE_CONTROL] = exc.reason
    if audit_ledger is not None:
        try:
            read.update(await asyncio.to_thread(_audit, audit_ledger, read.get('epoch')))
        except AuditLedgerUnavailable as exc:
            unavailable[STORE_AUDIT] = exc.reason
    return RolloutStatus(
        now=now,
        config=rollout_config,
        audit_config=audit_config,
        pending_capacity=(TriageLimits() if limits is None else limits).pending_capacity,
        unavailable=unavailable,
        **read,
    )


def _last_finished(runs: tuple[RunRecord, ...], epoch: EpochState) -> RunRecord | None:
    """The newest run finished since *epoch* was armed; an earlier one says nothing of its audit lane."""
    return next((run for run in runs if run.finished_at is not None and run.finished_at >= epoch.armed_at), None)


def audit_due(status: RolloutStatus) -> bool:
    """Whether the scheduled audit should run now: a live epoch, its interval spent, no run in flight.

    Every live phase has a scheduled run: BASELINE's proves the blind readers
    live, the others' audit the separations.
    """
    epoch = status.epoch
    if epoch is None or not status.live or status.stop is not None:
        return False
    deadline = timedelta(seconds=status.audit_deadline_seconds)
    in_flight = next((run for run in status.audit_runs if run.finished_at is None), None)
    finished = _last_finished(status.audit_runs, epoch)
    running = in_flight is not None and (finished is None or in_flight.started_at >= finished.started_at)
    if running and in_flight is not None and status.now - in_flight.started_at < deadline:
        return False
    if finished is None or finished.finished_at is None:
        return True
    return status.now - finished.finished_at >= timedelta(seconds=status.config.audit_interval_seconds)


def _audit_grace(status: RolloutStatus) -> timedelta:
    """How long the audit lane may go without a result before it is a finding: two runs fall due in it."""
    return timedelta(seconds=2 * status.config.audit_interval_seconds)


def _audit_stale(status: RolloutStatus) -> bool:
    epoch = status.epoch
    if epoch is None or not status.live:
        return False
    finished = _last_finished(status.audit_runs, epoch)
    if finished is not None and finished.outcome is RunOutcome.FAILED:
        return True
    reference = epoch.phase_started_at if finished is None or finished.finished_at is None else finished.finished_at
    return status.now - reference > _audit_grace(status)


def _unproven_readers(status: RolloutStatus) -> list[Finding]:
    """Each reader the day-seven gate would find unproven now, once a baseline's first runs have had their chance.

    AUDIT_STALE cannot say it: a run that is REFUSED or DISABLED, or whose
    reader keeps faulting, finished on time all the same.
    """
    epoch, proofs = status.epoch, status.reader_proofs
    if epoch is None or proofs is None or status.now - epoch.phase_started_at <= _audit_grace(status):
        return []
    proven = recently_proven(proofs, status.now)
    return [Finding(WatchFinding.READERS_UNPROVEN, reader.value) for reader in ReaderId if reader not in proven]


def _liveness(status: RolloutStatus) -> list[Finding]:
    if not status.beat_fresh(Pulse.WORKER):
        return [Finding(WatchFinding.WORKER_STALE)]
    producer = status.beats.get(Pulse.PRODUCER)
    if producer is None or not status.beat_fresh(Pulse.PRODUCER) or not producer.detail.get(PRODUCER_RUNNING):
        return [Finding(WatchFinding.PRODUCER_ABSENT)]
    if not producer.detail.get(PRODUCER_ATTEMPTS) and not producer.detail.get(PRODUCER_JOURNAL_ADDS):
        return [Finding(WatchFinding.ZERO_WRITES)]
    return []


def blocked_renderers(beat: Beat | None, *, now: datetime, expiry_seconds: float) -> tuple[str | None, ...]:
    """The renderer witnesses that block promotion: each unit not CURRENT, or ``(None,)`` when the
    RENDERERS beat is absent, names no unit or is older than *expiry_seconds*.

    The one rule: status shows each as RENDERER_BLOCKED, and the evaluation
    (``server/triage_evaluation.py``) holds a PROMOTE while any stands.
    """
    units = {} if beat is None else beat.detail.get(RENDERER_UNITS) or {}
    if beat is None or not units or now - beat.at > timedelta(seconds=expiry_seconds):
        return (None,)
    return tuple(unit for unit, verdict in sorted(units.items()) if verdict != RENDERER_CURRENT)


def _renderers(status: RolloutStatus) -> list[Finding]:
    blocked = blocked_renderers(
        status.beats.get(Pulse.RENDERERS), now=status.now,
        expiry_seconds=status.config.renderer_witness_expiry_seconds,
    )
    return [Finding(WatchFinding.RENDERER_BLOCKED, unit) for unit in blocked]


def _commissioning(status: RolloutStatus) -> list[Finding]:
    release = status.config.release_id
    epoch = status.epoch
    if release is None or (epoch is not None and epoch.release_id == release):
        return []
    if status.live:
        return [Finding(WatchFinding.RELEASE_MISMATCH, release)]
    deadline = timedelta(hours=status.config.commissioning_deadline_hours)
    first_seen = status.release_first_seen
    if first_seen is not None and status.now - first_seen > deadline:
        return [Finding(WatchFinding.COMMISSIONING_OVERDUE, release)]
    return [Finding(WatchFinding.AWAITING_DEPLOYMENT, release)]


def watch_findings(status: RolloutStatus) -> tuple[Finding, ...]:
    """Every finding *status* supports, in a stable order; pure."""
    findings = [Finding(WatchFinding.STORE_UNAVAILABLE, name) for name in status.unavailable]
    if status.epoch is None and status.config.release_id is None:
        return (*findings, Finding(WatchFinding.INERT)) if not status.unavailable else tuple(findings)
    findings += _commissioning(status)
    epoch = status.epoch
    if status.stop is not None or (epoch is not None and epoch.phase is Phase.STOPPED):
        findings.append(Finding(WatchFinding.STOPPED, None if status.stop is None else status.stop.report_id))
    findings += [Finding(WatchFinding.FAULTED, record.fault.value) for record in status.faults]
    if not status.live or epoch is None:
        return tuple(findings)
    if epoch.policy_digest != CANDIDATE_POLICY_DIGEST:
        findings.append(Finding(WatchFinding.POLICY_MISMATCH, epoch.policy_digest))
    findings += _liveness(status)
    if status.pending_count is not None and status.pending_count >= status.pending_capacity:
        findings.append(Finding(WatchFinding.QUEUE_PRESSURE))
    if status.gaps.get(GapReason.RECEIPT_EXPIRED.value, 0) > 0:
        findings.append(Finding(WatchFinding.EXPIRED_HOLDS))
    if _audit_stale(status):
        findings.append(Finding(WatchFinding.AUDIT_STALE))
    findings += _unproven_readers(status)
    findings += _renderers(status)
    return tuple(findings)
