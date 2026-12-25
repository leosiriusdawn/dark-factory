"""The write-triage live writer: one authorized filing decision at the add_memory boundary (PRD write-triage-shadow §§1–3, 5–6, leaf θ).

``add_memory`` asks :meth:`TriageWriter.propose` about each fresh, triaged
write after its shadow offer and before it builds the write's metadata. A write
bound to the observer's write_op_id, in the treated arm of a live epoch (η's
``server/triage_controller.py::TriageController.authorize_override``), has its
final parent re-read and checked by the candidate
(``server/triage_candidate.py::decide_candidate``), all inside one
:data:`LIVE_BUDGET_SECONDS` budget. The candidate runs through the
controller's one ``server/triage_candidate_lane.py::CandidateLane``, shared
with the background worker: a live throttle backs off both, and a live write
never waits behind background work. A passing veto becomes an
:class:`Override`; every other write keeps its baseline filing, counted under
its :class:`LiveKeep` reason.

Every write holding a treated grant reports to :class:`LiveVerdicts` (the
observer) exactly once: the candidate's decision when it ran, applied or not,
and None when it did not. That report is the treated trial's verdict, so the
worker never reruns the candidate on it.

:meth:`TriageWriter.finalize_triage` rechecks the target, an exact duplicate
standalone in scope and the deadline, then files the note standalone (with its
related-note reference when the candidate asked for a preview) under an intent
gate: ``services/write_journal.py::WriteJournal.log_mem0_intent`` awaits η's
``confirm`` (the durable epoch row and version, the independent stop flag and
the suspend switch) inside the unit that commits the intent, with no model
call in it. An intent that does not commit reverts the write to its baseline
amendment. A committed intent is frozen in the journal, so a Mem0 retry or
intent recovery finishes it, preview included, and nothing files twice.
"""

from __future__ import annotations

import asyncio
import collections
import logging
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from enum import Enum, StrEnum
from types import MappingProxyType
from typing import Any, Final, Protocol

from fused_memory.maintenance.link_heal_store import text_sha256
from fused_memory.maintenance.triage_readers import normalized
from fused_memory.memory_metadata import RelatedNoteReference, child_parent_id
from fused_memory.models.memory import AddMemoryResponse, Mem0WriteState
from fused_memory.server.triage_candidate import (
    CANDIDATE_POLICY,
    CallerControl,
    CandidateAction,
    CandidateDecision,
    CandidateRequest,
    KeepReason,
    TargetRecord,
)
from fused_memory.server.triage_candidate_lane import Admission, CandidateLane
from fused_memory.server.triage_controller import (
    OverrideGrant,
    OverrideRefusal,
    TriageController,
    mem0_parent_reader,
)
from fused_memory.server.triage_observer import ParentReader
from fused_memory.server.write_triage import BandDecision
from fused_memory.services.write_journal import IntentAuthorization, Mem0IntentNotCommitted

logger = logging.getLogger(__name__)

__all__ = [
    'CANCELLATION_ALLOWANCE_SECONDS',
    'LIVE_BUDGET_SECONDS',
    'LiveKeep',
    'LiveRequest',
    'LiveVerdicts',
    'Override',
    'TriageWriter',
    'WriterStatus',
    'build_triage_writer',
    'mem0_duplicate_probe',
]

#: The total extra work one write may take, validation included (PRD §1).
LIVE_BUDGET_SECONDS: Final = CANDIDATE_POLICY.budget_seconds
#: Past the deadline by more than this, the overrun latches a stop (PRD §6).
CANCELLATION_ALLOWANCE_SECONDS: Final = 0.1
#: The longest the intent gate may hold the journal's write unit.
GATE_SECONDS: Final = 1.0
#: The search hits the duplicate probe compares.
DUPLICATE_PROBE_LIMIT: Final = 5

#: ``duplicate_probe(project_id, category, content)``: whether a standalone in scope already holds *content*.
DuplicateProbe = Callable[[str, str, str], Awaitable[bool]]


class StandaloneWrite(Protocol):
    """The handler's standalone write, bound to everything but what the override adds."""

    def __call__(
        self, *, related_note: RelatedNoteReference | None, intent_authority: IntentAuthorization,
    ) -> Awaitable[AddMemoryResponse]: ...


class OverrideAuthority(Protocol):
    """η's single-service authority, as :class:`TriageController` provides it."""

    async def authorize_override(self, project_id: str, write_key: str) -> OverrideGrant | OverrideRefusal: ...

    async def confirm(self, grant: OverrideGrant) -> OverrideGrant | OverrideRefusal: ...

    async def report_overrun(self, grant: OverrideGrant) -> None:
        """Latch the inline-overrun stop; the writer contains a failure here, so the write still files."""


class LiveVerdicts(Protocol):
    """Where a treated write's live decision is reported, as ``server/triage_observer.py::TriageObserver`` takes it."""

    def record_live(self, write_op_id: str, decision: CandidateDecision | None) -> None:
        """Synchronous and never raising: the report is queued, not written, on the write path."""


class LiveKeep(StrEnum):
    """Why a write keeps its baseline filing; each is safe and counted, none is an error."""

    #: A dual write: its Graphiti leg is enqueued before any Mem0 intent could be gated.
    DUAL_WRITE = 'dual_write'
    #: No write_op_id binds the write to its trial.
    UNBOUND = 'unbound'
    #: η refused authority (the refusal is counted apart).
    REFUSED = 'refused'
    CONTROL_ARM = 'control_arm'
    #: A recent call was throttled, exhausted or refused: no candidate call until the back-off ends.
    BACKING_OFF = 'backing_off'
    #: Both candidate slots are held by live decisions; saturation records a gap (PRD §6).
    AT_CAPACITY = 'at_capacity'
    TARGET_UNREADABLE = 'target_unreadable'
    #: The candidate kept the link (its reason is counted apart).
    CANDIDATE_KEPT = 'candidate_kept'
    #: A preview is required but no reader in this server can show one, or none could be bound.
    PREVIEW_UNREADABLE = 'preview_unreadable'
    #: The final parent vanished, moved under another record or changed text since it was judged.
    TARGET_CHANGED = 'target_changed'
    #: A standalone in scope already holds the same normalized text.
    DUPLICATE_RISK = 'duplicate_risk'
    #: The decision's deadline passed before its intent could commit.
    LATE = 'late'
    #: η's confirm refused just before the intent committed (the refusal is counted apart).
    NOT_CONFIRMED = 'not_confirmed'
    #: The journal could not commit the intent.
    INTENT_NOT_DURABLE = 'intent_not_durable'
    #: An unexpected failure before the intent (a recheck read included); logged by class name.
    FAULT = 'fault'


@dataclass(frozen=True, slots=True)
class LiveRequest:
    """One fresh, triaged write as the handler holds it. Its text never appears in a repr."""

    project_id: str
    write_key: str
    write_op_id: str | None
    category: str
    content: str = field(repr=False)
    decision: BandDecision
    caller_controls: frozenset[CallerControl]
    dual_write: bool
    #: Whether this server's reads decorate related notes, so a preview can be shown.
    previews_readable: bool


@dataclass(frozen=True, slots=True)
class Override:
    """An authorized veto awaiting :meth:`TriageWriter.finalize_triage`."""

    request: LiveRequest
    grant: OverrideGrant
    action: CandidateAction
    #: The final parent as judged.
    target: TargetRecord = field(repr=False)
    #: The related-note binding a preview requires; ``None`` for a plain standalone.
    reference: RelatedNoteReference | None
    #: On the writer's clock: no intent commits after it.
    deadline: float


@dataclass(frozen=True, slots=True)
class WriterStatus:
    """Counters since construction."""

    #: Standalones whose Mem0 leg landed or is durably queued for retry.
    applied: int
    #: Standalones whose intent committed but whose Mem0 leg neither landed nor was queued.
    not_landed: int
    overruns: int
    kept: Mapping[LiveKeep, int]
    refusals: Mapping[OverrideRefusal, int]
    candidate_keeps: Mapping[KeepReason, int]


#: What each lane admission that ran no decision keeps.
_ADMISSION_KEEPS: Final[Mapping[Admission, LiveKeep]] = MappingProxyType({
    Admission.BACKING_OFF: LiveKeep.BACKING_OFF,
    Admission.AT_CAPACITY: LiveKeep.AT_CAPACITY,
})


@dataclass
class _TreatedReport:
    """What one ``propose`` owes :class:`LiveVerdicts`: owed once a treated grant is held, with the decision if one ran."""

    owed: bool = False
    decision: CandidateDecision | None = None


class _Lateness(Enum):
    ON_TIME = 'on_time'
    LATE = 'late'
    #: Late by more than :data:`CANCELLATION_ALLOWANCE_SECONDS`: the overrun latches a stop.
    OVERRUN = 'overrun'


def _lateness(now: float, deadline: float) -> _Lateness:
    """How a clock reading of *now* stands against *deadline*."""
    if now <= deadline:
        return _Lateness.ON_TIME
    if now - deadline > CANCELLATION_ALLOWANCE_SECONDS:
        return _Lateness.OVERRUN
    return _Lateness.LATE


class _IntentGate:
    """One override's authorization, asked once by the journal inside the unit that commits its intent.

    It runs inside the journal's write unit, so it only classifies and
    records: an overrun is reported by the writer once that unit has closed.
    """

    def __init__(self, authority: OverrideAuthority, grant: OverrideGrant, *, deadline: float,
                 clock: Callable[[], float]) -> None:
        self._authority = authority
        self._grant = grant
        self._deadline = deadline
        self._clock = clock
        self.asked = False
        self.keep_reason: LiveKeep | None = None
        self.confirm_refusal: OverrideRefusal | None = None
        #: How far past the deadline a refusal overran the cancellation allowance; None when it did not.
        self.overrun_seconds: float | None = None

    async def __call__(self) -> bool:
        if self.asked:  # one override authorizes one intent
            return False
        self.asked = True
        if self._late():
            return False
        bound = min(GATE_SECONDS, self._deadline - self._clock())
        try:
            async with asyncio.timeout(bound):
                confirmed: OverrideGrant | OverrideRefusal | None = await self._authority.confirm(self._grant)
        except TimeoutError:
            confirmed = None
        if self._late():  # lateness first, so a refusal never masks an overrun
            return False
        if confirmed is None and bound < GATE_SECONDS:  # cut off by the deadline itself
            self.keep_reason = LiveKeep.LATE
            return False
        if confirmed is None:
            confirmed = OverrideRefusal.STORE_UNAVAILABLE
        if isinstance(confirmed, OverrideRefusal):
            self.keep_reason, self.confirm_refusal = LiveKeep.NOT_CONFIRMED, confirmed
            return False
        return True

    def _late(self) -> bool:
        """Whether the deadline has passed, recording the refusal and any overrun when it has."""
        now = self._clock()
        lateness = _lateness(now, self._deadline)
        if lateness is _Lateness.ON_TIME:
            return False
        self.keep_reason = LiveKeep.LATE
        if lateness is _Lateness.OVERRUN:
            self.overrun_seconds = now - self._deadline
        return True


class TriageWriter:
    """The live writer: ``propose`` then ``finalize_triage`` per write; never raises into the write."""

    def __init__(
        self,
        authority: OverrideAuthority,
        *,
        lane: CandidateLane,
        parent_reader: ParentReader,
        duplicate_probe: DuplicateProbe,
        live_verdicts: LiveVerdicts,
        budget_seconds: float = LIVE_BUDGET_SECONDS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if not 0 < budget_seconds <= LIVE_BUDGET_SECONDS:
            raise ValueError(f'budget_seconds must be in (0, {LIVE_BUDGET_SECONDS}]; got {budget_seconds}')
        self._authority = authority
        self._lane = lane
        self._parent_reader = parent_reader
        self._duplicate_probe = duplicate_probe
        self._live_verdicts = live_verdicts
        self._budget = budget_seconds
        self._clock = clock
        self._applied = 0
        self._not_landed = 0
        self._overruns = 0
        self._kept: collections.Counter[LiveKeep] = collections.Counter()
        self._refusals: collections.Counter[OverrideRefusal] = collections.Counter()
        self._candidate_keeps: collections.Counter[KeepReason] = collections.Counter()

    def status(self) -> WriterStatus:
        return WriterStatus(
            applied=self._applied,
            not_landed=self._not_landed,
            overruns=self._overruns,
            kept=MappingProxyType(dict(self._kept)),
            refusals=MappingProxyType(dict(self._refusals)),
            candidate_keeps=MappingProxyType(dict(self._candidate_keeps)),
        )

    def _keep(self, reason: LiveKeep, request: LiveRequest) -> None:
        self._kept[reason] += 1
        logger.debug('triage writer: project=%s keeps baseline (%s)', request.project_id, reason.value)

    # -- propose -------------------------------------------------------------

    async def propose(self, request: LiveRequest) -> Override | None:
        """The authorized veto for *request*, or None when it keeps its baseline filing; never raises but on cancel.

        A write that held a treated grant has reported to :class:`LiveVerdicts` by the time this returns.
        """
        report = _TreatedReport()
        try:
            proposed = await self._propose(request, report)
        except Exception as exc:  # the write must never see a writer fault
            logger.warning('triage writer: propose failed (%s) for project=%s', type(exc).__name__, request.project_id)
            proposed = LiveKeep.FAULT
        finally:
            if report.owed and request.write_op_id is not None:
                self._report_live(request.write_op_id, report.decision)
        if isinstance(proposed, LiveKeep):
            self._keep(proposed, request)
            return None
        return proposed

    def _report_live(self, write_op_id: str, decision: CandidateDecision | None) -> None:
        try:
            self._live_verdicts.record_live(write_op_id, decision)
        except Exception as exc:  # the write must never see a reporting fault
            logger.warning('triage writer: live report failed (%s)', type(exc).__name__)

    async def _propose(self, request: LiveRequest, report: _TreatedReport) -> Override | LiveKeep:
        started = self._clock()
        deadline = started + self._budget
        if request.dual_write:
            return LiveKeep.DUAL_WRITE
        if request.write_op_id is None:
            return LiveKeep.UNBOUND
        try:
            async with asyncio.timeout(max(0.0, deadline - self._clock())):
                grant = await self._authority.authorize_override(request.project_id, request.write_key)
        except TimeoutError:
            return LiveKeep.LATE
        if isinstance(grant, OverrideRefusal):
            self._refusals[grant] += 1
            return LiveKeep.REFUSED
        report.owed = grant.treated
        if late := await self._past_deadline(grant, deadline):
            return late
        if not grant.treated:
            return LiveKeep.CONTROL_ARM
        try:
            target = await self._read_target(request, deadline)
        except TimeoutError:
            return await self._past_deadline(grant, deadline) or LiveKeep.LATE
        except Exception:
            return LiveKeep.TARGET_UNREADABLE
        decision = await self._lane.decide_live(
            CandidateRequest(request.decision, request.content, target, request.caller_controls),
            budget_seconds=max(0.0, min(deadline - self._clock(), CANDIDATE_POLICY.budget_seconds)),
        )
        if isinstance(decision, Admission):
            return _ADMISSION_KEEPS.get(decision, LiveKeep.FAULT)
        report.decision = decision
        if late := await self._past_deadline(grant, deadline):
            return late
        if decision.action is CandidateAction.KEEP:
            if decision.keep_reason is not None:
                self._candidate_keeps[decision.keep_reason] += 1
            return LiveKeep.CANDIDATE_KEPT
        if target is None:  # unreachable: a veto needs a re-read target, kept here for the type
            return LiveKeep.TARGET_UNREADABLE
        reference = None
        if decision.action is CandidateAction.STANDALONE_WITH_PREVIEW:
            reference = _reference(request, target) if request.previews_readable else None
            if reference is None:
                return LiveKeep.PREVIEW_UNREADABLE
        return Override(request, grant, decision.action, target, reference, deadline)

    async def _read_target(self, request: LiveRequest, deadline: float) -> TargetRecord | None:
        """The final parent re-read now, bounded by the deadline; None when the decision names none or it is gone."""
        parent_id = request.decision.canonical_id
        if parent_id is None:
            return None
        async with asyncio.timeout(max(0.0, deadline - self._clock())):
            return await self._parent_reader(request.project_id, parent_id)

    async def _past_deadline(self, grant: OverrideGrant, deadline: float) -> LiveKeep | None:
        """LATE once *deadline* passed; past it by more than the cancellation allowance, the overrun stops the epoch."""
        now = self._clock()
        lateness = _lateness(now, deadline)
        if lateness is _Lateness.ON_TIME:
            return None
        if lateness is _Lateness.OVERRUN:
            await self._latch_overrun(grant, now - deadline)
        return LiveKeep.LATE

    async def _latch_overrun(self, grant: OverrideGrant, seconds_past: float) -> None:
        """Count the overrun and report it; a failed report is logged, never raised into the write."""
        self._overruns += 1
        logger.warning('triage writer: inline overrun of %.3f s; latching a stop', seconds_past)
        try:
            await self._authority.report_overrun(grant)
        except Exception as exc:
            logger.warning('triage writer: overrun stop not reported (%s)', type(exc).__name__)

    # -- finalize ------------------------------------------------------------

    async def finalize_triage(self, override: Override, write: StandaloneWrite) -> AddMemoryResponse | None:
        """File *override*'s note standalone through *write*, or None when the write must take its baseline filing.

        The target, duplicate risk and deadline are rechecked first; the epoch,
        stop flag and suspend switch are rechecked by the intent gate inside
        the journal unit that commits the intent. None means nothing of the
        override was written. A failure after its intent committed propagates,
        since that intent finishes on retry. Never raises otherwise, but on cancel.
        """
        request = override.request
        try:
            kept = await self._recheck(override)
        except Exception as exc:  # the write must never see a writer fault
            logger.warning('triage writer: recheck failed (%s) for project=%s', type(exc).__name__, request.project_id)
            kept = LiveKeep.FAULT
        if kept is not None:
            self._keep(kept, request)
            return None
        gate = _IntentGate(self._authority, override.grant, deadline=override.deadline, clock=self._clock)
        try:
            response = await write(related_note=override.reference, intent_authority=gate)
        except Mem0IntentNotCommitted:
            if gate.overrun_seconds is not None:  # the journal unit has closed: the stop may write now
                await self._latch_overrun(override.grant, gate.overrun_seconds)
            if gate.confirm_refusal is not None:
                self._refusals[gate.confirm_refusal] += 1
            self._keep(gate.keep_reason or LiveKeep.INTENT_NOT_DURABLE, request)
            return None
        except Exception as exc:
            if gate.asked:
                raise
            logger.warning('triage writer: standalone write failed before its intent (%s)', type(exc).__name__)
            self._keep(LiveKeep.FAULT, request)
            return None
        if response.mem0_write_state is Mem0WriteState.NOT_LANDED:
            self._not_landed += 1
        else:
            self._applied += 1
        return response

    async def _recheck(self, override: Override) -> LiveKeep | None:
        """Why *override* may no longer be applied, or None: the deadline, the target as judged and duplicate risk."""
        request, grant = override.request, override.grant
        if late := await self._past_deadline(grant, override.deadline):
            return late
        try:
            async with asyncio.timeout(max(0.0, override.deadline - self._clock())):
                current = await self._parent_reader(request.project_id, override.target.memory_id)
                if not _same_target(current, override.target):
                    return LiveKeep.TARGET_CHANGED
                if await self._duplicate_probe(request.project_id, request.category, request.content):
                    return LiveKeep.DUPLICATE_RISK
        except TimeoutError:
            return await self._past_deadline(grant, override.deadline) or LiveKeep.LATE
        return await self._past_deadline(grant, override.deadline)


def _same_target(current: TargetRecord | None, judged: TargetRecord) -> bool:
    """Whether the parent still stands as judged: present, top-level and with the judged text."""
    return (
        current is not None
        and current.memory_id == judged.memory_id
        and current.parent_id is None
        and text_sha256(current.text) == text_sha256(judged.text)
    )


def _reference(request: LiveRequest, target: TargetRecord) -> RelatedNoteReference | None:
    """The server-owned binding of the new standalone to *target*; None when one cannot be bound safely."""
    try:
        return RelatedNoteReference(
            earlier_id=target.memory_id,
            scope=request.project_id,
            source_digest=text_sha256(request.content),
            earlier_digest=text_sha256(target.text),
            policy_version=CANDIDATE_POLICY.version,
        )
    except ValueError:
        return None


def mem0_duplicate_probe(memory_service: Any) -> DuplicateProbe:
    """The production :data:`DuplicateProbe`: a Mem0 search in scope for a standalone with the same normalized text.

    Normalized as the readers compare (``maintenance/triage_readers.py::normalized``).
    """

    async def probe(project_id: str, category: str, content: str) -> bool:
        hits = await memory_service.search(
            query=content, project_id=project_id, categories=[category], stores=['mem0'],
            limit=DUPLICATE_PROBE_LIMIT, anchor_topics=False,
        )
        wanted = normalized(content)
        return any(child_parent_id(hit.metadata) is None and normalized(hit.content) == wanted for hit in hits)

    return probe


def build_triage_writer(controller: TriageController, memory_service: Any) -> TriageWriter:
    """The production writer over *controller*: its candidate lane and observer, Mem0 reads for the rest.

    Sharing ``controller.candidates`` with the background worker is what makes
    a live throttle shed the worker and count toward its failure latch.
    """
    return TriageWriter(
        controller,
        lane=controller.candidates,
        parent_reader=mem0_parent_reader(memory_service),
        duplicate_probe=mem0_duplicate_probe(memory_service),
        live_verdicts=controller.observer,
    )
