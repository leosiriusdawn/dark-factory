"""The write-triage shadow observer: capture a baseline write off the critical path and enroll it as a trial.

``add_memory`` hands each fresh, triaged write to :meth:`TriageObserver.offer`,
a synchronous, never-raising put into a bounded in-memory handoff; a drainer
task re-reads the write's final parent and enrolls the trial in
``services/triage_store.py::TriageStore`` (``plans/write-triage-shadow-prd.md``
§1 population and writer, §4 evidence, §6 the 128-slot handoff and counted
gaps). Only a write in a project the live epoch was frozen over becomes a
trial; one in any other project is counted once as OUT_OF_SCOPE (§5
exclusions). A dropped write carries its write_op_id into the store, and close
records every write the observer still owns, so each is counted once and never
also as a missing offer. Logs carry ids and enum values only, never note
text. Starting, supervising and stopping the observer in the server's
lifetime is leaf η's supervisor; this module only provides start, drained
and aclose. The live writer reports each treated write's candidate decision
through :meth:`TriageObserver.record_live`, the same handoff, so the drainer
records it as the trial's verdict before the trial can settle.
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import dataclasses
import hashlib
import json
import logging
import math
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from types import MappingProxyType
from typing import Any

from fused_memory.maintenance.link_heal_store import text_sha256
from fused_memory.models.enums import MEM0_PRIMARY
from fused_memory.server.triage_candidate import (
    CallerControl,
    CallFault,
    CandidateAction,
    CandidateDecision,
    CandidateRequest,
    TargetRecord,
)
from fused_memory.server.triage_candidate_lane import (
    CANDIDATE_REQUESTS_IN_FLIGHT,
    STOPPING_FAULTS,
    Admission,
    CandidateLane,
)
from fused_memory.server.write_triage import (
    BandDecision,
    resolve_attach_guard,
    resolve_bands,
    resolve_candidate_k,
)
from fused_memory.server.write_triage_judge import (
    resolve_judge_model,
    resolve_judge_provider,
    resolve_judge_timeout,
)
from fused_memory.services.triage_evidence import (
    TRIAL_PHASES,
    EpochState,
    GapReason,
    JournalAudit,
    OfferOutcome,
    OfferResult,
    PendingTrial,
    Receipt,
    ReceiptState,
    SettleOutcome,
    TrialOffer,
    TrialPair,
    TrialRecord,
    TrialState,
    WatermarkSource,
    WorkPriority,
)
from fused_memory.services.triage_observation import (
    JudgeMeasurement,
    ObservedAction,
    ObservedAttachRefusal,
    ObservedCallerControl,
    ObservedCheck,
    ObservedFailOpenStage,
    ObservedFault,
    ObservedKeepReason,
    ObservedOutcome,
    ShadowVerdict,
    TargetState,
    TrialMeasures,
    VerdictCall,
)
from fused_memory.services.triage_store import (
    MAX_PAGE,
    TriageStore,
    TriageStoreUnavailable,
    require_page,
)
from fused_memory.services.write_journal import (
    JournaledAdd,
    JournaledIntent,
    Mem0IntentStatus,
    Mem0WriteReceipt,
    UndecodableJournalRow,
    WriteJournal,
)

logger = logging.getLogger(__name__)

#: ``parent_reader(project_id, memory_id)``: the record as it stands now, or ``None`` when absent.
ParentReader = Callable[[str, str], Awaitable[TargetRecord | None]]
#: ``scope_of(epoch_id)``: the projects that epoch was frozen over, or ``None`` before it has a freeze.
ScopeReader = Callable[[str], Awaitable[frozenset[str] | None]]

HANDOFF_CAPACITY = 128
#: Dropped write_op_ids buffered for the store; past this a drop is counted in status() only.
DROP_ID_CAPACITY = 256
#: The categories triage runs on, so the only adds a missing trial can be owed for.
_TRIAGED_CATEGORIES = frozenset(category.value for category in MEM0_PRIMARY)
_UNFINISHED = frozenset({Mem0IntentStatus.PENDING, Mem0IntentStatus.RETRYING})


@dataclass(frozen=True, slots=True)
class TriageCapture:
    """What the handler knew about one fresh, triaged write. Its note text never appears in a repr."""

    write_key: str
    project_id: str
    agent_id: str | None
    category: str
    content: str = field(repr=False)
    decision: BandDecision
    caller_controls: frozenset[CallerControl]
    judge: JudgeMeasurement
    settings_digest: str
    judge_model: str


@dataclass(frozen=True, slots=True)
class ObserverStatus:
    """Counters since construction; offers are keyed by the store's answer."""

    attempts: int
    dropped: int
    offers: Mapping[OfferOutcome, int]
    store_faults: int
    journal_faults: int
    errors: int
    redirects_dropped: int
    running: bool
    #: Dropped writes whose ids wait to be recorded in the store.
    drops_pending_record: int
    #: Dropped writes past the id buffer's bound: counted here, never in the store.
    drops_unrecorded: int
    #: Journal reads that could not decode, each skipped as its own fault, never a wedge. It counts
    #: reads, so a settle pass re-reading a poisoned trial counts it again; the distinct, durable
    #: count is the store's per-write UNDECODABLE_JOURNAL_ROW gap.
    undecodable_reads: int
    #: Live decisions recorded on their trials (:meth:`TriageObserver.record_live`).
    live_recorded: int = 0
    #: Live reports for a write that holds no trial: its offer was dropped or found no live epoch.
    live_unenrolled: int = 0
    #: Live reports the handoff could not take, or that were still queued at close.
    live_dropped: int = 0


@dataclass(frozen=True, slots=True)
class AuditSummary:
    """One audit pass: journal adds read, the store's settle answers, and the per-write gaps it recorded.

    ``settled`` holds the store's settle answers by outcome, UNENROLLED
    included. ``gaps`` holds the per-write gaps this pass newly recorded, by
    reason, OUT_OF_SCOPE exclusions included. ``applied`` is False when the
    JOURNAL watermark moved under the pass: it then records nothing, and any
    rows it read past the winning pass's position are audited again by the
    next pass. A pass that read no row has nothing to apply, so it reports
    True.
    """

    scanned: int
    settled: Mapping[SettleOutcome, int]
    gaps: Mapping[GapReason, int]
    applied: bool


_NOTHING_AUDITED = AuditSummary(0, MappingProxyType({}), MappingProxyType({}), applied=True)


@dataclass(frozen=True, slots=True)
class ScoreSummary:
    """One scoring pass: decisions by action, and the fault that stopped it early if one did."""

    counts: Mapping[CandidateAction, int]
    stopped_by: CallFault | None
    retry_after_seconds: float | None
    #: Trials whose slot a live decision took: still pending, not a failure.
    preempted: int = 0
    #: Treated trials the live writer decides, ended with no verdict because none was reported.
    live_unrecorded: int = 0


@dataclass(frozen=True, slots=True)
class _LiveEpoch:
    """An epoch that enrolls trials, with the project scope it was frozen over."""

    epoch: EpochState
    scope: frozenset[str]

    def excludes(self, project_id: str | None) -> bool:
        """Whether *project_id* is outside the scope; a write that names no project cannot be shown to be."""
        return project_id is not None and project_id not in self.scope


@dataclass(frozen=True, slots=True)
class _Offered:
    write_op_id: str
    capture: TriageCapture
    at: datetime


@dataclass(frozen=True, slots=True)
class _Drop:
    write_op_id: str
    project_id: str
    reason: GapReason
    at: datetime


def _closed_drop(notice: _Offered) -> _Drop:
    return _Drop(notice.write_op_id, notice.capture.project_id, GapReason.OBSERVER_CLOSED, notice.at)


@dataclass(frozen=True, slots=True)
class _Redirects:
    project_id: str
    ids: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class _LiveReport:
    """The live writer's decision for one treated write; ``None`` when the candidate did not run."""

    write_op_id: str
    decision: CandidateDecision | None


def receipt_of(
    journal_receipt: Mem0WriteReceipt, *, offered_at: datetime, now: datetime, grace: timedelta,
) -> Receipt:
    """The one mapping from what the journal holds for a write_op_id to the store's :class:`Receipt`.

    Any unfinished intent is PENDING. Once every intent is terminal, the
    write is DURABLE with the union of the COMPLETED ids (none when any
    COMPLETED stamp named none, so the store reads it as ambiguous), or
    FAILED when none completed. Without intents, the write_ops row decides;
    with no trace at all the write is PENDING until *grace* after
    *offered_at*, then FAILED. ``linked_parent_id`` and
    ``related_earlier_id`` are the parent and the related-note reference's
    earlier id of the single COMPLETED intent.
    """
    write_op_id = journal_receipt.write_op_id

    def receipt(
        state: ReceiptState, ids: tuple[str, ...] = (), single: JournaledIntent | None = None,
    ) -> Receipt:
        if single is None:
            return Receipt(write_op_id, state, ids, now)
        return Receipt(write_op_id, state, ids, now, single.parent_id, single.related_earlier_id)

    intents = journal_receipt.intents
    if not intents:
        if journal_receipt.write_op_logged:
            return receipt(ReceiptState.DURABLE if journal_receipt.write_op_success else ReceiptState.FAILED)
        return receipt(ReceiptState.PENDING if now - offered_at < grace else ReceiptState.FAILED)
    if any(intent.status in _UNFINISHED for intent in intents):
        return receipt(ReceiptState.PENDING)
    completed = [intent for intent in intents if intent.status is Mem0IntentStatus.COMPLETED]
    if not completed:
        return receipt(ReceiptState.FAILED)
    single = completed[0] if len(completed) == 1 else None
    if any(intent.memory_ids is None for intent in completed):
        return receipt(ReceiptState.DURABLE, (), single)
    ids = tuple(dict.fromkeys(i for intent in completed for i in intent.memory_ids or ()))
    return receipt(ReceiptState.DURABLE, ids, single)


def _finite_or_text(value: Any) -> Any:
    if isinstance(value, float) and not math.isfinite(value):
        return repr(value)
    return value


def settings_digest(memory_service: Any) -> tuple[str, str]:
    """The sha256 of the triage settings that shaped a write, and the judge model, read live.

    Canonical JSON over the resolvers the write path itself reads, so two
    writes share a digest exactly when they were triaged under the same settings.
    """
    t_high, t_low = resolve_bands(memory_service)
    guard = resolve_attach_guard(memory_service)
    judge_model = resolve_judge_model(memory_service)
    settings = {
        'candidate_k': resolve_candidate_k(memory_service),
        't_high': t_high,
        't_low': t_low,
        'min_parent_cosine': guard.min_parent_cosine,
        'hoist_max_cosine_gap': guard.hoist_max_cosine_gap,
        'judge_provider': resolve_judge_provider(memory_service),
        'judge_model': judge_model,
        'judge_timeout': resolve_judge_timeout(memory_service),
    }
    canonical = json.dumps(
        {key: _finite_or_text(value) for key, value in settings.items()},
        sort_keys=True, separators=(',', ':'), allow_nan=False,
    )
    return hashlib.sha256(canonical.encode('utf-8')).hexdigest(), judge_model


def _utc_now() -> datetime:
    return datetime.now(UTC)


class TriageObserver:
    """Bounded handoff from the write path to the trial store. Construct, ``start()``, and ``await aclose()``.

    Drops keep their write_op_id for the store, and ``aclose`` records every write it still owns.
    """

    def __init__(
        self,
        store: TriageStore,
        *,
        parent_reader: ParentReader,
        journal: WriteJournal,
        scope_of: ScopeReader,
        clock: Callable[[], datetime] = _utc_now,
        handoff_capacity: int = HANDOFF_CAPACITY,
        read_deadline_s: float = 2.0,
        settle_grace: timedelta = timedelta(minutes=10),
        drop_id_capacity: int = DROP_ID_CAPACITY,
    ) -> None:
        if handoff_capacity < 1:
            raise ValueError(f'handoff_capacity must be positive; got {handoff_capacity}')
        if drop_id_capacity < 1:
            raise ValueError(f'drop_id_capacity must be positive; got {drop_id_capacity}')
        if read_deadline_s <= 0:
            raise ValueError(f'read_deadline_s must be positive; got {read_deadline_s}')
        if settle_grace <= timedelta(0):
            raise ValueError(f'settle_grace must be positive; got {settle_grace}')
        self._store = store
        self._parent_reader = parent_reader
        self._journal = journal
        self._scope_of = scope_of
        self._clock = clock
        self._read_deadline_s = read_deadline_s
        self._settle_grace = settle_grace
        self._queue: asyncio.Queue[_Offered | _Redirects | _LiveReport] = asyncio.Queue(maxsize=handoff_capacity)
        self._drainer: asyncio.Task[None] | None = None
        self._closed = False
        self._attempts = 0
        self._dropped = 0
        self._drop_id_capacity = drop_id_capacity
        self._drops: list[_Drop] = []
        #: write_op_ids a _flush_drops call has taken from the buffer and not yet finished with.
        self._drops_in_flush: dict[str, None] = {}
        self._drops_unrecorded = 0
        self._offers: collections.Counter[OfferOutcome] = collections.Counter()
        self._store_faults = 0
        self._journal_faults = 0
        self._errors = 0
        self._redirects_dropped = 0
        self._in_flight: _Offered | None = None
        #: write_op_ids queued in the handoff or in _process: the audit stops before their journal rows.
        self._handed_off: dict[str, None] = {}
        #: write_op_ids with a live report queued or being recorded, each with its count; settle and audit skip them.
        self._live_reports: collections.Counter[str] = collections.Counter()
        self._live_recorded = 0
        self._live_unenrolled = 0
        self._live_dropped = 0
        self._undecodable_reads = 0

    # -- the write path's side ---------------------------------------------

    def offer(self, capture: TriageCapture) -> str:
        """Hand *capture* to the drainer and return the write_op_id its write must be journaled under.

        Synchronous and never raising: a full handoff or a closed observer
        counts a drop and keeps its id for the store, and the write proceeds
        with its id regardless.
        """
        write_op_id = str(uuid.uuid4())
        self._attempts += 1
        try:
            if self._closed:
                raise asyncio.QueueFull
            self._queue.put_nowait(_Offered(write_op_id, capture, self._clock()))
            self._handed_off[write_op_id] = None
        except asyncio.QueueFull:
            self._dropped += 1
            reason = GapReason.OBSERVER_CLOSED if self._closed else GapReason.HANDOFF_FULL
            self._buffer_drops([_Drop(write_op_id, capture.project_id, reason, self._clock())])
        except Exception:  # the handler must never see an observer fault
            self._errors += 1
            logger.warning('triage observer: offer failed for write_op_id=%s', write_op_id)
        return write_op_id

    def note_redirects(self, project_id: str, ids: Sequence[str]) -> None:
        """Hand the ids a read redirected to their parents to the drainer; ids only, never text.

        Synchronous and never raising: a full handoff or a closed observer
        counts the notice as dropped.
        """
        try:
            if self._closed:
                raise asyncio.QueueFull
            self._queue.put_nowait(_Redirects(project_id, tuple(ids)))
        except asyncio.QueueFull:
            self._redirects_dropped += 1
        except Exception:  # the read path must never see an observer fault
            self._errors += 1
            logger.warning('triage observer: redirect notice failed for project_id=%s', project_id)

    def record_live(self, write_op_id: str, decision: CandidateDecision | None) -> None:
        """Hand the live writer's *decision* for *write_op_id* to the drainer, FIFO behind the write's own offer.

        Synchronous and never raising. Until the drainer has recorded it, the
        write is the observer's: settle and audit skip it. A full handoff or a
        closed observer counts the report as dropped.
        """
        try:
            if self._closed:
                raise asyncio.QueueFull
            self._queue.put_nowait(_LiveReport(write_op_id, decision))
            self._live_reports[write_op_id] += 1
        except asyncio.QueueFull:
            self._live_dropped += 1
        except Exception:  # the write path must never see an observer fault
            self._errors += 1
            logger.warning('triage observer: live report failed for write_op_id=%s', write_op_id)

    # -- lifecycle -----------------------------------------------------------

    def start(self) -> None:
        """Start the drainer on the running loop; a second start is a no-op."""
        if self._drainer is None and not self._closed:
            self._drainer = asyncio.get_running_loop().create_task(
                self._drain(), name='triage-observer-drainer',
            )

    async def drained(self) -> None:
        """Wait until every notice handed off so far has been processed."""
        await self._queue.join()

    async def aclose(self) -> None:
        """Stop accepting notices, cancel the drainer, and record every write it still owns; never raises.

        Every queued write and the one in flight become OBSERVER_CLOSED drops,
        flushed with the buffered ones in one final pass. The in-flight drop
        is buffered before the drainer is cancelled, so the write is owned by
        the observer at every instant and an audit already reading never
        sees it as missing; if its trial enrolled before the cancel landed,
        the store skips the id. When the store cannot be reached the ids stay
        buffered and the fault is counted. A second close is a no-op.
        """
        if self._closed:
            return
        self._closed = True
        in_flight = self._in_flight
        if in_flight is not None:
            self._buffer_drops([_closed_drop(in_flight)])
        drainer, self._drainer = self._drainer, None
        if drainer is not None:
            drainer.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await drainer
        closing: list[_Drop] = []
        while not self._queue.empty():
            notice = self._queue.get_nowait()
            self._queue.task_done()
            if isinstance(notice, _Offered):
                closing.append(_closed_drop(notice))
            elif isinstance(notice, _LiveReport):
                self._live_dropped += 1
            else:
                self._redirects_dropped += 1
        self._handed_off.clear()
        self._live_reports.clear()
        self._buffer_drops(closing)
        await self._counted_flush('close')

    async def _counted_flush(self, subject: str) -> None:
        """Flush the dropped ids, counting a failure as the drainer counts one; never raises."""
        try:
            await self._flush_drops()
        except TriageStoreUnavailable as exc:
            self._store_faults += 1
            logger.warning(
                'triage observer: store unavailable (%s) flushing drops at %s', exc.reason.value, subject,
            )
        except Exception as exc:  # the ids stay buffered for the next flush
            self._errors += 1
            logger.warning('triage observer: %s flushing drops at %s', type(exc).__name__, subject)

    def status(self) -> ObserverStatus:
        return ObserverStatus(
            attempts=self._attempts,
            dropped=self._dropped,
            offers=MappingProxyType(dict(self._offers)),
            store_faults=self._store_faults,
            journal_faults=self._journal_faults,
            errors=self._errors,
            redirects_dropped=self._redirects_dropped,
            running=self._drainer is not None and not self._drainer.done(),
            drops_pending_record=len(self._drops),
            drops_unrecorded=self._drops_unrecorded,
            undecodable_reads=self._undecodable_reads,
            live_recorded=self._live_recorded,
            live_unenrolled=self._live_unenrolled,
            live_dropped=self._live_dropped,
        )

    # -- dropped write_op_ids ------------------------------------------------

    def _buffer_drops(self, drops: Sequence[_Drop], *, front: bool = False) -> None:
        """Hold *drops* for the store up to the bound; the overflow is counted, its ids kept nowhere."""
        merged = [*drops, *self._drops] if front else [*self._drops, *drops]
        self._drops = merged[:self._drop_id_capacity]
        self._drops_unrecorded += len(merged) - len(self._drops)

    async def _flush_drops(self) -> None:
        """Record every buffered drop in the store by its write_op_id, under the live epoch.

        A drop in a project outside the epoch's scope is recorded as
        OUT_OF_SCOPE, any other under its own reason. The buffer is taken
        before the first await, so a drop made meanwhile waits for the next
        flush; the taken ids stay in ``_drops_in_flush`` until this flush ends,
        so a concurrent audit can see them. With no live epoch, or one not
        frozen yet, the drops are discarded; a drop older than the epoch's
        arming is not the epoch's. On a failure the drops not yet recorded go
        back to the front of the buffer, and the error propagates.
        """
        drops, self._drops = self._drops, []
        if not drops:
            return
        remaining = drops
        self._drops_in_flush.update(dict.fromkeys(drop.write_op_id for drop in drops))
        try:
            live = await self._live_epoch()
            if live is None:
                return
            by_reason: dict[GapReason, list[_Drop]] = {}
            for drop in drops:
                if drop.at >= live.epoch.armed_at:
                    reason = GapReason.OUT_OF_SCOPE if live.excludes(drop.project_id) else drop.reason
                    by_reason.setdefault(reason, []).append(drop)
            pages = [
                (reason, group[start:start + MAX_PAGE])
                for reason, group in by_reason.items()
                for start in range(0, len(group), MAX_PAGE)
            ]
            remaining = [drop for _reason, page in pages for drop in page]
            for reason, page in pages:
                await self._store.record_unenrolled(
                    live.epoch.epoch_id, reason, [drop.write_op_id for drop in page], page[0].at,
                )
                remaining = remaining[len(page):]
        except BaseException:
            self._buffer_drops(remaining, front=True)
            raise
        finally:
            for drop in drops:
                self._drops_in_flush.pop(drop.write_op_id, None)

    def _observer_owns(self, write_op_id: str) -> bool:
        """Whether the observer still owns *write_op_id*: handed off, a live report queued, buffered as a drop, or in a flush."""
        return (
            write_op_id in self._handed_off
            or write_op_id in self._live_reports
            or write_op_id in self._drops_in_flush
            or any(drop.write_op_id == write_op_id for drop in self._drops)
        )

    # -- the drainer ---------------------------------------------------------

    async def _drain(self) -> None:
        while True:
            notice = await self._queue.get()
            subject = (
                f'redirects for project_id={notice.project_id}' if isinstance(notice, _Redirects)
                else f'write_op_id={notice.write_op_id}'
            )
            try:
                if isinstance(notice, _Offered):
                    self._in_flight = notice
                    await self._process(notice)
                elif isinstance(notice, _LiveReport):
                    await self._record_live(notice)
                else:
                    await self._count_redirects(notice)
            except TriageStoreUnavailable as exc:
                self._store_faults += 1
                logger.warning(
                    'triage observer: store unavailable (%s) for %s', exc.reason.value, subject,
                )
            except Exception as exc:  # one bad notice must not stop the drainer
                self._errors += 1
                logger.warning('triage observer: %s processing %s', type(exc).__name__, subject)
            finally:
                self._in_flight = None
                if isinstance(notice, _Offered):
                    self._handed_off.pop(notice.write_op_id, None)
                elif isinstance(notice, _LiveReport):
                    self._live_reports[notice.write_op_id] -= 1
                    if self._live_reports[notice.write_op_id] <= 0:
                        del self._live_reports[notice.write_op_id]
                self._queue.task_done()

    async def _record_live(self, notice: _LiveReport) -> None:
        """Finish the trial of *notice*'s write with the live verdict; a write with no trial is counted unenrolled."""
        evidence = await self._store.trial_evidence(notice.write_op_id)
        if evidence is None:
            self._live_unenrolled += 1
            logger.debug('triage observer: live report for write_op_id=%s holds no trial', notice.write_op_id)
            return
        decision = notice.decision
        await self._store.finish_work(evidence.record.key, verdict=None if decision is None else _verdict(decision))
        self._live_recorded += 1

    async def _count_redirects(self, notice: _Redirects) -> None:
        epoch = await self._store.current_epoch()
        if epoch is None or epoch.phase not in TRIAL_PHASES or not notice.ids:
            return
        await self._store.count_redirects(epoch.epoch_id, notice.ids)

    async def _live_epoch(self) -> _LiveEpoch | None:
        """The current epoch while it enrolls trials; None when there is none, or it is armed but not frozen yet."""
        epoch = await self._store.current_epoch()
        if epoch is None or epoch.phase not in TRIAL_PHASES:
            return None
        scope = await self._scope_of(epoch.epoch_id)
        return None if scope is None else _LiveEpoch(epoch, scope)

    async def _process(self, notice: _Offered) -> None:
        # Other writes' drops: a fault recording them leaves them buffered, never costs this notice its trial.
        await self._counted_flush('drain')
        live = await self._live_epoch()
        if live is None:
            self._offers[OfferOutcome.NO_LIVE_EPOCH] += 1
            return
        epoch, capture = live.epoch, notice.capture
        if live.excludes(capture.project_id):
            await self._store.record_unenrolled(
                epoch.epoch_id, GapReason.OUT_OF_SCOPE, (notice.write_op_id,), notice.at,
            )
            return
        target_state, target = await self._read_target(capture)
        child_sha256 = text_sha256(capture.content)
        pair = None
        if target_state is TargetState.READ and target is not None and not capture.caller_controls:
            pair = TrialPair(
                parent_id=target.memory_id,
                parent_sha256=text_sha256(target.text),
                child_sha256=child_sha256,
                parent_text=target.text,
                child_text=capture.content,
            )
        offer = TrialOffer(
            epoch_id=epoch.epoch_id,
            phase_version=epoch.version,
            write_key=capture.write_key,
            write_op_id=notice.write_op_id,
            project_id=capture.project_id,
            priority=WorkPriority.LIVE,
            at=notice.at,
            pair=pair,
            measures=_measures(capture, target_state, child_sha256),
        )
        result = await self._store.offer(offer)
        if await self._settled_prior(result):
            result = await self._store.offer(offer)
        if result.outcome is OfferOutcome.SAME_LIFETIME:
            await self._store.record_unenrolled(
                epoch.epoch_id, GapReason.LIFETIME_TAKEN, (notice.write_op_id,), notice.at,
            )
        self._offers[result.outcome] += 1
        logger.debug(
            'triage observer: write_op_id=%s offer=%s target=%s',
            notice.write_op_id, result.outcome.value, target_state.value,
        )

    async def _settled_prior(self, result: OfferResult) -> bool:
        """Settle a still-OFFERED prior of the same lifetime from the journal, once; whether it was tried.

        A write that failed lets a retry of the same key be a fresh write, but
        the store only knows the prior failed once a receipt says so.
        """
        prior = result.trial
        if result.outcome is not OfferOutcome.SAME_LIFETIME or prior is None:
            return False
        if prior.state is not TrialState.OFFERED:
            return False
        receipt = await self._receipt(prior.write_op_id, prior.offered_at)
        await self._store.settle(receipt)
        return True

    async def _receipt(self, write_op_id: str, offered_at: datetime) -> Receipt:
        """The store's receipt for *write_op_id*; an undecodable row is counted apart from a journal fault."""
        try:
            journaled = await self._journal.mem0_receipt(write_op_id)
        except UndecodableJournalRow as exc:
            self._undecodable_reads += 1
            logger.warning(
                'triage observer: journal row of write_op_id=%s does not decode (%s); skipped',
                write_op_id, exc.cause,
            )
            raise
        except Exception:
            self._journal_faults += 1
            raise
        return receipt_of(
            journaled, offered_at=offered_at, now=self._clock(), grace=self._settle_grace,
        )

    # -- explicit passes ---------------------------------------------------

    async def settle_offered(self, limit: int) -> Mapping[SettleOutcome, int]:
        """Settle up to *limit* OFFERED trials, oldest first, from the journal; counts by outcome.

        A journal read failure ends the pass: what was settled before it stays
        settled. A trial whose journal row does not decode is that row's
        fault: each read of it is counted in ``status().undecodable_reads``
        (so every pass that re-reads it counts it again), the trial stays
        OFFERED, and the pass goes on to the next trial; the store's receipt
        expiry ends it if the row never decodes. A trial whose write the
        observer still owns (a live report not yet recorded) is skipped, so it
        settles only once its live verdict is on it.
        """
        counts: collections.Counter[SettleOutcome] = collections.Counter()
        for trial in await self._store.unsettled(limit):
            if self._observer_owns(trial.write_op_id):
                continue
            try:
                receipt = await self._receipt(trial.write_op_id, trial.offered_at)
            except UndecodableJournalRow:
                continue
            except Exception as exc:  # an unreadable journal leaves trials OFFERED
                logger.warning('triage observer: journal read %s; settle pass ended', type(exc).__name__)
                break
            counts[(await self._store.settle(receipt)).outcome] += 1
        return MappingProxyType(dict(counts))

    async def audit_journal(self, limit: int) -> AuditSummary:
        """Reconcile up to *limit* journaled adds past the JOURNAL watermark against the trials.

        *limit* is one store page (1 to ``MAX_PAGE``), refused with
        ValueError before anything is flushed, read or settled. Adds younger
        than the settle grace wait. A known write is settled from its
        receipt; an add owed an offer with no trial is one per-write gap
        (:func:`_row_gap` names which, OUT_OF_SCOPE for a project the epoch
        excludes), counted once per write_op_id; at most one per row read, so a
        pass's gaps always fit one page. The gaps and the JOURNAL watermark
        covering them persist as one unit, so a journal range is audited at
        most once and a reopen never recounts; ``applied`` in the summary says
        whether this pass was that once.

        The pass reads nothing while a dropped id is not yet recorded, nor
        while the epoch has no freeze: the watermark then stays, so its rows
        are judged once the scope is known. It stops just before a row whose
        write the observer still owns (handed off, or its drop buffered or in a
        flush), so that write is audited once enrolled or recorded, never
        counted missing first.
        """
        require_page(limit)
        await self._counted_flush('audit')
        if self._drops or self._drops_in_flush:
            return _NOTHING_AUDITED
        live = await self._live_epoch()
        if live is None:
            return _NOTHING_AUDITED
        epoch = live.epoch
        after = (await self._store.watermarks(epoch.epoch_id)).get(WatermarkSource.JOURNAL, 0)
        now = self._clock()
        try:
            rows = await self._journal.scan_mcp_and_interrupted_adds(
                after_rowid=after, created_before=now - self._settle_grace, limit=limit,
            )
        except Exception:
            self._journal_faults += 1
            raise
        settled: collections.Counter[SettleOutcome] = collections.Counter()
        gap_ids: dict[GapReason, dict[str, None]] = {}
        read = 0
        for row in rows:
            if self._observer_owns(row.write_op_id):
                break
            read += 1
            outcome: SettleOutcome | None
            try:
                receipt = await self._receipt(row.write_op_id, row.created_at)
            except UndecodableJournalRow:
                outcome = None
            else:
                outcome = (await self._store.settle(receipt)).outcome
                if outcome is not SettleOutcome.UNKNOWN_WRITE_OP:
                    settled[outcome] += 1
            reason = _row_gap(row, live, outcome)
            if reason is not None:
                gap_ids.setdefault(reason, {})[row.write_op_id] = None
        if not read:
            return _NOTHING_AUDITED
        result = await self._store.record_journal_audit(JournalAudit(
            epoch_id=epoch.epoch_id, after=after, position=rows[read - 1].rowid,
            gaps={reason: tuple(ids) for reason, ids in gap_ids.items()}, at=now,
        ))
        return AuditSummary(read, MappingProxyType(dict(settled)), result.recorded, applied=result.applied)

    async def score_pending(
        self, lane: CandidateLane, *, limit: int, decided_live: Callable[[TrialRecord], Awaitable[bool]],
    ) -> ScoreSummary:
        """Run the candidate on up to *limit* settled, linked trials through *lane*'s background admission.

        Each decision is kept as a :class:`ShadowVerdict` and finishes the
        trial's work. A throttle, an exhausted quota or a refused key starts
        no further work, nor does a lane that live work has backed off; the
        summary names a stopping fault with any Retry-After. A trial whose slot
        a live decision took stays pending and is counted as preempted; one
        the lane backed off before its call stays pending and ends the pass. A
        trial *decided_live* names is the live writer's to decide, never the
        candidate's here: still pending, it has no live verdict, so its work
        ends without one and is counted as live_unrecorded. Those trials are
        ended before any scoring starts, so a store failure there reaches the
        caller as itself.
        """
        scorable, live_unrecorded = await self._end_decided_live(limit, decided_live)
        # Paces this pass to the lane's budget, so a stop is seen before the next trial starts.
        turns = asyncio.Semaphore(CANDIDATE_REQUESTS_IN_FLIGHT)
        counts: collections.Counter[CandidateAction] = collections.Counter()
        stop: list[CandidateDecision] = []
        halted = False
        preempted = 0

        async def score(pending: PendingTrial) -> None:
            nonlocal halted, preempted
            try:
                decision = await self._score_one(pending, lane)
            except Exception as exc:  # a fault ends the pass; the trial stays pending
                halted = True
                if isinstance(exc, TriageStoreUnavailable):
                    self._store_faults += 1
                else:
                    self._errors += 1
                logger.warning(
                    'triage observer: %s scoring write_op_id=%s; score pass ended',
                    type(exc).__name__, pending.trial.write_op_id,
                )
                return
            finally:
                turns.release()
            if decision is Admission.PREEMPTED:
                preempted += 1
            elif decision is Admission.BACKING_OFF:
                halted = True
            elif decision is not None and not isinstance(decision, Admission):
                counts[decision.action] += 1
                if any(call.fault in STOPPING_FAULTS for call in decision.calls):
                    stop.append(decision)

        async with asyncio.TaskGroup() as group:
            for pending in scorable:
                await turns.acquire()
                if stop or halted or lane.shedding:
                    turns.release()
                    break
                group.create_task(score(pending))
        return dataclasses.replace(
            _score_summary(counts, stop), preempted=preempted, live_unrecorded=live_unrecorded,
        )

    async def _end_decided_live(
        self, limit: int, decided_live: Callable[[TrialRecord], Awaitable[bool]],
    ) -> tuple[list[PendingTrial], int]:
        """The scorable trials among up to *limit* pending ones, and how many *decided_live* named; those end here unscored."""
        scorable: list[PendingTrial] = []
        ended = 0
        for pending in await self._store.pending_work(limit):
            if await decided_live(pending.trial):
                await self._store.finish_work(pending.trial.key)
                ended += 1
            else:
                scorable.append(pending)
        return scorable, ended

    async def _score_one(self, pending: PendingTrial, lane: CandidateLane) -> CandidateDecision | Admission | None:
        trial, pair = pending.trial, pending.pair
        evidence = await self._store.trial_evidence(trial.write_op_id)
        measures = None if evidence is None else evidence.measures
        if measures is None:
            await self._store.finish_work(trial.key)
            return None
        request = CandidateRequest(
            decision=BandDecision(
                measures.outcome.value, pair.parent_id, measures.similarity,
                measures.t_high, measures.t_low,
            ),
            child_text=pair.child_text,
            target=TargetRecord(pair.parent_id, pair.parent_text),
            caller_controls=frozenset(CallerControl(c.value) for c in measures.caller_controls),
        )
        decision = await lane.decide_background(request)
        if isinstance(decision, Admission):
            return decision
        await self._store.finish_work(trial.key, verdict=_verdict(decision))
        logger.debug(
            'triage observer: scored write_op_id=%s action=%s',
            trial.write_op_id, decision.action.value,
        )
        return decision

    async def _read_target(self, capture: TriageCapture) -> tuple[TargetState, TargetRecord | None]:
        canonical_id = capture.decision.canonical_id
        if canonical_id is None:
            return TargetState.NOT_ATTACHED, None
        try:
            async with asyncio.timeout(self._read_deadline_s):
                record = await self._parent_reader(capture.project_id, canonical_id)
        except Exception as exc:  # any read failure is a READ_FAILED target
            logger.debug(
                'triage observer: parent read %s for canonical_id=%s',
                type(exc).__name__, canonical_id,
            )
            return TargetState.READ_FAILED, None
        if record is None or record.memory_id != canonical_id:
            return TargetState.MISSING, None
        if record.parent_id is not None:
            return TargetState.REPARENTED, None
        return TargetState.READ, record


def _owed_offer(row: JournaledAdd, epoch: EpochState) -> bool:
    """Whether the journaled add *row* was owed an offer under *epoch*: the one home of audit eligibility.

    A triaged category, created at or after the epoch was armed.
    """
    return row.category in _TRIAGED_CATEGORIES and row.created_at >= epoch.armed_at


def _row_gap(row: JournaledAdd, live: _LiveEpoch, outcome: SettleOutcome | None) -> GapReason | None:
    """The per-write gap the audited *row* is under *live*, or None; *outcome* None means it did not decode.

    Only an add owed an offer with no trial is a gap. In a project the epoch
    excludes it is OUT_OF_SCOPE, whatever became of the row. In any other, its
    row not decoding is UNDECODABLE_JOURNAL_ROW (the store skips it if the
    write holds a trial); otherwise it is MISSING_OFFER when its write_ops row
    landed, and INTERRUPTED when it did not, since a process death or a
    recovery path left only its intent.
    """
    if outcome is not None and outcome is not SettleOutcome.UNKNOWN_WRITE_OP:
        return None
    if not _owed_offer(row, live.epoch):
        return None
    if live.excludes(row.project_id):
        return GapReason.OUT_OF_SCOPE
    if outcome is None:
        return GapReason.UNDECODABLE_JOURNAL_ROW
    return GapReason.MISSING_OFFER if row.write_op_logged else GapReason.INTERRUPTED


def _measures(capture: TriageCapture, target_state: TargetState, child_sha256: str) -> TrialMeasures:
    decision = capture.decision
    source_id = decision.attach_source_id
    return TrialMeasures(
        category=capture.category,
        caller_controls=frozenset(ObservedCallerControl(c.value) for c in capture.caller_controls),
        outcome=ObservedOutcome(decision.outcome),
        canonical_id=decision.canonical_id,
        source_id=source_id,
        hoisted=(
            decision.canonical_id is not None and source_id is not None
            and decision.canonical_id != source_id
        ),
        similarity=decision.similarity,
        t_high=decision.t_high,
        t_low=decision.t_low,
        fail_open_stage=(
            None if decision.fail_open_stage is None
            else ObservedFailOpenStage(decision.fail_open_stage.value)
        ),
        attach_refusals=frozenset(ObservedAttachRefusal(r.value) for r in decision.attach_refusals),
        judge=capture.judge,
        target_state=target_state,
        child_sha256=child_sha256,
        settings_digest=capture.settings_digest,
        judge_model=capture.judge_model,
        agent_id=capture.agent_id,
    )


def _verdict(decision: CandidateDecision) -> ShadowVerdict:
    return ShadowVerdict(
        action=ObservedAction(decision.action.value),
        keep_reason=None if decision.keep_reason is None else ObservedKeepReason(decision.keep_reason.value),
        keep_check=None if decision.keep_check is None else ObservedCheck(decision.keep_check.value),
        critical_path_seconds=max(0.0, decision.critical_path_seconds),
        spend_usd=decision.spend_usd,
        spend_is_bound=decision.spend_is_bound,
        policy_digest=decision.policy_digest,
        calls=tuple(
            VerdictCall(
                check=ObservedCheck(call.check.value),
                fault=None if call.fault is None else ObservedFault(call.fault.value),
                passed=call.passed,
                latency_seconds=max(0.0, call.latency_seconds),
                input_tokens=None if call.usage is None else call.usage.input_tokens,
                output_tokens=None if call.usage is None else call.usage.output_tokens,
            )
            for call in decision.calls
        ),
    )


def _score_summary(
    counts: Mapping[CandidateAction, int], stopped: Sequence[CandidateDecision],
) -> ScoreSummary:
    faults = [call for decision in stopped for call in decision.calls if call.fault in STOPPING_FAULTS]
    if not faults:
        return ScoreSummary(MappingProxyType(dict(counts)), None, None)
    waits = [call.retry_after_seconds for call in faults if call.retry_after_seconds is not None]
    return ScoreSummary(
        MappingProxyType(dict(counts)), faults[0].fault, max(waits) if waits else None,
    )
