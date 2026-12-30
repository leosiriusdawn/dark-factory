"""The rollout controller's supervised tick: the observer's passes and the candidate's back-off (PRD write-triage-shadow §6, leaf η).

:class:`WorkerPasses` runs one bounded tick over the γ observer's public
passes (``server/triage_observer.py::TriageObserver``): settle OFFERED trials
from the journal, audit one journal page, score pending linked trials (never
a treated trial, by the phases of its own epoch, which the live writer
decides), check up to :data:`SEPARATIONS_PER_TICK` settled separations against
the live stores (``server/triage_separation_checks.py``), write the latency
samples requests buffered (``server/triage_latency.py``), and purge what
retention has expired. Each pass runs under its own
deadline, and a tick never raises: any other failure is named, by exception class only,
in the beat detail. :class:`StoreLossWatch` decides when a store that cannot
answer is the STORE_LOST fault: at once for a closed, unreadable, refused or
foreign-schema store, and after ``failure_latch`` consecutive ticks for one
that was only busy or slow.

The candidate's budget and back-off live in the controller's one
``server/triage_candidate_lane.py::CandidateLane``, shared with the live
writer: a live throttle sheds the next scoring pass, live failures count
toward PROBE_FAILURES, and a refused key from either reads AUTH_LOST. Each
tick notes the current epoch on the lane, which clears both for a new one. A scoring pass enters the lane's background admission (full, shed, or a
single probe) and folds its result once, through that admission. A candidate
failure is a scoring pass ended by a stopping fault (throttle, exhausted quota,
refused key), by an error, or by the pass deadline. A call that times out
inside the candidate's own budget is the candidate keeping the baseline as
LATE, not a failed pass: coverage counts
it at evaluation. :class:`SaturationWatch` times continuous queue saturation.

Nothing here transitions an epoch or writes a control: the controller
(``server/triage_controller.py``) records the beat and latches
:attr:`TickReport.faults`. The beat detail holds counts, enum values and
instants only, never note text. Operations: ``OPERATIONS.md``
§"Write-triage rollout controller (PRD write-triage-shadow η)".
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import math
from collections.abc import Awaitable, Callable, Collection, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, TypeVar

from fused_memory.config.triage_rollout import TriageRolloutConfig
from fused_memory.maintenance.triage_cohort import Arm
from fused_memory.maintenance.triage_rollout_status import (
    PRODUCER_ATTEMPTS,
    PRODUCER_JOURNAL_ADDS,
    PRODUCER_RUNNING,
)
from fused_memory.server.triage_candidate import CANDIDATE_POLICY
from fused_memory.server.triage_candidate_lane import (
    CANDIDATE_REQUESTS_IN_FLIGHT,
    STOPPING_FAULTS,
    BackgroundPass,
    CandidateLane,
    ScoreMode,
    ScoreResult,
)
from fused_memory.server.triage_evaluation import trial_arms
from fused_memory.server.triage_latency import LatencyLog
from fused_memory.server.triage_observer import (
    ObserverStatus,
    ScoreSummary,
    TriageObserver,
)
from fused_memory.server.triage_separation_checks import SeparationChecks
from fused_memory.services.triage_controls import ControlFault
from fused_memory.services.triage_evidence import TriageLimits, TrialRecord
from fused_memory.services.triage_store import (
    TriageStore,
    TriageStoreUnavailable,
    UnavailableReason,
)

logger = logging.getLogger(__name__)

_T = TypeVar('_T')

#: Each check is a search and up to three reads of the stores live traffic uses, so one tick takes few.
SEPARATIONS_PER_TICK = 8


@dataclass
class SaturationWatch:
    """How long the pending queue has been at capacity without a break."""

    latch_seconds: float
    since: datetime | None = None

    def observe(self, saturated: bool, now: datetime) -> bool:
        """Whether saturation has now lasted *latch_seconds*; a reading below capacity resets the window."""
        if not saturated:
            self.since = None
            return False
        if self.since is None:
            self.since = now
        return now - self.since >= timedelta(seconds=self.latch_seconds)


@dataclass
class StoreLossWatch:
    """How many consecutive ticks the store has failed only transiently; when its failures are STORE_LOST."""

    failure_latch: int
    streak: int = 0

    def observe(self, reasons: Collection[UnavailableReason]) -> bool:
        """Fold one tick's store failures in: whether they latch STORE_LOST.

        Any non-transient reason latches at once. A tick failing only
        transiently extends the streak, which latches at *failure_latch*. A
        tick with no store failure resets it.
        """
        if any(not reason.transient for reason in reasons):
            return True
        if not reasons:
            self.streak = 0
            return False
        self.streak += 1
        return self.streak >= self.failure_latch


@dataclass(frozen=True, slots=True)
class TickReport:
    """One tick: the PRODUCER beat's text-free detail, the faults it found, and whether scoring was shed."""

    beat_detail: Mapping[str, Any]
    faults: frozenset[ControlFault]
    shed: bool


@dataclass
class _Tick:
    detail: dict[str, Any] = field(default_factory=dict)
    faults: set[ControlFault] = field(default_factory=set)
    errors: dict[str, str] = field(default_factory=dict)
    #: The passes a store that could not answer ended, each with its reason.
    store_failures: dict[str, UnavailableReason] = field(default_factory=dict)
    shed: bool = False


def _counts(mapping: Mapping[Any, int]) -> dict[str, int]:
    return {key.value: count for key, count in mapping.items()}


def _observer_detail(status: ObserverStatus, journal_adds: int) -> dict[str, Any]:
    return {
        PRODUCER_RUNNING: status.running,
        PRODUCER_ATTEMPTS: status.attempts,
        PRODUCER_JOURNAL_ADDS: journal_adds,
        'dropped': status.dropped,
        'offers': _counts(status.offers),
        'store_faults': status.store_faults,
        'journal_faults': status.journal_faults,
        'errors': status.errors,
        'redirects_dropped': status.redirects_dropped,
        'drops_pending_record': status.drops_pending_record,
        'drops_unrecorded': status.drops_unrecorded,
        'undecodable_reads': status.undecodable_reads,
        'live_recorded': status.live_recorded,
        'live_unenrolled': status.live_unenrolled,
        'live_dropped': status.live_dropped,
    }


class _TreatedTrials:
    """Whether a trial is a treated write by its own epoch's phases; each epoch's history is read once per pass."""

    def __init__(self, store: TriageStore) -> None:
        self._store = store
        self._arms: dict[str, Callable[[TrialRecord], Arm]] = {}

    async def __call__(self, record: TrialRecord) -> bool:
        arm = self._arms.get(record.epoch_id)
        if arm is None:
            changes = await self._store.transitions(record.epoch_id)
            arm = self._arms[record.epoch_id] = trial_arms({change.version: change.to_phase for change in changes})
        return arm(record) is Arm.TREATED


def _score_result(
    summary: ScoreSummary | None, tick: _Tick, before: ObserverStatus, after: ObserverStatus,
) -> ScoreResult:
    """How the back-off reads one pass; a pass a store failure ended is the store's finding (see StoreLossWatch), not a candidate failure."""
    if summary is None:
        failed = 'score' in tick.errors and 'score' not in tick.store_failures
        return ScoreResult.FAILURE if failed else ScoreResult.IDLE
    if summary.stopped_by in STOPPING_FAULTS:
        return ScoreResult.FAILURE
    if after.errors > before.errors or after.store_faults > before.store_faults:
        return ScoreResult.FAILURE
    return ScoreResult.SUCCESS if sum(summary.counts.values()) else ScoreResult.IDLE


class WorkerPasses:
    """One supervised tick over the store, the observer and the shared candidate lane; see the module docstring."""

    def __init__(
        self,
        store: TriageStore,
        observer: TriageObserver,
        lane: CandidateLane,
        *,
        checks: SeparationChecks,
        latency: LatencyLog,
        config: TriageRolloutConfig,
        limits: TriageLimits | None = None,
        score_deadline_seconds: float | None = None,
    ) -> None:
        if score_deadline_seconds is not None and score_deadline_seconds <= 0:
            raise ValueError(f'score_deadline_seconds must be positive; got {score_deadline_seconds}')
        self._store = store
        self._observer = observer
        self._lane = lane
        self._checks = checks
        self._latency = latency
        self._page = config.pass_page
        self._store_deadline = config.store_deadline_seconds
        self._capacity = (TriageLimits() if limits is None else limits).pending_capacity
        self._score_deadline = score_deadline_seconds
        self.saturation = SaturationWatch(config.saturation_latch_seconds)
        self.store_loss = StoreLossWatch(config.failure_latch)
        self._journal_adds = 0

    def _score_bound(self, limit: int) -> float:
        """The scoring pass's deadline: the candidate's budget for each round of in-flight trials, plus a store bound."""
        if self._score_deadline is not None:
            return self._score_deadline
        rounds = math.ceil(limit / CANDIDATE_REQUESTS_IN_FLIGHT)
        return CANDIDATE_POLICY.budget_seconds * rounds + self._store_deadline

    async def _bounded(
        self, tick: _Tick, name: str, deadline: float, call: Callable[[], Awaitable[_T]],
    ) -> _T | None:
        """*call* under *deadline*; any failure is named in *tick*, and a store failure's reason is kept per pass.

        Whether those reasons are STORE_LOST is decided once per tick, by
        :meth:`_judge_store_loss`.
        """
        try:
            async with asyncio.timeout(deadline):
                return await call()
        except TriageStoreUnavailable as exc:
            tick.store_failures[name] = exc.reason
            tick.errors[name] = exc.reason.value
        except Exception as exc:  # a pass's failure is the tick's finding, never the worker's death
            tick.errors[name] = type(exc).__name__
        logger.warning('triage worker: %s pass failed (%s)', name, tick.errors[name])
        return None

    def _judge_store_loss(self, tick: _Tick) -> None:
        if self.store_loss.observe(tuple(tick.store_failures.values())):
            tick.faults.add(ControlFault.STORE_LOST)

    def producer_detail(self) -> dict[str, Any]:
        """The observer's live running, attempts and journal-adds fields, read without running any pass."""
        return _observer_detail(self._observer.status(), self._journal_adds)

    async def reconcile(self) -> TickReport:
        """Settle and audit once, each bounded, with no candidate call; never raises.

        The controller's startup reconciliation: what a crash left owed is
        settled before the first tick, without spending the candidate's budget
        while the server starts.
        """
        tick = _Tick()
        await self._settle_and_audit(tick)
        self._judge_store_loss(tick)
        tick.detail['pass_errors'] = dict(tick.errors)
        return TickReport(tick.detail, frozenset(tick.faults), shed=False)

    async def _settle_and_audit(self, tick: _Tick) -> None:
        page, deadline = self._page, self._store_deadline
        settled = await self._bounded(tick, 'settle', deadline, lambda: self._observer.settle_offered(page))
        tick.detail['settled'] = {} if settled is None else _counts(settled)
        audit = await self._bounded(tick, 'audit', deadline, lambda: self._observer.audit_journal(page))
        scanned = 0 if audit is None else audit.scanned
        self._journal_adds += scanned
        tick.detail['scanned'] = scanned
        tick.detail['audit_gaps'] = {} if audit is None else _counts(audit.gaps)

    async def run_tick(self, now: datetime) -> TickReport:
        """Settle, audit, score, check separations, write latency samples and purge once at *now*, each pass bounded; never raises."""
        tick = _Tick()
        page, deadline = self._page, self._store_deadline
        await self._settle_and_audit(tick)
        await self._score(tick)
        checked = await self._bounded(
            tick, 'separations', deadline * (SEPARATIONS_PER_TICK + 1),
            lambda: self._checks.run(SEPARATIONS_PER_TICK),
        )
        tick.detail['separations'] = {} if checked is None else dataclasses.asdict(checked)
        written = await self._bounded(tick, 'latency', deadline, self._latency.flush)
        tick.detail['latency'] = {'written': written or 0, 'dropped': self._latency.status().dropped}
        purged = await self._bounded(
            tick, 'purge', deadline, lambda: self._store.purge_expired(now, limit=page),
        )
        tick.detail['purged'] = {} if purged is None else {
            'pair_texts_deleted': purged.pair_texts_deleted,
            'receipts_expired': purged.receipts_expired,
            'more_remaining': purged.more_remaining,
            'wal_truncated': purged.wal_truncated,
        }
        await self._queue(tick, now)
        self._judge_store_loss(tick)
        tick.detail.update(_observer_detail(self._observer.status(), self._journal_adds))
        tick.detail['candidate'] = self._lane.as_detail()
        tick.detail['shed'] = tick.shed
        tick.detail['pass_errors'] = dict(tick.errors)
        return TickReport(tick.detail, frozenset(tick.faults), tick.shed)

    async def _score(self, tick: _Tick) -> None:
        tick.detail['scored'] = {}
        await self._enter_epoch(tick)
        async with self._lane.background_pass() as scoring:
            tick.shed = scoring.mode is ScoreMode.SHED
            if not tick.shed:
                await self._score_pass(tick, scoring, limit=1 if scoring.mode is ScoreMode.PROBE else self._page)
        if self._lane.latched:
            tick.faults.add(ControlFault.PROBE_FAILURES)
        if self._lane.auth_lost:
            tick.faults.add(ControlFault.AUTH_LOST)

    async def _enter_epoch(self, tick: _Tick) -> None:
        """Note the current epoch on the lane; an unreadable one leaves the lane's note as it was."""
        epoch = await self._bounded(tick, 'lane_epoch', self._store_deadline, self._store.current_epoch)
        if 'lane_epoch' not in tick.errors:
            self._lane.enter_epoch(None if epoch is None else epoch.epoch_id)

    async def _score_pass(self, tick: _Tick, scoring: BackgroundPass, *, limit: int) -> None:
        before = self._observer.status()
        summary = await self._bounded(
            tick, 'score', self._score_bound(limit),
            lambda: self._observer.score_pending(self._lane, limit=limit, decided_live=_TreatedTrials(self._store)),
        )
        result = _score_result(summary, tick, before, self._observer.status())
        if summary is not None:
            tick.detail['scored'] = _counts(summary.counts)
            tick.detail['preempted'] = summary.preempted
            tick.detail['live_unrecorded'] = summary.live_unrecorded
        scoring.fold(
            result,
            retry_after_seconds=None if summary is None else summary.retry_after_seconds,
            stopped_by=None if summary is None else summary.stopped_by,
        )

    async def _queue(self, tick: _Tick, now: datetime) -> None:
        """The pending count and the live epoch's watermarks; saturation is timed only on a count that was read."""
        deadline = self._store_deadline
        pending = await self._bounded(tick, 'pending_count', deadline, self._store.pending_count)
        tick.detail['pending_count'] = pending
        if pending is not None and self.saturation.observe(pending >= self._capacity, now):
            tick.faults.add(ControlFault.SATURATION)
        epoch = await self._bounded(tick, 'epoch', deadline, self._store.current_epoch)
        marks = None if epoch is None else await self._bounded(
            tick, 'watermarks', deadline, lambda: self._store.watermarks(epoch.epoch_id),
        )
        tick.detail['watermarks'] = {} if marks is None else _counts(marks)
