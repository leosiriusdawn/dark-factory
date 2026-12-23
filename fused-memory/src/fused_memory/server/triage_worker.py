"""The rollout controller's supervised tick: the observer's passes and the candidate's back-off (PRD write-triage-shadow §6, leaf η).

:class:`WorkerPasses` runs one bounded tick over the γ observer's public
passes (``server/triage_observer.py::TriageObserver``): settle OFFERED trials
from the journal, audit one journal page, score pending linked trials, and
purge what retention has expired. Each pass runs under its own deadline, and
a tick never raises: any other failure is named, by exception class only,
in the beat detail. :class:`StoreLossWatch` decides when a store that cannot
answer is the STORE_LOST fault: at once for a closed, unreadable, refused or
foreign-schema store, and after ``failure_latch`` consecutive ticks for one
that was only busy or slow.

:class:`CandidateBackoff` is the one home of the PRD's candidate back-off. One
candidate 429 keeps the baseline (the observer records its verdict) and sheds
scoring for at least ``throttle_floor_seconds`` or the longer Retry-After.
Scoring then reopens with a single probe. ``failure_latch`` consecutive
failures latch PROBE_FAILURES. A candidate failure is a scoring pass ended by
a stopping fault (throttle, exhausted quota, refused key), by an error, or by
the pass deadline. A call that times out inside the candidate's own budget is
the candidate keeping the baseline as LATE, not a failed pass: coverage counts
it at evaluation. :class:`SaturationWatch` times continuous queue saturation.

Nothing here transitions an epoch or writes a control: the controller
(``server/triage_controller.py``) records the beat and latches
:attr:`TickReport.faults`. The beat detail holds counts, enum values and
instants only, never note text. Operations: ``OPERATIONS.md``
§"Write-triage rollout controller (PRD write-triage-shadow η)".
"""

from __future__ import annotations

import asyncio
import logging
import math
from collections.abc import Awaitable, Callable, Collection, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any, TypeVar

from fused_memory.config.triage_rollout import TriageRolloutConfig
from fused_memory.llm.openai_responses import ResponsesCall
from fused_memory.maintenance.triage_rollout_status import (
    PRODUCER_ATTEMPTS,
    PRODUCER_JOURNAL_ADDS,
    PRODUCER_RUNNING,
)
from fused_memory.server.triage_candidate import CANDIDATE_POLICY, CallFault
from fused_memory.server.triage_observer import (
    SCORE_CONCURRENCY,
    STOPPING_FAULTS,
    ObserverStatus,
    ScoreSummary,
    TriageObserver,
)
from fused_memory.services.triage_controls import ControlFault
from fused_memory.services.triage_evidence import TriageLimits
from fused_memory.services.triage_store import (
    TriageStore,
    TriageStoreUnavailable,
    UnavailableReason,
)

logger = logging.getLogger(__name__)

_T = TypeVar('_T')


class ScoreMode(StrEnum):
    """What the next scoring pass may do."""

    #: A full page.
    SCORE = 'score'
    #: Backed off: no candidate call at all.
    SHED = 'shed'
    #: Reopening: exactly one trial.
    PROBE = 'probe'


class ScoreResult(StrEnum):
    """What one scoring pass came to, as the back-off reads it."""

    SUCCESS = 'success'
    FAILURE = 'failure'
    #: Nothing was scored and nothing failed: the back-off stands as it was.
    IDLE = 'idle'


@dataclass
class CandidateBackoff:
    """The candidate's back-off and failure latch, a pure state machine on the caller's clock."""

    floor_seconds: float
    failure_latch: int
    failures: int = 0
    reopen_at: datetime | None = None

    @classmethod
    def from_config(cls, config: TriageRolloutConfig) -> CandidateBackoff:
        return cls(floor_seconds=config.throttle_floor_seconds, failure_latch=config.failure_latch)

    def mode(self, now: datetime) -> ScoreMode:
        if self.reopen_at is None:
            return ScoreMode.SCORE
        return ScoreMode.SHED if now < self.reopen_at else ScoreMode.PROBE

    def record(self, result: ScoreResult, now: datetime, *, retry_after_seconds: float | None = None) -> None:
        """Fold one pass's *result* in: a failure backs off, a success reopens, idle changes nothing."""
        if result is ScoreResult.FAILURE:
            self.failures += 1
            wait = max(self.floor_seconds, retry_after_seconds or 0.0)
            self.reopen_at = now + timedelta(seconds=wait)
        elif result is ScoreResult.SUCCESS:
            self.failures = 0
            self.reopen_at = None

    @property
    def latched(self) -> bool:
        return self.failures >= self.failure_latch

    def as_detail(self, now: datetime) -> dict[str, Any]:
        return {
            'mode': self.mode(now).value,
            'failures': self.failures,
            'reopen_at': None if self.reopen_at is None else self.reopen_at.isoformat(),
        }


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
    }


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
    """One supervised tick over the store, the observer and the candidate's transport; see the module docstring."""

    def __init__(
        self,
        store: TriageStore,
        observer: TriageObserver,
        model_call: ResponsesCall,
        *,
        config: TriageRolloutConfig,
        limits: TriageLimits | None = None,
        score_deadline_seconds: float | None = None,
    ) -> None:
        if score_deadline_seconds is not None and score_deadline_seconds <= 0:
            raise ValueError(f'score_deadline_seconds must be positive; got {score_deadline_seconds}')
        self._store = store
        self._observer = observer
        self._model_call = model_call
        self._page = config.pass_page
        self._store_deadline = config.store_deadline_seconds
        self._capacity = (TriageLimits() if limits is None else limits).pending_capacity
        self._score_deadline = score_deadline_seconds
        self.backoff = CandidateBackoff.from_config(config)
        self.saturation = SaturationWatch(config.saturation_latch_seconds)
        self.store_loss = StoreLossWatch(config.failure_latch)
        self._journal_adds = 0

    def _score_bound(self, limit: int) -> float:
        """The scoring pass's deadline: the candidate's budget for each round of in-flight trials, plus a store bound."""
        if self._score_deadline is not None:
            return self._score_deadline
        rounds = math.ceil(limit / SCORE_CONCURRENCY)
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
        """Settle, audit, score and purge once at *now*, each pass bounded; never raises."""
        tick = _Tick()
        page, deadline = self._page, self._store_deadline
        await self._settle_and_audit(tick)
        await self._score(tick, now)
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
        tick.detail['candidate'] = self.backoff.as_detail(now)
        tick.detail['shed'] = tick.shed
        tick.detail['pass_errors'] = dict(tick.errors)
        return TickReport(tick.detail, frozenset(tick.faults), tick.shed)

    async def _score(self, tick: _Tick, now: datetime) -> None:
        mode = self.backoff.mode(now)
        tick.shed = mode is ScoreMode.SHED
        tick.detail['scored'] = {}
        if tick.shed:
            return
        limit = 1 if mode is ScoreMode.PROBE else self._page
        before = self._observer.status()
        summary = await self._bounded(
            tick, 'score', self._score_bound(limit),
            lambda: self._observer.score_pending(self._model_call, limit=limit),
        )
        result = _score_result(summary, tick, before, self._observer.status())
        if summary is not None:
            tick.detail['scored'] = _counts(summary.counts)
            if summary.stopped_by is CallFault.AUTHENTICATION:
                tick.faults.add(ControlFault.AUTH_LOST)
        self.backoff.record(
            result, now, retry_after_seconds=None if summary is None else summary.retry_after_seconds,
        )
        if self.backoff.latched:
            tick.faults.add(ControlFault.PROBE_FAILURES)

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
