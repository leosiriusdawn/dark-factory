"""The write-triage candidate's one budget and back-off, shared by live and background decisions (PRD write-triage-shadow §6).

:class:`CandidateLane` holds every candidate decision, live
(``server/triage_writer.py::TriageWriter``) or background
(``server/triage_observer.py::TriageObserver.score_pending``), to
:data:`CANDIDATE_REQUESTS_IN_FLIGHT` at once. Live traffic is preferred: a
live decision that finds both slots held by background work cancels one, whose
caller reads :attr:`Admission.PREEMPTED` and leaves its trial pending; one that
finds both held by live work keeps the baseline at once
(:attr:`Admission.AT_CAPACITY`), so saturation records a gap rather than a
late write.

:class:`CandidateBackoff` is the one home of the PRD's back-off. A stopping
fault (throttle, exhausted quota, refused key) sheds every candidate call, live
and background, for at least ``throttle_floor_seconds`` or the longer
Retry-After; the lane then admits exactly one probe, live or background, until
its result folds in. ``failure_latch`` consecutive failures read
:attr:`CandidateLane.latched`. Live decisions fold one at a time on the lane's
clock; a background pass folds once, through :meth:`CandidateLane.record_pass`,
on the worker's tick time. Nothing here latches a fault or touches a store:
the worker tick (``server/triage_worker.py::WorkerPasses``) reads
:attr:`~CandidateLane.latched` and :attr:`~CandidateLane.auth_lost`. Nor does
the lane report a decision: the live writer hands each treated write's
decision to the observer, which records it as that trial's verdict.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any

from fused_memory.config.triage_rollout import TriageRolloutConfig
from fused_memory.llm.openai_responses import ResponsesCall
from fused_memory.server.triage_candidate import (
    CANDIDATE_POLICY,
    CallFault,
    CandidateDecision,
    CandidateRequest,
    decide_candidate,
)

#: Candidate decisions in flight at once, live and background together (PRD §6: two candidate requests in flight total).
CANDIDATE_REQUESTS_IN_FLIGHT = 2
#: A fault that clears only with time or a human: once seen, the lane backs off.
STOPPING_FAULTS: frozenset[CallFault] = frozenset({
    CallFault.THROTTLED, CallFault.QUOTA_EXHAUSTED, CallFault.AUTHENTICATION,
})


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


class _ProbeHolder(StrEnum):
    """Which kind of decision holds the lane's single probe."""

    LIVE = 'live'
    BACKGROUND = 'background'


class Admission(StrEnum):
    """Why the lane ran no decision for a request."""

    #: The lane is backed off, or its single probe is already taken.
    BACKING_OFF = 'backing_off'
    #: Both slots are held by live decisions.
    AT_CAPACITY = 'at_capacity'
    #: A live decision took this background decision's slot; its trial stays pending.
    PREEMPTED = 'preempted'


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
        """Fold one pass's *result* in: a success reopens, idle changes nothing.

        A failure extends the back-off to the later of its current end and
        *now* plus the wait, so it never shortens one already in force.
        """
        if result is ScoreResult.FAILURE:
            self.failures += 1
            candidate = now + timedelta(seconds=max(self.floor_seconds, retry_after_seconds or 0.0))
            self.reopen_at = candidate if self.reopen_at is None else max(self.reopen_at, candidate)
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


class CandidateLane:
    """The shared candidate budget; see the module docstring."""

    def __init__(
        self, model_call: ResponsesCall, *, config: TriageRolloutConfig, clock: Callable[[], datetime],
    ) -> None:
        self._model_call = model_call
        self._clock = clock
        self._backoff = CandidateBackoff.from_config(config)
        self._live = 0
        self._background: list[asyncio.Task[CandidateDecision]] = []
        self._preempted: set[asyncio.Task[CandidateDecision]] = set()
        self._freed = asyncio.Event()
        self._probe: _ProbeHolder | None = None
        self._auth_lost = False

    # -- state ---------------------------------------------------------------

    @property
    def latched(self) -> bool:
        """Whether ``failure_latch`` consecutive candidate failures have been folded in."""
        return self._backoff.latched

    @property
    def auth_lost(self) -> bool:
        """Whether the last fold that saw an AUTHENTICATION fault has not since been cleared by a success."""
        return self._auth_lost

    @property
    def shedding(self) -> bool:
        """Whether the back-off sheds every call now, on the lane's clock."""
        return self._backoff.mode(self._clock()) is ScoreMode.SHED

    def as_detail(self, now: datetime) -> dict[str, Any]:
        return self._backoff.as_detail(now)

    def _in_flight(self) -> int:
        return self._live + len(self._background)

    def _pulse(self) -> None:
        """Wake every slot waiter; each re-checks the count."""
        self._freed.set()
        self._freed = asyncio.Event()

    # -- folding -------------------------------------------------------------

    def record_pass(
        self, result: ScoreResult, now: datetime, *, retry_after_seconds: float | None = None,
    ) -> None:
        """Fold one background pass's *result* in at *now*.

        A success never clears a back-off that live work set while the pass
        ran: it reopens only a lane not shedding at *now*.
        """
        if result is ScoreResult.SUCCESS and self._backoff.mode(now) is ScoreMode.SHED:
            return
        self._backoff.record(result, now, retry_after_seconds=retry_after_seconds)
        if result is ScoreResult.SUCCESS:
            self._auth_lost = False

    def _fold_live(self, decision: CandidateDecision) -> None:
        """A live decision's calls folded in: a stopping fault fails, any other answered call succeeds."""
        if not decision.calls:
            return
        stopping = [call for call in decision.calls if call.fault in STOPPING_FAULTS]
        if not stopping:
            self.record_pass(ScoreResult.SUCCESS, self._clock())
            return
        if any(call.fault is CallFault.AUTHENTICATION for call in stopping):
            self._auth_lost = True
        waits = [call.retry_after_seconds for call in stopping if call.retry_after_seconds is not None]
        self.record_pass(ScoreResult.FAILURE, self._clock(), retry_after_seconds=max(waits) if waits else None)

    # -- admission -----------------------------------------------------------

    @contextlib.asynccontextmanager
    async def background_pass(self, now: datetime) -> AsyncIterator[ScoreMode]:
        """The mode a background pass at *now* may score in; a PROBE pass holds the single probe until it exits.

        A pass whose probe a live decision already holds reads SHED. Fold its
        result with :meth:`record_pass` before leaving the block.
        """
        mode = self._backoff.mode(now)
        if mode is not ScoreMode.PROBE:
            yield mode
            return
        if self._probe is not None:
            yield ScoreMode.SHED
            return
        self._probe = _ProbeHolder.BACKGROUND
        try:
            yield ScoreMode.PROBE
        finally:
            self._probe = None

    async def decide_live(
        self, request: CandidateRequest, *, budget_seconds: float,
    ) -> CandidateDecision | Admission:
        """*request* decided at once, preempting background work if it must; waiting counts inside *budget_seconds*."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + budget_seconds
        mode = self._backoff.mode(self._clock())
        if mode is ScoreMode.SHED or (mode is ScoreMode.PROBE and self._probe is not None):
            return Admission.BACKING_OFF
        if self._in_flight() >= CANDIDATE_REQUESTS_IN_FLIGHT and not self._background:
            return Admission.AT_CAPACITY
        probe = mode is ScoreMode.PROBE
        if probe:
            self._probe = _ProbeHolder.LIVE
        try:
            victim = self._take_live_slot()
            try:
                if victim is not None:
                    await asyncio.wait({victim}, timeout=max(0.0, deadline - loop.time()))
                decision = await decide_candidate(
                    request, model_call=self._model_call,
                    budget_seconds=max(0.0, min(deadline - loop.time(), CANDIDATE_POLICY.budget_seconds)),
                )
            finally:
                self._live -= 1
                self._pulse()
            self._fold_live(decision)
            return decision
        finally:
            if probe:
                self._probe = None

    def _take_live_slot(self) -> asyncio.Task[CandidateDecision] | None:
        """Hold a slot for a live decision; returns the background decision cancelled to free one, if any."""
        self._live += 1
        if self._in_flight() <= CANDIDATE_REQUESTS_IN_FLIGHT:
            return None
        victim = self._background.pop()
        self._preempted.add(victim)
        victim.cancel()
        return victim

    async def decide_background(self, request: CandidateRequest) -> CandidateDecision | Admission:
        """*request* decided once a slot is free; PREEMPTED when a live decision takes its slot first.

        BACKING_OFF, with no call, when the lane is backed off by the time a
        slot frees, unless a background probe pass holds the probe.
        """
        while self._in_flight() >= CANDIDATE_REQUESTS_IN_FLIGHT:
            await self._freed.wait()
        if self._background_backed_off():
            return Admission.BACKING_OFF
        task = asyncio.create_task(decide_candidate(request, model_call=self._model_call))
        self._background.append(task)
        task.add_done_callback(self._release_background)
        try:
            await asyncio.wait({task})
        except asyncio.CancelledError:
            task.cancel()
            raise
        if task in self._preempted:
            self._preempted.discard(task)
            if task.cancelled():
                return Admission.PREEMPTED
        return task.result()

    def _background_backed_off(self) -> bool:
        mode = self._backoff.mode(self._clock())
        return mode is ScoreMode.SHED or (mode is ScoreMode.PROBE and self._probe is not _ProbeHolder.BACKGROUND)

    def _release_background(self, task: asyncio.Task[CandidateDecision]) -> None:
        if task in self._background:
            self._background.remove(task)
        self._pulse()
