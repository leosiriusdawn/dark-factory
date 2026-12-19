"""The write-triage shadow observer: capture a baseline write off the critical path and enroll it as a trial.

``add_memory`` hands each fresh, triaged write to :meth:`TriageObserver.offer`,
a synchronous, never-raising put into a bounded in-memory handoff; a drainer
task re-reads the write's final parent and enrolls the trial in
``services/triage_store.py::TriageStore`` (``plans/write-triage-shadow-prd.md``
§1 population and writer, §4 evidence, §6 the 128-slot handoff and counted
gaps). Logs carry ids and enum values only, never note text. Starting,
supervising and stopping the observer in the server's lifetime is leaf η's
supervisor; this module only provides start, drained and aclose.
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import hashlib
import json
import logging
import math
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from types import MappingProxyType
from typing import Any

from fused_memory.maintenance.link_heal_store import text_sha256
from fused_memory.server.triage_candidate import CallerControl, TargetRecord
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
    GapReason,
    OfferOutcome,
    TrialOffer,
    TrialPair,
    WorkPriority,
)
from fused_memory.services.triage_observation import (
    JudgeMeasurement,
    ObservedAttachRefusal,
    ObservedCallerControl,
    ObservedFailOpenStage,
    ObservedOutcome,
    TargetState,
    TrialMeasures,
)
from fused_memory.services.triage_store import TriageStore, TriageStoreUnavailable
from fused_memory.services.write_journal import WriteJournal

logger = logging.getLogger(__name__)

#: ``parent_reader(project_id, memory_id)``: the record as it stands now, or ``None`` when absent.
ParentReader = Callable[[str, str], Awaitable[TargetRecord | None]]

HANDOFF_CAPACITY = 128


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
    errors: int
    running: bool


@dataclass(frozen=True, slots=True)
class _Offered:
    write_op_id: str
    capture: TriageCapture
    at: datetime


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
    """Bounded handoff from the write path to the trial store. Construct, ``start()``, and ``await aclose()``."""

    def __init__(
        self,
        store: TriageStore,
        *,
        parent_reader: ParentReader,
        journal: WriteJournal,
        clock: Callable[[], datetime] = _utc_now,
        handoff_capacity: int = HANDOFF_CAPACITY,
        read_deadline_s: float = 2.0,
        settle_grace: timedelta = timedelta(minutes=10),
    ) -> None:
        if handoff_capacity < 1:
            raise ValueError(f'handoff_capacity must be positive; got {handoff_capacity}')
        if read_deadline_s <= 0:
            raise ValueError(f'read_deadline_s must be positive; got {read_deadline_s}')
        if settle_grace <= timedelta(0):
            raise ValueError(f'settle_grace must be positive; got {settle_grace}')
        self._store = store
        self._parent_reader = parent_reader
        self._journal = journal
        self._clock = clock
        self._read_deadline_s = read_deadline_s
        self._settle_grace = settle_grace
        self._queue: asyncio.Queue[_Offered] = asyncio.Queue(maxsize=handoff_capacity)
        self._drainer: asyncio.Task[None] | None = None
        self._closed = False
        self._attempts = 0
        self._dropped = 0
        self._unflushed_drops = 0
        self._offers: collections.Counter[OfferOutcome] = collections.Counter()
        self._store_faults = 0
        self._errors = 0

    # -- the write path's side ---------------------------------------------

    def offer(self, capture: TriageCapture) -> str:
        """Hand *capture* to the drainer and return the write_op_id its write must be journaled under.

        Synchronous and never raising: a full handoff or a closed observer
        counts a drop, and the write proceeds with its id regardless.
        """
        write_op_id = str(uuid.uuid4())
        self._attempts += 1
        try:
            if self._closed:
                raise asyncio.QueueFull
            self._queue.put_nowait(_Offered(write_op_id, capture, self._clock()))
        except asyncio.QueueFull:
            self._dropped += 1
            if not self._closed:
                self._unflushed_drops += 1
        except Exception:  # noqa: BLE001 - the handler must never see an observer fault
            self._errors += 1
            logger.warning('triage observer: offer failed for write_op_id=%s', write_op_id)
        return write_op_id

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
        """Stop accepting notices, cancel the drainer and wait for it; a second close is a no-op."""
        self._closed = True
        drainer, self._drainer = self._drainer, None
        if drainer is not None:
            drainer.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await drainer

    def status(self) -> ObserverStatus:
        return ObserverStatus(
            attempts=self._attempts,
            dropped=self._dropped,
            offers=MappingProxyType(dict(self._offers)),
            store_faults=self._store_faults,
            errors=self._errors,
            running=self._drainer is not None and not self._drainer.done(),
        )

    # -- the drainer ---------------------------------------------------------

    async def _drain(self) -> None:
        while True:
            notice = await self._queue.get()
            try:
                await self._process(notice)
            except TriageStoreUnavailable as exc:
                self._store_faults += 1
                logger.warning(
                    'triage observer: store unavailable (%s) for write_op_id=%s',
                    exc.reason.value, notice.write_op_id,
                )
            except Exception as exc:  # noqa: BLE001 - one bad notice must not stop the drainer
                self._errors += 1
                logger.warning(
                    'triage observer: %s processing write_op_id=%s',
                    type(exc).__name__, notice.write_op_id,
                )
            finally:
                self._queue.task_done()

    async def _process(self, notice: _Offered) -> None:
        epoch = await self._store.current_epoch()
        if epoch is None or epoch.phase not in TRIAL_PHASES:
            self._offers[OfferOutcome.NO_LIVE_EPOCH] += 1
            return
        if self._unflushed_drops:
            drops, self._unflushed_drops = self._unflushed_drops, 0
            try:
                await self._store.record_gaps(epoch.epoch_id, GapReason.HANDOFF_FULL, drops)
            except TriageStoreUnavailable:
                self._unflushed_drops += drops
                raise
        capture = notice.capture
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
        result = await self._store.offer(TrialOffer(
            epoch_id=epoch.epoch_id,
            phase_version=epoch.version,
            write_key=capture.write_key,
            write_op_id=notice.write_op_id,
            project_id=capture.project_id,
            priority=WorkPriority.LIVE,
            at=notice.at,
            pair=pair,
            measures=_measures(capture, target_state, child_sha256),
        ))
        self._offers[result.outcome] += 1
        logger.debug(
            'triage observer: write_op_id=%s offer=%s target=%s',
            notice.write_op_id, result.outcome.value, target_state.value,
        )

    async def _read_target(self, capture: TriageCapture) -> tuple[TargetState, TargetRecord | None]:
        canonical_id = capture.decision.canonical_id
        if canonical_id is None:
            return TargetState.NOT_ATTACHED, None
        try:
            async with asyncio.timeout(self._read_deadline_s):
                record = await self._parent_reader(capture.project_id, canonical_id)
        except Exception as exc:  # noqa: BLE001 - any read failure is a READ_FAILED target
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
