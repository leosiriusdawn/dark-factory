"""The write-triage rollout controller: one supervised lifecycle and the single-service override authority (PRD write-triage-shadow §§5–6, leaf η).

:class:`TriageController` composes what the other η modules own and adds only
the lifecycle and the authority:

* :meth:`TriageController.from_config` builds nothing unless
  ``triage_rollout.enabled``. Enabled, it opens the evidence store
  (``services/triage_store.py``), the control store
  (``services/triage_control_store.py``) and ε's audit ledger, checks the live
  epoch against the freeze it was armed under (``server/triage_freeze.py``), and
  settles what a crash left owed (``server/triage_worker.py::WorkerPasses.reconcile``)
  before the observer starts. A live epoch with no freeze is UNTRUSTED_EPOCH,
  one whose freeze differs is DRIFT; either latches the fault and the stop
  flag, enqueues one alert and stops the epoch. A failure anywhere after the
  stores open closes them before it propagates.
* :func:`open_or_baseline` is how the server opens it: a failed open is logged,
  escalated once (``server/triage_alerts.py::emit_triage_startup_fault_escalation``)
  and answered with None, so the server serves baseline rather than exiting.
* :meth:`TriageController.run_tick`: the WORKER beat, the worker passes (the
  check of each settled separation against the live stores and the write of
  the buffered latency samples among them) and
  their PRODUCER beat, stamped when it is written rather than at the tick's
  start, the latch of any fault (which stops the epoch), the due
  evaluation, and alert delivery (``server/triage_alerts.py``). A tick never
  waits for an evaluation: it starts the due one as a task of its own,
  ``server/triage_evaluation.py::evaluate_once`` bounded by
  ``evaluation_timeout_seconds``, so the beat stays fresh meanwhile. An
  evaluation is due ``evaluation_interval_seconds`` after the last one, read
  from the durable EVALUATION beat, so a restart does not evaluate again early.
  An exception escaping any part of a tick, the evaluation included, is
  counted on the WORKER beat and never ends the loop.
* :meth:`TriageController.start` runs the supervised loop as one task. While a
  tick runs past ``heartbeat_seconds`` (a scoring page can take minutes), the
  loop keeps the WORKER beat fresh, because the beat witnesses that the worker
  supervises, and every pass inside a tick is bounded by its own deadline. It
  refreshes the PRODUCER beat too, from the observer's live state over the
  last tick's detail, so a long tick never reads as an absent producer and an
  observer that stopped mid-tick reads as not running.
* :meth:`TriageController.authorize_override` and :meth:`TriageController.confirm`
  are θ's single-service epoch checks. Authority needs an enabled, open
  controller with ``suspend_overrides`` off (read live from the shared config),
  a CANARY or FULL epoch with no stop and no fault, a WORKER beat within
  ``heartbeat_expiry_seconds`` and a project inside the epoch's frozen scope.
  The arm is ``server/triage_evaluation.py::arm_of``, the one arm rule.
  ``confirm`` re-reads the durable epoch row and the independent stop flag
  just before the write commits its intent, and ``report_overrun`` latches
  INLINE_OVERRUN and stops the epoch when a live decision overran its
  deadline (``server/triage_writer.py``).

Status is ``maintenance/triage_rollout_status.py::read_status``, the reading
the CLI and the watchdog share. Operations: ``OPERATIONS.md`` §"Write-triage
rollout controller (PRD write-triage-shadow η)".
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
import os
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from typing import Any, Final

from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.llm.openai_responses import ResponsesCall
from fused_memory.maintenance.link_heal_ledger import LEDGER_FILENAME
from fused_memory.maintenance.triage_audit import AuditDeps
from fused_memory.maintenance.triage_audit_ledger import AuditLedger, ledger_path
from fused_memory.maintenance.triage_audit_setup import (
    GroupedSiblings,
    deployed_renderer,
    expectations,
)
from fused_memory.maintenance.triage_cohort import Arm
from fused_memory.maintenance.triage_readers import RouteRefused, build_routes, reader_call
from fused_memory.maintenance.triage_rollout_status import LIVE_PHASES, RolloutStatus, read_status
from fused_memory.server.triage_alerts import (
    FILING_TIMEOUT_SECONDS,
    AlertFacts,
    deliver_due_alerts,
    emit_triage_startup_fault_escalation,
    escalation_emitter,
    fault_alert_key,
    incident_standing,
)
from fused_memory.server.triage_candidate import TargetRecord, candidate_model_call
from fused_memory.server.triage_candidate_lane import CandidateLane
from fused_memory.server.triage_duplicates import mem0_duplicate_probe
from fused_memory.server.triage_evaluation import (
    Applied,
    InputsSource,
    StoreInputs,
    arm_of,
    evaluate_once,
)
from fused_memory.server.triage_freeze import current_freeze, drifted_fields
from fused_memory.server.triage_latency import LatencyLog
from fused_memory.server.triage_observer import ParentReader, TriageObserver
from fused_memory.server.triage_separation_checks import SeparationChecks, related_note_reader
from fused_memory.server.triage_worker import TickReport, WorkerPasses
from fused_memory.server.write_triage import PARENT_ID_KEY
from fused_memory.server.write_triage_judge import candidate_client_kwargs
from fused_memory.services.triage_control_store import TriageControlStore, TriageControlUnavailable
from fused_memory.services.triage_controls import (
    AlertKind,
    ControlFault,
    Pulse,
    StopFlag,
    StopReason,
)
from fused_memory.services.triage_evidence import EpochState, Phase, TransitionCause
from fused_memory.services.triage_store import TriageStore, TriageStoreUnavailable
from fused_memory.services.write_journal import WriteJournal

logger = logging.getLogger(__name__)

__all__ = [
    'ACLOSE_BUDGET_SECONDS',
    'AUTHORITY_PHASES',
    'OverrideGrant',
    'OverrideRefusal',
    'TriageController',
    'mem0_parent_reader',
    'open_or_baseline',
]

#: The phases in which a write may be overridden; the others keep every write baseline.
AUTHORITY_PHASES: Final = frozenset({Phase.CANARY, Phase.FULL})
#: The checkpoint target names, as the periodic checkpoint loop reports them.
TARGET_EVIDENCE: Final = 'write_triage'
TARGET_AUDIT: Final = 'write_triage_audit'
TARGET_CONTROL: Final = 'write_triage_control'
#: The bound of :meth:`TriageController.aclose`. run_server awaits it before the
#: force-exit watchdog is armed, so tests/test_server_shutdown.py counts it in
#: the shutdown budget under systemd's TimeoutStopSec.
ACLOSE_BUDGET_SECONDS: Final = 3.0

_UNAVAILABLE = (TriageStoreUnavailable, TriageControlUnavailable)


def _utc_now() -> datetime:
    return datetime.now(UTC)


class OverrideRefusal(StrEnum):
    """Why a write keeps its baseline decision; every refusal is safe, none is an error."""

    #: The controller is closed.
    DISABLED = 'disabled'
    #: ``triage_rollout.suspend_overrides`` is on.
    SUSPENDED = 'suspended'
    NO_EPOCH = 'no_epoch'
    #: The epoch is in a phase without override authority (BASELINE, SHADOW).
    NOT_LIVE = 'not_live'
    #: The epoch is STOPPED or the independent stop flag stands.
    STOPPED = 'stopped'
    #: A sticky fault is latched for the epoch.
    FAULTED = 'faulted'
    #: The WORKER beat is absent or older than ``heartbeat_expiry_seconds``.
    HEARTBEAT_STALE = 'heartbeat_stale'
    #: A store could not answer.
    STORE_UNAVAILABLE = 'store_unavailable'
    #: The project is outside the epoch's frozen scope (or the epoch has no freeze).
    OUT_OF_SCOPE = 'out_of_scope'
    #: The epoch or its version moved since the grant (``confirm`` only).
    STALE_GRANT = 'stale_grant'


@dataclass(frozen=True, slots=True)
class OverrideGrant:
    """Authority for one write: the epoch version it was granted on, its bucket and whether it is treated."""

    project_id: str
    write_key: str
    epoch_id: str
    version: int
    bucket: int
    treated: bool


def mem0_parent_reader(memory_service: Any) -> ParentReader:
    """The observer's production ``ParentReader``: a record read by id through ``MemoryService.get_memory_by_id``.

    A record outside *project_id*, or absent, answers None; a read failure
    propagates to the observer, which bounds and counts it.
    """

    async def read(project_id: str, memory_id: str) -> TargetRecord | None:
        record = await memory_service.get_memory_by_id(project_id, memory_id)
        if record is None:
            return None
        metadata = record.get('metadata') or {}
        parent = metadata.get(PARENT_ID_KEY)
        return TargetRecord(
            memory_id=str(record.get('id') or memory_id),
            text=str(record.get('content') or ''),
            parent_id=parent if isinstance(parent, str) and parent else None,
        )

    return read


def _production_inputs(
    config: FusedMemoryConfig, *, data_dir: Path, store: TriageStore, control: TriageControlStore,
    ledger: AuditLedger, memory_service: Any, clock: Callable[[], datetime],
) -> StoreInputs:
    """ε's survey over the same dependencies the scheduled audit builds (``maintenance/triage_audit_setup.py``).

    A reader route that may not be used leaves no route, so READERS is not
    proven live and the gates fail closed.
    """
    try:
        routes = build_routes(config.triage_audit, config.plan_route, os.environ)
    except RouteRefused as refused:
        logger.warning('triage controller: reader routes refused (%s)', type(refused).__name__)
        routes = {}
    audit = AuditDeps(
        store=store,
        link_heal_path=data_dir / LEDGER_FILENAME,
        audit_ledger=ledger,
        routes=routes,
        calls={reader: reader_call(route) for reader, route in routes.items()},
        siblings=GroupedSiblings(memory_service),
        renderer=deployed_renderer(config),
        config=config.triage_audit,
        expected=expectations(config),
        clock=clock,
    )
    return StoreInputs(audit=audit, control=control, config=config.triage_rollout)


async def _open_stores(
    config: FusedMemoryConfig, data_dir: Path,
) -> tuple[TriageStore, TriageControlStore, AuditLedger]:
    rollout = config.triage_rollout
    store = TriageStore.in_data_dir(
        data_dir, replay_window=timedelta(seconds=config.write_journal.add_memory_replay_window_seconds),
        op_deadline_s=rollout.store_deadline_seconds,
    )
    control = TriageControlStore.in_data_dir(data_dir, op_deadline_s=rollout.store_deadline_seconds)
    await store.open()
    try:
        await control.open()
        try:
            ledger = await asyncio.to_thread(AuditLedger, ledger_path(data_dir), config=config.triage_audit)
        except BaseException:
            await control.close()
            raise
    except BaseException:
        await store.close()
        raise
    return store, control, ledger


async def _close_stores(store: TriageStore, control: TriageControlStore, ledger: AuditLedger) -> None:
    """Close what :func:`_open_stores` opened, in :meth:`TriageController.aclose`'s order; a failure is logged, never raised.

    It runs while another failure propagates, which a close failure must not displace.
    """
    for close in (control.close, store.close, functools.partial(asyncio.to_thread, ledger.close)):
        try:
            await close()
        except Exception as exc:
            logger.warning('triage controller: a store did not close after a failed open (%s)', type(exc).__name__)


class TriageController:
    """The supervised trial: construct with :meth:`from_config`, ``start()``, and ``await aclose()``."""

    def __init__(
        self,
        *,
        config: FusedMemoryConfig,
        memory_service: Any,
        store: TriageStore,
        control: TriageControlStore,
        audit_ledger: AuditLedger,
        observer: TriageObserver,
        candidates: CandidateLane,
        latency: LatencyLog,
        passes: WorkerPasses,
        inputs: InputsSource,
        operator_root: str | None,
        clock: Callable[[], datetime],
    ) -> None:
        self._config = config
        #: The restart-only leaves, frozen for this process; suspend_overrides is read live from _config.
        self._rollout = config.triage_rollout
        self._memory_service = memory_service
        self.store = store
        self.control = control
        self.audit_ledger = audit_ledger
        self.observer = observer
        #: The one candidate budget and back-off, shared by the worker and the live writer.
        self.candidates = candidates
        #: Where the server notes how long adds and decorated reads take.
        self.latency = latency
        self._passes = passes
        self._inputs = inputs
        self._operator_root = operator_root
        self._clock = clock
        self._closed = False
        self._worker: asyncio.Task[None] | None = None
        self._evaluation: asyncio.Task[Applied | None] | None = None
        self._evaluation_attempted_at: datetime | None = None
        #: The epoch as last read, so a fault found while the evidence store is lost still names it.
        self._known_epoch: EpochState | None = None
        self._ticks = 0
        self._tick_errors = 0
        self._last_error: str | None = None
        #: The last tick's PRODUCER detail, which a keep-alive beat during the next long tick refreshes.
        self._last_producer_detail: dict[str, Any] = {}

    @classmethod
    async def from_config(
        cls,
        config: FusedMemoryConfig,
        *,
        data_dir: Path,
        memory_service: Any,
        journal: WriteJournal,
        operator_root: Path | str | None,
        clock: Callable[[], datetime] = _utc_now,
        inputs: InputsSource | None = None,
        model_call: ResponsesCall | None = None,
    ) -> TriageController | None:
        """An open controller, its startup checks and reconciliation done; None unless ``triage_rollout.enabled``.

        *inputs* defaults to ε's survey over the deployed audit dependencies,
        and *model_call* to the candidate over the judge route's client.
        """
        if not config.triage_rollout.enabled:
            return None
        data_dir = Path(data_dir)
        store, control, ledger = await _open_stores(config, data_dir)  # closes what it opened on failure
        controller: TriageController | None = None
        try:
            observer = TriageObserver(
                store, parent_reader=mem0_parent_reader(memory_service), journal=journal,
                scope_of=control.project_scope, clock=clock,
            )
            if model_call is None:
                model_call = candidate_model_call(candidate_client_kwargs(memory_service))
            candidates = CandidateLane(model_call, config=config.triage_rollout, clock=clock)
            if inputs is None:
                inputs = await asyncio.to_thread(  # its expectations read the deployed prompt files
                    _production_inputs,
                    config, data_dir=data_dir, store=store, control=control, ledger=ledger,
                    memory_service=memory_service, clock=clock,
                )
            latency = LatencyLog(store.measurements, clock=clock)
            controller = cls(
                config=config, memory_service=memory_service, store=store, control=control, audit_ledger=ledger,
                observer=observer, candidates=candidates, latency=latency,
                passes=WorkerPasses(
                    store, observer, candidates, config=config.triage_rollout,
                    checks=SeparationChecks(
                        store, duplicate_probe=mem0_duplicate_probe(memory_service),
                        reader=related_note_reader(journal.related_note_index_store(), memory_service), clock=clock,
                        lookup_seconds=config.triage_rollout.store_deadline_seconds,
                    ),
                    latency=latency,
                ),
                inputs=inputs, operator_root=None if operator_root is None else str(operator_root), clock=clock,
            )
            await controller._startup()
        except BaseException:
            if controller is not None:
                await controller.aclose()
            else:
                await _close_stores(store, control, ledger)
            raise
        observer.start()
        return controller

    # -- startup -------------------------------------------------------------

    async def _startup(self) -> None:
        """Check the live epoch against its freeze, then settle and audit what a crash left owed."""
        now = self._clock()
        epoch = await self.store.current_epoch()
        self._known_epoch = epoch
        if epoch is not None and epoch.phase in LIVE_PHASES:
            frozen = await self.control.freeze(epoch.epoch_id)
            if frozen is None:
                await self._fault_stop(epoch, ControlFault.UNTRUSTED_EPOCH, now)
            else:
                current = await asyncio.to_thread(  # the adjudicator fingerprint reads its prompt file
                    current_freeze, self._config, self._memory_service, project_scope=frozen.project_scope,
                )
                drifted = drifted_fields(frozen, current)
                if drifted:
                    logger.warning('triage controller: epoch %s drifted on %s', epoch.epoch_id, drifted)
                    await self._fault_stop(epoch, ControlFault.DRIFT, now, observed={'drifted': drifted})
        report = await self._passes.reconcile()
        await self._latch(report, now)

    # -- faults and stops ------------------------------------------------------

    async def _fault_stop(
        self, epoch: EpochState, fault: ControlFault, now: datetime, *, observed: dict[str, Any] | None = None,
    ) -> None:
        """Latch *fault*, the stop flag and one alert in the control store, then stop *epoch* if β can answer.

        The control store is written first, so the stop stands and is alerted
        even when the evidence store is the thing that was lost.
        """
        await self.control.latch_fault(fault, epoch.epoch_id, at=now)
        await self.control.latch_stop(StopFlag(
            epoch_id=epoch.epoch_id, cause=TransitionCause.POLICY_STOP, reason=StopReason.FAULT, at=now,
        ))
        facts = AlertFacts(reason=fault.value, observed=observed or {})
        await self.control.enqueue_alert(
            fault_alert_key(epoch.epoch_id, fault), AlertKind.FAULT, epoch.epoch_id, None,
            at=now, facts=facts.as_record(),
        )
        if epoch.phase is Phase.STOPPED:
            return
        try:
            change = await self.store.stop(epoch.epoch_id, cause=TransitionCause.POLICY_STOP, at=now)
        except TriageStoreUnavailable as exc:
            logger.warning('triage controller: could not stop epoch %s (%s)', epoch.epoch_id, exc.reason.value)
            return
        if change.state is not None:
            self._known_epoch = change.state
        logger.warning('triage controller: epoch %s stopped on %s', epoch.epoch_id, fault.value)

    async def _latch(self, report: TickReport, now: datetime) -> None:
        """Latch the tick's faults for the live epoch; any fault standing for it stops it."""
        try:
            epoch = await self.store.current_epoch()
            self._known_epoch = epoch
        except TriageStoreUnavailable:
            epoch = self._known_epoch
        if epoch is None or epoch.phase not in LIVE_PHASES:
            return
        for fault in sorted(report.faults):
            await self.control.latch_fault(fault, epoch.epoch_id, at=now)
        standing = sorted({record.fault for record in await self.control.faults(epoch.epoch_id)})
        if standing:
            await self._fault_stop(epoch, standing[0], now)

    # -- the supervised tick ---------------------------------------------------

    def _count_error(self, exc: BaseException) -> str:
        """Count *exc* for the next worker beat and return its class name for the caller's log line."""
        self._tick_errors += 1
        self._last_error = type(exc).__name__
        return self._last_error

    def _worker_detail(self) -> dict[str, Any]:
        evaluation = self._evaluation
        return {
            'ticks': self._ticks,
            'tick_errors': self._tick_errors,
            'last_error': self._last_error,
            'evaluating': evaluation is not None and not evaluation.done(),
            'suspended': self._config.triage_rollout.suspend_overrides,
        }

    async def _beat(self, now: datetime) -> None:
        await self.control.beat(Pulse.WORKER, at=now, detail=self._worker_detail())

    async def run_tick(self, now: datetime | None = None) -> None:
        """One supervised tick at *now* (the clock's by default); never raises, and never waits for an evaluation."""
        if self._closed:
            return
        now = self._clock() if now is None else now
        self._ticks += 1
        try:
            await self._beat(now)
            report = await self._passes.run_tick(now)
            self._last_producer_detail = dict(report.beat_detail)
            await self.control.beat(Pulse.PRODUCER, at=self._clock(), detail=report.beat_detail)
            await self._latch(report, now)
            await self._start_due_evaluation(now)
            await self._deliver(now)
        except Exception as exc:  # a tick's failure is counted, never the worker's death
            logger.warning('triage controller: tick failed (%s)', self._count_error(exc))

    async def _start_due_evaluation(self, now: datetime) -> None:
        if self._evaluation is not None and not self._evaluation.done():
            return
        last = (await self.control.beats()).get(Pulse.EVALUATION)
        marks = [mark for mark in (self._evaluation_attempted_at, None if last is None else last.at) if mark]
        if marks and now - max(marks) < timedelta(seconds=self._rollout.evaluation_interval_seconds):
            return
        self._evaluation_attempted_at = now
        self._evaluation = asyncio.get_running_loop().create_task(
            self._evaluate(now), name='triage-rollout-evaluation',
        )

    async def _evaluate(self, now: datetime) -> Applied | None:
        try:
            return await evaluate_once(
                self._inputs, store=self.store, control=self.control, config=self._rollout, now=now,
                suspended=self._config.triage_rollout.suspend_overrides,
            )
        except Exception as exc:  # counted on the next beat; the next due tick evaluates again
            logger.warning('triage controller: evaluation failed (%s)', self._count_error(exc))
            return None

    async def join_evaluation(self) -> Applied | None:
        """Wait for the evaluation the last ticks started and return what it applied; None when none was started."""
        task, self._evaluation = self._evaluation, None
        return None if task is None else await task

    async def _deliver(self, now: datetime) -> None:
        stop = await self.control.stop_flag()
        await deliver_due_alerts(
            self.control, escalation_emitter(self._operator_root), now, self._rollout,
            standing=lambda alert: incident_standing(alert, stop=stop, watch_prefixes=None),
        )

    def start(self) -> None:
        """Start the supervised loop on the running loop; a second start, or one after close, is a no-op."""
        if self._worker is None and not self._closed:
            self._worker = asyncio.get_running_loop().create_task(self._supervise(), name='triage-rollout-worker')

    async def _supervise(self) -> None:
        interval = self._rollout.heartbeat_seconds
        while True:
            tick = asyncio.ensure_future(self.run_tick())
            try:
                while not tick.done():
                    done, _pending = await asyncio.wait({tick}, timeout=interval)
                    if not done:
                        await self._keep_alive()
            finally:
                if not tick.done():
                    tick.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await tick
            await asyncio.sleep(interval)

    async def _keep_alive(self) -> None:
        """The WORKER and PRODUCER beats while one tick runs past the cadence; each pass in it is bounded by its own deadline.

        The PRODUCER detail is the last tick's with the observer's live fields
        over it, so it says whether the observer is running now.
        """
        try:
            await self._beat(self._clock())
        except Exception as exc:  # the next tick beats again
            logger.warning('triage controller: keep-alive beat failed (%s)', self._count_error(exc))
        try:
            detail = {**self._last_producer_detail, **self._passes.producer_detail()}
            await self.control.beat(Pulse.PRODUCER, at=self._clock(), detail=detail)
        except Exception as exc:  # the next tick beats again
            logger.warning('triage controller: keep-alive producer beat failed (%s)', self._count_error(exc))

    # -- the single-service authority ------------------------------------------

    async def authorize_override(self, project_id: str, write_key: str) -> OverrideGrant | OverrideRefusal:
        """Whether the write *write_key* in *project_id* may be overridden now, and in which arm."""
        if self._closed:
            return OverrideRefusal.DISABLED
        if self._config.triage_rollout.suspend_overrides:
            return OverrideRefusal.SUSPENDED
        try:
            epoch = await self.store.current_epoch()
            if epoch is None:
                return OverrideRefusal.NO_EPOCH
            if epoch.phase is Phase.STOPPED or await self.control.stop_flag() is not None:
                return OverrideRefusal.STOPPED
            if epoch.phase not in AUTHORITY_PHASES:
                return OverrideRefusal.NOT_LIVE
            if await self.control.faults(epoch.epoch_id):
                return OverrideRefusal.FAULTED
            beat = (await self.control.beats()).get(Pulse.WORKER)
            expiry = timedelta(seconds=self._rollout.heartbeat_expiry_seconds)
            if beat is None or self._clock() - beat.at > expiry:
                return OverrideRefusal.HEARTBEAT_STALE
            scope = await self.control.project_scope(epoch.epoch_id)
        except _UNAVAILABLE:
            return OverrideRefusal.STORE_UNAVAILABLE
        if scope is None or project_id not in scope:
            return OverrideRefusal.OUT_OF_SCOPE
        bucket = epoch.bucket(write_key)
        return OverrideGrant(
            project_id=project_id, write_key=write_key, epoch_id=epoch.epoch_id, version=epoch.version,
            bucket=bucket, treated=arm_of(epoch.phase, bucket) is Arm.TREATED,
        )

    async def confirm(self, grant: OverrideGrant) -> OverrideGrant | OverrideRefusal:
        """*grant*, still good just before its write commits, or why not: the durable epoch row and stop flag re-read."""
        if self._closed:
            return OverrideRefusal.DISABLED
        if self._config.triage_rollout.suspend_overrides:
            return OverrideRefusal.SUSPENDED
        try:
            epoch = await self.store.current_epoch()
            stopped = await self.control.stop_flag() is not None
        except _UNAVAILABLE:
            return OverrideRefusal.STORE_UNAVAILABLE
        if epoch is None:
            return OverrideRefusal.NO_EPOCH
        if stopped or epoch.phase is Phase.STOPPED:
            return OverrideRefusal.STOPPED
        if (epoch.epoch_id, epoch.version) != (grant.epoch_id, grant.version):
            return OverrideRefusal.STALE_GRANT
        return grant

    async def report_overrun(self, grant: OverrideGrant) -> None:
        """Latch INLINE_OVERRUN for *grant*'s epoch and stop it: an inline overrun stops any live phase (PRD §6).

        Never raises: a store that cannot answer is logged, and the latched
        fault (or the next tick's) still disables overrides.
        """
        try:
            epoch = await self.store.current_epoch()
        except TriageStoreUnavailable:
            epoch = self._known_epoch
        if epoch is None or epoch.epoch_id != grant.epoch_id:
            return
        try:
            await self._fault_stop(epoch, ControlFault.INLINE_OVERRUN, self._clock())
        except Exception as exc:  # the write that overran must still finish on its baseline
            logger.warning('triage controller: inline overrun not latched (%s)', self._count_error(exc))

    # -- reading ---------------------------------------------------------------

    async def status(self) -> RolloutStatus:
        return await read_status(
            self.store, self.control, self.audit_ledger, self._config.triage_rollout,
            self._config.triage_audit, self._clock(),
        )

    def checkpoint_targets(self) -> tuple[tuple[str, Callable[[], Awaitable[Any]]], ...]:
        """The long-lived trial stores for the periodic WAL checkpoint, by name."""
        return (
            (TARGET_EVIDENCE, self.store.checkpoint),
            (TARGET_AUDIT, functools.partial(asyncio.to_thread, self.audit_ledger.checkpoint)),
            (TARGET_CONTROL, self.control.checkpoint),
        )

    # -- close -----------------------------------------------------------------

    async def aclose(self) -> None:
        """Cancel and join the worker and any evaluation, close the observer, then the stores; a second close is a no-op.

        The observer closes before the stores, so the writes it still owns are
        recorded, and the latency samples no tick has written go in between. The whole close is bounded by :data:`ACLOSE_BUDGET_SECONDS`;
        a close that overruns it is logged and abandoned, as the process is
        exiting.
        """
        if self._closed:
            return
        self._closed = True
        try:
            async with asyncio.timeout(ACLOSE_BUDGET_SECONDS):
                await self._close()
        except TimeoutError:
            logger.warning('triage controller: close cut by its %.0f s budget', ACLOSE_BUDGET_SECONDS)

    async def _close(self) -> None:
        tasks = [task for task in (self._worker, self._evaluation) if task is not None]
        self._worker = self._evaluation = None
        for task in tasks:
            task.cancel()
        for task in tasks:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
        await self.observer.aclose()
        try:
            await self.latency.flush()
        except Exception as exc:  # the stores below must still close
            logger.warning('triage controller: the last latency samples were lost (%s)', type(exc).__name__)
        await self.control.close()
        await self.store.close()
        await asyncio.to_thread(self.audit_ledger.close)


def _reason_value(exc: BaseException) -> str | None:
    """The enum reason a store refusal carries, or None: never the message, which a foreign exception may fill with text."""
    reason = getattr(exc, 'reason', None)
    return reason.value if isinstance(reason, StrEnum) else None


async def open_or_baseline(
    config: FusedMemoryConfig,
    *,
    data_dir: Path,
    memory_service: Any,
    journal: WriteJournal,
    operator_root: Path | str | None,
    clock: Callable[[], datetime] = _utc_now,
) -> TriageController | None:
    """:meth:`TriageController.from_config`, or None after a failed open is logged and escalated, so the server serves baseline.

    The log line and the escalation carry the failure's class and reason value
    only. Filing runs off the loop under ``FILING_TIMEOUT_SECONDS``, and its
    own failure is logged, never raised. Cancellation propagates.
    """
    try:
        return await TriageController.from_config(
            config, data_dir=data_dir, memory_service=memory_service, journal=journal,
            operator_root=operator_root, clock=clock,
        )
    except Exception as exc:
        fault_class, reason = type(exc).__name__, _reason_value(exc)
        logger.error('triage controller: open failed (%s, reason=%s); serving baseline', fault_class, reason)
        try:
            await asyncio.wait_for(asyncio.to_thread(
                emit_triage_startup_fault_escalation,
                operator_root, fault_class=fault_class, reason=reason, data_dir=data_dir,
            ), FILING_TIMEOUT_SECONDS)
        except Exception as filing:
            logger.warning('triage controller: the startup fault was not escalated (%s)', type(filing).__name__)
        return None
