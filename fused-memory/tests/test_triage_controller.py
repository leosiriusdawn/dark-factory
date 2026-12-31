"""The write-triage rollout controller: lifecycle, single-service authority, drift and crash safety (PRD write-triage-shadow §§5–6, leaf η).

The subject is ``server/triage_controller.py::TriageController``. Everything
it composes is real: the β evidence store, the control store and ε's audit
ledger in a tmp data dir, a real ``WriteJournal``, a real ``MemoryService``
over ``ShadowMem0`` at the Mem0 backend seam (for the production parent reader
and the settings digest), the real ζ gates and the real escalation queue under
a tmp operator root. Two seams are injected, as the controller's design names
them: the candidate transport (``CandidateTransport``) and the evaluation's
inputs source. Where the phase logic itself is exercised the source is
scripted from ``_triage_gate_fixtures``' SYNTHETIC cohorts; input assembly
over real stores is ``test_triage_evaluation.py``'s subject.

A tick never waits for an evaluation: ``run_tick`` starts a due evaluation as
a task of its own, so the heartbeat stays fresh while an evaluation runs up to
its 600 s bound, and ``join_evaluation`` awaits the one in flight. The clock
is a :class:`SettableClock` at wall time, because the journal stamps rows with
the real now.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import math
import os
import sqlite3
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager, closing
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _related_note_fixtures import reference_for
from _triage_controller_fixtures import HangingTransport
from _triage_gate_fixtures import (
    DAY,
    START,
    SYNTHETIC,
    CohortSpec,
    build_ops,
    inputs,
    live_ops,
    with_live_evidence,
)
from _triage_observer_fixtures import (
    PARENT_TEXT,
    REPLAY_WINDOW,
    T_HIGH,
    T_LOW,
    CandidateTransport,
    SettableClock,
    ShadowMem0,
    attach_decision,
    capture,
    frozen_over,
    journal_intent,
    journal_write_op,
    open_journal,
    sequential_id,
    store_at,
)
from _triage_writer_fixtures import writer_rig
from shared.project_layout import escalation_queue_dir

from fused_memory.config.checkout_anchor import resolve_data_dir
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.config.triage_rollout import TriageRolloutConfig
from fused_memory.escalators import folded_escalation
from fused_memory.llm.openai_responses import ResponsesCall, ResponsesReply
from fused_memory.maintenance.triage_audit_ledger import AuditLedgerUnavailable, ledger_path
from fused_memory.maintenance.triage_cohort import Arm, RolloutInputs
from fused_memory.maintenance.triage_rollout_status import (
    PRODUCER_RUNNING,
    RENDERER_CURRENT,
    RENDERER_UNITS,
    RolloutStatus,
    WatchFinding,
    watch_findings,
)
from fused_memory.server.add_memory_replay import AddMemoryReplay
from fused_memory.server.background_loops import collect_checkpoint_targets
from fused_memory.server.main import build_related_notes, start_triage_controller
from fused_memory.server.tools import create_mcp_server
from fused_memory.server.triage_alerts import watch_alert_key, watch_alert_prefix
from fused_memory.server.triage_candidate import CANDIDATE_POLICY_DIGEST, TargetRecord
from fused_memory.server.triage_controller import (
    OverrideGrant,
    OverrideRefusal,
    TriageController,
    mem0_parent_reader,
)
from fused_memory.server.triage_evaluation import AppliedAction, Hold, arm_of
from fused_memory.server.triage_freeze import current_freeze
from fused_memory.server.triage_observer import TriageObserver
from fused_memory.server.write_triage import PARENT_ID_KEY
from fused_memory.services.triage_control_store import (
    CONTROL_FILENAME,
    TriageControlStore,
    TriageControlUnavailable,
)
from fused_memory.services.triage_controls import (
    AlertKind,
    ControlFault,
    EpochFreeze,
    Pulse,
    StopFlag,
    StopReason,
)
from fused_memory.services.triage_evidence import (
    ArmRequest,
    EpochState,
    GapReason,
    Phase,
    SeparationCheck,
    TransitionCause,
    TransitionRequest,
    TrialState,
)
from fused_memory.services.triage_measurements import LatencyKind
from fused_memory.services.triage_observation import ObservedAction
from fused_memory.services.triage_store import STORE_FILENAME, TriageStore, TriageStoreUnavailable
from fused_memory.services.write_journal import Mem0IntentStatus, WriteJournal

# Medium: real sqlite stores, a real journal and a real MemoryService on disk.
pytestmark = pytest.mark.medium

PROJECT = 'dark_factory'
SCOPE = frozenset({PROJECT})
RELEASE = 'rel-controller'
#: The order an epoch moves through from its arm.
PATH = (Phase.BASELINE, Phase.SHADOW, Phase.CANARY, Phase.FULL)

#: ζ's clean canary cut: 120 treated writes with 6 changes against 1000 controls, as ``test_triage_gates.py`` builds it.
TREATED = CohortSpec(
    writes=120, linked=60, matched_wrong=20, matched_useful=40, vetoed_wrong=5, vetoed_useful=1,
    preview_wrong=2, preview_useful=1, avoided=(5, 4), lost=(1, 1), distracting=(0, 0), arm=Arm.TREATED,
)
CONTROLS = CohortSpec(
    writes=1000, linked=500, matched_wrong=150, matched_useful=350, vetoed_wrong=0, vetoed_useful=0,
    arm=Arm.CONTROL,
)
CANARY_CUT = START + 7 * DAY


def shadow_pass() -> RolloutInputs:
    """A shadow cut that promotes to CANARY under the real gates (SYNTHETIC at day 14 plus the sweep allowance)."""
    return inputs(live_ops(SYNTHETIC))


def canary_pass() -> RolloutInputs:
    """A canary cut that promotes to FULL under the real gates."""
    ops = [
        *with_live_evidence(build_ops(TREATED, span=7 * DAY, prefix='treated')),
        *with_live_evidence(build_ops(CONTROLS, span=7 * DAY, prefix='control')),
    ]
    return inputs(ops, phase=Phase.CANARY, now=CANARY_CUT + timedelta(hours=1))


def blind(phase: Phase) -> RolloutInputs:
    """Inputs with no component proven live: in FULL the real gates STOP on missing instrumentation at once."""
    return inputs([], phase=phase, now=START + DAY, liveness=frozenset())


#: Inputs each phase only records on: BASELINE and the cut phases WAIT, FULL CONTINUEs.
WAITING: Mapping[Phase, RolloutInputs] = {
    phase: inputs([], phase=phase, now=START + DAY) for phase in PATH
}


class ScriptedInputs:
    """An inputs source answering each phase with its scripted inputs, re-addressed to the live epoch."""

    def __init__(self, by_phase: Mapping[Phase, RolloutInputs]) -> None:
        self.by_phase = dict(by_phase)
        self.calls: list[Phase] = []

    async def collect(self, epoch: EpochState, now: datetime) -> RolloutInputs:
        self.calls.append(epoch.phase)
        return dataclasses.replace(self.by_phase[epoch.phase], epoch_id=epoch.epoch_id, phase=epoch.phase)


class ParkedInputs:
    """An inputs source whose collection waits until cancelled: an evaluation that is always in flight."""

    def __init__(self) -> None:
        self.entered = asyncio.Event()
        self.calls = 0

    async def collect(self, epoch: EpochState, now: datetime) -> RolloutInputs:
        self.calls += 1
        self.entered.set()
        await asyncio.Event().wait()
        raise AssertionError('a parked collection never answers')


class RaisingInputs:
    """An inputs source whose every collection raises."""

    def __init__(self) -> None:
        self.calls = 0

    async def collect(self, epoch: EpochState, now: datetime) -> RolloutInputs:
        self.calls += 1
        raise RuntimeError('collection failed')


class HangingMem0(ShadowMem0):
    """``ShadowMem0`` whose read of :attr:`hang_id` waits until cancelled; ``entered`` is set by that read."""

    hang_id = 'mem-hang'

    def __init__(self) -> None:
        super().__init__()
        self.entered = asyncio.Event()

    async def get_point_by_id(self, memory_id: str, scope: Any) -> dict | None:
        if memory_id == self.hang_id:
            self.entered.set()
            await asyncio.Event().wait()
        return await super().get_point_by_id(memory_id, scope)


async def wait_until(holds: Callable[[], Awaitable[bool]]) -> None:
    """Poll *holds* until it answers True; the per-test timeout is the only deadlock backstop."""
    while not await holds():
        await asyncio.sleep(0)


@dataclass
class Rig:
    """A tmp data dir, a journal and a MemoryService that controllers open over, all on one settable clock."""

    tmp_path: Path
    config: FusedMemoryConfig
    mem0: ShadowMem0
    service: Any
    journal: WriteJournal
    clock: SettableClock
    transport: ResponsesCall = field(default_factory=CandidateTransport)
    controllers: list[TriageController] = field(default_factory=list)
    #: Where controllers open their stores; a wiring test points it at the server's resolved data dir.
    data_dir: Path = field(init=False)

    def __post_init__(self) -> None:
        self.data_dir = self.tmp_path / 'data'

    @property
    def operator_root(self) -> Path:
        return self.tmp_path / 'operator'

    @property
    def rollout(self) -> TriageRolloutConfig:
        return self.config.triage_rollout

    def freeze(self, scope: frozenset[str] = SCOPE) -> EpochFreeze:
        return current_freeze(self.config, self.service, project_scope=scope)

    @asynccontextmanager
    async def second_stores(self) -> AsyncIterator[tuple[TriageStore, TriageControlStore]]:
        """A second β store and control store instance on the controller's own files, as the CLI opens them."""
        self.data_dir.mkdir(parents=True, exist_ok=True)
        store = store_at(self.data_dir)
        control = TriageControlStore.in_data_dir(self.data_dir)
        await store.open()
        await control.open()
        try:
            yield store, control
        finally:
            await control.close()
            await store.close()

    async def arm(self, phase: Phase = Phase.SHADOW, *, freeze: EpochFreeze | None = None,
                  frozen: bool = True) -> EpochState:
        """Arm an epoch and move it to *phase* by β's CAS, writing its freeze (the current one by default)."""
        async with self.second_stores() as (store, control):
            at = self.clock.now - timedelta(hours=6)
            armed = await store.arm_epoch(ArmRequest(
                release_id=RELEASE, policy_digest=CANDIDATE_POLICY_DIGEST, expected_prior_epoch=None, at=at,
            ))
            assert armed.applied and armed.state is not None, armed.refusal
            state = armed.state
            for target in PATH[1:PATH.index(phase) + 1]:
                at += timedelta(hours=1)
                moved = await store.transition(TransitionRequest(
                    epoch_id=state.epoch_id, expected_version=state.version, target=target,
                    cause=TransitionCause.PROMOTED, at=at,
                ))
                assert moved.applied and moved.state is not None, moved.refusal
                state = moved.state
            if frozen:
                refusal = await control.write_freeze(
                    state.epoch_id, self.freeze() if freeze is None else freeze, at=at,
                )
                assert refusal is None
        return state

    async def open(self, inputs: Any | None = None, **rollout: Any) -> TriageController:
        """An enabled controller over this rig; closed by the fixture."""
        self.config.triage_rollout = TriageRolloutConfig(enabled=True, **rollout)
        controller = await TriageController.from_config(
            self.config,
            data_dir=self.data_dir,
            memory_service=self.service,
            journal=self.journal,
            operator_root=self.operator_root,
            clock=self.clock,
            inputs=ParkedInputs() if inputs is None else inputs,
            model_call=self.transport,
        )
        assert controller is not None
        self.controllers.append(controller)
        return controller

    async def renderers_current(self, controller: TriageController) -> None:
        """The watchdog's witness that every deployed consumer runs the current renderer, at the rig's now."""
        await controller.control.beat(
            Pulse.RENDERERS, at=self.clock.now, detail={RENDERER_UNITS: {'fused-memory': RENDERER_CURRENT}},
        )

    def next_evaluation(self) -> None:
        self.clock.advance(timedelta(seconds=self.rollout.evaluation_interval_seconds + 1))


@pytest_asyncio.fixture
async def rig(tmp_path, mock_config, build_memory_service) -> AsyncIterator[Rig]:
    clock = SettableClock(datetime.now(UTC).replace(microsecond=0))
    journal = await open_journal(tmp_path / 'journal')
    mem0 = HangingMem0()
    service = build_memory_service(mock_config, mem0=mem0, write_journal=journal)
    made = Rig(tmp_path, mock_config, mem0, service, journal, clock)
    try:
        yield made
    finally:
        for controller in reversed(made.controllers):
            await controller.aclose()
        await journal.close()


async def worker_beat(controller: TriageController):
    beat = (await controller.control.beats()).get(Pulse.WORKER)
    assert beat is not None
    return beat


def durable(record: Mapping[str, Any]) -> dict[str, Any]:
    """The parts of a status record that only durable epoch history decides."""
    return {key: record[key] for key in ('epoch', 'transitions', 'report_ids', 'stop', 'faults')}


# ---------------------------------------------------------------------------
# (a) No default activation.
# ---------------------------------------------------------------------------


class TestNoDefaultActivation:
    @pytest.mark.asyncio
    async def test_the_default_config_builds_no_controller_and_creates_no_file(self, rig):
        assert rig.config.triage_rollout == TriageRolloutConfig()

        controller = await TriageController.from_config(
            rig.config, data_dir=rig.data_dir, memory_service=rig.service, journal=rig.journal,
            operator_root=rig.operator_root, clock=rig.clock,
        )

        assert controller is None
        assert not rig.data_dir.exists() or not any(rig.data_dir.iterdir())
        assert not rig.operator_root.exists()


# ---------------------------------------------------------------------------
# (b) An enabled open: stores, startup reconciliation, the supervised worker.
# ---------------------------------------------------------------------------


class TestEnabledOpen:
    @pytest.mark.asyncio
    async def test_open_creates_the_three_stores_and_exposes_observer_status_and_targets(self, rig):
        epoch = await rig.arm(Phase.SHADOW)

        controller = await rig.open()

        for path in (rig.data_dir / STORE_FILENAME, rig.data_dir / CONTROL_FILENAME, ledger_path(rig.data_dir)):
            assert path.exists(), path
        assert isinstance(controller.observer, TriageObserver)
        assert controller.observer.status().running
        status = await controller.status()
        assert status.epoch is not None and status.epoch.epoch_id == epoch.epoch_id
        targets = dict(controller.checkpoint_targets())
        assert set(targets) == {'write_triage', 'write_triage_audit', 'write_triage_control'}
        for checkpoint in targets.values():
            await checkpoint()

    @pytest.mark.asyncio
    async def test_an_offered_trial_journaled_before_the_restart_settles_at_open(self, rig):
        await rig.arm(Phase.SHADOW)
        rig.mem0.put('mem-parent-r', PARENT_TEXT, category='procedural_knowledge')
        store = store_at(rig.data_dir)
        await store.open()
        before = TriageObserver(
            store, parent_reader=rig.mem0.reader(), journal=rig.journal, scope_of=frozen_over(PROJECT), clock=rig.clock,
        )
        before.start()
        try:
            op = before.offer(capture('wk-restart', decision=attach_decision('mem-parent-r')))
            await before.drained()
        finally:
            await before.aclose()
            await store.close()
        await journal_write_op(rig.journal, op)
        await journal_intent(
            rig.journal, op, status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-child-r',),
            parent_id='mem-parent-r',
        )

        controller = await rig.open()

        evidence = await controller.store.trial_evidence(op)
        assert evidence is not None
        assert evidence.record.state is TrialState.SETTLED
        assert evidence.record.stored_id == 'mem-child-r'

    @pytest.mark.asyncio
    async def test_every_tick_writes_a_worker_beat_and_the_producer_beat(self, rig):
        await rig.arm(Phase.SHADOW)
        controller = await rig.open()

        await controller.run_tick()
        first = await worker_beat(controller)
        rig.clock.advance(timedelta(seconds=rig.rollout.heartbeat_seconds))
        await controller.run_tick()
        second = await worker_beat(controller)

        assert (first.at, second.at) == (rig.clock.now - timedelta(seconds=rig.rollout.heartbeat_seconds), rig.clock.now)
        assert second.detail['ticks'] == first.detail['ticks'] + 1
        assert Pulse.PRODUCER in await controller.control.beats()
        assert (await controller.status()).beat_fresh(Pulse.WORKER)

    @pytest.mark.asyncio
    async def test_start_runs_the_supervised_loop_and_a_second_start_is_a_no_op(self, rig):
        await rig.arm(Phase.SHADOW)
        controller = await rig.open(heartbeat_seconds=0.01)

        controller.start()
        controller.start()

        async def ticked_twice() -> bool:
            beat = (await controller.control.beats()).get(Pulse.WORKER)
            return beat is not None and beat.detail['ticks'] >= 2

        await wait_until(ticked_twice)


# ---------------------------------------------------------------------------
# (c) authorize_override: every refusal, and the grant by the one arm rule.
# ---------------------------------------------------------------------------


def keys_in(epoch: EpochState, *, treated: bool, count: int = 3) -> list[str]:
    """Write keys whose bucket under *epoch*'s salt is (or is not) in the canary's treated tenth."""
    found = []
    for n in range(100_000):
        key = f'wk-route-{n}'
        if (arm_of(Phase.CANARY, epoch.bucket(key)) is Arm.TREATED) is treated:
            found.append(key)
            if len(found) == count:
                return found
    raise AssertionError('no key found')


class TestAuthorizeOverride:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('phase', [Phase.CANARY, Phase.FULL])
    async def test_a_live_phase_grants_by_the_one_arm_rule(self, rig, phase):
        epoch = await rig.arm(phase)
        controller = await rig.open()
        await controller.run_tick()

        for treated in (True, False):
            for key in keys_in(epoch, treated=treated):
                grant = await controller.authorize_override(PROJECT, key)
                assert isinstance(grant, OverrideGrant), grant
                assert (grant.epoch_id, grant.version, grant.bucket) == (
                    epoch.epoch_id, epoch.version, epoch.bucket(key),
                )
                assert grant.treated is (arm_of(phase, grant.bucket) is Arm.TREATED)
                assert grant.treated is (treated or phase is Phase.FULL)

    @pytest.mark.asyncio
    async def test_a_closed_controller_refuses_disabled(self, rig):
        await rig.arm(Phase.CANARY)
        controller = await rig.open()
        await controller.run_tick()

        await controller.aclose()

        assert await controller.authorize_override(PROJECT, 'wk-1') is OverrideRefusal.DISABLED

    @pytest.mark.asyncio
    async def test_suspend_is_read_live_from_the_shared_config(self, rig):
        epoch = await rig.arm(Phase.FULL)
        controller = await rig.open()
        await controller.run_tick()
        assert isinstance(await controller.authorize_override(PROJECT, 'wk-1'), OverrideGrant)

        rig.config.triage_rollout.suspend_overrides = True
        assert await controller.authorize_override(PROJECT, 'wk-1') is OverrideRefusal.SUSPENDED

        rig.config.triage_rollout.suspend_overrides = False
        grant = await controller.authorize_override(PROJECT, 'wk-1')
        assert isinstance(grant, OverrideGrant) and grant.epoch_id == epoch.epoch_id

    @pytest.mark.asyncio
    async def test_no_epoch_refuses(self, rig):
        controller = await rig.open()
        await controller.run_tick()

        assert await controller.authorize_override(PROJECT, 'wk-1') is OverrideRefusal.NO_EPOCH

    @pytest.mark.asyncio
    @pytest.mark.parametrize('phase', [Phase.BASELINE, Phase.SHADOW])
    async def test_a_phase_without_authority_refuses_not_live(self, rig, phase):
        await rig.arm(phase)
        controller = await rig.open()
        await controller.run_tick()

        assert await controller.authorize_override(PROJECT, 'wk-1') is OverrideRefusal.NOT_LIVE

    @pytest.mark.asyncio
    async def test_a_stopped_epoch_refuses(self, rig):
        epoch = await rig.arm(Phase.CANARY)
        controller = await rig.open()
        await controller.run_tick()

        stopped = await controller.store.stop(
            epoch.epoch_id, cause=TransitionCause.OPERATOR_STOP, at=rig.clock.now,
        )
        assert stopped.applied

        assert await controller.authorize_override(PROJECT, 'wk-1') is OverrideRefusal.STOPPED

    @pytest.mark.asyncio
    async def test_a_standing_stop_flag_refuses_even_on_a_live_row(self, rig):
        epoch = await rig.arm(Phase.CANARY)
        controller = await rig.open()
        await controller.run_tick()

        await controller.control.latch_stop(StopFlag(
            epoch_id=epoch.epoch_id, cause=TransitionCause.OPERATOR_STOP, reason=StopReason.OPERATOR,
            at=rig.clock.now,
        ))

        assert await controller.authorize_override(PROJECT, 'wk-1') is OverrideRefusal.STOPPED

    @pytest.mark.asyncio
    async def test_a_latched_fault_refuses(self, rig):
        epoch = await rig.arm(Phase.CANARY)
        controller = await rig.open()
        await controller.run_tick()

        await controller.control.latch_fault(ControlFault.SATURATION, epoch.epoch_id, at=rig.clock.now)

        assert await controller.authorize_override(PROJECT, 'wk-1') is OverrideRefusal.FAULTED

    @pytest.mark.asyncio
    async def test_a_stale_or_absent_worker_heartbeat_refuses(self, rig):
        await rig.arm(Phase.CANARY)
        controller = await rig.open()
        assert await controller.authorize_override(PROJECT, 'wk-1') is OverrideRefusal.HEARTBEAT_STALE

        await controller.run_tick()
        assert isinstance(await controller.authorize_override(PROJECT, 'wk-1'), OverrideGrant)

        rig.clock.advance(timedelta(seconds=rig.rollout.heartbeat_expiry_seconds + 1))
        assert await controller.authorize_override(PROJECT, 'wk-1') is OverrideRefusal.HEARTBEAT_STALE

    @pytest.mark.asyncio
    async def test_an_unreadable_store_refuses(self, rig):
        await rig.arm(Phase.CANARY)
        controller = await rig.open()
        await controller.run_tick()

        await controller.store.close()

        assert await controller.authorize_override(PROJECT, 'wk-1') is OverrideRefusal.STORE_UNAVAILABLE

    @pytest.mark.asyncio
    async def test_a_project_outside_the_freeze_refuses(self, rig):
        await rig.arm(Phase.FULL)
        controller = await rig.open()
        await controller.run_tick()

        assert isinstance(await controller.authorize_override(PROJECT, 'wk-1'), OverrideGrant)
        assert await controller.authorize_override('elsewhere', 'wk-1') is OverrideRefusal.OUT_OF_SCOPE


# ---------------------------------------------------------------------------
# (d) confirm: the durable re-check just before the intent commits.
# ---------------------------------------------------------------------------


class TestConfirm:
    @pytest.mark.asyncio
    async def test_an_operator_stop_between_authorize_and_confirm_refuses_and_an_earlier_confirm_stands(self, rig):
        epoch = await rig.arm(Phase.FULL)
        controller = await rig.open()
        await controller.run_tick()
        early = await controller.authorize_override(PROJECT, 'wk-early')
        late = await controller.authorize_override(PROJECT, 'wk-late')
        assert isinstance(early, OverrideGrant) and isinstance(late, OverrideGrant)

        confirmed = await controller.confirm(early)
        assert confirmed == early

        async with rig.second_stores() as (store, control):
            await control.latch_stop(StopFlag(
                epoch_id=epoch.epoch_id, cause=TransitionCause.OPERATOR_STOP, reason=StopReason.OPERATOR,
                at=rig.clock.now,
            ))
            assert (await store.stop(
                epoch.epoch_id, cause=TransitionCause.OPERATOR_STOP, at=rig.clock.now,
            )).applied

        assert await controller.confirm(late) is OverrideRefusal.STOPPED
        assert confirmed == early

    @pytest.mark.asyncio
    async def test_a_stop_flag_alone_refuses_a_confirm(self, rig):
        epoch = await rig.arm(Phase.CANARY)
        controller = await rig.open()
        await controller.run_tick()
        grant = await controller.authorize_override(PROJECT, keys_in(epoch, treated=True, count=1)[0])
        assert isinstance(grant, OverrideGrant)

        async with rig.second_stores() as (_store, control):
            await control.latch_stop(StopFlag(
                epoch_id=epoch.epoch_id, cause=TransitionCause.OPERATOR_STOP, reason=StopReason.OPERATOR,
                at=rig.clock.now,
            ))

        assert await controller.confirm(grant) is OverrideRefusal.STOPPED


# ---------------------------------------------------------------------------
# (e) Drift and an untrusted epoch at startup.
# ---------------------------------------------------------------------------


class TestStartupFreezeCheck:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('drift', ['settings_digest', 'embedder_dimensions'])
    async def test_an_epoch_reopened_under_other_settings_latches_drift_stops_and_alerts(self, rig, drift):
        epoch = await rig.arm(Phase.SHADOW)
        frozen = rig.freeze()
        if drift == 'settings_digest':
            rig.config.write_triage.t_high = 0.99
            assert rig.freeze().settings_digest != frozen.settings_digest
        else:
            rig.config.embedder.dimensions = rig.config.embedder.dimensions + 1
            assert rig.freeze().embedder_dimensions != frozen.embedder_dimensions

        controller = await rig.open()

        await _assert_fault_stopped(controller, epoch, ControlFault.DRIFT)

    @pytest.mark.asyncio
    async def test_a_live_epoch_with_no_freeze_is_untrusted_and_stops(self, rig):
        epoch = await rig.arm(Phase.CANARY, frozen=False)

        controller = await rig.open()

        await _assert_fault_stopped(controller, epoch, ControlFault.UNTRUSTED_EPOCH)
        assert await controller.authorize_override(PROJECT, 'wk-1') in (
            OverrideRefusal.STOPPED, OverrideRefusal.FAULTED,
        )

    @pytest.mark.asyncio
    async def test_a_matching_freeze_opens_clean(self, rig):
        epoch = await rig.arm(Phase.SHADOW)

        controller = await rig.open()

        assert await controller.control.faults(epoch.epoch_id) == ()
        assert await controller.control.stop_flag() is None
        current = await controller.store.current_epoch()
        assert current is not None and (current.phase, current.version) == (Phase.SHADOW, epoch.version)


async def _assert_fault_stopped(controller: TriageController, epoch: EpochState, fault: ControlFault) -> None:
    assert fault in {record.fault for record in await controller.control.faults(epoch.epoch_id)}
    current = await controller.store.current_epoch()
    assert current is not None and current.epoch_id == epoch.epoch_id and current.phase is Phase.STOPPED
    last = (await controller.store.transitions(epoch.epoch_id))[-1]
    assert (last.to_phase, last.cause) == (Phase.STOPPED, TransitionCause.POLICY_STOP)
    flag = await controller.control.stop_flag()
    assert flag is not None and (flag.epoch_id, flag.reason) == (epoch.epoch_id, StopReason.FAULT)
    alerts = await controller.control.alerts(limit=16)
    assert [(alert.kind, alert.epoch_id) for alert in alerts] == [(AlertKind.FAULT, epoch.epoch_id)]


# ---------------------------------------------------------------------------
# (f) A crash in each phase: abandon without aclose, reopen.
# ---------------------------------------------------------------------------


class TestCrashAndReopen:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('phase', PATH)
    async def test_an_abandoned_controller_reopens_on_the_same_epoch_without_a_duplicate(self, rig, phase):
        epoch = await rig.arm(phase)
        first = await rig.open(inputs=ScriptedInputs(WAITING))
        await first.run_tick()
        applied = await first.join_evaluation()
        assert applied is not None and applied.action is AppliedAction.RECORDED
        before = durable((await first.status()).as_record())

        # No aclose: the first controller is abandoned as a crash would leave it.
        second = await rig.open(inputs=ScriptedInputs(WAITING))
        reopened = durable((await second.status()).as_record())
        rig.next_evaluation()
        await second.run_tick()
        await second.join_evaluation()
        after = durable((await second.status()).as_record())

        assert before == reopened == after
        current = await second.store.current_epoch()
        assert current is not None
        assert (current.epoch_id, current.phase, current.version) == (epoch.epoch_id, phase, epoch.version)
        assert len(await second.store.transitions(epoch.epoch_id)) == PATH.index(phase) + 1
        assert await second.control.faults(epoch.epoch_id) == ()


# ---------------------------------------------------------------------------
# (g) Cancelling an in-flight evaluation.
# ---------------------------------------------------------------------------


class TestCancelledEvaluation:
    @pytest.mark.asyncio
    async def test_a_cancelled_evaluation_changes_nothing_and_the_next_due_tick_evaluates_once(self, rig):
        epoch = await rig.arm(Phase.SHADOW)
        parked = ParkedInputs()
        first = await rig.open(inputs=parked)
        await first.run_tick()
        await parked.entered.wait()

        await first.aclose()

        async with rig.second_stores() as (store, control):
            assert len(await store.transitions(epoch.epoch_id)) == 2
            assert Pulse.EVALUATION not in await control.beats()
            assert await control.stop_flag() is None
        scripted = ScriptedInputs({Phase.SHADOW: shadow_pass()})
        second = await rig.open(inputs=scripted)
        await rig.renderers_current(second)
        await second.run_tick()
        applied = await second.join_evaluation()
        await second.run_tick()
        assert await second.join_evaluation() is None

        assert scripted.calls == [Phase.SHADOW]
        assert applied is not None and applied.action is AppliedAction.PROMOTED
        promotions = [c for c in await second.store.transitions(epoch.epoch_id) if c.to_phase is Phase.CANARY]
        assert len(promotions) == 1


# ---------------------------------------------------------------------------
# (h) The phases through ticks only, and a STOP that never reopens.
# ---------------------------------------------------------------------------


class TestPhasesThroughTicks:
    @pytest.mark.asyncio
    async def test_a_shadow_pass_promotes_to_canary_and_a_canary_pass_to_full(self, rig):
        epoch = await rig.arm(Phase.SHADOW)
        scripted = ScriptedInputs({Phase.SHADOW: shadow_pass(), Phase.CANARY: canary_pass()})
        controller = await rig.open(inputs=scripted)

        await rig.renderers_current(controller)
        await controller.run_tick()
        to_canary = await controller.join_evaluation()
        rig.next_evaluation()
        await rig.renderers_current(controller)
        await controller.run_tick()
        to_full = await controller.join_evaluation()

        assert to_canary is not None and to_canary.action is AppliedAction.PROMOTED
        assert to_full is not None and to_full.action is AppliedAction.PROMOTED
        current = await controller.store.current_epoch()
        assert current is not None and (current.phase, current.version) == (Phase.FULL, epoch.version + 2)
        moves = (await controller.store.transitions(epoch.epoch_id))[-2:]
        assert [(c.to_phase, c.cause) for c in moves] == [
            (Phase.CANARY, TransitionCause.PROMOTED), (Phase.FULL, TransitionCause.PROMOTED),
        ]
        for change in moves:
            assert change.report_id is not None and await controller.store.report(change.report_id) is not None
        assert scripted.calls == [Phase.SHADOW, Phase.CANARY]

    @pytest.mark.asyncio
    async def test_a_promote_without_a_renderer_witness_holds_until_one_is_current(self, rig):
        epoch = await rig.arm(Phase.SHADOW)
        controller = await rig.open(inputs=ScriptedInputs({Phase.SHADOW: shadow_pass()}))

        await controller.run_tick()
        held = await controller.join_evaluation()
        assert held is not None and held.action is AppliedAction.HELD
        assert len(await controller.store.transitions(epoch.epoch_id)) == 2

        rig.next_evaluation()
        await rig.renderers_current(controller)
        await controller.run_tick()
        promoted = await controller.join_evaluation()
        assert promoted is not None and promoted.action is AppliedAction.PROMOTED

    @pytest.mark.asyncio
    async def test_a_stop_decision_latches_and_a_later_tick_never_reopens_it(self, rig):
        epoch = await rig.arm(Phase.FULL)
        controller = await rig.open(inputs=ScriptedInputs({Phase.FULL: blind(Phase.FULL)}))

        await controller.run_tick()
        stopped = await controller.join_evaluation()
        assert stopped is not None and stopped.action is AppliedAction.STOPPED
        history = await controller.store.transitions(epoch.epoch_id)
        flag = await controller.control.stop_flag()
        assert flag is not None and flag.reason is StopReason.GATES

        for _ in range(3):
            rig.next_evaluation()
            await rig.renderers_current(controller)
            await controller.run_tick()
            await controller.join_evaluation()

        current = await controller.store.current_epoch()
        assert current is not None and current.phase is Phase.STOPPED
        assert await controller.store.transitions(epoch.epoch_id) == history
        assert await controller.control.stop_flag() == flag
        assert await controller.authorize_override(PROJECT, 'wk-1') is OverrideRefusal.STOPPED

    @pytest.mark.asyncio
    async def test_suspend_holds_a_promote(self, rig):
        epoch = await rig.arm(Phase.SHADOW)
        controller = await rig.open(inputs=ScriptedInputs({Phase.SHADOW: shadow_pass()}))
        rig.config.triage_rollout.suspend_overrides = True
        await rig.renderers_current(controller)

        await controller.run_tick()
        held = await controller.join_evaluation()

        assert held is not None and (held.action, held.hold) == (AppliedAction.HELD, Hold.SUSPENDED)
        assert len(await controller.store.transitions(epoch.epoch_id)) == 2
        assert (await worker_beat(controller)).detail['suspended'] is True

    @pytest.mark.asyncio
    async def test_suspend_never_holds_a_stop(self, rig):
        epoch = await rig.arm(Phase.FULL)
        controller = await rig.open(inputs=ScriptedInputs({Phase.FULL: blind(Phase.FULL)}))
        rig.config.triage_rollout.suspend_overrides = True

        await controller.run_tick()
        stopped = await controller.join_evaluation()

        assert stopped is not None and stopped.action is AppliedAction.STOPPED
        current = await controller.store.current_epoch()
        assert current is not None and (current.epoch_id, current.phase) == (epoch.epoch_id, Phase.STOPPED)


# ---------------------------------------------------------------------------
# (i) A failing tick is counted and the loop keeps beating.
# ---------------------------------------------------------------------------


class TestTickFailures:
    @pytest.mark.asyncio
    async def test_an_exception_inside_a_tick_is_counted_and_the_next_tick_still_beats(self, rig):
        await rig.arm(Phase.SHADOW)
        raising = RaisingInputs()
        controller = await rig.open(inputs=raising)

        await controller.run_tick()
        assert await controller.join_evaluation() is None
        rig.clock.advance(timedelta(seconds=rig.rollout.heartbeat_seconds))
        await controller.run_tick()

        beat = await worker_beat(controller)
        assert beat.at == rig.clock.now
        assert beat.detail['tick_errors'] == 1
        assert beat.detail['last_error'] == 'RuntimeError'
        assert raising.calls == 1

    @pytest.mark.asyncio
    async def test_the_supervised_loop_survives_failing_ticks(self, rig):
        await rig.arm(Phase.SHADOW)
        controller = await rig.open(inputs=RaisingInputs(), heartbeat_seconds=0.01)

        controller.start()

        async def counted_and_beating() -> bool:
            beat = (await controller.control.beats()).get(Pulse.WORKER)
            return beat is not None and beat.detail['tick_errors'] >= 1 and beat.detail['ticks'] >= 3

        await wait_until(counted_and_beating)


# ---------------------------------------------------------------------------
# (j) aclose.
# ---------------------------------------------------------------------------


class TestClose:
    @pytest.mark.asyncio
    async def test_aclose_joins_the_worker_records_owned_writes_and_closes_the_stores(self, rig):
        epoch = await rig.arm(Phase.SHADOW)
        parked = ParkedInputs()
        controller = await rig.open(inputs=parked, heartbeat_seconds=0.01)
        controller.start()
        await parked.entered.wait()
        controller.observer.offer(capture('wk-owned', decision=attach_decision(HangingMem0.hang_id)))
        await rig.mem0.entered.wait()

        await controller.aclose()

        assert not controller.observer.status().running
        with pytest.raises(TriageStoreUnavailable):
            await controller.store.current_epoch()
        await controller.aclose()
        async with rig.second_stores() as (store, _control):
            assert (await store.gap_counts(epoch.epoch_id))[GapReason.OBSERVER_CLOSED] == 1
            assert len(await store.transitions(epoch.epoch_id)) == 2

    @pytest.mark.asyncio
    async def test_aclose_writes_the_samples_no_tick_has_written(self, rig):
        await rig.arm(Phase.SHADOW)
        controller = await rig.open()
        controller.latency.note_add(controller.latency.now())

        await controller.aclose()

        async with rig.second_stores() as (store, _control):
            samples = await store.measurements.latencies(
                LatencyKind.ADD, since=rig.clock.now - timedelta(hours=1), before=rig.clock.now + timedelta(hours=1),
            )
        assert len(samples) == 1

    @pytest.mark.asyncio
    async def test_a_failed_flush_still_closes_every_store(self, rig, caplog):
        await rig.arm(Phase.SHADOW)
        controller = await rig.open()
        controller.latency.note_add(controller.latency.now())
        with closing(sqlite3.connect(rig.data_dir / STORE_FILENAME)) as raw:
            raw.execute('DROP TABLE latency_samples')
            raw.commit()

        await controller.aclose()

        with pytest.raises(TriageStoreUnavailable):
            await controller.store.current_epoch()
        with pytest.raises(TriageControlUnavailable):
            await controller.control.stop_flag()
        with pytest.raises(AuditLedgerUnavailable):
            controller.audit_ledger.checkpoint()
        assert 'TriageStoreUnavailable' in caplog.text


# ---------------------------------------------------------------------------
# The production parent reader.
# ---------------------------------------------------------------------------


class TestParentReader:
    @pytest.mark.asyncio
    async def test_the_parent_reader_reads_a_record_through_the_memory_service(self, rig):
        rig.mem0.put('mem-child', 'a child note', category='procedural_knowledge', **{PARENT_ID_KEY: 'mem-parent'})
        rig.mem0.put('mem-root', 'a root note', category='procedural_knowledge')
        read = mem0_parent_reader(rig.service)

        assert await read(PROJECT, 'mem-child') == TargetRecord('mem-child', 'a child note', 'mem-parent')
        assert await read(PROJECT, 'mem-root') == TargetRecord('mem-root', 'a root note', None)
        assert await read(PROJECT, 'mem-absent') is None
        assert await read('elsewhere', 'mem-child') is None


# ---------------------------------------------------------------------------
# The serving wiring (server/main.py::start_triage_controller).
# ---------------------------------------------------------------------------

_AGENT = 'claude-task-14601'
_PARENT_ID = sequential_id(7)
_PARENT_BODY = 'Rotate the signing key only after the worker queue has drained.'


def _triaged(config: FusedMemoryConfig) -> FusedMemoryConfig:
    """*config* with write triage on and judge off, so a fresh add is triaged and offered to an observer."""
    triage = config.write_triage
    triage.enabled = True
    triage.t_high = T_HIGH
    triage.t_low = T_LOW
    triage.min_parent_cosine = None
    triage.hoist_max_cosine_gap = None
    triage.judge_enabled = False
    return config


def _mem0_with_parent(mem0: ShadowMem0) -> ShadowMem0:
    mem0.put(_PARENT_ID, _PARENT_BODY, category='procedural_knowledge')
    mem0.score(_PARENT_ID, 0.97)
    return mem0


async def _add(server: Any, content: str = _PARENT_BODY) -> dict:
    return await server._tool_manager.call_tool('add_memory', {
        'content': content, 'category': 'procedural_knowledge', 'agent_id': _AGENT, 'project_id': PROJECT,
    })


@asynccontextmanager
async def _served(
    data_dir: Path, config: FusedMemoryConfig, build_memory_service: Any, clock: SettableClock, **server_kwargs: Any,
) -> AsyncIterator[Any]:
    """A server over a fresh journal and Mem0, as run_server builds it, with *server_kwargs* passed through."""
    journal = await open_journal(data_dir / 'journal')
    service = build_memory_service(config, mem0=_mem0_with_parent(ShadowMem0()), write_journal=journal)
    replay = AddMemoryReplay(journal, window=REPLAY_WINDOW, deadline_seconds=math.inf, clock=clock)
    try:
        yield create_mcp_server(service, write_journal=journal, add_memory_replay=replay, **server_kwargs)
    finally:
        await journal.close()


def _target_names(rig: Rig, triage_targets: Any) -> list[str]:
    return [name for name, _ in collect_checkpoint_targets(
        taskmaster=None, recon_journal=None, event_buffer=None, ticket_store=None,
        write_journal=rig.journal, memory_service=rig.service, triage_targets=triage_targets,
    )]


class TestServingWiring:
    @pytest.mark.asyncio
    async def test_default_config_serves_no_controller(self, rig, build_memory_service):
        config = _triaged(rig.config)

        controller = await start_triage_controller(
            config, memory_service=rig.service, journal=rig.journal, operator_root=rig.operator_root,
        )

        assert controller is None
        data_dir = resolve_data_dir(config)
        assert not (data_dir / STORE_FILENAME).exists() and not (data_dir / CONTROL_FILENAME).exists()
        assert not any(name.startswith('write_triage') for name in _target_names(rig, ()))
        start = SettableClock(rig.clock.now)
        async with _served(rig.tmp_path / 'baseline', config, build_memory_service, start) as server:
            baseline = [await _add(server), await _add(server), await _add(server, 'Invoices batch hourly.')]
        start = SettableClock(rig.clock.now)
        async with _served(
            rig.tmp_path / 'wired', config, build_memory_service, start, triage_observer=None,
        ) as server:
            wired = [await _add(server), await _add(server), await _add(server, 'Invoices batch hourly.')]
        assert baseline[0].get('canonical_id') == _PARENT_ID, baseline[0]
        assert json.dumps(wired, sort_keys=True) == json.dumps(baseline, sort_keys=True)

    @pytest.mark.asyncio
    async def test_enabled_controller_serves_its_observer_and_stores(self, rig):
        config = _triaged(rig.config)
        _mem0_with_parent(rig.mem0)
        rig.data_dir = resolve_data_dir(config)
        assert rig.tmp_path in rig.data_dir.parents
        await rig.arm(Phase.SHADOW)
        config.triage_rollout = TriageRolloutConfig(enabled=True)

        controller = await start_triage_controller(
            config, memory_service=rig.service, journal=rig.journal, operator_root=rig.operator_root,
        )

        assert controller is not None
        rig.controllers.append(controller)
        replay = AddMemoryReplay(rig.journal, window=REPLAY_WINDOW, deadline_seconds=math.inf, clock=rig.clock)
        server = create_mcp_server(
            rig.service, write_journal=rig.journal, add_memory_replay=replay, triage_observer=controller.observer,
        )
        ack = await _add(server)
        await controller.observer.drained()
        assert ack.get('canonical_id') == _PARENT_ID, ack
        assert len(await controller.store.unsettled(10)) == 1
        names = _target_names(rig, controller.checkpoint_targets())
        assert {'write_triage', 'write_triage_audit', 'write_triage_control'} <= set(names)

        await controller.aclose()

        with pytest.raises(TriageStoreUnavailable):
            await controller.store.current_epoch()


async def _bound_note(rig: Rig) -> str:
    """The parent, with one separate note bound to it by a related-note reference; the note's id."""
    text = 'The drain takes an hour on the second worker pool.'
    rig.mem0.put(_PARENT_ID, _PARENT_BODY, category='procedural_knowledge')
    written = await rig.service.add_memory(
        content=text, category='procedural_knowledge', project_id=PROJECT, agent_id=_AGENT,
        related_note=reference_for(earlier_id=_PARENT_ID, earlier_text=_PARENT_BODY, source_text=text),
    )
    [memory_id] = written.memory_ids
    return memory_id


class TestRelatedNoteWiring:
    """server/main.py::build_related_notes: the read decoration a rollout serves, and its emergency switch."""

    @staticmethod
    async def _shown(server: Any) -> list[str]:
        """The related notes an exact read of the parent shows."""
        reply = await server._tool_manager.call_tool('get_memory_by_id', {
            'memory_id': _PARENT_ID, 'project_id': PROJECT,
        })
        assert 'error' not in reply, reply
        return [note['id'] for note in reply.get('related_notes', ())]

    @pytest.mark.asyncio
    async def test_the_default_config_serves_undecorated_reads(self, rig):
        assert build_related_notes(rig.config, rig.service, rig.journal, None) is None

    @pytest.mark.asyncio
    async def test_an_enabled_rollout_decorates_and_times_reads_until_they_are_suspended(self, rig):
        await rig.arm(Phase.SHADOW)
        controller = await rig.open()
        note_id = await _bound_note(rig)
        server = create_mcp_server(
            rig.service, write_journal=rig.journal,
            related_notes=build_related_notes(rig.config, rig.service, rig.journal, controller.latency),
        )

        assert await self._shown(server) == [note_id]
        assert controller.latency.status().buffered == 1

        rig.config.triage_rollout.suspend_related_notes = True
        assert await self._shown(server) == []
        assert controller.latency.status().buffered == 1

        rig.config.triage_rollout.suspend_related_notes = False
        assert await self._shown(server) == [note_id]

    @pytest.mark.asyncio
    async def test_a_controller_that_failed_to_open_hides_no_existing_note(self, rig):
        rig.config.triage_rollout = TriageRolloutConfig(enabled=True)
        note_id = await _bound_note(rig)
        server = create_mcp_server(
            rig.service, write_journal=rig.journal,
            related_notes=build_related_notes(rig.config, rig.service, rig.journal, None),
        )

        assert await self._shown(server) == [note_id]


class TestSeparationsAreChecked:
    @pytest.mark.asyncio
    async def test_a_write_the_candidate_separates_is_checked_by_the_tick_that_scores_it(
        self, tmp_path, mock_config, build_memory_service,
    ):
        async with writer_rig(tmp_path, mock_config, build_memory_service, phase=Phase.SHADOW) as served:
            await served.add()
            served.controller_clock.advance(timedelta(hours=1))

            await served.controller.run_tick()

            [trial] = await served.controller.store.evaluated_trials(served.epoch.epoch_id, limit=10)
            assert trial.evidence.verdict is not None
            assert trial.evidence.verdict.action is ObservedAction.STANDALONE
            assert trial.evidence.check == SeparationCheck(
                duplicate=False, readable=None, checked_at=served.controller_clock.now,
            )


# ---------------------------------------------------------------------------
# A failed open degrades the server to baseline and escalates once.
# ---------------------------------------------------------------------------

_needs_escalation = pytest.mark.skipif(
    not folded_escalation.HAS_ESCALATION, reason='escalation package unavailable (minimal env)',
)

#: Each store the controller opens, the file it opens under a data dir, and the class its refusal raises.
_DAMAGEABLE: tuple[tuple[str, Callable[[Path], Path], type[Exception]], ...] = (
    ('evidence', lambda data_dir: data_dir / STORE_FILENAME, TriageStoreUnavailable),
    ('control', lambda data_dir: data_dir / CONTROL_FILENAME, TriageControlUnavailable),
    ('audit_ledger', ledger_path, AuditLedgerUnavailable),
)


def _filed(root: Path) -> list[dict]:
    return [json.loads(path.read_text()) for path in sorted(escalation_queue_dir(root).glob('esc-*.json'))]


def _write_foreign_schema(path: Path) -> None:
    """An owner-only sqlite file at *path* whose ``user_version`` no store of ours writes."""
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    try:
        conn.execute('PRAGMA user_version = 999')
        conn.commit()
    finally:
        conn.close()
    os.chmod(path, 0o600)


def _wal_sidecars(data_dir: Path) -> list[Path]:
    """The ``-wal`` files beside the three trial stores; SQLite deletes one when its last connection closes."""
    stores = (data_dir / STORE_FILENAME, data_dir / CONTROL_FILENAME, ledger_path(data_dir))
    return [wal for wal in (store.with_name(store.name + '-wal') for store in stores) if wal.exists()]


class _UnreadableConfigService:
    """A memory service whose ``config`` raises, so resolving the candidate client fails after the stores open."""

    @property
    def config(self) -> Any:
        raise RuntimeError('config unreadable')


def _assert_one_startup_fault(rig: Rig, fault_class: str) -> dict:
    filed = _filed(rig.operator_root)
    assert len(filed) == 1, filed
    record = filed[0]
    assert record['category'] == 'write_triage_rollout_stop'
    assert record['agent_role'] == 'fused-memory/write-triage-rollout'
    assert record['level'] == 1
    assert fault_class in record['detail']
    assert PARENT_TEXT not in json.dumps(record)
    return record


@_needs_escalation
class TestFailedOpen:
    @pytest.mark.asyncio
    @pytest.mark.defect('review:14601:e212c731d774')
    @pytest.mark.parametrize(
        ('path_of', 'refusal'), [(path_of, refusal) for _name, path_of, refusal in _DAMAGEABLE],
        ids=[name for name, _path_of, _refusal in _DAMAGEABLE],
    )
    async def test_a_store_with_a_foreign_schema_serves_baseline_and_files_one_escalation(
        self, rig, path_of, refusal,
    ):
        rig.mem0.put('mem-parent-f', PARENT_TEXT, category='procedural_knowledge')
        rig.data_dir = resolve_data_dir(rig.config)
        assert rig.tmp_path in rig.data_dir.parents
        _write_foreign_schema(path_of(rig.data_dir))
        rig.config.triage_rollout = TriageRolloutConfig(enabled=True)

        controller = await start_triage_controller(
            rig.config, memory_service=rig.service, journal=rig.journal, operator_root=rig.operator_root,
        )

        assert controller is None
        record = _assert_one_startup_fault(rig, refusal.__name__)
        assert 'schema_mismatch' in record['detail']
        assert _wal_sidecars(rig.data_dir) == []

    @pytest.mark.asyncio
    @pytest.mark.defect('review:14601:e212c731d774')
    async def test_a_restart_over_the_same_damage_folds_into_the_open_record(self, rig):
        rig.data_dir = resolve_data_dir(rig.config)
        _write_foreign_schema(rig.data_dir / CONTROL_FILENAME)
        rig.config.triage_rollout = TriageRolloutConfig(enabled=True)

        for _restart in range(2):
            controller = await start_triage_controller(
                rig.config, memory_service=rig.service, journal=rig.journal, operator_root=rig.operator_root,
            )
            assert controller is None

        _assert_one_startup_fault(rig, TriageControlUnavailable.__name__)

    @pytest.mark.asyncio
    @pytest.mark.defect('review:14601:e212c731d774')
    async def test_a_failure_after_the_stores_opened_closes_them(self, rig):
        rig.data_dir = resolve_data_dir(rig.config)
        rig.config.triage_rollout = TriageRolloutConfig(enabled=True)
        service = _UnreadableConfigService()

        with pytest.raises(RuntimeError):
            await TriageController.from_config(
                rig.config, data_dir=rig.data_dir, memory_service=service, journal=rig.journal,
                operator_root=rig.operator_root, clock=rig.clock, model_call=None,
            )

        assert (rig.data_dir / STORE_FILENAME).exists()
        assert _wal_sidecars(rig.data_dir) == []

        controller = await start_triage_controller(
            rig.config, memory_service=service, journal=rig.journal, operator_root=rig.operator_root,
        )

        assert controller is None
        _assert_one_startup_fault(rig, RuntimeError.__name__)
        assert _wal_sidecars(rig.data_dir) == []


# ---------------------------------------------------------------------------
# The PRODUCER beat witnesses the observer now, however long a tick runs.
# ---------------------------------------------------------------------------


class _LongCallTransport:
    """``CandidateTransport``'s answers, each call first moving *clock* on by *step*: a tick that runs long."""

    def __init__(self, clock: SettableClock, step: timedelta) -> None:
        self.answers = CandidateTransport()
        self.clock = clock
        self.step = step
        self.calls = 0

    async def __call__(self, **request: Any) -> ResponsesReply:
        self.calls += 1
        self.clock.advance(self.step)
        return await self.answers(**request)


async def _enrol_scorable(rig: Rig, controller: TriageController, name: str = 'long') -> str:
    """One attach offered to *controller*'s observer and journaled as completed, so the next tick settles and scores it."""
    parent = f'mem-parent-{name}'
    rig.mem0.put(parent, PARENT_TEXT, category='procedural_knowledge')
    op = controller.observer.offer(capture(f'wk-{name}', decision=attach_decision(parent)))
    await controller.observer.drained()
    await journal_write_op(rig.journal, op)
    await journal_intent(
        rig.journal, op, status=Mem0IntentStatus.COMPLETED, memory_ids=(f'mem-child-{name}',), parent_id=parent,
    )
    return op


def _finding_kinds(status: RolloutStatus) -> set[WatchFinding]:
    return {found.finding for found in watch_findings(status)}


class TestProducerBeatFreshness:
    @pytest.mark.asyncio
    @pytest.mark.defect('review:14601:f835c67c1be9')
    async def test_a_tick_longer_than_the_expiry_leaves_a_fresh_producer_beat(self, rig):
        await rig.arm(Phase.SHADOW)
        transport = _LongCallTransport(
            rig.clock, timedelta(seconds=TriageRolloutConfig().heartbeat_expiry_seconds + 1),
        )
        rig.transport = transport
        controller = await rig.open()
        await _enrol_scorable(rig, controller)

        await controller.run_tick()

        assert transport.calls > 0
        status = await controller.status()
        assert status.beat_fresh(Pulse.PRODUCER)
        assert status.beats[Pulse.PRODUCER].at == rig.clock.now
        assert WatchFinding.PRODUCER_ABSENT not in _finding_kinds(status)

    @pytest.mark.asyncio
    @pytest.mark.defect('review:14601:f835c67c1be9')
    async def test_a_tick_hung_in_scoring_keeps_the_producer_beat_fresh(self, rig):
        await rig.arm(Phase.SHADOW)
        transport = HangingTransport()
        rig.transport = transport
        controller = await rig.open(heartbeat_seconds=0.01)
        await _enrol_scorable(rig, controller)

        controller.start()
        await transport.entered.wait()
        rig.clock.advance(timedelta(seconds=rig.rollout.heartbeat_expiry_seconds + 1))
        advanced = rig.clock.now

        async def producer_refreshed() -> bool:
            beat = (await controller.control.beats()).get(Pulse.PRODUCER)
            return beat is not None and beat.at >= advanced and beat.detail.get(PRODUCER_RUNNING) is True

        await wait_until(producer_refreshed)
        assert not transport.released.is_set()
        assert WatchFinding.PRODUCER_ABSENT not in _finding_kinds(await controller.status())


# ---------------------------------------------------------------------------
# A watch incident is reminded by the controller's delivery, never resolved by it.
# ---------------------------------------------------------------------------


@_needs_escalation
class TestWatchAlertDeliveryByTheController:
    @pytest.mark.defect('review:14601:c392726d2661')
    @pytest.mark.asyncio
    async def test_a_standing_watch_alert_is_reminded_not_resolved_at_its_first_reminder(self, rig):
        """``watch`` owns a watch incident's end; the controller, ticking first, only reminds it.

        Resolving it at the reminder made the next ``watch`` open generation
        ``#1`` of a finding that never ended, a new escalation record each day.
        """
        epoch = await rig.arm(Phase.SHADOW)
        controller = await rig.open()
        key = watch_alert_key(watch_alert_prefix(epoch.epoch_id, WatchFinding.EXPIRED_HOLDS.value, None), 0)
        assert await controller.control.enqueue_alert(
            key, AlertKind.WATCH, epoch.epoch_id, None, at=rig.clock.now,
            facts={'reason': WatchFinding.EXPIRED_HOLDS.value},
        )

        await controller.run_tick()
        delivered = next(alert for alert in await controller.control.alerts(limit=64) if alert.dedup_key == key)
        assert delivered.delivered_at is not None and delivered.escalation_id

        rig.clock.advance(timedelta(hours=rig.rollout.alert_reminder_hours + 1))
        await controller.run_tick()

        reminded = next(alert for alert in await controller.control.alerts(limit=64) if alert.dedup_key == key)
        assert reminded.resolved_at is None
        assert reminded.reminded_at == rig.clock.now
        mine = [record for record in _filed(rig.operator_root) if record['id'] == delivered.escalation_id]
        assert len(mine) == 1
