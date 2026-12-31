"""The rollout's durable status and watch findings, over real stores (PRD write-triage-shadow §§5–6, leaf η).

``read_status`` reads durable state only, so the same function answers with
the worker up or down; ``watch_findings`` is pure over its record.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import pytest_asyncio
from _triage_audit_fixtures import TrialBuilder

from fused_memory.config.triage_audit import TriageAuditConfig
from fused_memory.config.triage_rollout import TriageRolloutConfig
from fused_memory.maintenance.triage_audit_ledger import AuditLedger, RunOutcome, ledger_path
from fused_memory.maintenance.triage_reader_proof import READER_PROOF_RECENCY
from fused_memory.maintenance.triage_readers import ReaderId
from fused_memory.maintenance.triage_rollout_status import (
    STATUS_VERSION,
    STORE_AUDIT,
    STORE_CONTROL,
    STORE_EVIDENCE,
    UNVERSIONED_WITNESSES,
    RendererVerdict,
    Severity,
    WatchFinding,
    audit_due,
    read_status,
    renderer_verdict_of,
    watch_findings,
)
from fused_memory.server.triage_candidate import CANDIDATE_POLICY_DIGEST
from fused_memory.services.triage_control_store import TriageControlStore
from fused_memory.services.triage_controls import ControlFault, Pulse, StopFlag, StopReason
from fused_memory.services.triage_evidence import (
    ArmRequest,
    EpochState,
    FrozenReport,
    GapReason,
    Phase,
    TransitionCause,
    TransitionRequest,
    TriageLimits,
)
from fused_memory.services.triage_store import TriageStore, UnavailableReason

T0 = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
RELEASE = 'write-triage-v1'
CONFIG = TriageRolloutConfig()
AUDIT = TriageAuditConfig()
INTERVAL = timedelta(seconds=CONFIG.audit_interval_seconds)
CHILD_TEXT = 'zebra-quill status child note body'


@dataclass
class Rig:
    store: TriageStore
    control: TriageControlStore
    ledger: AuditLedger

    async def arm(
        self, *, to: Phase = Phase.BASELINE, release_id: str = RELEASE,
        policy_digest: str = CANDIDATE_POLICY_DIGEST, at: datetime = T0,
    ) -> EpochState:
        armed = await self.store.arm_epoch(ArmRequest(
            release_id=release_id, policy_digest=policy_digest, expected_prior_epoch=None, at=at,
        ))
        assert armed.state is not None, armed.refusal
        state = armed.state
        for index, phase in enumerate((Phase.SHADOW, Phase.CANARY, Phase.FULL)):
            if Phase(to) is state.phase:
                break
            moved = await self.store.transition(TransitionRequest(
                epoch_id=state.epoch_id, expected_version=state.version, target=phase,
                cause=TransitionCause.PROMOTED, at=at + timedelta(minutes=index + 1),
                report=FrozenReport(report_id=f'report-{phase.value}', metrics={'d': 3.4}),
            ))
            assert moved.state is not None, moved.refusal
            state = moved.state
        return state

    def finished_run(self, run_id: str, at: datetime, outcome: RunOutcome = RunOutcome.COMPLETED) -> None:
        """An audit run that began and finished at *at*."""
        self.ledger.begin_run(run_id, at=at)
        self.ledger.finish_run(run_id, outcome, {}, at=at)

    async def status(self, now: datetime, *, config: TriageRolloutConfig = CONFIG, **kwargs):
        return await read_status(
            self.store, self.control, self.ledger, config, AUDIT, now,
            limits=TriageLimits(pending_capacity=4), **kwargs,
        )

    async def beat_alive(self, now: datetime, **producer) -> None:
        await self.control.beat(Pulse.WORKER, at=now, detail={'ticks': 1})
        await self.control.beat(Pulse.PRODUCER, at=now, detail={
            'running': True, 'attempts': 5, 'journal_adds': 5, **producer,
        })
        await self.control.beat(Pulse.RENDERERS, at=now, detail={'units': {'orchestrator': 'current'}})


@pytest_asyncio.fixture
async def rig(tmp_path: Path) -> AsyncIterator[Rig]:
    store = TriageStore.in_data_dir(tmp_path, replay_window=timedelta(hours=1))
    await store.open()
    control = TriageControlStore.in_data_dir(tmp_path)
    await control.open()
    ledger = AuditLedger(ledger_path(tmp_path), config=AUDIT)
    try:
        yield Rig(store, control, ledger)
    finally:
        ledger.close()
        await control.close()
        await store.close()


def _findings(status) -> set[WatchFinding]:
    return {finding.finding for finding in watch_findings(status)}


class TestInertAndRecord:
    @pytest.mark.asyncio
    async def test_nothing_armed_and_disabled_is_inert(self, rig: Rig):
        status = await rig.status(T0)

        assert [finding.finding for finding in watch_findings(status)] == [WatchFinding.INERT]
        assert audit_due(status) is False

    @pytest.mark.asyncio
    async def test_the_record_carries_the_epoch_and_holds_no_text(self, rig: Rig):
        state = await rig.arm(to=Phase.SHADOW)
        await rig.store.record_gaps(state.epoch_id, GapReason.SHED, 2)
        await rig.beat_alive(T0 + timedelta(hours=1))

        status = await rig.status(T0 + timedelta(hours=1))
        record = status.as_record()

        assert record['status_version'] == STATUS_VERSION
        assert record['epoch'] == {
            'epoch_id': state.epoch_id, 'phase': 'shadow', 'version': state.version,
            'policy_digest': CANDIDATE_POLICY_DIGEST, 'release_id': RELEASE,
            'phase_started_at': state.phase_started_at.isoformat(), 'armed_at': T0.isoformat(),
        }
        assert record['watermarks'] == {}
        assert record['pending_count'] == 0
        assert record['gaps']['shed'] == 2
        assert [change['to_phase'] for change in record['transitions']] == ['baseline', 'shadow']
        assert record['report_ids'] == ['report-shadow']
        assert CHILD_TEXT not in json.dumps(record)


class TestLiveness:
    @pytest.mark.asyncio
    async def test_a_stale_worker_beat_alerts(self, rig: Rig):
        await rig.arm()
        await rig.beat_alive(T0)

        stale = await rig.status(T0 + timedelta(seconds=CONFIG.heartbeat_expiry_seconds + 1))
        fresh = await rig.status(T0 + timedelta(seconds=CONFIG.heartbeat_expiry_seconds - 1))

        assert WatchFinding.WORKER_STALE in _findings(stale)
        assert WatchFinding.WORKER_STALE not in _findings(fresh)
        assert {f.severity for f in watch_findings(stale) if f.finding is WatchFinding.WORKER_STALE} == {
            Severity.ALERT,
        }

    @pytest.mark.asyncio
    async def test_an_absent_producer_is_told_from_genuine_zero_writes(self, rig: Rig):
        await rig.arm()
        await rig.beat_alive(T0, running=False)
        absent = watch_findings(await rig.status(T0))

        await rig.beat_alive(T0, attempts=0, journal_adds=0)
        idle = watch_findings(await rig.status(T0))

        assert (WatchFinding.PRODUCER_ABSENT, Severity.ALERT) in {(f.finding, f.severity) for f in absent}
        assert WatchFinding.ZERO_WRITES not in {f.finding for f in absent}
        assert (WatchFinding.ZERO_WRITES, Severity.NOTICE) in {(f.finding, f.severity) for f in idle}
        assert WatchFinding.PRODUCER_ABSENT not in {f.finding for f in idle}


class TestPressure:
    @pytest.mark.asyncio
    async def test_a_full_queue_and_expired_holds_are_findings(self, rig: Rig):
        state = await rig.arm(to=Phase.SHADOW)
        await rig.beat_alive(T0)
        assert WatchFinding.EXPIRED_HOLDS not in _findings(await rig.status(T0))

        builder = TrialBuilder(rig.store, state, start=T0)
        for index in range(3):
            await builder.trial(f'wk-{index}', minute=index, action=None)
        assert WatchFinding.QUEUE_PRESSURE not in _findings(await rig.status(T0))

        await builder.trial('wk-3', minute=3, action=None)
        await rig.store.record_gaps(state.epoch_id, GapReason.RECEIPT_EXPIRED, 1)
        status = await rig.status(T0)

        assert status.pending_count == 4
        assert {WatchFinding.QUEUE_PRESSURE, WatchFinding.EXPIRED_HOLDS} <= _findings(status)


class TestAuditScheduling:
    @pytest.mark.asyncio
    async def test_a_baseline_is_due_once_armed_and_again_after_each_interval(self, rig: Rig):
        await rig.arm()
        assert audit_due(await rig.status(T0)) is True

        rig.finished_run('run-1', T0 + timedelta(minutes=5))

        assert audit_due(await rig.status(T0 + INTERVAL)) is False
        assert audit_due(await rig.status(T0 + INTERVAL + timedelta(minutes=6))) is True

    @pytest.mark.asyncio
    async def test_a_baseline_whose_audit_lane_is_dead_is_stale(self, rig: Rig):
        await rig.arm()
        assert WatchFinding.AUDIT_STALE not in _findings(await rig.status(T0 + 2 * INTERVAL))
        late = T0 + 2 * INTERVAL + timedelta(minutes=1)
        assert WatchFinding.AUDIT_STALE in _findings(await rig.status(late))

        rig.finished_run('run-1', late)

        assert WatchFinding.AUDIT_STALE not in _findings(await rig.status(late))

    @pytest.mark.asyncio
    @pytest.mark.parametrize('outcome', [RunOutcome.COMPLETED, RunOutcome.FAILED])
    async def test_a_run_from_before_the_epoch_was_armed_says_nothing_of_its_lane(self, rig: Rig, outcome):
        rig.finished_run('an-earlier-epochs', T0 - timedelta(days=9), outcome)
        rig.finished_run('just-before-arming', T0 - timedelta(minutes=5), outcome)
        await rig.arm()

        status = await rig.status(T0 + timedelta(minutes=1))

        assert audit_due(status) is True
        assert WatchFinding.AUDIT_STALE not in _findings(status)

    @pytest.mark.asyncio
    async def test_a_baseline_under_a_standing_stop_is_not_due(self, rig: Rig):
        state = await rig.arm()
        await rig.control.latch_stop(StopFlag(
            epoch_id=state.epoch_id, cause=TransitionCause.OPERATOR_STOP, reason=StopReason.OPERATOR,
            at=T0, report_id='report-stop',
        ))

        assert audit_due(await rig.status(T0)) is False

    @pytest.mark.asyncio
    async def test_a_stopped_epoch_is_not_due(self, rig: Rig):
        state = await rig.arm()
        stopped = await rig.store.transition(TransitionRequest(
            epoch_id=state.epoch_id, expected_version=state.version, target=Phase.STOPPED,
            cause=TransitionCause.OPERATOR_STOP, at=T0,
        ))
        assert stopped.applied, stopped.refusal

        assert audit_due(await rig.status(T0)) is False

    @pytest.mark.asyncio
    async def test_an_audited_phase_is_due_after_the_interval(self, rig: Rig):
        await rig.arm(to=Phase.SHADOW)
        rig.ledger.begin_run('run-1', at=T0)
        rig.ledger.finish_run('run-1', RunOutcome.COMPLETED, {}, at=T0 + timedelta(minutes=5))
        interval = timedelta(seconds=CONFIG.audit_interval_seconds)

        early = await rig.status(T0 + interval - timedelta(minutes=1))
        due = await rig.status(T0 + interval + timedelta(minutes=6))

        assert audit_due(early) is False
        assert audit_due(due) is True
        assert due.audit_deadline_seconds == AUDIT.run_deadline_seconds
        assert WatchFinding.AUDIT_STALE not in _findings(due)

    @pytest.mark.asyncio
    async def test_a_running_audit_is_not_due_until_its_deadline(self, rig: Rig):
        await rig.arm(to=Phase.SHADOW)
        start = T0 + timedelta(days=1)
        rig.ledger.begin_run('run-1', at=start)

        assert audit_due(await rig.status(start + timedelta(seconds=AUDIT.run_deadline_seconds - 1))) is False
        assert audit_due(await rig.status(start + timedelta(seconds=AUDIT.run_deadline_seconds + 1))) is True

    @pytest.mark.asyncio
    async def test_an_old_or_failed_audit_is_stale(self, rig: Rig):
        await rig.arm(to=Phase.SHADOW)
        rig.ledger.begin_run('run-1', at=T0)
        rig.ledger.finish_run('run-1', RunOutcome.COMPLETED, {}, at=T0)
        old = T0 + timedelta(seconds=2 * CONFIG.audit_interval_seconds + 60)
        assert WatchFinding.AUDIT_STALE in _findings(await rig.status(old))

        rig.ledger.begin_run('run-2', at=old)
        rig.ledger.finish_run('run-2', RunOutcome.FAILED, {}, at=old)
        assert WatchFinding.AUDIT_STALE in _findings(await rig.status(old + timedelta(minutes=1)))


def _unproven(status) -> list[str | None]:
    return [f.subject for f in watch_findings(status) if f.finding is WatchFinding.READERS_UNPROVEN]


class TestBaselineReaderProofs:
    """A baseline's audit lane can run on time and still prove nothing; the readers' own finding says so."""

    @pytest.mark.asyncio
    async def test_a_lane_that_runs_and_proves_nothing_alerts_once_two_runs_were_due(self, rig: Rig):
        await rig.arm()
        rig.finished_run('run-1', T0 + timedelta(minutes=5))
        rig.finished_run('run-2', T0 + INTERVAL + timedelta(minutes=5), RunOutcome.REFUSED)
        assert _unproven(await rig.status(T0 + 2 * INTERVAL)) == []

        status = await rig.status(T0 + 2 * INTERVAL + timedelta(minutes=1))

        assert _unproven(status) == [reader.value for reader in ReaderId]
        assert {f.severity for f in watch_findings(status) if f.finding is WatchFinding.READERS_UNPROVEN} == {
            Severity.ALERT,
        }
        assert WatchFinding.AUDIT_STALE not in _findings(status)

    @pytest.mark.asyncio
    async def test_each_reader_stands_on_its_own_proof_until_it_lapses(self, rig: Rig):
        state = await rig.arm()
        proven = T0 + timedelta(days=3)
        rig.ledger.record_reader_proof(state.epoch_id, ReaderId.OPUS, at=proven)
        assert _unproven(await rig.status(proven)) == [ReaderId.ASTRA.value]

        rig.ledger.record_reader_proof(state.epoch_id, ReaderId.ASTRA, at=proven + timedelta(hours=1))

        assert _unproven(await rig.status(proven + READER_PROOF_RECENCY)) == []
        assert _unproven(await rig.status(proven + READER_PROOF_RECENCY + timedelta(minutes=1))) == [
            ReaderId.OPUS.value,
        ]

    @pytest.mark.asyncio
    async def test_a_phase_whose_separations_are_audited_needs_no_proof(self, rig: Rig):
        await rig.arm(to=Phase.SHADOW)

        assert _unproven(await rig.status(T0 + timedelta(days=3))) == []

    @pytest.mark.asyncio
    async def test_an_unreadable_audit_ledger_says_nothing_of_the_readers(self, rig: Rig):
        await rig.arm()
        rig.ledger.close()

        status = await rig.status(T0 + timedelta(days=3))

        assert STORE_AUDIT in status.unavailable
        assert _unproven(status) == []


class TestCommissioning:
    @pytest.mark.asyncio
    async def test_awaiting_then_overdue_from_the_persisted_first_seen(self, rig: Rig):
        config = TriageRolloutConfig(enabled=True, release_id=RELEASE)
        await rig.control.note_release(RELEASE, at=T0)
        deadline = timedelta(hours=config.commissioning_deadline_hours)

        awaiting = watch_findings(await rig.status(T0 + deadline - timedelta(minutes=1), config=config))
        overdue = watch_findings(await rig.status(T0 + deadline + timedelta(minutes=1), config=config))

        assert (WatchFinding.AWAITING_DEPLOYMENT, Severity.NOTICE) in {(f.finding, f.severity) for f in awaiting}
        assert (WatchFinding.COMMISSIONING_OVERDUE, Severity.ALERT) in {(f.finding, f.severity) for f in overdue}
        assert WatchFinding.INERT not in {f.finding for f in overdue}

    @pytest.mark.asyncio
    async def test_another_release_or_policy_is_a_mismatch(self, rig: Rig):
        await rig.arm(release_id='write-triage-v0', policy_digest='an-older-policy')
        await rig.beat_alive(T0)
        config = TriageRolloutConfig(enabled=True, release_id=RELEASE)

        findings = _findings(await rig.status(T0, config=config))

        assert {WatchFinding.RELEASE_MISMATCH, WatchFinding.POLICY_MISMATCH} <= findings
        assert WatchFinding.AWAITING_DEPLOYMENT not in findings


class TestStopsFaultsAndRenderers:
    @pytest.mark.asyncio
    async def test_a_latched_stop_and_each_fault_are_findings(self, rig: Rig):
        state = await rig.arm(to=Phase.SHADOW)
        await rig.beat_alive(T0)
        await rig.control.latch_stop(StopFlag(
            epoch_id=state.epoch_id, cause=TransitionCause.OPERATOR_STOP, reason=StopReason.OPERATOR,
            at=T0, report_id='report-stop',
        ))
        await rig.control.latch_fault(ControlFault.SATURATION, state.epoch_id, at=T0)
        await rig.control.latch_fault(ControlFault.AUTH_LOST, state.epoch_id, at=T0)

        status = await rig.status(T0)
        findings = watch_findings(status)

        assert status.as_record()['stop']['report_id'] == 'report-stop'
        assert WatchFinding.STOPPED in {f.finding for f in findings}
        assert {f.subject for f in findings if f.finding is WatchFinding.FAULTED} == {'saturation', 'auth_lost'}

    @pytest.mark.asyncio
    async def test_a_blocking_or_stale_renderer_witness_is_a_finding(self, rig: Rig):
        await rig.arm(to=Phase.SHADOW)
        await rig.beat_alive(T0)
        assert WatchFinding.RENDERER_BLOCKED not in _findings(await rig.status(T0))

        await rig.control.beat(Pulse.RENDERERS, at=T0, detail={
            'units': {'orchestrator': 'current', 'orchestrator-reify': 'outdated'},
        })
        blocked = [f for f in watch_findings(await rig.status(T0)) if f.finding is WatchFinding.RENDERER_BLOCKED]
        assert [f.subject for f in blocked] == ['orchestrator-reify']

        await rig.control.beat(Pulse.RENDERERS, at=T0, detail={'units': {'orchestrator': 'current'}})
        # The witness is rewritten per watchdog watch, so it outlives the worker's heartbeat expiry.
        between = T0 + timedelta(seconds=CONFIG.heartbeat_expiry_seconds + 1)
        await rig.control.beat(Pulse.WORKER, at=between, detail={'ticks': 2})
        assert WatchFinding.RENDERER_BLOCKED not in _findings(await rig.status(between))

        later = T0 + timedelta(seconds=CONFIG.renderer_witness_expiry_seconds + 1)
        await rig.control.beat(Pulse.WORKER, at=later, detail={'ticks': 3})
        assert WatchFinding.RENDERER_BLOCKED in _findings(await rig.status(later))


class TestRendererVerdictOf:
    """The one fused-memory home of the version judgement: the watchdog reports raw witnesses, never verdicts."""

    @pytest.mark.parametrize(('witness', 'required', 'verdict'), [
        (1, 1, RendererVerdict.CURRENT),
        (2, 1, RendererVerdict.CURRENT),
        (2, 2, RendererVerdict.CURRENT),
        (0, 1, RendererVerdict.OUTDATED),
        (1, 2, RendererVerdict.OUTDATED),
    ])
    def test_a_version_at_or_above_the_required_one_is_current_and_below_it_outdated(self, witness, required, verdict):
        assert renderer_verdict_of(witness, required) is verdict

    @pytest.mark.parametrize('witness', [RendererVerdict.ABSENT, RendererVerdict.UNREFRESHED, RendererVerdict.MALFORMED])
    @pytest.mark.parametrize('required', [1, 2, 99])
    def test_an_unversioned_witness_passes_through_at_any_required_version(self, witness, required):
        assert renderer_verdict_of(witness, required) is witness

    def test_the_unversioned_witnesses_are_absent_unrefreshed_and_malformed(self):
        assert frozenset({
            RendererVerdict.ABSENT, RendererVerdict.UNREFRESHED, RendererVerdict.MALFORMED,
        }) == UNVERSIONED_WITNESSES

    @pytest.mark.parametrize('judged', [RendererVerdict.CURRENT, RendererVerdict.OUTDATED])
    def test_a_judged_verdict_is_not_a_witness(self, judged):
        with pytest.raises(ValueError):
            renderer_verdict_of(judged, 1)


class TestUnavailability:
    @pytest.mark.asyncio
    async def test_a_closed_store_is_a_finding_not_an_exception(self, rig: Rig):
        await rig.arm()
        await rig.store.close()

        status = await rig.status(T0)
        findings = watch_findings(status)

        assert (WatchFinding.STORE_UNAVAILABLE, Severity.ALERT, 'write_triage') in {
            (f.finding, f.severity, f.subject) for f in findings
        }
        assert status.unavailable == {STORE_EVIDENCE: UnavailableReason.CLOSED}

    @pytest.mark.asyncio
    async def test_an_unreadable_control_store_records_its_reason(self, rig: Rig):
        await rig.arm()
        await rig.control.close()

        status = await rig.status(T0)

        assert status.unavailable[STORE_CONTROL] is UnavailableReason.CLOSED
        record = status.as_record()
        assert record['unavailable'] == [STORE_CONTROL]
        assert record['unavailable_reasons'] == {STORE_CONTROL: 'closed'}
