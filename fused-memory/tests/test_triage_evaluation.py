"""The rollout evaluation: its inputs from durable stores, and the transition authority (PRD write-triage-shadow §§5–6, leaf η).

The subject is ``server/triage_evaluation.py``: :func:`arm_of`, the one arm
rule; :meth:`StoreInputs.collect`, which assembles ζ's ``RolloutInputs`` from
a real β store, ε's survey over a real audit ledger and ``link_heal.db``, and
the control store's carry and beats; :func:`apply_decision`, which applies a
``RolloutDecision`` only through β's CAS methods and the control store; and
:func:`evaluate_once`, which bounds one evaluation with the real ζ gates.

The readers are replayed from recorded bodies (``_triage_audit_fixtures``)
and the δ2 renderer is a fast stand-in subprocess, as ε's own suite uses.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime, timedelta
from itertools import islice
from pathlib import Path

import pytest
import pytest_asyncio
from _triage_audit_fixtures import (
    CHILD_TEXT,
    FAKE_RENDERER,
    PARENT_TEXT,
    SWEEP_MODEL,
    SWEEP_PROMPT_SHA256,
    T0,
    LinkHealBuilder,
    ReplayReaderCall,
    SettableClock,
    SweptLink,
    TrialBuilder,
    answering_readers,
    reader_route,
    tagged,
    throttled_reader,
    trial_measures,
)
from _triage_observer_fixtures import POLICY, shadow_store, store_at

from fused_memory.config.triage_audit import TriageAuditConfig
from fused_memory.config.triage_rollout import TriageRolloutConfig
from fused_memory.maintenance.link_heal import Verdict
from fused_memory.maintenance.link_heal_ledger import LEDGER_FILENAME
from fused_memory.maintenance.triage_audit import (
    AuditDeps,
    AuditExpectations,
    AuditRefusal,
    ControlSampler,
    RunReport,
    run_audit,
    survey_epoch,
)
from fused_memory.maintenance.triage_audit_ledger import AuditLedger, ledger_path
from fused_memory.maintenance.triage_cohort import (
    Arm,
    CohortOp,
    Component,
    FailOpenCounts,
    OperationalHealth,
    ReaderAnswers,
    ResolvedEvidence,
    RolloutInputs,
    cohort_ops,
)
from fused_memory.maintenance.triage_gates import (
    GateFinding,
    GateOutcome,
    GateReason,
    RolloutDecision,
    evaluate_rollout,
)
from fused_memory.maintenance.triage_readers import QUESTIONS_DIGEST, ReaderFault, ReaderId
from fused_memory.maintenance.triage_rollout_status import read_status
from fused_memory.maintenance.triage_sweep_evidence import AdjudicatorFingerprint
from fused_memory.server.triage_evaluation import (
    CANARY_BUCKETS,
    AppliedAction,
    Hold,
    StoreInputs,
    apply_decision,
    arm_of,
    evaluate_once,
    trial_arms,
)
from fused_memory.services.triage_control_store import TriageControlStore
from fused_memory.services.triage_controls import AlertKind, Pulse, StopFlag, StopReason
from fused_memory.services.triage_evidence import (
    ROUTING_BUCKETS,
    ArmRequest,
    EpochState,
    EvaluatedCursor,
    EvaluatedTrial,
    GapReason,
    JournalAudit,
    Phase,
    SeparationCheck,
    TransitionCause,
    TransitionRefusal,
    TransitionRequest,
    TrialKey,
    TrialRecord,
    TrialState,
    WorkPriority,
    WorkState,
)
from fused_memory.services.triage_measurements import LatencyKind, LatencySample
from fused_memory.services.triage_observation import ObservedAction, ObservedFailOpenStage
from fused_memory.services.triage_store import TriageStore

# Medium: real sqlite stores on disk, and the survey runs a stand-in renderer subprocess.
pytestmark = pytest.mark.medium

NOW = T0 + timedelta(days=1)
CONFIG = TriageRolloutConfig()
SAMPLER = ControlSampler(seed=1580701)
FINGERPRINT = AdjudicatorFingerprint(model=SWEEP_MODEL, prompt_sha256=SWEEP_PROMPT_SHA256)
KEEP = ObservedAction.KEEP
STANDALONE = ObservedAction.STANDALONE
PREVIEW = ObservedAction.STANDALONE_WITH_PREVIEW

#: Both readers' resolved membership answers on a plain separation.
ANSWERS = {
    ReaderId.OPUS: ReaderAnswers(membership=Verdict.RELATED),
    ReaderId.ASTRA: ReaderAnswers(membership=Verdict.UNRELATED),
}


class NoSiblings:
    """A SiblingSource for earlier records with no existing children."""

    async def grouped_block(self, project_id: str, earlier_id: str):
        return None


def swept(write_key: str, *, verdict: Verdict = Verdict.UNRELATED) -> SweptLink:
    """The sweep's examination of the link trial *write_key* made, at its frozen texts."""
    return SweptLink(
        child_id=f'mem-{write_key}', parent_id='mem-parent-1',
        child_text=tagged(CHILD_TEXT, write_key), parent_text=PARENT_TEXT, verdict=verdict,
    )


@dataclass
class Rig:
    """A live epoch over real stores: β, the control store, ε's audit ledger and ``link_heal.db``."""

    tmp_path: Path
    store: TriageStore
    epoch: EpochState
    trials: TrialBuilder
    link_heal: LinkHealBuilder
    audit: AuditLedger
    control: TriageControlStore
    clock: SettableClock

    def deps(self, **overrides) -> AuditDeps:
        values = {
            'store': self.store,
            'link_heal_path': self.link_heal.path,
            'audit_ledger': self.audit,
            'routes': {reader: reader_route(reader) for reader in ReaderId},
            'calls': {
                ReaderId.OPUS: ReplayReaderCall.answering('opus'),
                ReaderId.ASTRA: ReplayReaderCall.answering('astra'),
            },
            'siblings': NoSiblings(),
            'renderer': FAKE_RENDERER,
            'config': TriageAuditConfig(enabled=True),
            'expected': AuditExpectations(
                policy_digest=POLICY, adjudicator=FINGERPRINT, renderer_version=1,
                questions_digest=QUESTIONS_DIGEST, sampler=SAMPLER,
            ),
            'clock': self.clock,
        }
        values.update(overrides)
        return AuditDeps(**values)

    def inputs(self, **overrides) -> StoreInputs:
        return StoreInputs(audit=self.deps(**overrides), control=self.control, config=CONFIG)

    async def reopen_control(self) -> None:
        """A restart of the control store: every carry is read back from disk."""
        await self.control.close()
        self.control = TriageControlStore.in_data_dir(self.tmp_path / 'control')
        await self.control.open()

    async def reopen_store(self) -> None:
        """A restart of the evidence store."""
        await self.store.close()
        self.store = store_at(self.tmp_path / 'store')
        await self.store.open()
        self.trials.store = self.store

    async def promoted(self, target: Phase, at: datetime) -> EpochState:
        """The epoch moved one edge to *target* at *at*, with the rig's trials now offered in it."""
        moved = await self.store.transition(TransitionRequest(
            epoch_id=self.epoch.epoch_id, expected_version=self.epoch.version, target=target,
            cause=TransitionCause.PROMOTED, at=at,
        ))
        assert moved.applied and moved.state is not None, moved.refusal
        self.epoch = self.trials.epoch = moved.state
        return moved.state

    async def settled(self) -> list[EvaluatedTrial]:
        rows: list[EvaluatedTrial] = []
        after: EvaluatedCursor | None = None
        while page := await self.store.evaluated_trials(self.epoch.epoch_id, after=after, limit=64):
            rows.extend(page)
            after = page[-1].cursor
        return rows


async def _open_control(tmp_path: Path) -> TriageControlStore:
    control = TriageControlStore.in_data_dir(tmp_path / 'control')
    await control.open()
    return control


@contextlib.asynccontextmanager
async def rig_over(tmp_path: Path, store: TriageStore, epoch: EpochState) -> AsyncIterator[Rig]:
    """A :class:`Rig` on *store*'s live *epoch*; closes every store, *store* included."""
    audit = AuditLedger(ledger_path(tmp_path), config=TriageAuditConfig(enabled=True))
    control = await _open_control(tmp_path)
    made = Rig(
        tmp_path=tmp_path, store=store, epoch=epoch, trials=TrialBuilder(store, epoch),
        link_heal=LinkHealBuilder(tmp_path / LEDGER_FILENAME), audit=audit, control=control,
        clock=SettableClock(NOW),
    )
    try:
        yield made
    finally:
        await made.control.close()
        audit.close()
        await made.store.close()


@pytest_asyncio.fixture
async def rig(tmp_path: Path):
    store, epoch = await shadow_store(tmp_path / 'store')
    async with rig_over(tmp_path, store, epoch) as made:
        yield made


@pytest_asyncio.fixture
async def baseline_rig(tmp_path: Path):
    """A :class:`Rig` whose epoch was armed at T0 and is still in BASELINE."""
    store = store_at(tmp_path / 'store')
    await store.open()
    armed = await store.arm_epoch(ArmRequest(
        release_id='rel-baseline', policy_digest=POLICY, expected_prior_epoch=None, at=T0,
    ))
    assert armed.state is not None, armed.refusal
    async with rig_over(tmp_path, store, armed.state) as made:
        yield made


def by_key(ops: tuple[CohortOp, ...]) -> dict[str, CohortOp]:
    """*ops* by write key: an op id is ``<write_key>/<lifetime>``."""
    return {op.op_id.split('/')[0]: op for op in ops}


def canary_keys(epoch: EpochState, arm: Arm, n: int) -> list[str]:
    """The first *n* write keys ``w-c<i>`` a CANARY phase of *epoch* routes to *arm*."""
    candidates = (f'w-c{i}' for i in range(10_000))
    keys = list(islice((key for key in candidates if arm_of(Phase.CANARY, epoch.bucket(key)) is arm), n))
    assert len(keys) == n, f'only {len(keys)} of {n} candidate keys route to {arm}'
    return keys


async def unmoved(rig: Rig) -> bool:
    """The rig's epoch still stands at the phase and version it was read at."""
    current = await rig.store.current_epoch()
    return current is not None and (current.epoch_id, current.phase, current.version) == (
        rig.epoch.epoch_id, rig.epoch.phase, rig.epoch.version,
    )


async def evaluation_beat(control: TriageControlStore) -> dict:
    beat = (await control.beats()).get(Pulse.EVALUATION)
    assert beat is not None, 'the evaluation recorded no beat for status'
    return dict(beat.detail)


# ---------------------------------------------------------------------------
# (a) The one arm rule, and the ops ζ builds over the survey and the settled trials.
# ---------------------------------------------------------------------------


class TestArmRule:
    def test_canary_is_the_lowest_tenth_of_the_buckets(self):
        assert CANARY_BUCKETS == ROUTING_BUCKETS // 10

    @pytest.mark.parametrize(('phase', 'bucket', 'arm'), [
        (Phase.BASELINE, 0, Arm.SHADOW),
        (Phase.SHADOW, 0, Arm.SHADOW),
        (Phase.SHADOW, ROUTING_BUCKETS - 1, Arm.SHADOW),
        (Phase.CANARY, 0, Arm.TREATED),
        (Phase.CANARY, CANARY_BUCKETS - 1, Arm.TREATED),
        (Phase.CANARY, CANARY_BUCKETS, Arm.CONTROL),
        (Phase.CANARY, ROUTING_BUCKETS - 1, Arm.CONTROL),
        (Phase.FULL, 0, Arm.TREATED),
        (Phase.FULL, ROUTING_BUCKETS - 1, Arm.TREATED),
    ])
    def test_arm_of_phase_and_bucket(self, phase, bucket, arm):
        assert arm_of(phase, bucket) is arm

    @pytest.mark.parametrize('phase', [Phase.OFF, Phase.STOPPED])
    def test_a_phase_with_no_authority_is_never_treated(self, phase):
        assert arm_of(phase, 0) is Arm.SHADOW

    @pytest.mark.parametrize(('version', 'bucket', 'arm'), [
        (3, 0, Arm.TREATED),
        (3, CANARY_BUCKETS, Arm.CONTROL),
        (2, 0, Arm.SHADOW),
        (4, 0, Arm.TREATED),
        (9, 0, Arm.SHADOW),
    ])
    def test_trial_arms_maps_a_records_phase_version_and_bucket(self, version, bucket, arm):
        phases = {1: Phase.BASELINE, 2: Phase.SHADOW, 3: Phase.CANARY, 4: Phase.FULL}
        at = datetime(2026, 12, 24, 9, 0).astimezone()
        record = TrialRecord(
            key=TrialKey('wk', 1), epoch_id='e', phase_version=version, write_op_id='op', project_id='p',
            bucket=bucket, priority=WorkPriority.LIVE, state=TrialState.SETTLED, work=WorkState.PENDING,
            offered_at=at, settled_at=at, stored_id='m', parent_id='mp', parent_sha256=None, child_sha256=None,
        )
        assert trial_arms(phases)(record) is arm


class TestCollectedOps:
    @pytest.mark.asyncio
    async def test_ops_are_zetas_cohort_over_the_survey_and_the_settled_trials(self, rig):
        await rig.trials.trial('w-keep', minute=1, action=KEEP)
        await rig.trials.trial('w-sep', minute=2, action=STANDALONE)
        await rig.trials.trial('w-pending', minute=3, action=None)
        await rig.trials.trial('w-solo', minute=4, action=STANDALONE, linked=False)
        rig.link_heal.run([swept('w-keep'), swept('w-sep')])
        survey = await survey_epoch(rig.deps(), rig.epoch, now=NOW)
        expected = cohort_ops(survey.snapshot, await rig.settled(), arm_of=lambda record: Arm.SHADOW, now=NOW)

        inputs = await rig.inputs().collect(rig.epoch, NOW)

        assert isinstance(inputs, RolloutInputs)
        assert (inputs.epoch_id, inputs.phase, inputs.now) == (rig.epoch.epoch_id, Phase.SHADOW, NOW)
        assert inputs.phase_started_at == rig.epoch.phase_started_at
        assert inputs.ops == tuple(sorted(expected, key=lambda op: op.op_id))
        ops = by_key(inputs.ops)
        assert set(ops) == {'w-keep', 'w-sep', 'w-pending', 'w-solo'}
        assert ops['w-sep'].changed and ops['w-sep'].matched
        assert ops['w-pending'].verdict_pending
        assert ops['w-solo'].parent_id is None

    @pytest.mark.asyncio
    async def test_each_trial_takes_the_arm_of_the_phase_it_was_enrolled_in(self, tmp_path):
        store = store_at(tmp_path / 'store')
        await store.open()
        audit = AuditLedger(ledger_path(tmp_path), config=TriageAuditConfig(enabled=True))
        control = await _open_control(tmp_path)
        try:
            armed = await store.arm_epoch(ArmRequest(
                release_id='rel-arms', policy_digest=POLICY, expected_prior_epoch=None, at=T0 - timedelta(hours=4),
            ))
            assert armed.state is not None
            states = {Phase.BASELINE: armed.state}
            for offset, phase in enumerate((Phase.SHADOW, Phase.CANARY, Phase.FULL), start=1):
                before = states[list(states)[-1]]
                moved = await store.transition(TransitionRequest(
                    epoch_id=before.epoch_id, expected_version=before.version, target=phase,
                    cause=TransitionCause.PROMOTED, at=T0 - timedelta(hours=4 - offset),
                ))
                assert moved.applied and moved.state is not None, moved.refusal
                states[phase] = moved.state
            full = states[Phase.FULL]
            [treated] = canary_keys(full, Arm.TREATED, 1)
            [control_key] = canary_keys(full, Arm.CONTROL, 1)
            enrolled = {
                'w-base': Phase.BASELINE, 'w-shadow': Phase.SHADOW,
                treated: Phase.CANARY, control_key: Phase.CANARY, 'w-full': Phase.FULL,
            }
            for minute, (write_key, phase) in enumerate(enrolled.items(), start=1):
                await TrialBuilder(store, states[phase]).trial(write_key, minute=minute, action=KEEP)
            deps = AuditDeps(
                store=store, link_heal_path=tmp_path / LEDGER_FILENAME, audit_ledger=audit, routes={}, calls={},
                siblings=NoSiblings(), renderer=FAKE_RENDERER, config=TriageAuditConfig(enabled=True),
                expected=AuditExpectations(
                    policy_digest=POLICY, adjudicator=FINGERPRINT, renderer_version=1,
                    questions_digest=QUESTIONS_DIGEST, sampler=SAMPLER,
                ),
                clock=SettableClock(NOW),
            )

            inputs = await StoreInputs(audit=deps, control=control, config=CONFIG).collect(full, NOW)

            arms = {key: op.arm for key, op in by_key(inputs.ops).items()}
            assert arms == {
                'w-base': Arm.SHADOW, 'w-shadow': Arm.SHADOW,
                treated: Arm.TREATED, control_key: Arm.CONTROL, 'w-full': Arm.TREATED,
            }
            assert inputs.phase is Phase.FULL
        finally:
            await control.close()
            audit.close()
            await store.close()

    @pytest.mark.asyncio
    async def test_a_treated_separation_is_audited_so_its_op_owes_no_reader_evidence(self, rig):
        """The ε→ζ join ``triage_gates.py::_canary`` waits on: a treated op owing a reader waits, then STOPs."""
        moved = await rig.store.transition(TransitionRequest(
            epoch_id=rig.epoch.epoch_id, expected_version=rig.epoch.version, target=Phase.CANARY,
            cause=TransitionCause.PROMOTED, at=T0 - timedelta(minutes=30),
        ))
        assert moved.applied and moved.state is not None, moved.refusal
        canary = moved.state
        treated = canary_keys(canary, Arm.TREATED, 2)
        kept = canary_keys(canary, Arm.CONTROL, 2)
        trials = TrialBuilder(rig.store, canary)
        await trials.trial(kept[0], minute=1, action=KEEP)
        await trials.trial(kept[1], minute=1.5, action=KEEP)
        for minute, name, action in ((2, treated[0], STANDALONE), (3, treated[1], PREVIEW)):
            changed = await trials.trial(name, minute=minute, action=action, treated=True)
            await rig.store.record_separation_check(
                changed.key, SeparationCheck(duplicate=False, readable=True, checked_at=NOW),
            )
        rig.link_heal.run([swept(name) for name in kept])
        await run_audit(rig.deps(), now=NOW, deadline=NOW + timedelta(hours=1))

        inputs = await rig.inputs().collect(canary, NOW)

        ops = by_key(inputs.ops)
        for name in treated:
            op = ops[name]
            assert (op.arm, op.changed, op.parent_id, op.sweep) == (Arm.TREATED, True, 'mem-parent-1', None)
            assert (op.matched, op.delivered, op.duplicate) == (False, True, False)
            assert op.missing_readers == () and op.pending_flags == frozenset(), name


# ---------------------------------------------------------------------------
# (b) The carry: prior ops, refusal first-seen and the frozen cut survive a restart.
# ---------------------------------------------------------------------------


class TestCarry:
    @pytest.mark.asyncio
    async def test_each_collect_persists_its_ops_as_the_next_prior(self, rig):
        await rig.trials.trial('w-keep', minute=1, action=KEEP)
        await rig.trials.trial('w-sep', minute=2, action=STANDALONE)
        rig.link_heal.run([swept('w-keep'), swept('w-sep')])

        inputs = await rig.inputs().collect(rig.epoch, NOW)
        await rig.reopen_control()

        carry = await rig.control.carry(rig.epoch.epoch_id, rig.epoch.version)
        assert [CohortOp.from_record(record) for record in carry.ops] == list(inputs.ops)

    @pytest.mark.asyncio
    async def test_an_op_still_owing_keeps_its_owed_since_across_a_restart(self, rig):
        await rig.trials.trial('w-sep', minute=2, action=STANDALONE)
        rig.link_heal.run([swept('w-sep')])
        first = by_key((await rig.inputs().collect(rig.epoch, NOW)).ops)['w-sep']
        assert first.owes_evidence  # no reader has answered
        # As an earlier evaluation would have left it: resolved once, owed again since an hour after it settled.
        owed_since = first.settled_at + timedelta(hours=1)
        resolved = ResolvedEvidence(readers=ANSWERS)
        prior = dataclasses.replace(first, owed_since=owed_since, last_resolved=resolved)
        await rig.control.save_carry(rig.epoch.epoch_id, refusals={}, ops=[prior.as_record()])
        await rig.reopen_control()

        again = by_key((await rig.inputs().collect(rig.epoch, NOW + timedelta(hours=1))).ops)['w-sep']

        assert again.owes_evidence
        assert again.owed_since == owed_since
        assert again.last_resolved == resolved

    @pytest.mark.asyncio
    async def test_an_op_whose_pair_was_purged_keeps_its_last_resolved_answers(self, rig):
        await rig.trials.trial('w-sep', minute=2, action=STANDALONE)
        rig.link_heal.run([swept('w-sep')])
        first = by_key((await rig.inputs().collect(rig.epoch, NOW)).ops)['w-sep']
        resolved = dataclasses.replace(first, readers=ANSWERS, flags=frozenset(), owed_since=None, last_resolved=None)
        assert resolved.evidence_resolved
        await rig.control.save_carry(rig.epoch.epoch_id, refusals={}, ops=[resolved.as_record()])
        later = T0 + timedelta(days=36)
        purged = await rig.store.purge_expired(later, limit=64)
        assert purged.pair_texts_deleted >= 1
        await rig.reopen_control()

        op = by_key((await rig.inputs().collect(rig.epoch, later)).ops)['w-sep']

        assert dict(op.readers) == ANSWERS
        assert op.evidence_resolved

    @pytest.mark.asyncio
    async def test_a_refusal_keeps_its_first_seen_and_drops_once_it_clears(self, rig):
        await rig.trials.trial('w-keep', minute=1, action=KEEP)
        # No link_heal.db yet: the survey refuses LEDGER_UNAVAILABLE.
        first = await rig.inputs().collect(rig.epoch, NOW)
        assert first.audit_refusals[AuditRefusal.LEDGER_UNAVAILABLE] == NOW
        await rig.reopen_control()

        second = await rig.inputs().collect(rig.epoch, NOW + timedelta(hours=1))
        assert second.audit_refusals[AuditRefusal.LEDGER_UNAVAILABLE] == NOW

        rig.link_heal.run([swept('w-keep')])
        cleared = await rig.inputs().collect(rig.epoch, NOW + timedelta(hours=2))
        assert AuditRefusal.LEDGER_UNAVAILABLE not in cleared.audit_refusals
        carry = await rig.control.carry(rig.epoch.epoch_id, rig.epoch.version)
        assert AuditRefusal.LEDGER_UNAVAILABLE.value not in carry.refusals

    @pytest.mark.asyncio
    async def test_a_persisted_cut_is_passed_as_the_frozen_cut(self, rig):
        cut = T0 + timedelta(hours=6)
        await rig.control.save_cut(rig.epoch.epoch_id, rig.epoch.version, cut)
        await rig.reopen_control()

        inputs = await rig.inputs().collect(rig.epoch, NOW)

        assert inputs.frozen_cut == cut

    @pytest.mark.asyncio
    async def test_a_cut_of_an_earlier_phase_is_not_this_phases(self, rig):
        await rig.control.save_cut(rig.epoch.epoch_id, rig.epoch.version - 1, T0)

        inputs = await rig.inputs().collect(rig.epoch, NOW)

        assert inputs.frozen_cut is None


# ---------------------------------------------------------------------------
# (c) Liveness and health from durable evidence only; what has no producer stays None.
# ---------------------------------------------------------------------------


class TestLivenessAndHealth:
    @pytest.mark.asyncio
    async def test_nothing_proven_is_nothing_live(self, rig):
        inputs = await rig.inputs().collect(rig.epoch, NOW)

        assert inputs.liveness == frozenset()

    @pytest.mark.asyncio
    async def test_the_producer_is_live_on_a_fresh_running_beat_and_a_recent_trial(self, rig):
        # What a restart with no write since leaves: the counters start again with the process.
        beat = {'running': True, 'attempts': 0, 'journal_adds': 0}
        await rig.control.beat(Pulse.PRODUCER, at=NOW - timedelta(seconds=10), detail=beat)
        assert Component.PRODUCER not in (await rig.inputs().collect(rig.epoch, NOW)).liveness

        await rig.trials.trial('w-pending', minute=1, action=None)
        assert (await rig.inputs().collect(rig.epoch, NOW)).liveness == {Component.PRODUCER}

        await rig.control.beat(Pulse.PRODUCER, at=NOW - timedelta(seconds=10), detail={**beat, 'running': False})
        assert Component.PRODUCER not in (await rig.inputs().collect(rig.epoch, NOW)).liveness

        stale = NOW - timedelta(seconds=CONFIG.heartbeat_expiry_seconds + 1)
        await rig.control.beat(Pulse.PRODUCER, at=stale, detail=beat)
        assert Component.PRODUCER not in (await rig.inputs().collect(rig.epoch, NOW)).liveness

    @pytest.mark.asyncio
    async def test_a_producer_with_no_recent_trial_is_not_live_whatever_it_has_counted(self, rig):
        await rig.trials.trial('w-old', minute=1, action=None)
        later = NOW + timedelta(days=1)
        await rig.control.beat(
            Pulse.PRODUCER, at=later - timedelta(seconds=10), detail={'running': True, 'attempts': 3, 'journal_adds': 2},
        )

        assert Component.PRODUCER not in (await rig.inputs().collect(rig.epoch, later)).liveness

    @pytest.mark.asyncio
    async def test_the_journal_is_live_once_a_journal_audit_applied(self, rig):
        assert Component.JOURNAL not in (await rig.inputs().collect(rig.epoch, NOW)).liveness
        applied = await rig.store.record_journal_audit(JournalAudit(
            epoch_id=rig.epoch.epoch_id, after=0, position=4, gaps={}, at=NOW - timedelta(minutes=5),
        ))
        assert applied.applied

        assert Component.JOURNAL in (await rig.inputs().collect(rig.epoch, NOW)).liveness

    @pytest.mark.asyncio
    async def test_the_model_is_live_on_a_recent_verdict(self, rig):
        await rig.trials.trial('w-pending', minute=1, action=None)
        assert Component.MODEL not in (await rig.inputs().collect(rig.epoch, NOW)).liveness

        await rig.trials.trial('w-keep', minute=2, action=KEEP)
        assert Component.MODEL in (await rig.inputs().collect(rig.epoch, NOW)).liveness
        assert Component.MODEL not in (await rig.inputs().collect(rig.epoch, NOW + timedelta(days=2))).liveness

    @pytest.mark.asyncio
    async def test_the_sweep_is_live_on_a_recent_examination_of_a_trial_link(self, rig):
        await rig.trials.trial('w-keep', minute=1, action=KEEP)
        assert Component.SWEEP not in (await rig.inputs().collect(rig.epoch, NOW)).liveness

        run_id = rig.link_heal.run([swept('w-keep')])
        assert Component.SWEEP in (await rig.inputs().collect(rig.epoch, NOW)).liveness

        rig.link_heal.backdate_run_finish(run_id, NOW - timedelta(hours=49))
        assert Component.SWEEP not in (await rig.inputs().collect(rig.epoch, NOW)).liveness

    @pytest.mark.asyncio
    async def test_the_readers_are_live_once_each_routed_reader_has_answered(self, rig):
        await rig.trials.trial('w-keep', minute=1, action=KEEP)
        await rig.trials.trial('w-sep', minute=2, action=STANDALONE)
        rig.link_heal.run([swept('w-keep'), swept('w-sep')])
        assert Component.READERS not in (await rig.inputs().collect(rig.epoch, NOW)).liveness

        report = await run_audit(rig.deps(), now=NOW, deadline=NOW + timedelta(hours=1))
        readers = {reading.key.reader for reading in rig.audit.readings(rig.epoch.epoch_id)}
        assert readers == set(ReaderId), report

        assert Component.READERS in (await rig.inputs().collect(rig.epoch, NOW)).liveness
        # An unrouted reader cannot be asked again, so its old answers prove nothing live.
        unrouted = rig.inputs(routes={ReaderId.OPUS: reader_route(ReaderId.OPUS)})
        assert Component.READERS not in (await unrouted.collect(rig.epoch, NOW)).liveness

    @pytest.mark.asyncio
    async def test_coverage_reconciliation_and_backlog_are_measured_from_the_stores(self, rig):
        await rig.trials.trial('w-keep', minute=1, action=KEEP)
        await rig.trials.trial('w-sep', minute=2, action=STANDALONE)
        await rig.trials.trial('w-pending', minute=3, action=None)
        await rig.trials.trial('w-solo', minute=4, action=KEEP, linked=False)
        await rig.store.record_journal_audit(JournalAudit(
            epoch_id=rig.epoch.epoch_id, after=0, position=9,
            gaps={GapReason.MISSING_OFFER: ['op-missed']}, at=NOW - timedelta(minutes=5),
        ))
        rig.link_heal.run([swept('w-keep'), swept('w-sep')], stage=True)
        rig.link_heal.backdate_pending(timedelta(hours=49), now=NOW)

        health = (await rig.inputs().collect(rig.epoch, NOW)).health

        # Eligible: the settled, hashed links whose candidate work ended; executed: those with a verdict.
        assert (health.eligible_pairs, health.executed_pairs) == (2, 2)
        # Every settled trial reconciles; the journal also shows one write no trial was offered for.
        assert (health.journal_writes, health.reconciled_writes) == (5, 4)
        assert health.overdue_repair == 2
        assert health.sweep_overdue is False

    @pytest.mark.asyncio
    async def test_with_nothing_recorded_the_measurements_stay_none(self, rig):
        health = (await rig.inputs().collect(rig.epoch, NOW)).health

        for unmeasured in (
            'control_fail_open', 'overdue_repair', 'baseline_overdue_repair_max',
            'decorated_read_extra_p95_ms', 'add_p95_extra_ms',
        ):
            assert getattr(health, unmeasured) is None, unmeasured
        assert (health.decorated_reads, health.add_samples, health.baseline_add_samples) == (0, 0, 0)

    @pytest.mark.asyncio
    async def test_an_unreadable_sweep_ledger_measures_no_backlog(self, rig):
        await rig.trials.trial('w-keep', minute=1, action=KEEP)

        health = (await rig.inputs().collect(rig.epoch, NOW)).health

        assert health.overdue_repair is None
        assert health.sweep_overdue is None

    @pytest.mark.asyncio
    async def test_no_writes_measures_no_share(self, rig):
        health = (await rig.inputs().collect(rig.epoch, NOW)).health

        assert (health.eligible_pairs, health.executed_pairs) == (None, None)
        assert (health.journal_writes, health.reconciled_writes) == (None, None)


MEASURED = trial_measures()
#: The epoch is armed at 09:00, so seven complete UTC days lie behind it at the eighth daily evaluation.
STEADY_DAYS = 8


def owed(inputs: RolloutInputs) -> set[GateReason | None]:
    """The measurements the real gates find missing in *inputs*."""
    return {
        finding.check for finding in evaluate_rollout(inputs).findings
        if finding.reason is GateReason.MISSING_MEASUREMENT
    }


class TestMeasuredHealth:
    """The health the gates judge, from what a running service left in the stores."""

    async def _daily(self, rig: Rig, *, unreadable_on: int | None = None, reopening: bool = False) -> RolloutInputs:
        """Evaluate the baseline at T0 and once a day after it, two heals overdue; the last inputs.

        The count was three on day 2 only. *unreadable_on* hides the sweep's ledger for that day's evaluation.
        """
        inputs = None
        for day in range(STEADY_DAYS + 1):
            now = T0 + timedelta(days=day)
            if day:
                await rig.trials.trial(f'w-{day}', minute=day * 1440 - 1, action=KEEP, measures=MEASURED)
            rig.link_heal.path.unlink(missing_ok=True)
            if day != unreadable_on:
                links = [swept(f'w-{day}-{n}') for n in range(3 if day == 2 else 2)]
                rig.link_heal.run(links, stage=True)
                rig.link_heal.backdate_pending(timedelta(hours=49), now=now)
            if reopening:
                await rig.reopen_store()
            inputs = await rig.inputs().collect(rig.epoch, now)
        assert inputs is not None
        return inputs

    @pytest.mark.asyncio
    @pytest.mark.parametrize('reopening', [False, True])
    async def test_seven_evaluated_days_measure_the_baseline(self, baseline_rig, reopening):
        inputs = await self._daily(baseline_rig, reopening=reopening)

        health = inputs.health
        assert health.fail_open == health.baseline_fail_open == FailOpenCounts(attempts=8, fail_opens=0)
        assert health.baseline_overdue_repair_max == 3
        assert evaluate_rollout(inputs).outcome is not GateOutcome.WAIT
        assert not {GateReason.FAIL_OPEN_RISE, GateReason.REPAIR_BACKLOG} & owed(inputs)

    @pytest.mark.asyncio
    async def test_a_day_with_no_readable_ledger_leaves_the_maximum_unknown(self, baseline_rig):
        inputs = await self._daily(baseline_rig, unreadable_on=4)

        assert inputs.health.baseline_overdue_repair_max is None
        assert GateReason.REPAIR_BACKLOG in owed(inputs)
        sampled = await baseline_rig.store.measurements.overdue_repair_days(baseline_rig.epoch.epoch_id)
        # The survey reads the backlog of the projects it has trials for, and day 0 has none yet.
        assert set(sampled) == {(T0 + timedelta(days=day)).date() for day in (1, 2, 3, 5, 6, 7, 8)}

    @pytest.mark.asyncio
    async def test_the_shadow_is_timed_against_the_baseline_and_samples_no_backlog(self, baseline_rig):
        rig = baseline_rig
        promoted_at = T0 + timedelta(days=STEADY_DAYS, hours=1)
        now = promoted_at + timedelta(days=1)
        await self._daily(rig)
        shadow = await rig.promoted(Phase.SHADOW, promoted_at)
        measurements = rig.store.measurements
        await measurements.record_latencies([
            *(LatencySample(LatencyKind.ADD, T0 + timedelta(hours=n), float(n)) for n in range(1, 21)),
            *(LatencySample(LatencyKind.ADD, promoted_at + timedelta(minutes=n), 100.0 + n) for n in range(1, 21)),
            *(LatencySample(LatencyKind.READ, promoted_at + timedelta(minutes=n), 1.0) for n in range(1, 40)),
            LatencySample(LatencyKind.READ_NOTED, now, 9.0),
            LatencySample(LatencyKind.READ, promoted_at - timedelta(minutes=1), 500.0),
        ])
        before = dict(await measurements.overdue_repair_days(shadow.epoch_id))

        health = (await rig.inputs().collect(shadow, now)).health

        assert health.add_p95_extra_ms == 100.0
        assert (health.add_samples, health.baseline_add_samples) == (20, 20)
        assert health.decorated_read_extra_p95_ms == 1.0
        assert (health.decorated_reads, health.noted_reads) == (40, 1)
        assert dict(await measurements.overdue_repair_days(shadow.epoch_id)) == before

    @pytest.mark.asyncio
    async def test_a_canary_counts_each_arm_and_a_failed_attach(self, rig):
        canary = await rig.promoted(Phase.CANARY, T0 - timedelta(minutes=30))
        treated, kept = canary_keys(canary, Arm.TREATED, 3), canary_keys(canary, Arm.CONTROL, 2)
        await rig.trials.trial(treated[0], minute=1, action=STANDALONE, treated=True, measures=MEASURED)
        await rig.trials.trial(treated[1], minute=2, action=KEEP, measures=MEASURED)
        await rig.trials.trial(treated[2], minute=3, action=None, measures=MEASURED, failed=True)
        await rig.trials.trial(kept[0], minute=4, action=KEEP, measures=MEASURED)
        await rig.trials.trial(kept[1], minute=5, action=KEEP, measures=trial_measures(
            fail_open_stage=ObservedFailOpenStage.JUDGE,
        ))

        health = (await rig.inputs().collect(canary, NOW)).health

        assert health.fail_open == FailOpenCounts(attempts=3, fail_opens=1)
        assert health.control_fail_open == FailOpenCounts(attempts=2, fail_opens=1)


#: When a baseline's deciding evaluation falls, and its last scheduled audit run before it.
DAY_SEVEN = T0 + timedelta(days=STEADY_DAYS)
LAST_AUDIT = DAY_SEVEN - timedelta(hours=2)


async def audited(rig: Rig, calls: dict[ReaderId, ReplayReaderCall], at: datetime) -> RunReport:
    """The rig's scheduled audit run at *at*, its readers answering on *calls*."""
    rig.clock.now = at
    return await run_audit(rig.deps(calls=calls), now=at, deadline=at + timedelta(hours=1))


def prove(rig: Rig, at: datetime = LAST_AUDIT, *, epoch_id: str | None = None) -> None:
    """Both readers proven at *at*, in the rig's epoch unless *epoch_id* names another."""
    for reader in ReaderId:
        rig.audit.record_reader_proof(epoch_id or rig.epoch.epoch_id, reader, at=at)


async def readers_live(rig: Rig, at: datetime = DAY_SEVEN, **overrides) -> bool:
    return Component.READERS in (await rig.inputs(**overrides).collect(rig.epoch, at)).liveness


class TestBaselineReaders:
    """The day-seven gate needs both blind readers proven live, and a baseline has no separation to ask them about."""

    @pytest.mark.asyncio
    @pytest.mark.defect('followup:15666:2f884a7e50eb77dd')
    async def test_both_readers_answering_are_live_on_day_seven(self, baseline_rig):
        report = await audited(baseline_rig, answering_readers(), LAST_AUDIT)

        inputs = await baseline_rig.inputs().collect(baseline_rig.epoch, DAY_SEVEN)

        assert Component.READERS in inputs.liveness, report
        findings = evaluate_rollout(inputs).findings
        assert Component.READERS not in {finding.component for finding in findings}

    @pytest.mark.asyncio
    @pytest.mark.parametrize('failing', [
        pytest.param({ReaderId.ASTRA: throttled_reader(ReaderId.ASTRA)}, id='route-fault'),
        # Its recorded HARM reply quotes a passage the synthetic pair does not contain.
        pytest.param({ReaderId.OPUS: ReplayReaderCall.answering('opus')}, id='answer-fault'),
    ])
    async def test_a_failing_reader_is_not_live_on_day_seven(self, baseline_rig, failing):
        await audited(baseline_rig, answering_readers() | failing, LAST_AUDIT)

        inputs = await baseline_rig.inputs().collect(baseline_rig.epoch, DAY_SEVEN)

        assert Component.READERS not in inputs.liveness
        assert GateFinding(
            GateReason.MISSING_INSTRUMENTATION, component=Component.READERS,
        ) in evaluate_rollout(inputs).findings

    @pytest.mark.asyncio
    async def test_a_proof_counts_for_a_day_and_each_reader_needs_its_own(self, baseline_rig):
        prove(baseline_rig, DAY_SEVEN - timedelta(hours=24))
        assert await readers_live(baseline_rig)

        baseline_rig.audit.record_reader_proof(
            baseline_rig.epoch.epoch_id, ReaderId.ASTRA, at=DAY_SEVEN - timedelta(hours=24, seconds=1),
        )

        assert not await readers_live(baseline_rig)

    @pytest.mark.asyncio
    async def test_a_route_latched_after_its_proof_is_not_live(self, baseline_rig):
        prove(baseline_rig)
        assert await readers_live(baseline_rig)

        for _ in range(TriageAuditConfig().latch_after_failures):
            baseline_rig.audit.record_fault(
                ReaderId.OPUS, ReaderFault.TRANSPORT, retry_after=None, at=LAST_AUDIT,
            )

        assert not await readers_live(baseline_rig)

    @pytest.mark.asyncio
    async def test_one_failed_run_below_the_latch_does_not_end_a_seven_day_baseline(self, baseline_rig):
        await audited(baseline_rig, answering_readers(), LAST_AUDIT - timedelta(hours=6))

        failed = await audited(baseline_rig, {r: throttled_reader(r) for r in ReaderId}, LAST_AUDIT)

        assert (failed.counts['faults'], failed.counts['proven']) == (2, 0)
        assert await readers_live(baseline_rig)

    @pytest.mark.asyncio
    async def test_a_reader_no_longer_routed_is_not_live(self, baseline_rig):
        prove(baseline_rig)
        assert await readers_live(baseline_rig)

        assert not await readers_live(baseline_rig, routes={ReaderId.OPUS: reader_route(ReaderId.OPUS)})

    @pytest.mark.asyncio
    async def test_another_epochs_proofs_prove_nothing_here(self, baseline_rig):
        prove(baseline_rig, epoch_id='another-epoch')
        assert not await readers_live(baseline_rig)

        prove(baseline_rig)
        assert await readers_live(baseline_rig)

    @pytest.mark.asyncio
    async def test_a_proof_is_not_accepted_once_separations_are_audited(self, baseline_rig):
        prove(baseline_rig)
        assert await readers_live(baseline_rig)

        await baseline_rig.promoted(Phase.SHADOW, DAY_SEVEN)

        assert not await readers_live(baseline_rig)


# ---------------------------------------------------------------------------
# (d) apply_decision: the one transition authority.
# ---------------------------------------------------------------------------


def decision(
    epoch: EpochState,
    outcome: GateOutcome,
    *,
    target: Phase | None = None,
    cut: datetime | None = None,
    findings: tuple[GateFinding, ...] = (),
    digest: str = 'a' * 64,
) -> RolloutDecision:
    if outcome is GateOutcome.STOP:
        target = Phase.STOPPED
    return RolloutDecision(
        epoch_id=epoch.epoch_id, phase=epoch.phase, outcome=outcome, target=target, findings=findings,
        metrics={'writes': 1200, 'drop_points': 4.5, 'coverage_percent': None, 'sweep_overdue': False},
        evaluated_at=NOW, inputs_digest=digest, policy_version=7, policy_digest='b' * 64, cut=cut,
    )


class TestApplyDecision:
    @pytest.mark.asyncio
    async def test_a_wait_persists_its_cut_once_and_a_later_cut_cannot_slide_it(self, rig):
        cut = T0 + timedelta(days=14)

        applied = await apply_decision(
            decision(rig.epoch, GateOutcome.WAIT, cut=cut), epoch=rig.epoch, store=rig.store,
            control=rig.control, renderer_ok=True, now=NOW,
        )
        assert (applied.action, applied.cut) == (AppliedAction.RECORDED, cut)

        later = await apply_decision(
            decision(rig.epoch, GateOutcome.WAIT, cut=cut + timedelta(days=1), digest='c' * 64),
            epoch=rig.epoch, store=rig.store, control=rig.control, renderer_ok=True, now=NOW,
        )
        assert later.cut == cut
        assert (await rig.control.carry(rig.epoch.epoch_id, rig.epoch.version)).cut == cut
        assert await unmoved(rig)

    @pytest.mark.asyncio
    async def test_a_promote_moves_the_epoch_by_cas_with_its_frozen_report(self, rig):
        made = decision(rig.epoch, GateOutcome.PROMOTE, target=Phase.CANARY)

        applied = await apply_decision(
            made, epoch=rig.epoch, store=rig.store, control=rig.control, renderer_ok=True, now=NOW,
        )

        assert applied.action is AppliedAction.PROMOTED
        current = await rig.store.current_epoch()
        assert current is not None
        assert (current.phase, current.version) == (Phase.CANARY, rig.epoch.version + 1)
        assert applied.version == current.version
        last = (await rig.store.transitions(rig.epoch.epoch_id))[-1]
        assert (last.to_phase, last.cause, last.report_id) == (Phase.CANARY, TransitionCause.PROMOTED, applied.report_id)
        report = await rig.store.report(applied.report_id)
        assert report is not None and dict(report.metrics) == dict(made.metrics)

    @pytest.mark.asyncio
    async def test_a_promote_without_a_current_renderer_witness_holds(self, rig):
        before = await rig.store.transitions(rig.epoch.epoch_id)

        applied = await apply_decision(
            decision(rig.epoch, GateOutcome.PROMOTE, target=Phase.CANARY), epoch=rig.epoch,
            store=rig.store, control=rig.control, renderer_ok=False, now=NOW,
        )

        assert (applied.action, applied.hold) == (AppliedAction.HELD, Hold.RENDERER_UNWITNESSED)
        assert await rig.store.transitions(rig.epoch.epoch_id) == before
        assert await rig.control.stop_flag() is None
        assert (await evaluation_beat(rig.control))['hold'] == Hold.RENDERER_UNWITNESSED.value
        status = await read_status(rig.store, rig.control, rig.audit, CONFIG, TriageAuditConfig(), NOW)
        assert status.as_record()['beats']['evaluation']['detail']['hold'] == Hold.RENDERER_UNWITNESSED.value

    @pytest.mark.asyncio
    async def test_a_promote_under_a_standing_stop_never_transitions(self, rig):
        await rig.control.latch_stop(_operator_flag(rig.epoch))
        before = await rig.store.transitions(rig.epoch.epoch_id)

        applied = await apply_decision(
            decision(rig.epoch, GateOutcome.PROMOTE, target=Phase.CANARY), epoch=rig.epoch,
            store=rig.store, control=rig.control, renderer_ok=True, now=NOW,
        )

        assert (applied.action, applied.hold) == (AppliedAction.HELD, Hold.STOP_LATCHED)
        assert await rig.store.transitions(rig.epoch.epoch_id) == before

    @pytest.mark.asyncio
    async def test_a_stop_latches_the_flag_stops_the_epoch_keeps_the_ids_and_alerts_once(self, rig):
        findings = (
            GateFinding(GateReason.SAFETY_FAILURE, 2, 0, op_ids=('op-a', 'op-b')),
            GateFinding(GateReason.MISSING_INSTRUMENTATION, component=Component.SWEEP),
            GateFinding(GateReason.EVIDENCE_EXPIRED, 2, op_ids=('op-b', 'op-c')),
        )

        applied = await apply_decision(
            decision(rig.epoch, GateOutcome.STOP, findings=findings), epoch=rig.epoch,
            store=rig.store, control=rig.control, renderer_ok=True, now=NOW,
        )

        assert applied.action is AppliedAction.STOPPED
        report_id = applied.report_id
        assert report_id is not None
        flag = await rig.control.stop_flag()
        assert flag is not None
        assert (flag.epoch_id, flag.cause, flag.reason, flag.report_id) == (
            rig.epoch.epoch_id, TransitionCause.POLICY_STOP, StopReason.GATES, report_id,
        )
        current = await rig.store.current_epoch()
        assert current is not None and current.phase is Phase.STOPPED
        last = (await rig.store.transitions(rig.epoch.epoch_id))[-1]
        assert (last.cause, last.report_id) == (TransitionCause.POLICY_STOP, report_id)
        assert await rig.store.report(report_id) is not None
        assert await rig.control.remediation(report_id, limit=16) == ('op-a', 'op-b', 'op-c')
        alerts = await rig.control.alerts(limit=16)
        assert [(alert.dedup_key, alert.kind, alert.report_id) for alert in alerts] == [
            (f'stop:{rig.epoch.epoch_id}:{report_id}', AlertKind.STOP, report_id),
        ]
        assert alerts[0].facts['affected_ops'] == 3
        assert 'op-a' not in repr(dict(alerts[0].facts))

    @pytest.mark.asyncio
    async def test_a_version_moved_by_another_writer_refuses_a_promote(self, rig):
        moved = await rig.store.transition(TransitionRequest(
            epoch_id=rig.epoch.epoch_id, expected_version=rig.epoch.version, target=Phase.CANARY,
            cause=TransitionCause.PROMOTED, at=NOW - timedelta(minutes=1),
        ))
        assert moved.applied

        applied = await apply_decision(
            decision(rig.epoch, GateOutcome.PROMOTE, target=Phase.CANARY), epoch=rig.epoch,
            store=rig.store, control=rig.control, renderer_ok=True, now=NOW,
        )

        assert (applied.action, applied.refusal) == (AppliedAction.REFUSED, TransitionRefusal.STALE_VERSION)
        promotions = [c for c in await rig.store.transitions(rig.epoch.epoch_id) if c.to_phase is Phase.CANARY]
        assert len(promotions) == 1

    @pytest.mark.asyncio
    async def test_a_version_moved_by_an_operator_stop_refuses_a_policy_stop(self, rig):
        stopped = await rig.store.stop(
            rig.epoch.epoch_id, cause=TransitionCause.OPERATOR_STOP, at=NOW - timedelta(minutes=1),
        )
        assert stopped.applied

        applied = await apply_decision(
            decision(rig.epoch, GateOutcome.STOP, findings=(GateFinding(GateReason.DRIFT, op_ids=('op-a',)),)),
            epoch=rig.epoch, store=rig.store, control=rig.control, renderer_ok=True, now=NOW,
        )

        assert applied.action is AppliedAction.REFUSED
        assert await rig.control.stop_flag() is None
        assert await rig.control.alerts(limit=16) == ()
        stops = [c for c in await rig.store.transitions(rig.epoch.epoch_id) if c.to_phase is Phase.STOPPED]
        assert [c.cause for c in stops] == [TransitionCause.OPERATOR_STOP]

    @pytest.mark.asyncio
    @pytest.mark.parametrize('outcome', [GateOutcome.CONTINUE, GateOutcome.INERT])
    async def test_continue_and_inert_record_only(self, rig, outcome):
        applied = await apply_decision(
            decision(rig.epoch, outcome), epoch=rig.epoch, store=rig.store, control=rig.control,
            renderer_ok=True, now=NOW,
        )

        assert applied.action is AppliedAction.RECORDED
        assert await unmoved(rig)
        assert await rig.control.stop_flag() is None
        assert await rig.control.alerts(limit=16) == ()
        assert (await rig.control.carry(rig.epoch.epoch_id, rig.epoch.version)).cut is None
        beat = await evaluation_beat(rig.control)
        assert (beat['outcome'], beat['action']) == (outcome.value, AppliedAction.RECORDED.value)

    @pytest.mark.asyncio
    async def test_a_decision_about_another_epoch_is_refused_outright(self, rig):
        other = dataclasses.replace(rig.epoch, epoch_id='another-epoch')

        with pytest.raises(ValueError):
            await apply_decision(
                decision(other, GateOutcome.PROMOTE, target=Phase.CANARY), epoch=rig.epoch,
                store=rig.store, control=rig.control, renderer_ok=True, now=NOW,
            )


def _operator_flag(epoch: EpochState) -> StopFlag:
    return StopFlag(
        epoch_id=epoch.epoch_id, cause=TransitionCause.OPERATOR_STOP, reason=StopReason.OPERATOR, at=NOW,
    )


# ---------------------------------------------------------------------------
# (e) One bounded evaluation with the real gates.
# ---------------------------------------------------------------------------


class HangingInputs:
    """An inputs source whose collection never finishes: an evaluation the timeout must cut."""

    def __init__(self) -> None:
        self.entered = asyncio.Event()

    async def collect(self, epoch: EpochState, now: datetime) -> RolloutInputs:
        self.entered.set()
        await asyncio.Event().wait()
        raise AssertionError('a hung collection never answers')


class TestEvaluateOnce:
    @pytest.mark.asyncio
    async def test_a_baseline_at_six_and_a_half_days_waits_for_its_seventh_complete_day(self, tmp_path):
        store = store_at(tmp_path / 'store')
        await store.open()
        audit = AuditLedger(ledger_path(tmp_path), config=TriageAuditConfig(enabled=True))
        control = await _open_control(tmp_path)
        try:
            armed = await store.arm_epoch(ArmRequest(
                release_id='rel-baseline', policy_digest=POLICY, expected_prior_epoch=None, at=T0,
            ))
            assert armed.state is not None
            deps = AuditDeps(
                store=store, link_heal_path=tmp_path / LEDGER_FILENAME, audit_ledger=audit, routes={}, calls={},
                siblings=NoSiblings(), renderer=FAKE_RENDERER, config=TriageAuditConfig(enabled=True),
                expected=AuditExpectations(
                    policy_digest=POLICY, adjudicator=FINGERPRINT, renderer_version=1,
                    questions_digest=QUESTIONS_DIGEST, sampler=SAMPLER,
                ),
                clock=SettableClock(NOW),
            )
            source = StoreInputs(audit=deps, control=control, config=CONFIG)

            applied = await evaluate_once(
                source, store=store, control=control, config=CONFIG, now=T0 + timedelta(days=6.5),
            )

            assert (applied.action, applied.outcome) == (AppliedAction.RECORDED, GateOutcome.WAIT)
            assert GateReason.AWAITING_DAYS.value in (await evaluation_beat(control))['reasons']
            current = await store.current_epoch()
            assert current is not None and (current.phase, current.version) == (Phase.BASELINE, 1)
        finally:
            await control.close()
            audit.close()
            await store.close()

    @pytest.mark.asyncio
    @pytest.mark.timing(reason='the evaluation deadline cutting a hung collection is the behaviour under test')
    async def test_an_evaluation_cut_by_its_timeout_changes_nothing_and_is_counted(self, rig):
        quick = TriageRolloutConfig(evaluation_timeout_seconds=0.05)
        before = await rig.store.transitions(rig.epoch.epoch_id)

        first = await evaluate_once(HangingInputs(), store=rig.store, control=rig.control, config=quick, now=NOW)
        second = await evaluate_once(
            HangingInputs(), store=rig.store, control=rig.control, config=quick, now=NOW + timedelta(hours=1),
        )

        assert (first.action, second.action) == (AppliedAction.TIMED_OUT, AppliedAction.TIMED_OUT)
        assert await unmoved(rig)
        assert await rig.store.transitions(rig.epoch.epoch_id) == before
        assert await rig.control.stop_flag() is None
        assert await rig.control.alerts(limit=16) == ()
        assert (await rig.control.carry(rig.epoch.epoch_id, rig.epoch.version)).cut is None
        assert (await evaluation_beat(rig.control))['timeouts'] == 2

    @pytest.mark.asyncio
    async def test_a_stopped_epoch_is_inert_without_collecting(self, rig):
        await rig.store.stop(rig.epoch.epoch_id, cause=TransitionCause.OPERATOR_STOP, at=NOW - timedelta(hours=1))
        source = HangingInputs()

        applied = await evaluate_once(source, store=rig.store, control=rig.control, config=CONFIG, now=NOW)

        assert (applied.action, applied.outcome) == (AppliedAction.RECORDED, GateOutcome.INERT)
        assert not source.entered.is_set()


class TestWhatStatusShows:
    """The EVALUATION beat publishes the values an evaluation judged, so status answers from the stores alone."""

    @pytest.mark.asyncio
    async def test_the_beat_holds_the_health_and_the_separation_checks(self, rig):
        canary = await rig.promoted(Phase.CANARY, T0 - timedelta(minutes=30))
        treated, [kept] = canary_keys(canary, Arm.TREATED, 3), canary_keys(canary, Arm.CONTROL, 1)
        for minute, (name, readable) in enumerate(zip(treated, (True, False, None), strict=True), start=1):
            trial = await rig.trials.trial(
                name, minute=minute, action=STANDALONE, treated=True, measures=MEASURED,
            )
            if readable is not None:
                await rig.store.record_separation_check(
                    trial.key, SeparationCheck(duplicate=False, readable=readable, checked_at=NOW),
                )
        control = await rig.trials.trial(kept, minute=4, action=STANDALONE, measures=MEASURED)
        await rig.store.record_separation_check(
            control.key, SeparationCheck(duplicate=True, readable=None, checked_at=NOW),
        )
        source = rig.inputs()

        await evaluate_once(source, store=rig.store, control=rig.control, config=CONFIG, now=NOW)

        detail = await evaluation_beat(rig.control)
        assert detail['health'] == (await source.collect(canary, NOW)).health.as_record()
        assert set(detail['health']) == {field.name for field in dataclasses.fields(OperationalHealth)}
        assert detail['health']['fail_open'] == {'attempts': 3, 'fail_opens': 0}
        assert detail['health']['add_p95_extra_ms'] is None
        assert detail['separations'] == {
            'changed': 4,
            'duplicate': {'yes': 1, 'no': 2, 'unmeasured': 1},
            'delivered': {'yes': 1, 'no': 1, 'unmeasured': 1},
        }
        assert not [name for name in (*treated, kept) if name in json.dumps(detail)]
        status = await read_status(rig.store, rig.control, rig.audit, CONFIG, TriageAuditConfig(), NOW)
        shown = status.as_record()['beats']['evaluation']['detail']
        assert (shown['health'], shown['separations']) == (detail['health'], detail['separations'])

    @pytest.mark.asyncio
    @pytest.mark.timing(reason='the evaluation deadline cutting a hung collection is the behaviour under test')
    async def test_an_evaluation_cut_by_its_timeout_shows_no_values(self, rig):
        quick = TriageRolloutConfig(evaluation_timeout_seconds=0.05)

        await evaluate_once(HangingInputs(), store=rig.store, control=rig.control, config=quick, now=NOW)

        beat = await evaluation_beat(rig.control)
        assert (beat['action'], beat['health'], beat['separations']) == ('timed_out', None, None)

    @pytest.mark.asyncio
    async def test_an_evaluation_of_a_stopped_epoch_shows_no_values(self, rig):
        await rig.store.stop(rig.epoch.epoch_id, cause=TransitionCause.OPERATOR_STOP, at=NOW)

        await evaluate_once(HangingInputs(), store=rig.store, control=rig.control, config=CONFIG, now=NOW)

        beat = await evaluation_beat(rig.control)
        assert (beat['action'], beat['health'], beat['separations']) == ('recorded', None, None)
