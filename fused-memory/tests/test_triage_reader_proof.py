"""A BASELINE epoch's audit run: both blind readers proven live on a synthetic pair (PRD write-triage-shadow §4).

``maintenance/triage_reader_proof.py`` driven through
``maintenance/triage_audit.py::run_audit`` over a real TriageStore and
AuditLedger. A baseline's run surveys nothing, so ``link_heal.db`` is absent.
The readers are replayed from recorded bodies and the δ2 renderer is the
fixtures' stand-in subprocess.
"""

from __future__ import annotations

import dataclasses
import sys
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

import pytest
import pytest_asyncio
from _triage_audit_fixtures import (
    FAKE_RENDERER,
    SWEEP_MODEL,
    SWEEP_PROMPT_SHA256,
    T0,
    ReplayReaderCall,
    SettableClock,
    TrialBuilder,
    answering_readers,
    reader_route,
    throttled_reader,
)
from _triage_observer_fixtures import POLICY, store_at

from fused_memory.config.triage_audit import TriageAuditConfig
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
from fused_memory.maintenance.triage_audit_ledger import (
    AuditLedger,
    QueueSummary,
    RouteState,
    RunOutcome,
    ledger_path,
)
from fused_memory.maintenance.triage_audit_render import RendererCommand
from fused_memory.maintenance.triage_readers import (
    QUESTIONS_DIGEST,
    ReaderCall,
    ReaderId,
    ReaderRoute,
)
from fused_memory.maintenance.triage_sweep_evidence import AdjudicatorFingerprint
from fused_memory.services.triage_evidence import (
    ArmRequest,
    EpochState,
    Phase,
    TransitionCause,
    TransitionRequest,
)
from fused_memory.services.triage_observation import ObservedAction
from fused_memory.services.triage_store import TriageStore

# Medium: real sqlite stores on disk, and each run renders through a stand-in subprocess.
pytestmark = pytest.mark.medium

OPUS, ASTRA = ReaderId.OPUS, ReaderId.ASTRA
NOW = T0 + timedelta(days=1)
#: Past the recorded 429's 120 s back-off.
AFTER_BACK_OFF = timedelta(seconds=121)
ENABLED = TriageAuditConfig(enabled=True)
EXPECTED = AuditExpectations(
    policy_digest=POLICY,
    adjudicator=AdjudicatorFingerprint(model=SWEEP_MODEL, prompt_sha256=SWEEP_PROMPT_SHA256),
    renderer_version=1, questions_digest=QUESTIONS_DIGEST, sampler=ControlSampler(seed=1580701),
)


class NoSiblings:
    """A SiblingSource for earlier records with no existing children."""

    async def grouped_block(self, project_id: str, earlier_id: str):
        return None


@dataclass
class Rig:
    """An epoch armed at T0 and still in BASELINE, over a real rollout store and audit ledger."""

    store: TriageStore
    epoch: EpochState
    audit: AuditLedger
    link_heal_path: Path
    clock: SettableClock = field(default_factory=lambda: SettableClock(NOW))
    readers: dict[ReaderId, ReplayReaderCall] = field(default_factory=answering_readers)

    def deps(self, **overrides) -> AuditDeps:
        values = {
            'store': self.store,
            'link_heal_path': self.link_heal_path,
            'audit_ledger': self.audit,
            'routes': {reader: reader_route(reader) for reader in ReaderId},
            'calls': self.readers,
            'siblings': NoSiblings(),
            'renderer': FAKE_RENDERER,
            'config': ENABLED,
            'expected': EXPECTED,
            'clock': self.clock,
            **overrides,
        }
        return AuditDeps(**values)

    async def run(self, *, at: datetime | None = None, within: timedelta = timedelta(hours=1), **overrides) -> RunReport:
        if at is not None:
            self.clock.now = at
        now = self.clock()
        return await run_audit(self.deps(**overrides), now=now, deadline=now + within)

    def asked(self) -> dict[ReaderId, list[str]]:
        return {reader: call.questions() for reader, call in self.readers.items()}

    def proven(self) -> dict[ReaderId, datetime]:
        return dict(self.audit.reader_proofs(self.epoch.epoch_id))

    def ticking(self, tick: timedelta) -> dict[ReaderId, ReaderCall]:
        """The rig's readers, each answer taking *tick* of the rig's clock."""

        def taking(call: ReplayReaderCall) -> ReaderCall:
            async def answered(**request):
                self.clock.advance(tick)
                return await call(**request)

            return answered

        return {reader: taking(call) for reader, call in self.readers.items()}


@pytest_asyncio.fixture
async def rig(tmp_path: Path) -> AsyncIterator[Rig]:
    store = store_at(tmp_path / 'store')
    await store.open()
    audit = AuditLedger(ledger_path(tmp_path), config=ENABLED)
    try:
        armed = await store.arm_epoch(ArmRequest(
            release_id='rel-proof', policy_digest=POLICY, expected_prior_epoch=None, at=T0,
        ))
        assert armed.state is not None, armed.refusal
        yield Rig(store=store, epoch=armed.state, audit=audit, link_heal_path=tmp_path / LEDGER_FILENAME)
    finally:
        audit.close()
        await store.close()


QUESTIONS = ['membership', 'harm', 'rendered']


class TestBothReadersAnswer:
    @pytest.mark.asyncio
    async def test_each_reader_is_asked_every_question_once_and_proven(self, rig):
        report = await rig.run()

        assert report.outcome is RunOutcome.COMPLETED, report
        assert report.epoch_id == rig.epoch.epoch_id
        assert report.snapshot is None, 'a baseline has no audited separation to snapshot'
        assert rig.asked() == {OPUS: QUESTIONS, ASTRA: QUESTIONS}
        assert (report.counts['calls'], report.counts['proven'], report.counts['readings']) == (6, 2, 0)
        assert rig.proven() == {OPUS: NOW, ASTRA: NOW}
        [heartbeat] = rig.audit.last_runs(limit=1)
        assert (heartbeat.outcome, heartbeat.counts['proven']) == (RunOutcome.COMPLETED, 2)

    @pytest.mark.asyncio
    async def test_a_later_run_renews_both_proofs(self, rig):
        await rig.run()

        await rig.run(at=NOW + timedelta(hours=6))

        assert rig.proven() == {OPUS: NOW + timedelta(hours=6), ASTRA: NOW + timedelta(hours=6)}

    @pytest.mark.asyncio
    async def test_nothing_synthetic_is_ever_counted(self, rig):
        trials = TrialBuilder(rig.store, rig.epoch)
        await trials.trial('w-keep', minute=1, action=ObservedAction.KEEP)
        await trials.trial('w-sep', minute=2, action=ObservedAction.STANDALONE_WITH_PREVIEW)
        before = (await survey_epoch(rig.deps(), rig.epoch, now=NOW)).snapshot

        assert (await rig.run()).counts['proven'] == 2

        epoch_id = rig.epoch.epoch_id
        assert rig.audit.readings(epoch_id) == ()
        assert rig.audit.queue_summary(epoch_id, at=NOW) == QueueSummary.empty()
        promoted = await rig.store.transition(TransitionRequest(
            epoch_id=epoch_id, expected_version=rig.epoch.version, target=Phase.SHADOW,
            cause=TransitionCause.PROMOTED, at=NOW,
        ))
        assert promoted.state is not None, promoted.refusal
        after = (await survey_epoch(rig.deps(), promoted.state, now=NOW)).snapshot
        assert len(after.ops) == 2
        assert (after.ops, after.queue) == (before.ops, before.queue)


class TestAReaderFails:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(('answers', 'asked'), [
        pytest.param({'membership': 'opus_throttled.json'}, ['membership'], id='route-fault'),
        # The recorded HARM reply quotes a passage the synthetic pair does not contain.
        pytest.param({'harm': 'opus_harm.json'}, ['membership', 'harm'], id='answer-fault'),
    ])
    async def test_its_first_fault_ends_its_questions_and_leaves_it_unproven(self, rig, answers, asked):
        rig.readers[OPUS] = ReplayReaderCall.answering('opus', **answers)

        report = await rig.run()

        assert report.outcome is RunOutcome.COMPLETED
        assert rig.asked() == {OPUS: asked, ASTRA: QUESTIONS}
        assert (report.counts['faults'], report.counts['proven']) == (1, 1)
        assert rig.proven() == {ASTRA: NOW}

    @pytest.mark.asyncio
    async def test_a_route_that_keeps_failing_latches_and_is_then_never_asked(self, rig):
        rig.readers[OPUS] = throttled_reader(OPUS)
        for n in range(5):
            await rig.run(at=NOW + n * AFTER_BACK_OFF)
        assert rig.audit.route_health(OPUS, at=rig.clock()).state is RouteState.LATCHED

        rig.readers = answering_readers()
        await rig.run(at=NOW + timedelta(days=1))

        assert rig.asked() == {OPUS: [], ASTRA: QUESTIONS}
        assert rig.proven() == {ASTRA: NOW + timedelta(days=1)}

    @pytest.mark.asyncio
    async def test_a_plan_cap_is_waited_out_and_counts_as_no_failure(self, rig):
        routes = {OPUS: reader_route(OPUS, plan_billed=True), ASTRA: reader_route(ASTRA)}
        rig.readers[OPUS].queue('membership', 'opus_throttled.json')

        capped = await rig.run(routes=routes)

        health = rig.audit.route_health(OPUS, at=NOW)
        assert (health.state, health.consecutive_failures) == (RouteState.BACKING_OFF, 0)
        assert (capped.counts['plan_capped'], capped.counts['faults']) == (1, 0)
        assert rig.proven() == {ASTRA: NOW}

        await rig.run(at=NOW + AFTER_BACK_OFF, routes=routes)

        assert rig.proven() == {OPUS: NOW + AFTER_BACK_OFF, ASTRA: NOW + AFTER_BACK_OFF}


class TestBounds:
    @pytest.mark.asyncio
    async def test_an_unrouted_reader_is_unproven_and_the_other_proven(self, rig):
        only: dict[ReaderId, ReaderRoute] = {ASTRA: reader_route(ASTRA)}

        report = await rig.run(routes=only)

        assert report.outcome is RunOutcome.COMPLETED
        assert report.counts['unrouted'] == 1
        assert rig.asked() == {OPUS: [], ASTRA: QUESTIONS}
        assert rig.proven() == {ASTRA: NOW}

    @pytest.mark.asyncio
    async def test_no_route_at_all_refuses_the_run(self, rig):
        report = await rig.run(routes={})

        assert report.outcome is RunOutcome.REFUSED
        assert rig.proven() == {}

    @pytest.mark.asyncio
    async def test_a_spent_daily_cap_ends_the_run_and_keeps_the_proof_already_earned(self, rig, tmp_path: Path):
        # The cap is the audit ledger's: it charges every call.
        config = TriageAuditConfig(enabled=True, daily_call_cap=4)
        rig.audit = AuditLedger(ledger_path(tmp_path / 'capped'), config=config)
        try:
            report = await rig.run(config=config)

            assert report.outcome is RunOutcome.BUDGET_EXHAUSTED
            assert rig.asked() == {OPUS: QUESTIONS, ASTRA: ['membership']}
            assert rig.proven() == {OPUS: NOW}
        finally:
            rig.audit.close()

    @pytest.mark.asyncio
    async def test_a_call_that_could_outrun_the_deadline_ends_the_run_and_keeps_the_proof(self, rig):
        tick = timedelta(minutes=10)

        # The fourth call would start at +30 min with 30 s to run: 15 s past the deadline.
        report = await rig.run(within=timedelta(minutes=30, seconds=15), calls=rig.ticking(tick))

        assert report.outcome is RunOutcome.DEADLINE
        assert rig.asked() == {OPUS: QUESTIONS, ASTRA: []}
        assert rig.proven() == {OPUS: NOW + 3 * tick}

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('overrides', 'refusal'), [
        pytest.param(
            {'renderer': dataclasses.replace(FAKE_RENDERER, renderer_version=2)},
            AuditRefusal.RENDERER_DRIFT, id='renderer-names-another-version',
        ),
        pytest.param(
            {'renderer': RendererCommand(argv=(sys.executable, '-c', 'raise SystemExit(1)'))},
            AuditRefusal.RENDER_UNAVAILABLE, id='renderer-failed',
        ),
        pytest.param(
            {'expected': dataclasses.replace(EXPECTED, questions_digest='0' * 64)},
            AuditRefusal.DRIFT_QUESTIONS, id='questions-drifted',
        ),
        pytest.param(
            {'expected': dataclasses.replace(EXPECTED, policy_digest='0' * 64)},
            AuditRefusal.DRIFT_POLICY, id='policy-drifted',
        ),
    ])
    async def test_drift_refuses_the_run_before_any_call(self, rig, overrides, refusal):
        report = await rig.run(**overrides)

        assert (report.outcome, report.refusals) == (RunOutcome.REFUSED, {refusal})
        assert rig.asked() == {OPUS: [], ASTRA: []}
        assert rig.proven() == {}

    @pytest.mark.asyncio
    async def test_a_disabled_audit_asks_and_proves_nothing(self, rig):
        report = await rig.run(config=TriageAuditConfig())

        assert report.outcome is RunOutcome.DISABLED
        assert rig.asked() == {OPUS: [], ASTRA: []}
        assert rig.proven() == {}
