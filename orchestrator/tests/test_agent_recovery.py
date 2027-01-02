"""What becomes of an attempt its workflow lost (plans/remote-agent-workers-prd.md §4, task ζ)."""

from __future__ import annotations

import asyncio
import contextlib
import shutil
import sqlite3
import uuid
from collections.abc import Awaitable
from contextlib import closing
from pathlib import Path
from typing import Any

import pytest
from _agent_attempt_fakes import APPLIED, CLAIMANT, EFFECT, PLAN
from _agent_frame_relay import Fate, FrameFault
from _agent_recovery_rig import (
    LOST_SEAL,
    LOST_START,
    Ladder,
    RecordingEscalations,
    RecordingPublisher,
    RecoveryScene,
    rig,
    scene,
    worker_host,
)
from _agent_review_scene import REVIEWED_TASK, ReviewScene, reviews
from _agent_transport_rig import VERDICT
from _agent_worker_peer import seal_review
from _fake_ssh import CONNECT_REFUSED
from _poll_responsive import poll_responsive
from escalation.models import Escalation, Sentinel
from escalation.queue import EscalationQueue
from shared.cli_result import AgentResult

from orchestrator.agent_attempt_state import (
    BEFORE_START_INTENT,
    AttemptEvent,
    AttemptRecord,
    AttemptState,
    EffectOutcome,
    EffectReported,
    FenceReason,
    HandedToOperator,
    HoldReason,
    LeaseRefused,
    LeaseRenewed,
    Owner,
    Refusal,
    RemoteCopy,
    RetryOrdered,
    Termination,
    TerminationKind,
)
from orchestrator.agent_charges import AttemptCharges
from orchestrator.agent_host_health import HostFailed, HostRechecked, HostSucceeded
from orchestrator.agent_ledger import AgentLedger, Applied, LedgerUnavailable
from orchestrator.agent_protocol import Completed, OutputKind, Phase, RequestRef, Side
from orchestrator.agent_recovery import (
    AbandonOrder,
    AgentRecovery,
    RecoveryPacing,
    RecoveryPassFailed,
)
from orchestrator.agent_review import workspace_of_task
from orchestrator.agent_worker_store import WorkerStore

__all__ = ['reviews', 'rig', 'scene', 'worker_host']

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]

S = AttemptState


class TestTakingOver:
    @pytest.mark.parametrize('state', [S.RESERVED, S.PREPARED, S.STARTING, S.RUNNING])
    async def test_what_a_dead_controller_left(self, scene: RecoveryScene, state: AttemptState) -> None:
        left = await scene.journaled(state)
        recovery = scene.recovery()

        await recovery.take_over()

        taken = await scene.again(left)
        if state in BEFORE_START_INTENT:
            assert taken.state is S.RELEASED
        else:
            assert (taken.state, taken.owner) == (S.RECONCILING, Owner.RECOVERY)
            assert taken.fence is not None
            assert taken.fence.event.reason is FenceReason.CONTROLLER_RESTARTED
            assert CLAIMANT in taken.fence.event.detail
        await recovery.take_over()
        assert await scene.again(left) == taken
        assert scene.rig.connections == 0

    async def test_a_live_claimants_attempt_only_once_it_is_overdue(self, scene: RecoveryScene) -> None:
        running = await scene.journaled(S.RUNNING)
        scene.live.add(CLAIMANT)
        await scene.recovery().take_over()
        assert await scene.again(running) == running

        scene.clock.advance(31)
        await scene.recovery().take_over()

        fence = (await scene.again(running)).fence
        assert fence is not None
        assert fence.event.reason is FenceReason.LEASE_EXPIRED

    async def test_a_live_claimants_attempt_on_a_revoked_host(self, scene: RecoveryScene) -> None:
        running = await scene.journaled(S.RUNNING)
        scene.live.add(CLAIMANT)
        scene.revoked.add('box')

        await scene.recovery().take_over()

        fence = (await scene.again(running)).fence
        assert fence is not None
        assert fence.event.reason is FenceReason.REVOKED
        with pytest.raises(LeaseRefused):
            await scene.ledger.apply(running.ref, LeaseRenewed(), by=Owner.WORKFLOW)

    async def test_says_so_when_the_journal_cannot_be_read(self, scene: RecoveryScene) -> None:
        scene.corrupt_the_journal()
        with pytest.raises(LedgerUnavailable):
            await scene.recovery().take_over()


class TestTheFence:
    async def test_names_the_attempt_of_a_fenced_task(self, scene: RecoveryScene) -> None:
        running = await scene.journaled(S.RUNNING)
        recovery = scene.recovery()
        for refusal in (await recovery.teardown_refusal('42'), await recovery.launch_refusal('42')):
            assert refusal is not None
            assert str(running.ref.request_id) in refusal
        assert await recovery.teardown_refusal('43') is None
        assert await recovery.launch_refusal('43') is None

    async def test_holds_every_task_while_the_journal_cannot_be_read(self, scene: RecoveryScene) -> None:
        scene.corrupt_the_journal()
        recovery = scene.recovery()
        for refusal in (await recovery.teardown_refusal('42'), await recovery.launch_refusal('43')):
            assert refusal is not None
            assert str(scene.ledger.db_path) in refusal

    async def test_lets_a_live_workflow_launch_but_nobody_tear_down(self, scene: RecoveryScene) -> None:
        await scene.journaled(S.RUNNING)
        scene.live.add(CLAIMANT)
        recovery = scene.recovery()
        assert await recovery.launch_refusal('42') is None
        assert await recovery.teardown_refusal('42') is not None

    async def test_is_gone_once_the_attempt_has_settled(self, scene: RecoveryScene) -> None:
        await scene.journaled(S.SETTLED)
        recovery = scene.recovery()
        assert await recovery.teardown_refusal('42') is None
        assert await recovery.launch_refusal('42') is None


async def _passes(scene: RecoveryScene, recovery: AgentRecovery, *, secs: float, every: float = 30.0) -> list[float]:
    """Let *recovery* work for *secs* of virtual time; the moments at which it contacted a worker."""
    contacted, start = [], scene.clock.now
    while (at := (scene.clock.now - start).total_seconds()) < secs:
        before = scene.rig.connections
        await recovery.reconcile()
        if scene.rig.connections > before:
            contacted.append(at)
        scene.clock.advance(every)
    return contacted


def _verdicts(publisher: RecordingPublisher | None) -> list[bytes]:
    assert publisher is not None
    return [file.path.read_bytes() for result in publisher.received for file in result.files(OutputKind.VERDICT)]


_EACH_STEP_ONCE = [step.target for step in PLAN.steps]


class TestBringingAResultHome:
    async def test_that_the_worker_sealed_while_nobody_listened(self, scene: RecoveryScene) -> None:
        lost = await scene.lost(*LOST_SEAL)
        recovery = scene.recovery()

        await recovery.reconcile()

        record = await scene.again(lost)
        assert (record.state, record.remote_copy) == (S.SETTLED, RemoteCopy.REAPED)
        assert _verdicts(scene.publisher) == [VERDICT]
        assert (scene.rig.phase(), scene.rig.host_refs()) == (Phase.REAPED, [])
        assert await recovery.teardown_refusal('42') is None
        for later in (recovery, scene.recovery()):
            assert await _passes(scene, later, secs=600) == []
        assert _verdicts(scene.publisher) == [VERDICT]

    async def test_that_was_stored_here_before_the_controller_died(self, scene: RecoveryScene) -> None:
        stored = await scene.stored()
        assert scene.publisher is not None
        scene.publisher.dies_after_the_plan = True
        for _ in range(2):
            with pytest.raises(RecoveryPassFailed):
                await scene.recovery().reconcile()
        assert (await scene.again(stored)).state is S.PUBLISHING
        scene.publisher.dies_after_the_plan = False

        await scene.recovery().reconcile()
        await scene.recovery().reconcile()

        assert (await scene.again(stored)).state is S.SETTLED
        assert scene.publisher.changed == _EACH_STEP_ONCE
        assert scene.rig.kinds().count('collect') == 1

    async def test_of_a_host_that_comes_back(self, scene: RecoveryScene) -> None:
        lost = await scene.lost(*LOST_SEAL)
        scene.rig.unreachable = CONNECT_REFUSED
        recovery = scene.recovery()
        await _passes(scene, recovery, secs=60)
        held = await scene.again(lost)
        assert (held.state, held.require_hold().cause.reason) == (S.HELD, HoldReason.WORKER_UNREACHABLE)
        assert await recovery.teardown_refusal('42') is not None

        scene.rig.unreachable = None
        await _passes(scene, recovery, secs=600)

        assert (await scene.again(lost)).state is S.SETTLED
        assert _verdicts(scene.publisher) == [VERDICT]

    async def test_that_nobody_can_publish_yet(self, scene: RecoveryScene) -> None:
        stored, scene.publisher = await scene.stored(), None
        recovery = scene.recovery()
        await _passes(scene, recovery, secs=900)
        assert (await scene.again(stored)).state is S.STAGED

        await recovery.reconcile()

        held = await scene.again(stored)
        assert (held.state, held.require_hold().cause.reason) == (S.HELD, HoldReason.PUBLICATION_STALLED)
        assert VERDICT in [path.read_bytes() for path in scene.rig.objects()]
        assert await recovery.teardown_refusal('42') is not None


class TestAWorkerThatCannotBeBelieved:
    @pytest.mark.timing(reason='the time a worker has to end an attempt is the behaviour under test')
    async def test_it_was_told_to_stop_and_did_not(self, scene: RecoveryScene) -> None:
        scene.rig.worker.finishes.clear()
        scene.rig.worker.heeds_cancel = False
        scene.impatient()
        lost = await scene.lost(*LOST_START)
        await poll_responsive(lambda: scene.rig.phase() is Phase.RUNNING, label='the agent to run')
        recovery = scene.recovery()

        await recovery.reconcile()
        assert (await scene.again(lost)).state is S.RECONCILING
        scene.clock.advance(121)
        await recovery.reconcile()

        held = await scene.again(lost)
        assert (held.state, held.require_hold().cause.reason) == (S.HELD, HoldReason.TERMINATION_UNPROVEN)
        assert _verdicts(scene.publisher) == []
        assert await recovery.launch_refusal('42') is not None

    async def test_it_is_another_machine(self, scene: RecoveryScene) -> None:
        lost = await scene.lost(*LOST_SEAL)
        scene.rig.worker.identity = scene.rig.worker.identity.model_copy(update={'machine_id': 'b' * 32})
        await _passes(scene, scene.recovery(), secs=600)
        assert (await scene.again(lost)).state is S.HELD
        assert _verdicts(scene.publisher) == []

    async def test_it_has_another_result_than_it_sealed(self, scene: RecoveryScene) -> None:
        scene.rig.faults[1] = (FrameFault(Side.WORKER, 'status', Fate.CUT_BEFORE),)
        lost = await scene.lost(FrameFault(Side.WORKER, 'chunk', Fate.CUT_BEFORE))
        assert lost.sealed is not None
        attempt = scene.rig.spooled()
        assert attempt is not None
        shutil.rmtree(attempt.workspace_dir.parent)
        seal_review(WorkerStore(scene.rig.spool).admit(scene.rig.spec), {'markup_outbox/forged': b'forged'})

        await _passes(scene, scene.recovery(), secs=1200)

        held = await scene.again(lost)
        assert (held.state, held.require_hold().cause.reason) == (S.HELD, HoldReason.RESULT_UNAVAILABLE)
        assert _verdicts(scene.publisher) == []


class TestThePace:
    async def test_grows_to_a_cap_while_nothing_changes_and_starts_again_when_something_does(
        self, scene: RecoveryScene,
    ) -> None:
        await scene.lost(*LOST_SEAL)
        scene.rig.unreachable = CONNECT_REFUSED
        recovery = scene.recovery(pacing=RecoveryPacing(first_retry_secs=10, max_retry_secs=40))
        contacted = await _passes(scene, recovery, secs=170, every=5)
        # The second probe is the one that holds it, so the delay starts again at ten.
        assert contacted == [0, 10, 20, 40, 80, 120, 160]

    async def test_is_forgotten_by_a_restart(self, scene: RecoveryScene) -> None:
        await scene.lost(*LOST_SEAL)
        scene.rig.unreachable = CONNECT_REFUSED
        for _ in range(2):
            before = scene.rig.connections
            await scene.recovery().reconcile()
            assert scene.rig.connections == before + 1


class TestOneOfSeveral:
    async def test_that_meets_an_error_in_this_code_stops_no_other(self, scene: RecoveryScene) -> None:
        broken, fine = await scene.stored(), await scene.stored(task_id='43')
        assert scene.publisher is not None
        scene.publisher.fails_for = '42'

        with pytest.raises(RecoveryPassFailed, match='a bug in the publisher') as failed:
            await scene.recovery().reconcile()

        assert str(broken.ref.request_id) in str(failed.value)
        assert str(fine.ref.request_id) not in str(failed.value)
        assert (await scene.again(fine)).state is S.SETTLED
        assert (await scene.again(broken)).state is S.STAGED

    async def test_that_cannot_be_read_is_told_after_the_others_were_served(self, scene: RecoveryScene) -> None:
        damaged, fine = await scene.stored(), await scene.stored(task_id='43')
        with closing(sqlite3.connect(scene.ledger.db_path)) as journal, journal:
            journal.execute("UPDATE attempts SET record = '{}' WHERE task_id = '42'")
        recovery = scene.recovery()

        with pytest.raises(RecoveryPassFailed, match=str(damaged.ref.request_id)):
            await recovery.reconcile()

        assert (await scene.again(fine)).state is S.SETTLED
        assert await recovery.teardown_refusal('42') is not None


async def test_a_copy_that_could_not_be_reaped_is_reaped_later(scene: RecoveryScene) -> None:
    stored = await scene.stored()
    scene.rig.unreachable = CONNECT_REFUSED
    recovery = scene.recovery()
    await recovery.reconcile()
    kept = await scene.again(stored)
    assert (kept.state, kept.remote_copy) == (S.SETTLED, RemoteCopy.RELEASABLE)
    assert await recovery.teardown_refusal('42') is None

    scene.rig.unreachable = None
    await _passes(scene, recovery, secs=120)

    assert (await scene.again(stored)).remote_copy is RemoteCopy.REAPED


async def test_a_silent_worker_does_not_hold_up_this_process(scene: RecoveryScene) -> None:
    scene.rig.worker.finishes.clear()
    scene.rig.worker.heeds_cancel = False
    lost = await scene.lost(*LOST_START)
    recovery = scene.recovery()
    passing = asyncio.create_task(recovery.reconcile())
    await poll_responsive(lambda: 'cancel' in scene.rig.kinds(), label='the worker to be told')

    assert await recovery.launch_refusal('42') is not None
    assert not passing.done()

    scene.rig.worker.finishes.set()
    await passing
    assert (await scene.again(lost)).state is S.SETTLED


_HOUR = 3600.0


@pytest.fixture
def ladder(scene: RecoveryScene, tmp_path: Path) -> Ladder:
    """The real ladder, to which the scene's recovery escalates from now on."""
    ladder = Ladder(EscalationQueue(tmp_path / 'escalations'))
    scene.escalations = ladder.escalations()
    return ladder


def _about(ladder: Ladder, subject: str) -> list[Escalation]:
    return [record for record in ladder.open() if record.task_id == subject]


_BENCH = f'{Sentinel.AGENT_HOST_BENCHED.value}box'


class TestAHoldThatNeedsAPerson:
    async def _handed_over(self, scene: RecoveryScene) -> tuple[AttemptRecord, AgentRecovery]:
        """An attempt whose worker was gone for longer than recovery waits."""
        lost = await scene.lost(*LOST_SEAL)
        scene.rig.unreachable = CONNECT_REFUSED
        recovery = scene.recovery()
        await _passes(scene, recovery, secs=1.5 * _HOUR, every=60)
        handed = await scene.again(lost)
        assert handed.owner is Owner.OPERATOR
        return handed, recovery

    async def test_gets_one_record_however_long_the_worker_is_gone(
        self, scene: RecoveryScene, ladder: Ladder,
    ) -> None:
        handed, recovery = await self._handed_over(scene)

        assert await _passes(scene, recovery, secs=4 * _HOUR, every=300) == []

        [record], [_] = _about(ladder, '42'), _about(ladder, _BENCH)
        assert len(ladder.open()) == 2
        assert (handed.state, handed.require_hold().escalation_id) == (S.HELD, record.id)
        assert [task for task, _ in ladder.blocked] == ['42']
        assert await recovery.teardown_refusal('42') is not None

    async def test_gets_the_same_record_after_a_crash_before_it_was_journaled(
        self, scene: RecoveryScene, ladder: Ladder,
    ) -> None:
        lost = await scene.lost(*LOST_SEAL)
        scene.rig.unreachable = CONNECT_REFUSED

        class _DiesOnce(AgentLedger):
            died = False

            async def apply(self, ref: RequestRef, event: AttemptEvent, *, by: Owner) -> Applied:
                if isinstance(event, HandedToOperator) and not self.died:
                    self.died = True
                    raise LedgerUnavailable(self.db_path, 'the disk is full')
                return await super().apply(ref, event, by=by)

        ledger = _DiesOnce(scene.ledger.db_path, wall_time_source=scene.clock)
        recovery = scene.recovery(ledger=ledger)
        for _ in range(150):
            with contextlib.suppress(RecoveryPassFailed):
                await recovery.reconcile()
            scene.clock.advance(60)

        assert ledger.died
        [record] = _about(ladder, '42')
        assert (await scene.again(lost)).require_hold().escalation_id == record.id

    async def test_stays_with_recovery_until_there_is_a_queue(self, scene: RecoveryScene, ladder: Ladder) -> None:
        queue, ladder.queue = ladder.queue, None
        lost = await scene.lost(*LOST_SEAL)
        scene.rig.unreachable = CONNECT_REFUSED
        recovery = scene.recovery()
        await _passes(scene, recovery, secs=2 * _HOUR, every=60)
        waiting = await scene.again(lost)
        assert (waiting.state, waiting.owner) == (S.HELD, Owner.RECOVERY)

        ladder.queue = queue
        await _passes(scene, recovery, secs=600, every=60)

        assert (await scene.again(lost)).owner is Owner.OPERATOR
        assert len(_about(ladder, '42')) == 1

    @pytest.mark.parametrize('dismiss', [False, True])
    async def test_gets_another_window_when_its_record_is_closed(
        self, scene: RecoveryScene, ladder: Ladder, dismiss: bool,
    ) -> None:
        handed, _ = await self._handed_over(scene)
        assert ladder.queue is not None
        [record] = _about(ladder, '42')
        ladder.queue.resolve(record.id, 'try once more', dismiss=dismiss, resolved_by='leo')

        recovery = scene.recovery()  # No controller ran while it was closed.
        await recovery.reconcile()
        retried = await scene.again(handed)
        assert retried.owner is Owner.RECOVERY
        retry = retried.require_hold().retry
        assert retry is not None
        assert (retry.operator, retry.reason) == ('leo', 'try once more')
        assert await recovery.teardown_refusal('42') is not None

        await _passes(scene, recovery, secs=3 * _HOUR, every=60)
        [second] = _about(ladder, '42')
        assert second.id != record.id
        assert (await scene.again(handed)).require_hold().escalation_id == second.id

    async def test_has_its_record_closed_once_the_result_is_home(self, scene: RecoveryScene, ladder: Ladder) -> None:
        handed, recovery = await self._handed_over(scene)
        assert ladder.queue is not None
        [record] = _about(ladder, '42')
        scene.rig.unreachable = None
        await scene.ledger.apply(handed.ref, RetryOrdered(operator='leo', reason='it is back'), by=Owner.OPERATOR)

        await recovery.reconcile()
        await recovery.reconcile()

        assert (await scene.again(handed)).state is S.SETTLED
        closed = ladder.record(record.id)
        assert (closed.status, closed.resolution_action) == ('resolved', 'resume')
        assert _about(ladder, '42') == []


class TestABenchedHost:
    async def test_has_one_record_until_a_recheck_passes(self, scene: RecoveryScene, ladder: Ladder) -> None:
        recovery, ledger = scene.recovery(), scene.ledger
        for _ in range(3):
            await ledger.record_host('box', HostFailed(reason='no route'))
        await recovery.reconcile()
        [record] = _about(ladder, _BENCH)
        [health] = (await ledger.snapshot()).hosts
        assert health.escalation_id == record.id

        for observation in (HostSucceeded(), HostFailed(reason='no route')):
            await ledger.record_host('box', observation)
            await recovery.reconcile()
            assert _about(ladder, _BENCH) == [record]

        await ledger.record_host('box', HostRechecked(refusals=()))
        await recovery.reconcile()
        assert _about(ladder, _BENCH) == []

    async def test_is_still_asked_about_the_attempts_it_holds(self, scene: RecoveryScene, ladder: Ladder) -> None:
        lost = await scene.lost(*LOST_SEAL)
        for _ in range(3):
            await scene.ledger.record_host('box', HostFailed(reason='no route'))
        await scene.recovery().reconcile()
        assert (await scene.again(lost)).state is S.SETTLED


def _order(**overrides: Any) -> AbandonOrder:
    return AbandonOrder(**{
        'operator': 'leo', 'reason': 'the disk died', 'loss': 'one review',
        'termination': Termination(kind=TerminationKind.HOST_ISOLATED, evidence='powered off and wiped'), **overrides})


async def _refused(call: Awaitable[object]) -> LeaseRefused:
    with pytest.raises(LeaseRefused) as refused:
        await call
    return refused.value


class TestAnOperatorAsksAgain:
    async def _handed_over(self, scene: RecoveryScene) -> tuple[AttemptRecord, AgentRecovery]:
        lost = await scene.lost(*LOST_SEAL)
        scene.rig.unreachable = CONNECT_REFUSED
        recovery = scene.recovery()
        await _passes(scene, recovery, secs=1.5 * _HOUR, every=60)
        return lost, recovery

    async def test_and_the_worker_is_back(self, scene: RecoveryScene, ladder: Ladder) -> None:
        lost, recovery = await self._handed_over(scene)
        scene.rig.unreachable = None

        report = await recovery.recover(lost.ref, operator='leo', reason='the laptop is back')

        assert (report.resolved, report.state) == (True, 'settled')
        assert report.to_dict() == {
            'request_id': str(lost.ref.request_id), 'generation': 1, 'project_id': 'dark_factory', 'task_id': '42',
            'host': 'box', 'state': 'settled', 'resolved': True, 'detail': report.detail}
        assert _verdicts(scene.publisher) == [VERDICT]
        assert _about(ladder, '42') == []

    async def test_and_the_worker_is_still_gone(self, scene: RecoveryScene, ladder: Ladder) -> None:
        lost, recovery = await self._handed_over(scene)
        connections = scene.rig.connections

        report = await recovery.recover(lost.ref, operator='leo', reason='try it')

        assert scene.rig.connections == connections + 1
        assert (report.resolved, report.state) == (False, 'held')
        assert 'worker_unreachable' in report.detail
        assert 'bring the host back' in report.detail
        assert await recovery.teardown_refusal('42') is not None
        retry = (await scene.again(lost)).require_hold().retry
        assert retry is not None
        assert retry.operator == 'leo'

    async def test_about_an_attempt_that_has_ended(self, scene: RecoveryScene) -> None:
        released = await scene.journaled(S.RESERVED)
        recovery = scene.recovery()
        await recovery.take_over()
        before = await scene.again(released)

        report = await recovery.recover(released.ref, operator='leo', reason='what of it?')

        assert (report.resolved, report.state) == (True, 'released')
        assert CLAIMANT in report.detail
        assert await scene.again(released) == before
        assert scene.rig.connections == 0

    async def test_about_an_attempt_that_is_not_theirs_to_recover(self, scene: RecoveryScene) -> None:
        running = await scene.journaled(S.RUNNING)
        scene.live.add(CLAIMANT)
        recovery = scene.recovery()
        unknown = RequestRef(request_id=uuid.uuid4(), generation=1)
        stale = RequestRef(request_id=running.ref.request_id, generation=2)
        for ref, code in (
            (running.ref, Refusal.NOT_OWNER), (unknown, Refusal.UNKNOWN_ATTEMPT), (stale, Refusal.STALE_GENERATION),
        ):
            assert (await _refused(recovery.recover(ref, operator='leo', reason='try'))).code is code
        assert await scene.again(running) == running


class TestAnEffectNobodyCanSettle:
    _UNKNOWN = EffectReported(call_id='call-1', outcome=EffectOutcome.UNKNOWN)

    async def _handed_over(self, scene: RecoveryScene) -> tuple[AttemptRecord, AgentRecovery]:
        """A stored attempt with an unknown effect, after the first pass that found it."""
        stored = await scene.stored_after(EFFECT, self._UNKNOWN)
        recovery = scene.recovery()
        await recovery.reconcile()
        return stored, recovery

    async def test_goes_to_a_person_at_once_and_publishes_nothing(self, scene: RecoveryScene, ladder: Ladder) -> None:
        stored, recovery = await self._handed_over(scene)
        await _passes(scene, recovery, secs=2 * _HOUR, every=300)

        handed = await scene.again(stored)
        [escalation] = _about(ladder, '42')
        assert (handed.state, handed.owner) == (S.HELD, Owner.OPERATOR)
        hold = handed.require_hold()
        assert (hold.cause.reason, hold.escalation_id) == (HoldReason.EFFECT_UNKNOWN, escalation.id)
        assert 'call-1' in hold.cause.detail
        assert 'recover with their outcomes' in hold.cause.next_action
        assert _verdicts(scene.publisher) == []
        assert await recovery.teardown_refusal('42') is not None

    @pytest.mark.parametrize('outcome', [EffectOutcome.APPLIED, EffectOutcome.NOT_APPLIED])
    async def test_is_settled_by_the_operators_word_and_the_result_is_published(
        self, scene: RecoveryScene, ladder: Ladder, outcome: EffectOutcome,
    ) -> None:
        stored, recovery = await self._handed_over(scene)

        report = await recovery.recover(
            stored.ref, operator='leo', reason='the ticket is there', effects={'call-1': outcome})

        assert (report.resolved, report.state) == (True, 'settled')
        [effect] = (await scene.again(stored)).effects
        assert (effect.outcome, effect.response) == (outcome, None)
        assert _verdicts(scene.publisher) == [VERDICT]
        assert _about(ladder, '42') == []

    async def test_goes_to_a_person_again_when_they_do_not_say_what_it_did(
        self, scene: RecoveryScene, ladder: Ladder,
    ) -> None:
        stored, recovery = await self._handed_over(scene)

        report = await recovery.recover(stored.ref, operator='leo', reason='try it')
        assert (report.resolved, report.state) == (False, 'held')
        assert (await scene.again(stored)).owner is Owner.RECOVERY

        await _passes(scene, recovery, secs=1.5 * _HOUR, every=300)
        assert (await scene.again(stored)).owner is Owner.OPERATOR
        assert _verdicts(scene.publisher) == []

    @pytest.mark.parametrize('effects', [
        {'call-1': EffectOutcome.APPLIED, 'never-begun': EffectOutcome.APPLIED},
        {'never-begun': EffectOutcome.NOT_APPLIED},
    ], ids=['one of two', 'alone'])
    async def test_is_not_settled_together_with_one_nobody_began(
        self, scene: RecoveryScene, ladder: Ladder, effects: dict[str, EffectOutcome],
    ) -> None:
        stored, recovery = await self._handed_over(scene)
        before = await scene.again(stored)

        refused = await _refused(recovery.recover(stored.ref, operator='leo', reason='seen', effects=effects))

        assert refused.code is Refusal.MISMATCH
        assert 'never-begun' in str(refused)
        assert await scene.again(stored) == before

    async def test_is_not_settled_twice_in_two_ways(self, scene: RecoveryScene) -> None:
        stored = await scene.stored_after(EFFECT, APPLIED)
        scene.publisher = None
        recovery = scene.recovery()
        await recovery.reconcile()
        before = await scene.again(stored)

        refused = await _refused(recovery.recover(
            stored.ref, operator='leo', reason='seen', effects={'call-1': EffectOutcome.NOT_APPLIED}))

        assert refused.code is Refusal.MISMATCH
        assert await scene.again(stored) == before

    async def test_is_not_the_operators_while_a_live_workflow_drives_the_attempt(self, scene: RecoveryScene) -> None:
        stored = await scene.stored_after(EFFECT, self._UNKNOWN)
        scene.live.add(stored.identity.claimant)

        refused = await _refused(scene.recovery().recover(
            stored.ref, operator='leo', reason='seen', effects={'call-1': EffectOutcome.APPLIED}))

        assert refused.code is Refusal.NOT_OWNER
        assert await scene.again(stored) == stored

    async def test_needs_nobody_when_its_own_broker_still_reports_it(self, scene: RecoveryScene) -> None:
        stored = await scene.stored_after(EFFECT)
        recovery = scene.recovery()
        await recovery.reconcile()
        waiting = await scene.again(stored)
        await scene.ledger.apply(stored.ref, APPLIED, by=Owner.WORKFLOW)

        await _passes(scene, recovery, secs=scene.policy.tool_call_secs, every=30)

        assert (waiting.state, waiting.owner) == (S.STAGED, Owner.RECOVERY)
        ended = await scene.again(stored)
        assert ended.state is S.SETTLED
        assert [effect.response for effect in ended.effects] == [None]
        assert isinstance(scene.escalations, RecordingEscalations)
        assert scene.escalations.filed == []


class TestTheProductionPublisher:
    async def test_settles_a_review_that_sealed_as_its_connection_was_lost(
        self, scene: RecoveryScene, reviews: ReviewScene,
    ) -> None:
        lost = await scene.lost(*LOST_SEAL)

        await scene.recovery(publisher=reviews.publisher()).reconcile()

        assert (await scene.again(lost)).state is S.SETTLED
        assert reviews.archived(lost) is not None
        assert reviews.artifacts.read_verdict('reviewer_comprehensive') is not None
        [row] = reviews.rows()
        assert (row['attempt_request_id'], row['cost_known']) == (str(lost.ref.request_id), 1)

    @pytest.mark.parametrize('charged', [True, False])
    async def test_charges_once_whether_or_not_the_dead_workflow_did(
        self, scene: RecoveryScene, reviews: ReviewScene, charged: bool,
    ) -> None:
        record, result = await reviews.stored()
        into = workspace_of_task(reviews.worktree_base, REVIEWED_TASK, archive_root=reviews.archive_root)
        await reviews.publisher().deliver(record, result, into, by=Owner.WORKFLOW)
        if charged:
            await reviews.charge_as_the_workflow(record)

        await scene.recovery(publisher=reviews.publisher()).reconcile()

        assert (await scene.again(record)).state is S.SETTLED
        [row] = reviews.rows()
        assert row['attempt_request_id'] == str(record.ref.request_id)
        assert row['run_id'] == ('the-workflows' if charged else 'run-1')

    async def test_records_that_what_an_abandoned_attempt_spent_is_unknown(
        self, scene: RecoveryScene, reviews: ReviewScene,
    ) -> None:
        running = await scene.journaled(S.RUNNING)
        await scene.recovery(publisher=reviews.publisher()).abandon(running.ref, _order())
        [row] = reviews.rows()
        assert (row['attempt_request_id'], row['cost_usd'], row['cost_known']) == (str(running.ref.request_id), 0.0, 0)

    @pytest.mark.parametrize('readable', [True, False])
    async def test_charges_an_abandoned_attempt_for_the_result_that_is_stored_here(
        self, scene: RecoveryScene, reviews: ReviewScene, readable: bool,
    ) -> None:
        scene.rig.worker.sealed_as = {
            'outcome': Completed(result=AgentResult(success=True, output='done', cost_usd=0.42))}
        record, result = await reviews.stored()
        if not readable:
            result.files(OutputKind.VERDICT)[0].path.unlink()

        report = await scene.recovery(publisher=reviews.publisher()).abandon(record.ref, _order())

        assert report.state == 'abandoned'
        [row] = reviews.rows()
        assert row['attempt_request_id'] == str(record.ref.request_id)
        assert (row['cost_usd'], row['cost_known']) == ((0.42, 1) if readable else (0.0, 0))

    async def test_leaves_the_charge_of_an_abandoned_attempt_as_it_is(
        self, scene: RecoveryScene, reviews: ReviewScene,
    ) -> None:
        running = await scene.journaled(S.RUNNING)
        await reviews.charge_as_the_workflow(running)
        before = reviews.rows()
        await scene.recovery(publisher=reviews.publisher()).abandon(running.ref, _order())
        assert reviews.rows() == before

    async def test_charges_nothing_for_what_never_launched(self, scene: RecoveryScene, reviews: ReviewScene) -> None:
        prepared = await scene.journaled(S.PREPARED)
        await scene.recovery(publisher=reviews.publisher()).abandon(prepared.ref, _order())
        assert reviews.rows() == []

    async def test_that_cannot_charge_undoes_no_abandonment_and_says_so(
        self, scene: RecoveryScene, reviews: ReviewScene,
    ) -> None:
        penniless = reviews.publisher(charges=AttemptCharges(lambda: None))
        running = await scene.journaled(S.RUNNING)
        report = await scene.recovery(publisher=penniless).abandon(running.ref, _order())
        assert (report.resolved, report.state) == (True, 'abandoned')
        assert 'no cost store' in report.detail
        assert (await scene.again(running)).state is S.ABANDONED


class _StuckLadder(RecordingEscalations):
    """A ladder whose records cannot be closed while it is stuck."""

    stuck = True

    async def close(self, record: AttemptRecord, resolution: str) -> None:
        if self.stuck:
            raise OSError('no space left')
        await super().close(record, resolution)


class TestAnOperatorGivesUp:
    async def test_only_with_proof_that_the_worker_cannot_act(self, scene: RecoveryScene) -> None:
        lost = await scene.lost(*LOST_START)
        scene.rig.unreachable = CONNECT_REFUSED
        recovery = scene.recovery()
        assert (await _refused(recovery.abandon(lost.ref, _order(termination=None)))).code is Refusal.UNPROVEN
        assert await recovery.launch_refusal('42') is not None

    async def test_and_the_task_is_free(self, scene: RecoveryScene, ladder: Ladder) -> None:
        lost = await scene.lost(*LOST_SEAL)
        scene.rig.unreachable = CONNECT_REFUSED
        recovery = scene.recovery()
        await _passes(scene, recovery, secs=1.5 * _HOUR, every=60)
        assert len(_about(ladder, '42')) == 1

        report = await recovery.abandon(lost.ref, _order())

        assert (report.resolved, report.state) == (True, 'abandoned')
        given_up = (await scene.again(lost)).abandonment
        assert given_up is not None
        assert (given_up.event.reason, given_up.event.loss) == ('the disk died', 'one review')
        assert await recovery.launch_refusal('42') is None
        assert _about(ladder, '42') == []
        scene.rig.unreachable = None
        assert await _passes(scene, recovery, secs=600) == []
        assert _verdicts(scene.publisher) == []
        assert scene.rig.phase() is Phase.SEALED

    async def test_before_its_window_ends(self, scene: RecoveryScene) -> None:
        running = await scene.journaled(S.RUNNING)
        report = await scene.recovery().abandon(running.ref, _order())
        assert report.state == 'abandoned'
        ended = await scene.again(running)
        assert ended.fence is not None
        assert ended.fence.event.reason is FenceReason.CONTROLLER_RESTARTED
        assert scene.rig.connections == 0

    async def test_what_never_launched_is_simply_released(self, scene: RecoveryScene) -> None:
        prepared = await scene.journaled(S.PREPARED)
        report = await scene.recovery().abandon(prepared.ref, _order())
        assert (report.resolved, report.state) == (True, 'released')

    async def test_only_once_every_open_call_is_disposed_of(self, scene: RecoveryScene) -> None:
        running = await scene.journaled(S.RUNNING)
        await scene.ledger.apply(running.ref, EFFECT, by=Owner.WORKFLOW)
        recovery = scene.recovery()
        refused = await _refused(recovery.abandon(running.ref, _order()))
        assert refused.code is Refusal.UNSETTLED
        assert 'call-1' in str(refused)

        report = await recovery.abandon(running.ref, _order(effects={'call-1': EffectOutcome.NOT_APPLIED}))

        assert report.state == 'abandoned'
        [effect] = (await scene.again(running)).effects
        assert effect.outcome is EffectOutcome.NOT_APPLIED

    async def test_and_discards_the_workers_copy_only_when_asked(self, scene: RecoveryScene) -> None:
        lost = await scene.lost(*LOST_SEAL)
        scene.rig.unreachable = CONNECT_REFUSED

        report = await scene.recovery().abandon(lost.ref, _order(discard_copy=True))
        assert (report.resolved, report.state) == (True, 'abandoned')
        assert CONNECT_REFUSED in report.detail
        assert (await scene.again(lost)).remote_copy is RemoteCopy.UNSTORED

        scene.rig.unreachable = None
        other = await scene.lost(*LOST_SEAL, task_id='43')
        report = await scene.recovery().abandon(other.ref, _order(discard_copy=True))
        assert report.state == 'abandoned'
        assert (await scene.again(other)).remote_copy is RemoteCopy.REAPED

    async def test_for_good_even_if_its_escalation_cannot_be_closed_yet(self, scene: RecoveryScene) -> None:
        ladder = _StuckLadder()
        scene.escalations = ladder
        running = await scene.journaled(S.RUNNING)
        recovery = scene.recovery()

        report = await recovery.abandon(running.ref, _order())

        assert (report.resolved, report.state) == (True, 'abandoned')
        assert 'no space left' in report.detail
        assert (await scene.again(running)).state is S.ABANDONED
        assert await recovery.launch_refusal('42') is None
        ladder.stuck = False
        await recovery.reconcile()
        assert ladder.closed == ['42']

    async def test_for_good_even_if_the_discarded_copy_cannot_be_journaled(
        self, scene: RecoveryScene, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        running = await scene.journaled(S.RUNNING)
        transport = scene.rig.transport()

        async def reap(ref: RequestRef, *, discarded_by: str | None = None) -> None:
            raise LedgerUnavailable(scene.ledger.db_path, 'the disk is full')

        monkeypatch.setattr(transport, 'reap', reap)

        report = await scene.recovery(transport=transport).abandon(running.ref, _order(discard_copy=True))

        assert (report.resolved, report.state) == (True, 'abandoned')
        assert 'the disk is full' in report.detail
        assert (await scene.again(running)).state is S.ABANDONED

    @pytest.mark.defect('review:15641:0bb2ea5cf017')
    async def test_never_what_a_live_workflow_drives(self, scene: RecoveryScene) -> None:
        running = await scene.journaled(S.RUNNING)
        driven = (await scene.ledger.apply(running.ref, EFFECT, by=Owner.WORKFLOW)).record
        scene.live.add(CLAIMANT)

        refused = await _refused(scene.recovery().abandon(
            running.ref, _order(effects={'call-1': EffectOutcome.NOT_APPLIED})))

        assert refused.code is Refusal.NOT_OWNER
        assert await scene.again(running) == driven
        [effect] = (await scene.ledger.apply(running.ref, APPLIED, by=Owner.WORKFLOW)).record.effects
        assert effect.outcome is EffectOutcome.APPLIED

    @pytest.mark.defect('review:15641:0bb2ea5cf017')
    @pytest.mark.parametrize('taken_over', [False, True], ids=['left', 'taken over'])
    @pytest.mark.parametrize(('mistake', 'code'), [
        ({'effects': {'call-1': EffectOutcome.APPLIED}, 'termination': None}, Refusal.UNPROVEN),
        ({'effects': {'call-1': EffectOutcome.APPLIED, 'call-7': EffectOutcome.APPLIED}}, Refusal.MISMATCH),
    ], ids=['no proof', 'a call nobody began'])
    async def test_and_a_refused_order_can_be_corrected(
        self, scene: RecoveryScene, mistake: dict[str, Any], code: Refusal, taken_over: bool,
    ) -> None:
        running = await scene.journaled(S.RUNNING)
        await scene.ledger.apply(running.ref, EFFECT, by=Owner.WORKFLOW)
        recovery = scene.recovery()
        if taken_over:
            await recovery.take_over()
        before = await scene.again(running)

        assert (await _refused(recovery.abandon(running.ref, _order(**mistake)))).code is code

        assert await scene.again(running) == before
        assert await recovery.launch_refusal('42') is not None
        report = await recovery.abandon(running.ref, _order(effects={'call-1': EffectOutcome.NOT_APPLIED}))
        assert report.state == 'abandoned'
        [effect] = (await scene.again(running)).effects
        assert effect.outcome is EffectOutcome.NOT_APPLIED
