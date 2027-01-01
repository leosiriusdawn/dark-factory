"""What becomes of an attempt its workflow lost (plans/remote-agent-workers-prd.md §4, task ζ)."""

from __future__ import annotations

import pytest
from _agent_attempt_fakes import CLAIMANT
from _agent_recovery_rig import RecoveryScene, rig, scene, worker_host

from orchestrator.agent_attempt_state import (
    BEFORE_START_INTENT,
    AttemptState,
    FenceReason,
    LeaseRefused,
    LeaseRenewed,
    Owner,
)
from orchestrator.agent_ledger import LedgerUnavailable

__all__ = ['rig', 'scene', 'worker_host']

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
