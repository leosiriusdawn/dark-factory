"""Remote attempts across restarts of a real Harness (plans/remote-agent-workers-prd.md §2, §4, §7, task ζ)."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from _agent_attempt_fakes import CLAIMANT, WORKER, WallClock, attempt_spec, workspace_ready
from _agent_roster_fakes import ROLE, RosterFile, host_entry
from _fake_ssh import CONNECT_REFUSED, FakeSsh, install_fake_ssh
from _startup_harness import HarnessMaker, escalation_queue, merge_lane_harness_factory
from escalation.models import Escalation
from shared.project_layout import agent_attempts_db

from orchestrator.agent_attempt_state import (
    AttemptRecord,
    AttemptState,
    FenceReason,
    Owner,
    StartConfirmed,
    StartIntended,
)
from orchestrator.agent_host_ssh import host_binding
from orchestrator.agent_hosts import AgentHostTarget, load_agent_hosts
from orchestrator.agent_ledger import AgentLedger
from orchestrator.agent_pool import NotPlaced, NotPlacedReason
from orchestrator.git_ops import WorktreeInfo
from orchestrator.harness import Harness
from orchestrator.startup_steps import run_startup_step, sentinel_task_id

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_STEP = '2b-agent-workers'


@dataclass
class _Site:
    """One project on one workstation, whose orchestrator a test starts again and again."""

    make: HarnessMaker
    root: Path
    roster: RosterFile
    ssh: FakeSsh
    clock: WallClock = field(default_factory=WallClock)
    project_id: str = 'repo'

    @property
    def journal(self) -> Path:
        return agent_attempts_db(self.root)

    @property
    def ledger(self) -> AgentLedger:
        return AgentLedger(self.journal, wall_time_source=self.clock)

    def grant(self, **grant: Any) -> None:
        self.roster.write(box=host_entry(project=self.project_id, **grant))

    def target(self) -> AgentHostTarget:
        return load_agent_hosts(self.roster.env).target('box', self.project_id)

    def harness(self, *real_steps: str) -> Harness:
        h = self.make(real_steps=frozenset({_STEP, *real_steps}))
        assert h.config.fused_memory.project_id == self.project_id
        h.agent_recovery_clock = self.clock
        h.scheduler.get_status = AsyncMock(return_value='in-progress')
        return h

    async def started(self, *real_steps: str) -> Harness:
        """A Harness that has run its whole startup."""
        h = self.harness(*real_steps)
        await h.run(prd_path=None, dry_run=True)
        return h

    async def running(self, task: str = '42', *, claimant: str = CLAIMANT) -> AttemptRecord:
        """An attempt that runs on the granted host."""
        target, ledger = self.target(), self.ledger
        spec = attempt_spec(task=task, claimant=claimant, project=self.project_id)
        record = await ledger.acquire(spec, host_binding(target), slots=99)
        worker = WORKER.model_copy(update={'machine_id': target.host.machine_id})
        for event in (workspace_ready(record, worker=worker), StartIntended(), StartConfirmed()):
            record = (await ledger.apply(record.ref, event, by=Owner.WORKFLOW)).record
        return record

    def corrupt(self) -> None:
        self.journal.parent.mkdir(parents=True, exist_ok=True)
        self.journal.write_bytes(b'half a download' * 1000)

    def repair(self) -> None:
        self.journal.unlink()

    def unreachable(self) -> None:
        self.ssh.refuse(*[(255, CONNECT_REFUSED)] * 1000)


@pytest.fixture
def site(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Site:
    roster = RosterFile(tmp_path / 'agent-hosts.yaml')
    monkeypatch.setenv('ORCH_AGENT_HOSTS_FILE', str(roster.path))
    site = _Site(
        make=merge_lane_harness_factory(tmp_path), root=tmp_path / 'repo', roster=roster,
        ssh=install_fake_ssh(tmp_path / 'ssh', monkeypatch))
    site.grant()
    return site


def _startup_alarms(h: Harness) -> list[Escalation]:
    return [record for record in escalation_queue(h).get_pending() if record.task_id == sentinel_task_id(_STEP)]


class TestStartingUp:
    async def test_takes_over_what_the_last_process_left_before_it_looks_at_worktrees(self, site: _Site) -> None:
        left = await site.running()
        h = site.harness()
        ran: list[str] = []

        async def noting(step: Any, *args: Any, **kwargs: Any) -> Any:
            ran.append(step.name)
            return await run_startup_step(step, *args, **kwargs)

        with patch('orchestrator.harness.run_startup_step', noting):
            await h.run(prd_path=None, dry_run=True)

        assert ran.index(_STEP) < ran.index('2c')
        taken = await site.ledger.attempt(left.ref)
        assert taken.fence is not None
        assert (taken.state, taken.fence.event.reason) == (
            AttemptState.RECONCILING, FenceReason.CONTROLLER_RESTARTED)
        assert site.ssh.calls() == []
        assert _startup_alarms(h) == []

    async def test_creates_and_contacts_nothing_for_a_project_without_remote_workers(
        self, site: _Site,
    ) -> None:
        site.roster.write()
        h = await site.started()
        assert (await h.agent_recovery.fences()).on('42') is None
        assert not site.journal.exists()
        assert site.ssh.calls() == []
        assert _startup_alarms(h) == []

    async def test_fences_every_task_while_the_journal_is_damaged(self, site: _Site) -> None:
        site.corrupt()
        h = await site.started()

        [alarm] = _startup_alarms(h)
        assert str(site.journal) in alarm.detail
        assert (await h.agent_recovery.fences()).on('any task') is not None
        assert await h.agent_recovery.teardown_refusal('any task') is not None

        site.repair()
        assert (await h.agent_recovery.fences()).on('any task') is None

    async def test_reports_an_unusable_roster_and_still_takes_over(self, site: _Site) -> None:
        left = await site.running()
        site.roster.path.write_text('hosts: {}\nhosts: {}\n')

        h = await site.started()

        [alarm] = _startup_alarms(h)
        assert str(site.roster.path) in alarm.detail
        assert (await site.ledger.attempt(left.ref)).state is AttemptState.RECONCILING


async def test_a_lost_host_leaves_the_task_blocked_with_one_escalation_and_its_worktree(site: _Site) -> None:
    left = await site.running()
    site.unreachable()
    h = await site.started()
    made = await h.git_ops.create_worktree('42')
    assert isinstance(made, WorktreeInfo)

    for _ in range(120):
        await h.agent_recovery.reconcile()
        site.clock.advance(120)

    held = await site.ledger.attempt(left.ref)
    assert (held.state, held.owner) == (AttemptState.HELD, Owner.OPERATOR)
    [record] = escalation_queue(h).get_by_task('42', status='pending')
    assert held.require_hold().escalation_id == record.id
    assert isinstance(h.scheduler.set_task_status, AsyncMock)
    h.scheduler.set_task_status.assert_awaited_once_with('42', 'blocked')
    assert (await h.agent_recovery.fences()).on('42') is not None
    await h.git_ops.cleanup_worktree(made.path, '42')
    assert made.path.exists()


async def test_the_scheduler_and_git_ask_the_same_journal(site: _Site) -> None:
    with patch('orchestrator.harness.Scheduler') as scheduler, patch('orchestrator.harness.McpLifecycle'), \
         patch('orchestrator.harness.BriefingAssembler'):
        h = Harness(site.harness().config)
    fences = scheduler.call_args.kwargs['callbacks'].remote_attempt_fences
    assert fences is not None
    assert h.git_ops.teardown_fence is not None
    assert (await fences()).on('42') is None
    assert await h.git_ops.teardown_fence('42') is None

    left = await site.running()

    fenced = (await fences()).on('42')
    assert fenced is not None
    assert fenced.attempt == left
    refusal = await h.git_ops.teardown_fence('42')
    assert refusal is not None
    assert str(left.ref.request_id) in refusal


class TestRestart:
    async def test_a_restarted_harness_places_by_the_roster_file(self, site: _Site) -> None:
        for _ in range(2):
            h = await site.started()
            answer = await h.agent_pool.place(role=ROLE, task_id='42', dirty=False)
            assert isinstance(answer, NotPlaced)
            # A pool that had read no roster would say that it is disabled.
            assert answer.reason is NotPlacedReason.UNQUALIFIED
