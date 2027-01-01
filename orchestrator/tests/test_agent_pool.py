"""Placing and leasing one attempt, and the roster that governs it (plans/remote-agent-workers-prd.md §2, §4, task ζ)."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _agent_attempt_fakes import (
    PLAN,
    PROJECT,
    TASK,
    WORKER,
    WallClock,
    attempt_spec,
    result_sealed,
    result_stored,
    workspace_ready,
)
from _agent_roster_fakes import FULL_TRUST, ROLE, RosterFile, host_entry, roster
from _agent_workstation_fake import FakeWorkstation

from orchestrator.agent_attempt_state import (
    AttemptRecord,
    AttemptState,
    LeaseRenewed,
    Owner,
    Released,
    Settled,
    StartConfirmed,
    StartIntended,
    StepPublished,
)
from orchestrator.agent_host_health import HostFailed, HostRechecked, HostSucceeded
from orchestrator.agent_host_ssh import host_binding
from orchestrator.agent_hosts import AgentHosts, AgentHostTarget
from orchestrator.agent_ledger import AgentLedger
from orchestrator.agent_pool import AgentPool, NotPlaced, NotPlacedReason, RosterReload
from orchestrator.agent_qualification import qualified_by

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

R = NotPlacedReason


@dataclass
class _Scene:
    path: Path
    clock: WallClock = field(default_factory=WallClock)

    @property
    def ledger(self) -> AgentLedger:
        return AgentLedger(self.path, wall_time_source=self.clock)

    def pool(self, hosts: AgentHosts | None = None) -> AgentPool:
        """A pool every host of which is qualified."""
        return AgentPool(self.ledger, project_id=PROJECT, judge_trials=lambda trials: lambda target, role: True, hosts=hosts)

    async def running(self, target: AgentHostTarget, task: str, **spec: Any) -> AttemptRecord:
        """A new attempt of *task* that runs on *target*."""
        ledger = self.ledger
        record = await ledger.acquire(attempt_spec(task=task, **spec), host_binding(target), slots=99)
        worker = WORKER.model_copy(update={'machine_id': target.host.machine_id})
        for event in (workspace_ready(record, worker=worker), StartIntended(), StartConfirmed()):
            record = (await ledger.apply(record.ref, event, by=Owner.WORKFLOW)).record
        return record

    async def settle(self, record: AttemptRecord) -> None:
        events = [result_sealed(record.ref), result_stored(record.ref), PLAN]
        for event in (*events, *(StepPublished(target=step.target) for step in PLAN.steps), Settled()):
            await self.ledger.apply(record.ref, event, by=Owner.WORKFLOW)

    async def bench(self, host: str) -> None:
        for _ in range(3):
            await self.ledger.record_host(host, HostFailed(reason='no route'))

    def corrupt(self) -> None:
        self.path.write_bytes(b'half a download' * 1000)


@pytest.fixture
def scene(tmp_path: Path) -> _Scene:
    return _Scene(tmp_path / 'agent_attempts.db')


async def _place(pool: AgentPool, *, task: str = TASK, role: str = ROLE, dirty: bool = False) -> AgentHostTarget:
    placed = await pool.place(role=role, task_id=task, dirty=dirty)
    assert isinstance(placed, AgentHostTarget), placed
    return placed


async def _refused(pool: AgentPool, *naming: str, task: str = TASK, role: str = ROLE, dirty: bool = False) -> NotPlaced:
    """Why the task is not placed, which has to name each of *naming*."""
    placed = await pool.place(role=role, task_id=task, dirty=dirty)
    assert isinstance(placed, NotPlaced), placed
    for name in naming:
        assert name in placed.detail
    return placed


class TestPlacing:
    async def test_a_host_that_may_take_it(self, scene: _Scene) -> None:
        hosts = roster(box=host_entry())
        assert await _place(scene.pool(hosts)) == hosts.target('box', PROJECT)
        assert not scene.path.exists()

    async def test_disabled_without_any_host(self, scene: _Scene) -> None:
        for pool in (scene.pool(), scene.pool(roster())):
            assert (await _refused(pool, 'no agent host')).reason is R.DISABLED

    async def test_disabled_while_the_grant_is(self, scene: _Scene) -> None:
        pool = scene.pool(roster(box=host_entry(enabled=False)))
        assert (await _refused(pool, 'box', 'enabled')).reason is R.DISABLED

    async def test_disabled_for_a_project_without_a_grant(self, scene: _Scene) -> None:
        entry = host_entry()
        entry['projects'] = {'reify': entry['projects'][PROJECT]}
        assert (await _refused(scene.pool(roster(box=entry)), 'box', PROJECT)).reason is R.DISABLED

    async def test_unsupported_for_a_role_no_worker_runs(self, scene: _Scene) -> None:
        pool = scene.pool(roster(box=host_entry()))
        assert (await _refused(pool, 'implementer', role='implementer')).reason is R.UNSUPPORTED

    async def test_unsupported_for_a_role_the_grant_does_not_list(self, scene: _Scene) -> None:
        trust = {'source': True, 'prompts': True, 'provider_credential': True, 'task_operations': True}
        pool = scene.pool(roster(box=host_entry(roles=['implementer'], trust=trust)))
        assert (await _refused(pool, 'box', ROLE)).reason is R.UNSUPPORTED

    async def test_dirty(self, scene: _Scene) -> None:
        assert (await _refused(scene.pool(roster(box=host_entry())), TASK, dirty=True)).reason is R.DIRTY

    async def test_unqualified_until_a_trial_qualifies_the_host(self, scene: _Scene) -> None:
        pool = AgentPool(scene.ledger, project_id=PROJECT, hosts=roster(box=host_entry()))
        assert (await _refused(pool, 'box', ROLE)).reason is R.UNQUALIFIED

    async def test_unqualified_again_once_this_workstation_runs_another_cli(
        self, scene: _Scene, tmp_path: Path,
    ) -> None:
        workstation = FakeWorkstation(tmp_path)
        hosts = roster(a=workstation.host('a', slots=2), b=workstation.host('b', number=2))
        for name in hosts.hosts:
            await scene.ledger.record_trial(workstation.receipt(hosts.target(name, PROJECT)))
        pool = AgentPool(
            scene.ledger, project_id=PROJECT, hosts=hosts,
            judge_trials=lambda trials: qualified_by(trials, environ=workstation.environ))
        asked = workstation.version_reads
        await _place(pool)
        assert workstation.version_reads == asked + 1
        workstation.install_cli('2.1.301')
        assert (await _refused(pool, 'a', ROLE)).reason is R.UNQUALIFIED

    async def test_what_this_workstation_runs_is_not_read_while_no_grant_is_enabled(
        self, scene: _Scene, tmp_path: Path,
    ) -> None:
        workstation = FakeWorkstation(tmp_path)
        hosts = roster(box=workstation.host(enabled=False))
        await scene.ledger.record_trial(workstation.receipt(hosts.target('box', PROJECT)))
        asked = workstation.version_reads
        pool = AgentPool(
            scene.ledger, project_id=PROJECT, hosts=hosts,
            judge_trials=lambda trials: qualified_by(trials, environ=workstation.environ))
        assert (await _refused(pool, 'box')).reason is R.DISABLED
        assert workstation.version_reads == asked

    async def test_unhealthy_until_a_recheck_passes(self, scene: _Scene) -> None:
        pool = scene.pool(roster(box=host_entry()))
        await scene.bench('box')
        assert (await _refused(pool, 'box', 'no route')).reason is R.UNHEALTHY
        await scene.ledger.record_host('box', HostSucceeded())
        assert (await _refused(pool, 'box')).reason is R.UNHEALTHY
        await scene.ledger.record_host('box', HostRechecked(refusals=()))
        await _place(pool)

    async def test_busy_while_every_slot_is_taken(self, scene: _Scene) -> None:
        pool = scene.pool(roster(box=host_entry()))
        record = await scene.running(await _place(pool), 'other')
        assert (await _refused(pool, 'box', '1 of 1')).reason is R.BUSY
        await scene.settle(record)
        await _place(pool)

    async def test_recovery_held_while_the_task_has_an_attempt(self, scene: _Scene) -> None:
        pool = scene.pool(roster(box=host_entry(slots=9)))
        record = await scene.running(await _place(pool), TASK)
        refused = await _refused(pool, TASK, str(record.ref.request_id))
        assert (refused.reason, refused.may_run_here) == (R.RECOVERY_HELD, False)
        for unplaceable in (scene.pool(), scene.pool(roster(box=host_entry(enabled=False)))):
            assert (await _refused(unplaceable, role='implementer', dirty=True)).reason is R.RECOVERY_HELD
        await _place(pool, task='another')

    async def test_recovery_held_while_the_journal_cannot_say(self, scene: _Scene) -> None:
        scene.corrupt()
        refused = await _refused(scene.pool(), str(scene.path))
        assert (refused.reason, refused.may_run_here) == (R.RECOVERY_HELD, False)

    async def test_only_an_unresolved_attempt_forbids_running_here(self) -> None:
        here = {reason for reason in R if NotPlaced(reason, 'why').may_run_here}
        assert here == set(R) - {R.RECOVERY_HELD}

    async def test_the_refusal_nearest_to_acceptance_is_told(self, scene: _Scene) -> None:
        pool = scene.pool(roster(
            a=host_entry('a', enabled=False), b=host_entry('b', number=2), c=host_entry('c', number=3)))
        await scene.bench('b')
        await scene.running(await _place(pool), 'other')
        assert (await _refused(pool, 'c')).reason is R.BUSY

    async def test_the_least_occupied_host_is_chosen_and_then_the_first_by_name(self, scene: _Scene) -> None:
        pool = scene.pool(roster(b=host_entry('b', number=2, slots=2), a=host_entry('a', slots=4)))
        taken = []
        for task in '123456':
            target = await _place(pool, task=task)
            await scene.running(target, task)
            taken.append(target.name)
        assert taken == ['a', 'b', 'a', 'a', 'b', 'a']


class TestLeasing:
    async def test_reserves_the_host_that_was_placed(self, scene: _Scene) -> None:
        pool, spec = scene.pool(roster(box=host_entry())), attempt_spec()
        target = await _place(pool)
        record = await pool.lease(spec, target)
        assert isinstance(record, AttemptRecord)
        assert (record.state, record.host) == (AttemptState.RESERVED, host_binding(target))
        assert await scene.ledger.attempt(record.ref) == record

    @pytest.mark.parametrize('now', [
        {}, {'box': host_entry(enabled=False)}, {'box': host_entry(git_target='/srv/elsewhere.git')},
    ], ids=['removed', 'disabled', 'moved'])
    async def test_is_refused_once_the_roster_stopped_granting_it(self, scene: _Scene, now: dict[str, Any]) -> None:
        target = await _place(scene.pool(roster(box=host_entry())))
        refused = await scene.pool(roster(**now)).lease(attempt_spec(), target)
        assert isinstance(refused, NotPlaced)
        assert refused.reason is R.DISABLED
        assert 'box' in refused.detail
        assert not scene.path.exists()

    async def test_is_refused_once_the_host_is_benched(self, scene: _Scene) -> None:
        pool = scene.pool(roster(box=host_entry()))
        target = await _place(pool)
        await scene.bench('box')
        refused = await pool.lease(attempt_spec(), target)
        assert isinstance(refused, NotPlaced)
        assert refused.reason is R.UNHEALTHY

    async def test_is_refused_once_the_task_got_another_attempt(self, scene: _Scene) -> None:
        pool = scene.pool(roster(box=host_entry(slots=2)))
        target = await _place(pool)
        other = await scene.running(target, TASK)
        refused = await pool.lease(attempt_spec(), target)
        assert isinstance(refused, NotPlaced)
        assert refused.reason is R.RECOVERY_HELD
        await scene.settle(other)
        refused = await pool.lease(attempt_spec(), target)
        assert isinstance(refused, NotPlaced)
        assert refused.reason is R.RECOVERY_HELD

    async def test_is_refused_while_the_journal_cannot_say(self, scene: _Scene) -> None:
        pool = scene.pool(roster(box=host_entry()))
        target = await _place(pool)
        scene.corrupt()
        refused = await pool.lease(attempt_spec(), target)
        assert isinstance(refused, NotPlaced)
        assert refused.reason is R.RECOVERY_HELD

    async def test_two_controllers_race_for_one_slot(self, scene: _Scene) -> None:
        hosts = roster(box=host_entry())
        pools = [scene.pool(hosts), scene.pool(hosts)]
        target = await _place(pools[0])
        answers = await asyncio.gather(*(
            pool.lease(attempt_spec(task=task), target) for pool, task in zip(pools, ('1', '2'), strict=True)))
        [refused] = [answer for answer in answers if isinstance(answer, NotPlaced)]
        [record] = [answer for answer in answers if isinstance(answer, AttemptRecord)]
        assert refused.reason is R.BUSY
        await scene.ledger.apply(record.ref, Released(reason='done with it'), by=Owner.WORKFLOW)
        await _place(pools[1])


class TestReloading:
    @pytest.fixture
    def operator(self, tmp_path: Path) -> RosterFile:
        file = RosterFile(tmp_path / 'agent-hosts.yaml')
        file.write(box=host_entry(slots=2))
        return file

    @pytest_asyncio.fixture
    async def pool(self, scene: _Scene, operator: RosterFile) -> AgentPool:
        pool = scene.pool()
        assert await pool.reload(operator.env) == RosterReload(refusal=None, draining=(), revoked=())
        return pool

    async def test_a_disabled_grant_starts_nothing_more_and_lets_what_runs_finish(
        self, scene: _Scene, pool: AgentPool, operator: RosterFile,
    ) -> None:
        record = await scene.running(await _place(pool), 'running')
        operator.write(box=host_entry(slots=2, enabled=False))
        assert await pool.reload(operator.env) == RosterReload(refusal=None, draining=('box',), revoked=())
        assert (await _refused(pool, 'box')).reason is R.DISABLED
        scene.clock.advance(10)
        assert (await scene.ledger.apply(record.ref, LeaseRenewed(), by=Owner.WORKFLOW)).changed
        await scene.settle(record)
        assert (await pool.reload(operator.env)).draining == ()

    @pytest.mark.parametrize('removed', ['grant', 'host'])
    async def test_a_removed_grant_drains(
        self, scene: _Scene, pool: AgentPool, operator: RosterFile, removed: str,
    ) -> None:
        record = await scene.running(await _place(pool), 'running')
        entry = host_entry()
        entry['projects'] = {'reify': entry['projects'][PROJECT]}
        operator.write(**({'box': entry} if removed == 'grant' else {'another': host_entry('another', number=2)}))
        reloaded = await pool.reload(operator.env)
        assert (reloaded.refusal, reloaded.draining, reloaded.revoked) == (None, ('box',), ())
        await scene.settle(record)
        assert (await pool.reload(operator.env)).draining == ()

    async def test_fewer_slots_evict_nobody(self, scene: _Scene, pool: AgentPool, operator: RosterFile) -> None:
        records = [await scene.running(await _place(pool, task=task), task) for task in ('1', '2')]
        operator.write(box=host_entry(slots=1))
        assert (await pool.reload(operator.env)).draining == ()
        for record in records:
            assert (await scene.ledger.attempt(record.ref)).is_active
            assert (await _refused(pool, 'box')).reason is R.BUSY
            await scene.settle(record)
        await _place(pool)

    async def test_withdrawing_trust_revokes_the_host(self, pool: AgentPool, operator: RosterFile) -> None:
        operator.write(box=host_entry(enabled=False))
        assert (await pool.reload(operator.env)).revoked == ()
        assert pool.revoked_hosts == frozenset()
        operator.write(box=host_entry(enabled=False, trust={**FULL_TRUST, 'prompts': False}))
        assert (await pool.reload(operator.env)).revoked == ('box',)
        assert pool.revoked_hosts == {'box'}
        operator.write(box=host_entry())
        await pool.reload(operator.env)
        assert pool.revoked_hosts == frozenset()

    @pytest.mark.parametrize('content', ['hosts: {}\nhosts: {}\n', None], ids=['a duplicate key', 'missing'])
    async def test_an_unusable_file_keeps_the_last_good_roster(
        self, pool: AgentPool, operator: RosterFile, scene: _Scene, content: str | None,
    ) -> None:
        if content is None:
            operator.path.unlink()
        else:
            operator.path.write_text(content)
        refusal = (await pool.reload(operator.env)).refusal
        assert refusal is not None
        assert str(operator.path) in refusal
        await _place(pool)
        new = scene.pool()
        assert (await new.reload(operator.env)).refusal == refusal == new.refusal
        assert (await _refused(new, refusal)).reason is R.DISABLED

    @pytest.mark.parametrize('moved', [
        {'host': {'machine_id': 'f' * 32}}, {'host': {'principal': 'someone'}},
        {'host': {'host_key': 'ssh-ed25519 BBBB'}}, {'host': {'worker_root': '/srv/other'}},
        {'host': {'gate_root': '/srv/other'}}, {'host': {'ssh_host': 'elsewhere'}}, {'git_target': '/srv/other.git'},
    ], ids=lambda moved: '-'.join(moved.get('host', moved)))
    async def test_a_host_that_holds_an_attempt_cannot_become_another(
        self, scene: _Scene, pool: AgentPool, operator: RosterFile, moved: dict[str, Any],
    ) -> None:
        record = await scene.running(await _place(pool), 'running')
        before = pool.hosts
        operator.write(box=host_entry(slots=2, **moved), another=host_entry('another', number=2))
        refusal = (await pool.reload(operator.env)).refusal
        assert refusal is not None
        [field] = moved.get('host', moved)
        for fact in ('box', str(record.ref.request_id), f'another {field} now'):
            assert fact in refusal
        assert pool.hosts is before
        await scene.settle(record)
        assert (await pool.reload(operator.env)).refusal is None
        assert pool.refusal is None
        assert sorted(pool.hosts.hosts) == ['another', 'box']

    async def test_without_a_readable_journal_only_what_moves_no_host_applies(
        self, scene: _Scene, pool: AgentPool, operator: RosterFile,
    ) -> None:
        scene.corrupt()
        operator.write(box=host_entry(git_target='/srv/other.git'))
        refusal = (await pool.reload(operator.env)).refusal
        assert refusal is not None
        assert 'box' in refusal
        assert str(scene.path) in refusal
        operator.write(box=host_entry(enabled=False))
        assert (await pool.reload(operator.env)).refusal is None
        assert not pool.hosts.target('box', PROJECT).grant.enabled
