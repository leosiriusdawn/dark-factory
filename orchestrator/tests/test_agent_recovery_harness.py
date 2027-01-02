"""Remote attempts across restarts of a real Harness (plans/remote-agent-workers-prd.md §2, §4, §7, task ζ)."""

from __future__ import annotations

import asyncio
import dataclasses
import json
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from _agent_attempt_fakes import (
    CLAIMANT,
    GIVE_UP,
    NOW,
    UNREACHABLE,
    WORKER,
    WallClock,
    attempt_spec,
    workspace_ready,
)
from _agent_dispatch_scene import RunsHere
from _agent_roster_fakes import ROLE, RosterFile, host_entry
from _agent_transport_rig import review_left_stored
from _agent_worker_peer import review_spec
from _fake_ssh import CONNECT_REFUSED, FakeSsh, install_fake_ssh
from _lane_test_helpers import add_warm_lane_scripts, build_harness, make_orch_config
from _run_slot_driver import build_slot_harness, run_slot_with
from _scene_git import git
from _seed_script_stubs import seed_default_warm_base
from _startup_harness import (
    HarnessMaker,
    escalation_queue,
    merge_lane_harness_factory,
    run_startup_steps,
)
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.config_dir import CONFIG_DIR_PREFIX
from shared.cost_store import CostStore
from shared.project_layout import agent_attempts_db, agent_results_dir, runs_db
from shared.transcript import transcript_exists
from shared.transcript_archive import durable_archive_path, resolve_archive_root
from shared.usage_gate import UsageGate

from orchestrator.agent_attempt_state import (
    AttemptRecord,
    AttemptState,
    Fenced,
    FenceReason,
    Owner,
    StartConfirmed,
    StartIntended,
    Termination,
    TerminationKind,
)
from orchestrator.agent_execution import AttemptContext
from orchestrator.agent_host_ssh import host_binding
from orchestrator.agent_hosts import AgentHostTarget, load_agent_hosts
from orchestrator.agent_ledger import AgentLedger
from orchestrator.agent_pool import NotPlaced, NotPlacedReason
from orchestrator.agent_portability import AttemptSite
from orchestrator.agent_recovery import AbandonOrder
from orchestrator.agent_review_trial import TrialRefused, TrialReport
from orchestrator.artifacts import AgentSession, TaskArtifacts
from orchestrator.event_store import EventStore
from orchestrator.git_ops import WorktreeInfo
from orchestrator.harness import Harness
from orchestrator.startup_steps import run_startup_step, sentinel_task_id
from orchestrator.workflow import TaskWorkflow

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
        here = RunsHere()
        spec = review_spec(task_id='42').model_copy(update={'pins': None})
        session = h.agent_dispatch.session(here, cast(AttemptSite, None))
        assert await session.execute(spec, cast(AttemptContext, None)) is here.result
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


@pytest.mark.parametrize('archives', [
    True, pytest.param(False, marks=pytest.mark.defect('review:15642:a85d541aabc5'))])
async def test_a_stored_review_of_a_dead_process_is_published_into_its_worktree(site: _Site, archives: bool) -> None:
    h = site.harness()
    h.config.transcript_archive.enabled = archives
    made = await h.git_ops.create_worktree('42')
    assert isinstance(made, WorktreeInfo)
    artifacts = TaskArtifacts.for_task(made.path, '42')
    artifacts.init('42', 'X', 'Y')
    spec = review_spec(task_id='42', tip_sha=git(made.path, 'rev-parse', 'HEAD'))
    spec = spec.model_copy(update={'identity': spec.identity.model_copy(update={'project_id': site.project_id})})
    left = await review_left_stored(site.ledger, agent_results_dir(site.root), spec, host_binding(site.target()))

    async with CostStore(runs_db(site.root)) as store:
        h.cost_store = store
        await h.agent_recovery.reconcile()
        charged = await store.attempt_is_charged(str(left.ref.request_id))

    assert (await site.ledger.attempt(left.ref)).state is AttemptState.SETTLED
    assert charged
    verdict = artifacts.read_verdict(ROLE)
    assert verdict is not None
    assert verdict['verdict'] == 'PASS'
    session_id = str(left.session_id)
    assert transcript_exists(made.path / '.task' / f'{CONFIG_DIR_PREFIX}42', session_id)
    archive = resolve_archive_root(site.root, h.config.transcript_archive.root)
    assert (durable_archive_path(archive, '42', session_id) is not None) is archives


async def test_every_workflow_gets_this_harness_way_to_the_agent_hosts(site: _Site) -> None:
    h = build_slot_harness(make_orch_config(site.root), task_id='42')
    run = await run_slot_with(h, AsyncMock(side_effect=RuntimeError('that is enough')), task_id='42')
    assert run.workflow_kwargs['agent_dispatch'] is h.agent_dispatch
    assert h.agent_dispatch is not None
    assert h.agent_dispatch.project_root == h.config.project_root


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


@dataclass
class _Floor:
    """A project with two warm lanes, whose orchestrator finds checkouts an earlier one left."""

    root: Path
    clock: WallClock
    site: _Site
    warm: bool
    statuses: dict[str, str] = field(default_factory=dict)
    titles: dict[str, str] = field(default_factory=dict)

    def harness(self) -> Harness:
        config = make_orch_config(self.root, max_concurrent_tasks=2)
        if not self.warm:
            config = config.model_copy(update={'git': config.git.model_copy(update={'warm_lane_pool': False})})
        h = build_harness(config)
        h.agent_recovery_clock = self.clock
        h.event_store = EventStore(self.root.parent / 'runs.db', 'run-1')

        async def statuses(ids: list[str] | None = None) -> tuple[dict[str, str], None]:
            return ({task: status for task, status in self.statuses.items() if ids is None or task in ids}, None)

        async def task(task_id: str) -> dict[str, Any] | None:
            status = self.statuses.get(task_id)
            return None if status is None else {
                'id': task_id, 'status': status, 'title': self.titles.get(task_id, ''), 'metadata': {}}

        async def write(task_id: str, status: str, **_: Any) -> None:
            self.statuses[task_id] = str(status)

        scheduler = MagicMock()
        scheduler.get_statuses = statuses
        scheduler.get_task = task
        scheduler.get_tasks = AsyncMock(return_value=[])
        scheduler.get_status = AsyncMock(side_effect=lambda task_id: self.statuses.get(task_id))
        scheduler.set_task_status = AsyncMock(side_effect=write)
        scheduler.clear_claim_then_set_status = AsyncMock(side_effect=write)
        scheduler.update_task = AsyncMock()
        scheduler.is_actively_held = MagicMock(return_value=False)
        scheduler.is_dispatched = MagicMock(return_value=False)
        scheduler.is_deterministic = MagicMock(return_value=False)
        scheduler.held_task_ids = MagicMock(return_value=frozenset())
        h.scheduler = scheduler
        h._escalation_queue = EscalationQueue(self.root.parent / 'escalations')
        return h

    async def checkout(self, task: str, status: str = 'pending') -> Path:
        """A checkout of *task* as its last workflow left it, with work nobody committed."""
        self.statuses[task] = status
        made = await self.harness_of_the_past.git_ops.create_worktree(task)
        assert isinstance(made, WorktreeInfo)
        (made.path / 'draft.txt').write_text('not committed')
        return made.path

    def __post_init__(self) -> None:
        self.harness_of_the_past = self.harness()


@pytest_asyncio.fixture(params=['cold'])
async def floor(request: pytest.FixtureRequest, site: _Site) -> _Floor:
    seed_default_warm_base(site.root)
    await add_warm_lane_scripts(site.root)
    return _Floor(site.root, site.clock, site, warm=request.param == 'warm')


_WARM = pytest.mark.parametrize('floor', ['warm'], indirect=True)


def _reaped(h: Harness) -> list[str]:
    assert h.event_store is not None
    return [event['task_id'] for event in h.event_store.fetch_events_by_type('worktree_reaped')]


def _plan(path: Path, text: str) -> None:
    (path / '.task').mkdir(exist_ok=True)
    (path / '.task' / 'plan.json').write_text(text)


async def _settle(site: _Site, record: AttemptRecord) -> None:
    """End *record*'s attempt without a worker."""
    ledger = site.ledger
    if (await ledger.attempt(record.ref)).owner is Owner.WORKFLOW:
        await ledger.apply(record.ref, Fenced(reason=FenceReason.CANCELLED, detail='stopped'), by=Owner.RECOVERY)
    await ledger.apply(record.ref, UNREACHABLE, by=Owner.RECOVERY)
    await ledger.apply(record.ref, GIVE_UP, by=Owner.OPERATOR)


class TestTheBootScans:
    """Every case has a neighbour that no attempt holds, which is handled as ever."""

    @pytest.mark.parametrize('plan', [None, '{ half a plan', json.dumps(
        {'task_id': '42', 'title': 'Another task', 'steps': [{'id': 'step-1', 'status': 'done'}]})],
        ids=['no plan', 'corrupt plan', 'plan of another task'])
    async def test_a_fenced_worktree_is_not_cleaned_up(self, floor: _Floor, plan: str | None) -> None:
        fenced, free = await floor.checkout('42'), await floor.checkout('43')
        for task, path in (('42', fenced), ('43', free)):
            floor.titles[task] = 'The task'
            if plan is not None:
                _plan(path, plan.replace('"42"', f'"{task}"'))
        attempt = await floor.site.running('42')
        h = floor.harness()

        await run_startup_steps(h, _STEP, '2c')

        assert (fenced / 'draft.txt').read_text() == 'not committed'
        assert not free.exists()
        await _settle(floor.site, attempt)
        await run_startup_steps(floor.harness(), _STEP, '2c')
        assert not fenced.exists()

    async def test_a_fenced_tasks_session_is_neither_adopted_nor_reaped(self, floor: _Floor) -> None:
        paths = {task: await floor.checkout(task) for task in ('42', '43')}
        for task, path in paths.items():
            (path / '.task').mkdir(exist_ok=True)
            (path / '.task' / 'agent_session.json').write_text(json.dumps(AgentSession(
                session_id=f's-{task}', role='implementer', started_at=NOW.isoformat(), owner_pid=2**31 - 1,
                task_id=task).to_dict()))
        await floor.site.running('42')
        h = floor.harness()

        await run_startup_steps(h, _STEP, '2c')

        assert (paths['42'] / '.task' / 'agent_session.json').exists()
        assert not (paths['43'] / '.task' / 'agent_session.json').exists()
        assert h._recovered_sessions == {}

    @_WARM
    async def test_a_fenced_lane_keeps_its_task_although_that_has_ended(self, floor: _Floor) -> None:
        fenced, free = await floor.checkout('42', 'done'), await floor.checkout('43', 'done')
        await floor.site.running('42')
        h = floor.harness()

        await run_startup_steps(h, _STEP, '2c', 'diff7')
        pool = h.git_ops.warm_lane_pool
        assert pool is not None
        assert pool.assignment_for('42') == fenced
        assert pool.assignment_for('43') is None
        taken = await h.git_ops.create_worktree('44')
        assert isinstance(taken, WorktreeInfo)
        assert taken.path == free
        assert (fenced / 'draft.txt').read_text() == 'not committed'
        assert '42' not in _reaped(h)

    async def test_a_fenced_task_goes_back_to_pending_and_keeps_its_worktree(self, floor: _Floor) -> None:
        fenced, free = await floor.checkout('42', 'in-progress'), await floor.checkout('43', 'in-progress')
        await floor.site.running('42')
        h = floor.harness()

        await run_startup_steps(h, _STEP, '2d')

        assert floor.statuses == {'42': 'pending', '43': 'pending'}
        assert fenced.exists()
        assert not free.exists()

    async def test_a_fenced_blocked_task_is_left_to_recovery(self, floor: _Floor) -> None:
        for task in ('42', '43'):
            path = await floor.checkout(task, 'blocked')
            await floor.harness_of_the_past.git_ops.commit(path, 'work nobody merged')
        await floor.site.running('42')
        h = floor.harness()

        await run_startup_steps(h, _STEP, '2d')

        assert floor.statuses['42'] == 'blocked'
        queue = escalation_queue(h)
        assert queue.get_by_task('42') == []
        assert queue.get_by_task('43') != [] or floor.statuses['43'] != 'blocked'

    async def test_a_fenced_worktree_survives_its_task(self, floor: _Floor) -> None:
        fenced, free = await floor.checkout('42'), await floor.checkout('43')
        attempt = await floor.site.running('42')
        floor.statuses = {'7': 'pending'}
        h = floor.harness()

        await run_startup_steps(h, _STEP, '2e')

        assert fenced.exists()
        assert not free.exists()
        assert '42' not in _reaped(h)
        await _settle(floor.site, attempt)
        await run_startup_steps(floor.harness(), '2e')
        assert not fenced.exists()


@_WARM
class TestTheLaneSweeps:
    async def test_a_fenced_lane_is_reclaimed_by_none_of_them(self, floor: _Floor) -> None:
        h = floor.harness_of_the_past
        await floor.checkout('42', 'done')
        await floor.checkout('43', 'done')
        attempt = await floor.site.running('42')
        pool = h.git_ops.warm_lane_pool
        assert pool is not None

        await run_startup_steps(h, 'diff7')
        await h._reclaim_terminal_lane_records()

        assert (pool.assignment_for('42') is None, pool.assignment_for('43')) == (False, None)
        assert _reaped(h) == ['43']
        await _settle(floor.site, attempt)
        await run_startup_steps(h, 'diff7')
        assert pool.assignment_for('42') is None
        assert _reaped(h) == ['43', '42']

    async def test_a_fenced_lane_is_no_victim_when_the_pool_is_exhausted(self, floor: _Floor) -> None:
        h = floor.harness_of_the_past
        await floor.checkout('42')
        await floor.checkout('43')
        await floor.site.running('42')
        assert await h._warm_lane_reclaim_candidates(['42', '43']) == {'43'}


class TestReloadingTheConfig:
    async def _started_with_a_running_attempt(self, site: _Site) -> tuple[Harness, AttemptRecord]:
        h = await site.started()
        record = await site.running()
        h._slot_workflow_registry()['42'] = cast(TaskWorkflow, SimpleNamespace(claimant_run_id=CLAIMANT))
        return h, record

    async def test_disabling_the_grant_starts_nothing_more(self, site: _Site) -> None:
        h, record = await self._started_with_a_running_attempt(site)
        site.grant(enabled=False)

        report = await h.reload_config()

        assert report['agent_hosts'] == {
            'refusal': None, 'draining': ['box'], 'revoked': [], 'journal_fault': None}
        answer = await h.agent_pool.place(role=ROLE, task_id='7', dirty=False)
        assert isinstance(answer, NotPlaced)
        assert answer.reason is NotPlacedReason.DISABLED
        assert await site.ledger.attempt(record.ref) == record

    async def test_withdrawing_the_trust_fences_what_runs(self, site: _Site) -> None:
        h, record = await self._started_with_a_running_attempt(site)
        site.grant(enabled=False, trust={})

        report = await h.reload_config()

        assert report['agent_hosts']['revoked'] == ['box']
        fence = (await site.ledger.attempt(record.ref)).fence
        assert fence is not None
        assert fence.event.reason is FenceReason.REVOKED

    async def test_an_unusable_roster_keeps_the_last_one_and_the_rest_applies(self, site: _Site) -> None:
        h = await site.started()
        site.roster.path.write_text('hosts: {}\nhosts: {}\n')

        report = await h.reload_config()

        assert str(site.roster.path) in report['agent_hosts']['refusal']
        assert report['reloaded'] is True
        assert h.agent_pool.hosts.hosts.keys() == {'box'}

    async def test_a_config_that_does_not_load_keeps_no_disabled_host_in_force(
        self, site: _Site, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        h = await site.started()
        site.grant(enabled=False)
        monkeypatch.setattr('orchestrator.harness.load_config', MagicMock(side_effect=ValueError('bad yaml')))

        report = await h.reload_config()

        assert (report['reloaded'], report['error']) == (False, 'bad yaml')
        assert report['agent_hosts']['refusal'] is None
        assert not h.agent_pool.hosts.target('box', site.project_id).grant.enabled

    async def test_a_damaged_journal_is_reported_and_stops_nothing(self, site: _Site) -> None:
        h = await site.started()
        site.corrupt()
        report = await h.reload_config()
        assert str(site.journal) in report['agent_hosts']['journal_fault']
        assert report['reloaded'] is True


class TestATrial:
    async def test_runs_on_this_process_own_parts_and_recovery_leaves_it_alone(
        self, site: _Site, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        h = await site.started()
        h.usage_gate, h.cost_store = cast(UsageGate, MagicMock()), cast(CostStore, MagicMock())
        leased: list[AttemptRecord] = []
        running, over = asyncio.Event(), asyncio.Event()

        class Trial:
            def __init__(self, **parts: Any) -> None:
                assert parts['ledger'] is h.agent_ledger
                assert (parts['usage_gate'], parts['cost_store']) == (h.usage_gate, h.cost_store)
                self.claimant = 'trial-1/pid=1'

            async def run(self, host: str, role: str) -> TrialReport:
                if host == 'nobox':
                    raise TrialRefused('no such host')
                leased.append(await site.running('trial-1', claimant=self.claimant))
                running.set()
                await over.wait()
                return TrialReport(
                    host=host, machine_id='m-1', role=role, profile='reviewer', qualified=True, detail='it holds')
        monkeypatch.setattr('orchestrator.harness.ReviewTrial', Trial)

        first = asyncio.create_task(h.run_agent_trial('box', ROLE))
        await running.wait()
        await h.agent_recovery.take_over()
        assert await site.ledger.attempt(leased[0].ref) == leased[0]
        second = await h.run_agent_trial('box', ROLE)
        assert second['code'] == 'refused'
        assert 'box' in second['error']
        over.set()
        assert (await first)['qualified'] is True

        await h.agent_recovery.take_over()
        assert (await site.ledger.attempt(leased[0].ref)).owner is Owner.RECOVERY
        assert await h.run_agent_trial('nobox', ROLE) == {'error': 'no such host', 'code': 'refused'}

    async def test_is_refused_without_accounts(self, site: _Site) -> None:
        h = site.harness()
        h.usage_gate = None
        assert (await h.run_agent_trial('box', ROLE))['code'] == 'refused'


class TestAnOperatorsRequest:
    async def test_is_answered_with_the_report_or_the_refusal(self, site: _Site) -> None:
        left = await site.running()
        site.unreachable()
        h = await site.started()

        report = await h.recover_agent_attempt(left.ref, operator='leo', reason='try it')
        assert (report['task_id'], report['resolved'], report['state']) == ('42', False, 'reconciling')

        stale = left.ref.model_copy(update={'generation': 9})
        refused = await h.recover_agent_attempt(stale, operator='leo', reason='try it')
        assert refused == {'error': refused['error'], 'code': 'stale_generation'}

        order = AbandonOrder(operator='leo', reason='the disk died', loss='one review')
        assert (await h.abandon_agent_attempt(left.ref, order))['code'] == 'unproven'
        proof = Termination(kind=TerminationKind.HOST_ISOLATED, evidence='wiped')
        given_up = await h.abandon_agent_attempt(left.ref, dataclasses.replace(order, termination=proof))
        assert (given_up['resolved'], given_up['state']) == (True, 'abandoned')

        site.corrupt()
        unavailable = await h.recover_agent_attempt(left.ref, operator='leo', reason='try it')
        assert unavailable['code'] == 'journal_unavailable'
        assert str(site.journal) in unavailable['error']
