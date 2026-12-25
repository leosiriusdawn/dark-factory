"""One provider storm across every role, driven through the real harness scheduler.

``run_full_storm`` runs a cast through the ``_api_outage_sim`` substrate while
the provider is down and after it recovers: the real harness scheduler admits
each dispatch (``acquire_next``), the real ``_run_slot`` runs it through the real
workflow, and the real cap-retry executor classifies every agent attempt and
reports it to the harness's provider-health gate. The gate's consumers (the
dispatch throttle, the api_degraded lifecycle, the steward deferral and the
watcher deferral) therefore see the storm as production would.

The provider is one state, DOWN until ``T_UP`` and UP after it. The agent
boundary is ``invoke_agent``, below the executor: each call is attributed to
its task and role by the structured spawn identity ``TaskWorkflow`` passes
(``CLAUDE_SPAWN_TASK_ID`` / ``CLAUDE_SPAWN_ROLE``), and answered from the
member's kind under the provider state.

The cast:
- execute members, whose implementer meets the incident 529 kill while DOWN
  and works while UP;
- a review member, whose branch is already implemented at dispatch, so its
  plan is pre-satisfied and the real review arm runs; every reviewer meets the
  529 kill while DOWN and passes while UP;
- a steward-eligible member, arriving at ``T_ARRIVE`` after the trip, whose
  implementer meets a mid-session 529 on every iteration while DOWN, so its
  iterations-exhausted block is 5xx-attributed and its steward is deferred;
- two watchdog members, whose implementer calls run through the REAL
  ``invoke_agent`` and the real CLI watchdog against a scripted child
  (``_scaled_watchdog_cli``): one, present from t=0, starts its session and
  then goes silent under the 529 on every DOWN dispatch; the other, arriving at
  ``T_ARRIVE``, wedges before startup on its first dispatch whatever the
  provider, and follows the provider after that.

A pending API-attributed L1, seeded before the first tick for a task outside
the cast, stands for an earlier run's cap exhaust, so a watcher rotation is
due throughout. One pass of the real watcher supervisor loop runs at two
checkpoints: the first settle that finds the steward-eligible member deferring
(gate degraded), and the end of the run (gate Closed, nothing in flight). Each
pass stops at the loop's first sleep. The watcher's own invocation reaches the
same provider boundary through ``orchestrator.harness.invoke_agent``.

Only the steward-eligible member and the wedging watchdog member have a
steward factory. Its stewards resolve
the pending L0, and each factory call records whether the gate was degraded.
Every other member has none, so an unexpected block files an L1 the gate's
census catches.

The run advances on a fixed tick. Each tick runs waves: a wave records what is
due, asks ``acquire_next`` for assignments until it returns None, starts each as
a dispatch, and settles once every started dispatch is done or deferring its
steward, as the scheduler's own probe rule reads them. Waves repeat within the
tick until one admits nothing. After the first wave that ends Closed following
the trip, the clock jumps to the latest pending cooldown expiry, so the whole
requeued cast is due together when full dispatch resumes.

Departures from production, beyond the substrate's:
- dispatch is driven by these waves rather than by the harness's slot loop,
  so a wave may admit more tasks than ``max_concurrent_tasks``;
- the api_error forensics store is attached to the policy directly, as
  ``Harness.run`` attaches it, while ``harness.cost_store`` stays None, so no
  invocation rows are written;
- ``harness.usage_gate`` is None, so the executor runs ungated;
- the provider-health gate runs on the real monotonic and wall clocks, not on
  ``SimClock``: advancing the simulated clock past ``api_health.window_secs``
  evicts no sample, so its window never slides inside a run, and its
  ``Open.since`` and api_error rows carry real timestamps.
"""

from __future__ import annotations

import asyncio
import json
import subprocess
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import Enum, StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Any
from unittest.mock import patch

import pytest
from _api_outage_sim import (
    PROVIDER_529_ERROR,
    CliScript,
    OutageTaskStore,
    SimClock,
    brief_every_role,
    build_outage_harness,
    dispatch,
    healthy_implementer_result,
    incident_529_result,
    one_step_plan,
    open_config_dir,
    open_lane,
    package_default_config,
    seed_task_branch,
    stub_lane_setup,
    stub_merge_landing,
    stub_recovery_probes,
    stub_review_passing,
    stub_verify_passing,
)
from _poll_responsive import poll_responsive
from _scaled_watchdog_cli import CliChild, ScaledWatchdogCli, WatchdogRun
from _workflow_helpers import _make_resolving_steward, agent_side_artifacts
from escalation.actionable_l1 import actionable_l1s
from escalation.categories import EscalationCategory
from escalation.models import Escalation, Sentinel
from escalation.queue import EscalationQueue
from shared import escalation_layout
from shared.api_health import Closed
from shared.cost_store import API_ERROR_EVENT_TYPE, CostStore

from orchestrator.agents.invoke import AgentResult
from orchestrator.agents.invoke import invoke_agent as real_invoke_agent
from orchestrator.agents.roles import reviewers_for
from orchestrator.api_health_policy import ApiHealthPolicy
from orchestrator.artifacts import TaskArtifacts
from orchestrator.config import OrchestratorConfig
from orchestrator.mcp.verdict_tools import SCHEMA_VERSION
from orchestrator.requeue_cause import RequeueCause
from orchestrator.run_reports import TaskReport
from orchestrator.scheduler import TaskAssignment
from orchestrator.workflow import TaskWorkflow
from orchestrator.workflow import build_workflow as real_build_workflow

__all__ = [
    'ApiErrorRow',
    'Settle',
    'StewardCall',
    'StormCast',
    'StormDispatch',
    'StormLedger',
    'WatchdogInvocation',
    'Wave',
    'WatcherCall',
    'WatcherPass',
    'run_full_storm',
]

SEED = 3330
TICK_SECS = 60.0
T_ARRIVE = 2 * TICK_SECS
T_UP = 1_200.0
_MAX_TICKS = 120
# expires_at is rounded to the microsecond and the scheduler's deadline is not, so a
# jump lands clear of the latest expiry rather than on it.
_JUMP_MARGIN_SECS = 1.0
# A tick that keeps admitting past this many waves per member is re-admitting someone.
_WAVES_PER_TICK_PER_MEMBER = 4

_EXECUTE_IDS = ('9401', '9402', '9403', '9404')
_REVIEW_ID = '9405'
_STEWARD_ID = '9406'
_WATCHDOG_STARTED_ID = '9407'
_WATCHDOG_WEDGED_ID = '9408'
_SEEDED_L1_TASK_ID = '9399'

_ROWS_FROM = '1970-01-01T00:00:00+00:00'
_ROWS_TO = '9999-12-31T23:59:59+00:00'


@dataclass(frozen=True)
class StormCast:
    execute: tuple[str, ...]
    review: str
    steward: str
    watchdog_a: str
    watchdog_b: str

    @property
    def all_ids(self) -> tuple[str, ...]:
        return (*self.execute, self.review, self.steward, self.watchdog_a, self.watchdog_b)

    @property
    def expected_blocks(self) -> frozenset[str]:
        """The members whose block is part of the scenario; nobody else may be written blocked."""
        return frozenset({self.steward, self.watchdog_b})


@dataclass(frozen=True)
class Wave:
    """One round of ``acquire_next`` calls, as it stood when it started."""

    started_at: float
    started_degraded: bool
    due: tuple[str, ...]
    admitted: tuple[str, ...]
    paused: bool
    api_degraded_pending: tuple[str, ...]


@dataclass(frozen=True)
class Settle:
    """The end of one wave's settling: who was deferring a steward, and the gate then."""

    wave_index: int
    deferring: frozenset[str]
    gate_degraded: bool


@dataclass(frozen=True)
class StewardCall:
    gate_degraded: bool


@dataclass(frozen=True)
class WatcherCall:
    provider_up: bool
    success: bool


@dataclass(frozen=True)
class WatcherPass:
    """One pass of the real watcher supervisor loop, stopped at its first sleep."""

    label: str
    gate_degraded_at_start: bool
    deferring_at_start: frozenset[str]
    actionable_l1_ids: frozenset[str]
    watcher_calls: tuple[WatcherCall, ...]
    sleeps: tuple[float, ...]
    gate_degraded_at_end: bool


@dataclass(frozen=True)
class WatchdogInvocation:
    """One implementer call the real watchdog supervised, and what ``invoke_agent`` returned."""

    run: WatchdogRun
    result: AgentResult


@dataclass(frozen=True)
class StormDispatch:
    """One dispatch's report; ``agent_calls`` counts this dispatch's own calls per role."""

    task_id: str
    provider_up_at_start: bool
    agent_calls: Mapping[str, int]
    watchdog_runs: tuple[WatchdogInvocation, ...]
    report: TaskReport
    transient_requeue_count: int


@dataclass(frozen=True)
class ApiErrorRow:
    """One ``api_error`` account event, decoded from its details."""

    status: int
    task_id: str | None
    role: str
    state_after: str


@dataclass(frozen=True)
class StormLedger:
    config: OrchestratorConfig
    cast: StormCast
    park_stop_wired: bool
    waves: tuple[Wave, ...]
    settles: tuple[Settle, ...]
    dispatches: tuple[StormDispatch, ...]
    watchdog_runs: tuple[WatchdogInvocation, ...]
    steward_calls: Mapping[str, tuple[StewardCall, ...]]
    api_errors: tuple[ApiErrorRow, ...]
    api_degraded: tuple[Escalation, ...]
    escalations: tuple[Escalation, ...]
    escalations_by_task: Mapping[str, tuple[Escalation, ...]]
    status_writes: Mapping[str, tuple[str, ...]]
    final_status: Mapping[str, str]
    paused_at_end: bool
    gate_closed_at_end: bool
    seeded_l1_id: str | None
    seeded_l1_at_start: Escalation | None
    seeded_l1_at_end: Escalation | None
    watcher_passes: tuple[WatcherPass, ...]

    def dispatches_of(self, task_id: str) -> tuple[StormDispatch, ...]:
        return tuple(d for d in self.dispatches if d.task_id == task_id)


async def run_full_storm(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> StormLedger:
    """Requires conftest's ``code_default_config`` fixture."""
    simulation = _Simulation(tmp_path, monkeypatch)
    async with CostStore(tmp_path / 'runs.db') as cost_store:
        simulation.attach_cost_store(cost_store)
        try:
            await simulation.run()
        finally:
            await simulation.cancel_in_flight()
        return await simulation.ledger(cost_store)


class _MemberKind(StrEnum):
    EXECUTE = 'execute'
    REVIEW = 'review'
    STEWARD = 'steward'
    WATCHDOG_STARTED = 'watchdog_started'
    WATCHDOG_WEDGED = 'watchdog_wedged'

    @property
    def runs_the_real_cli(self) -> bool:
        return self in (_MemberKind.WATCHDOG_STARTED, _MemberKind.WATCHDOG_WEDGED)


class _Provider(Enum):
    DOWN = 'down'
    UP = 'up'


@dataclass(frozen=True)
class _Member:
    task_id: str
    kind: _MemberKind
    arrives_at: float = 0.0

    def task(self, status: str, pending_since: datetime) -> dict:
        return {
            'id': self.task_id, 'title': f'task {self.task_id}',
            'description': f'{self.kind} storm cast member', 'status': status,
            'priority': 'medium', 'dependencies': [],
            'metadata': {
                'files': [f'storm/member_{self.task_id}.py'],
                'pending_since': pending_since.isoformat(),
            },
        }


class _StormStore(OutageTaskStore):
    """The task store, answering ``get_tasks`` with every member that has arrived.

    Each landing in pending stamps the task's ``pending_since``, as fused-memory does.
    """

    def __init__(self, members: tuple[_Member, ...], clock: SimClock) -> None:
        super().__init__(tuple(m.task_id for m in members))
        self._members = members
        self._clock = clock
        self._pending_since = {m.task_id: clock.wall() + timedelta(seconds=m.arrives_at) for m in members}

    def visible(self) -> tuple[_Member, ...]:
        return tuple(m for m in self._members if m.arrives_at <= self._clock.now)

    async def call_tool(self, name: str, arguments: dict, timeout: float = 30) -> dict:
        if name == 'set_task_status' and arguments['status'] == 'pending':
            self._pending_since[str(arguments['id'])] = self._clock.wall()
        if name != 'get_tasks':
            return await super().call_tool(name, arguments, timeout)
        wanted = arguments.get('statuses')
        statuses = self.statuses()
        tasks = [
            m.task(statuses[m.task_id], self._pending_since[m.task_id]) for m in self.visible()
            if wanted is None or statuses[m.task_id] in wanted
        ]
        return self._envelope(json.dumps({'tasks': tasks}))


def _pass_verdict(role: str, session_id: str) -> dict:
    return {
        'role': role,
        'schema_version': SCHEMA_VERSION,
        'session_id': session_id,
        'emitted_at': datetime.now(UTC).isoformat(),
        'verdict': {'reviewer': role, 'verdict': 'PASS', 'issues': [], 'summary': f'{role}: PASS'},
    }


def _mid_session_529_result() -> AgentResult:
    """A session that ran some turns and then met the provider's 529: no kill, no timeout."""
    return AgentResult(
        success=False,
        output=f'working on step-1\n{PROVIDER_529_ERROR}',
        timed_out=False,
        turns=4,
        cost_usd=0.05,
        duration_ms=30_000,
        transcript_turns=4,
        api_error_status=529,
    )


def _healthy_review_result() -> AgentResult:
    return AgentResult(
        success=True, output='review complete', timed_out=False, turns=8, cost_usd=0.2,
        duration_ms=60_000, transcript_turns=8,
    )


@dataclass
class _ProviderBoundary:
    """``invoke_agent`` for the cast: each call answered by its member's kind under the provider."""

    members: Mapping[str, _Member]
    reviewers: frozenset[str]
    cli: ScaledWatchdogCli
    provider: _Provider = _Provider.DOWN
    artifacts: dict[str, TaskArtifacts] = field(default_factory=dict)
    dispatch_counts: Counter[str] = field(default_factory=Counter)
    calls: Counter[tuple[str, str]] = field(default_factory=Counter)
    watchdog_runs: list[WatchdogInvocation] = field(default_factory=list)
    watcher_calls: list[WatcherCall] = field(default_factory=list)
    unexpected: list[tuple[str, str]] = field(default_factory=list)

    def calls_by_role(self, task_id: str) -> dict[str, int]:
        return {role: n for (tid, role), n in self.calls.items() if tid == task_id}

    def watchdog_runs_of(self, task_id: str) -> tuple[WatchdogInvocation, ...]:
        return tuple(w for w in self.watchdog_runs if w.run.task_id == task_id)

    async def __call__(self, **kwargs: Any) -> AgentResult:
        spawn_env = kwargs['spawn_env']
        assert isinstance(spawn_env, Mapping), f'invoke_agent got no spawn identity: {spawn_env!r}'
        task_id, role = str(spawn_env['CLAUDE_SPAWN_TASK_ID']), str(spawn_env['CLAUDE_SPAWN_ROLE'])
        member = self.members[task_id]
        self.calls[task_id, role] += 1
        if member.kind is _MemberKind.REVIEW and role in self.reviewers:
            return self._reviewer(role, Path(str(kwargs['cwd'])), str(kwargs['session_id']))
        if member.kind is not _MemberKind.REVIEW and role == 'implementer':
            return await self._implementer(member, kwargs)
        self.unexpected.append((task_id, role))
        raise AssertionError(f'task {task_id}: unexpected {role} invocation for a {member.kind} member')

    async def watcher(self, **kwargs: object) -> AgentResult:
        """The escalation watcher's rotation: healthy while UP; a call while DOWN is recorded too."""
        up = self.provider is _Provider.UP
        result = AgentResult(success=True, output='') if up else incident_529_result()
        self.watcher_calls.append(WatcherCall(provider_up=up, success=result.success))
        return result

    async def _supervised(self, task_id: str, child: CliChild, kwargs: dict[str, Any]) -> AgentResult:
        """The call run by the real ``invoke_agent`` against a scripted child under the real watchdog."""
        before = len(self.cli.runs_of(task_id))
        result = await real_invoke_agent(**kwargs, runner=self.cli.runner(task_id, child))
        runs = self.cli.runs_of(task_id)[before:]
        assert len(runs) == 1, f'task {task_id}: one invoke_agent call made {len(runs)} watchdog runs'
        self.watchdog_runs.append(WatchdogInvocation(run=runs[0], result=result))
        return result

    async def _implementer(self, member: _Member, kwargs: dict[str, Any]) -> AgentResult:
        """The wedging member wedges on its first dispatch whatever the provider; otherwise
        every implementer works while UP and meets its kind's 529 while DOWN."""
        task_id = member.task_id
        if member.kind is _MemberKind.WATCHDOG_WEDGED and self.dispatch_counts[task_id] == 1:
            return await self._supervised(task_id, CliChild.PRE_STARTUP_WEDGE, kwargs)
        if self.provider is _Provider.UP:
            self.artifacts[task_id].update_step_status('step-1', 'done')
            return healthy_implementer_result()
        match member.kind:
            case _MemberKind.EXECUTE | _MemberKind.WATCHDOG_WEDGED:
                return incident_529_result()
            case _MemberKind.STEWARD:
                return _mid_session_529_result()
            case _MemberKind.WATCHDOG_STARTED:
                return await self._supervised(task_id, CliChild.STARTED_THEN_SILENT_529, kwargs)
            case _MemberKind.REVIEW:
                raise AssertionError(f'task {task_id}: a review member has no implementer')

    def _reviewer(self, role: str, cwd: Path, session_id: str) -> AgentResult:
        if self.provider is _Provider.DOWN:
            return incident_529_result()
        agent_side_artifacts(cwd).write_verdict(role, _pass_verdict(role, session_id))
        return _healthy_review_result()


class _RecordingStewardFactory:
    """A member's steward factory: each call records the gate's state, and its stewards
    resolve the member's pending L0s."""

    def __init__(self, queue: EscalationQueue, task_id: str, policy: ApiHealthPolicy) -> None:
        self._steward = _make_resolving_steward(queue, task_id)
        self._policy = policy
        self.calls: list[StewardCall] = []

    def __call__(self, worktree: Path, config_dir: Path) -> object:
        self.calls.append(StewardCall(gate_degraded=self._policy.gate.is_degraded))
        return self._steward(worktree, config_dir)


class _WorkflowFactory:
    """``build_workflow`` for ``_run_slot``: the real workflow, its peripheral phases stubbed.

    Only the review member runs the real review arm; it starts on a branch
    already one commit ahead, with its plan's step done at that commit.
    """

    def __init__(
        self,
        members: Mapping[str, _Member],
        stewards: Mapping[str, _RecordingStewardFactory],
        boundary: _ProviderBoundary,
        dispatch_root: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        self._members = members
        self._stewards = stewards
        self._boundary = boundary
        self._dispatch_root = dispatch_root
        self._monkeypatch = monkeypatch
        self._sequence = 0

    def __call__(self, **kwargs) -> TaskWorkflow:
        assignment: TaskAssignment = kwargs['assignment']
        member = self._members[assignment.task_id]
        self._sequence += 1
        lane = self._dispatch_root / f'{self._sequence:03d}-{member.task_id}' / 'lane'
        plan = one_step_plan(member.task_id)
        if member.kind is _MemberKind.REVIEW:
            seed_task_branch(lane, member.task_id, implemented=True)
            plan['steps'][0] |= {'status': 'done', 'commit': _head(lane)}
        else:
            lane.mkdir(parents=True)
        self._boundary.dispatch_counts[member.task_id] += 1
        wf = real_build_workflow(**{
            **kwargs, 'steward_factory': self._stewards.get(member.task_id),
            'initial_plan': plan, 'initial_plan_origin': 'injected',
        })
        stub_lane_setup(wf, self._monkeypatch, self._setup(wf, lane, member))
        stub_recovery_probes(wf, self._monkeypatch)
        stub_verify_passing(wf, self._monkeypatch)
        if member.kind is not _MemberKind.REVIEW:
            stub_review_passing(wf, self._monkeypatch)
        stub_merge_landing(wf, self._monkeypatch)
        return wf

    def _setup(self, wf: TaskWorkflow, lane: Path, member: _Member):
        async def setup_worktree_and_artifacts(branch_name: str) -> None:
            # The substrate's CliScript is never called: the boundary is below it.
            self._boundary.artifacts[wf.task_id] = open_lane(wf, lane, CliScript({}))
            if member.kind.runs_the_real_cli:
                open_config_dir(wf, lane)

        return setup_worktree_and_artifacts


def _head(checkout: Path) -> str:
    return subprocess.run(
        ['git', 'rev-parse', 'HEAD'], cwd=checkout, check=True, capture_output=True, text=True,
    ).stdout.strip()


class _Simulation:
    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.cast = StormCast(
            execute=_EXECUTE_IDS, review=_REVIEW_ID, steward=_STEWARD_ID,
            watchdog_a=_WATCHDOG_STARTED_ID, watchdog_b=_WATCHDOG_WEDGED_ID,
        )
        self.members = (
            *(_Member(tid, _MemberKind.EXECUTE) for tid in _EXECUTE_IDS),
            _Member(_REVIEW_ID, _MemberKind.REVIEW),
            _Member(_STEWARD_ID, _MemberKind.STEWARD, arrives_at=T_ARRIVE),
            _Member(_WATCHDOG_STARTED_ID, _MemberKind.WATCHDOG_STARTED),
            _Member(_WATCHDOG_WEDGED_ID, _MemberKind.WATCHDOG_WEDGED, arrives_at=T_ARRIVE),
        )
        by_id = {m.task_id: m for m in self.members}
        self.config = package_default_config(tmp_path, reviewer_stagger_secs=0.0)
        self.clock = SimClock()
        self.store = _StormStore(self.members, self.clock)
        self.queue = EscalationQueue(tmp_path / 'escalations')
        self.harness = build_outage_harness(self.config, self.store, self.clock, self.queue, seed=SEED)
        self.harness.usage_gate = None
        monkeypatch.setattr(self.harness.mcp, 'mcp_config_json', lambda **_: {'mcpServers': {}})
        brief_every_role(self.harness, monkeypatch)
        self.policy = self.harness.api_health
        self.policy.attach_general_run_slots(self.config.max_concurrent_tasks)
        self.scheduler = self.harness.scheduler
        reviewers = frozenset(r.name for r in reviewers_for(self.config.review.reviewer_briefing))
        self.boundary = _ProviderBoundary(by_id, reviewers, ScaledWatchdogCli(monkeypatch))
        self.stewards = {
            tid: _RecordingStewardFactory(self.queue, tid, self.policy)
            for tid in (_STEWARD_ID, _WATCHDOG_WEDGED_ID)
        }
        factory = _WorkflowFactory(
            by_id, self.stewards, self.boundary, tmp_path / 'dispatches', monkeypatch,
        )
        monkeypatch.setattr('orchestrator.harness.build_workflow', factory)
        monkeypatch.setattr('orchestrator.workflow.invoke_agent', self.boundary)
        monkeypatch.setattr('orchestrator.harness.invoke_agent', self.boundary.watcher)
        self.seeded_l1_id = self._seed_api_l1()
        self.seeded_l1_at_start = self.queue.get(self.seeded_l1_id)
        self.watcher_passes: list[WatcherPass] = []
        self.waves: list[Wave] = []
        self.settles: list[Settle] = []
        self.dispatches: list[StormDispatch] = []
        self.in_flight: dict[str, asyncio.Task[StormDispatch]] = {}
        self.tripped = False
        self.jumped = False

    def attach_cost_store(self, cost_store: CostStore) -> None:
        self.policy.attach_cost_store(
            cost_store, project_id=self.config.fused_memory.project_id, run_id=self.harness._run_id,
        )

    async def run(self) -> None:
        for tick in range(_MAX_TICKS):
            if tick:
                self.clock.advance_to(self.clock.now + TICK_SECS)
            if self.clock.now >= T_UP:
                self.boundary.provider = _Provider.UP
            if self.clock.now == T_ARRIVE:
                assert self.policy.gate.is_degraded, (
                    f'scenario premise: the storm tripped the gate by T_ARRIVE ({T_ARRIVE}s); '
                    f'state={self.policy.gate.state()!r}'
                )
            await self._waves()
            if self._finished():
                await self._watcher_pass('restored')
                return
        unfinished = sorted(tid for tid, s in self.store.statuses().items() if s != 'done')
        raise AssertionError(
            f'the storm did not finish within {_MAX_TICKS} ticks: {unfinished} unfinished, '
            f'{sorted(self.in_flight)} in flight'
        )

    async def cancel_in_flight(self) -> None:
        """A run that failed part-way leaves no dispatch pending past the test."""
        for task in self.in_flight.values():
            task.cancel()
        await asyncio.gather(*self.in_flight.values(), return_exceptions=True)

    def _finished(self) -> bool:
        return not self.in_flight and all(s == 'done' for s in self.store.statuses().values())

    async def _waves(self) -> None:
        max_waves = _WAVES_PER_TICK_PER_MEMBER * len(self.members)
        recent: list[tuple[str, ...]] = []
        for _ in range(max_waves):
            due = self._due()
            started_at = self.clock.now
            degraded = self.policy.throttles_dispatch()
            paused = self.scheduler.is_paused
            pending_record = tuple(
                esc.id for esc in self.queue.get_by_task(Sentinel.API_DEGRADED, status='pending')
            )
            admitted: list[str] = []
            while (assignment := await self.scheduler.acquire_next()) is not None:
                admitted.append(assignment.task_id)
                self.in_flight[assignment.task_id] = asyncio.create_task(self._dispatch(assignment))
            if due or admitted:
                self.waves.append(Wave(
                    started_at=started_at, started_degraded=degraded,
                    due=due, admitted=tuple(admitted), paused=paused,
                    api_degraded_pending=pending_record,
                ))
            if not admitted:
                return
            recent = [*recent[-2:], tuple(admitted)]
            await self._settle()
            self.tripped = self.tripped or self.policy.gate.is_degraded
            if self.tripped and not self.jumped and not self.policy.gate.is_degraded:
                self.jumped = True
                self.clock.advance_to(
                    max(self.clock.now, self._latest_cooldown_expiry() + _JUMP_MARGIN_SECS),
                )
        raise AssertionError(
            f'the tick at t={self.clock.now}s ran {max_waves} waves without one admitting nothing; '
            f'the last waves admitted {recent}'
        )

    async def _settle(self) -> None:
        await poll_responsive(
            lambda: all(
                task.done() or tid in self.policy.deferring_task_ids()
                for tid, task in self.in_flight.items()
            ),
            label='every started dispatch is done or deferring its steward',
        )
        for tid, task in list(self.in_flight.items()):
            if task.done():
                del self.in_flight[tid]
                self.dispatches.append(task.result())
        self.settles.append(Settle(
            wave_index=len(self.waves) - 1,
            deferring=self.policy.deferring_task_ids(),
            gate_degraded=self.policy.gate.is_degraded,
        ))
        if not self.watcher_passes and self.cast.steward in self.policy.deferring_task_ids():
            await self._watcher_pass('degraded')

    def _seed_api_l1(self) -> str:
        """An earlier run's provider-5xx cap exhaust, still pending: a watcher rotation is due."""
        cap = self.config.transient_requeue_cap
        esc = Escalation(
            id=self.queue.make_id(_SEEDED_L1_TASK_ID),
            task_id=_SEEDED_L1_TASK_ID,
            agent_role='scheduler',
            severity='blocking',
            category=EscalationCategory.RETRY_CAP_EXHAUSTED,
            summary='transient requeue cap spent on provider 5xx in an earlier run',
            level=1,
            retry_cap_trip={
                'requeue_cause': RequeueCause.PROVIDER_SERVER_ERROR.value,
                'cap': cap,
                'requeue_count': cap,
            },
        )
        self.queue.submit(esc)
        return esc.id

    async def _watcher_pass(self, label: str) -> None:
        """One real supervisor-loop pass, stopped at its first sleep.

        Patching the module-level ``asyncio.sleep`` is safe only at a settled
        checkpoint: the only coroutine then in flight is a deferring steward,
        which waits on an event and never sleeps.
        """
        not_deferring = sorted(set(self.in_flight) - self.policy.deferring_task_ids())
        assert not not_deferring, (
            f'watcher pass {label!r}: the global asyncio.sleep patch is safe only while every '
            f'in-flight dispatch defers its steward, but {not_deferring} do not'
        )
        calls_before = len(self.boundary.watcher_calls)
        gate_degraded = self.policy.gate.is_degraded
        deferring = self.policy.deferring_task_ids()
        actionable = frozenset(
            esc.id for esc in actionable_l1s(self.queue.get_pending(), now=self.clock.wall())
        )
        sleeps: list[float] = []

        async def first_sleep_stops_the_loop(duration: float) -> None:
            sleeps.append(duration)
            raise asyncio.CancelledError()

        with (
            patch('orchestrator.harness.asyncio.sleep', first_sleep_stops_the_loop),
            pytest.raises(asyncio.CancelledError),
        ):
            await self.harness._watcher_supervisor_loop(wall_clock=self.clock.wall)
        self.watcher_passes.append(WatcherPass(
            label=label,
            gate_degraded_at_start=gate_degraded,
            deferring_at_start=deferring,
            actionable_l1_ids=actionable,
            watcher_calls=tuple(self.boundary.watcher_calls[calls_before:]),
            sleeps=tuple(sleeps),
            gate_degraded_at_end=self.policy.gate.is_degraded,
        ))

    async def _dispatch(self, assignment: TaskAssignment) -> StormDispatch:
        task_id = assignment.task_id
        provider_up = self.boundary.provider is _Provider.UP
        calls_before = self.boundary.calls_by_role(task_id)
        watchdog_before = len(self.boundary.watchdog_runs_of(task_id))
        report = await dispatch(self.harness, assignment)
        calls_after = self.boundary.calls_by_role(task_id)
        return StormDispatch(
            task_id=task_id,
            provider_up_at_start=provider_up,
            agent_calls=MappingProxyType({
                role: n - calls_before.get(role, 0)
                for role, n in calls_after.items() if n > calls_before.get(role, 0)
            }),
            watchdog_runs=self.boundary.watchdog_runs_of(task_id)[watchdog_before:],
            report=report,
            transient_requeue_count=self.scheduler.transient_requeue_count(task_id),
        )

    def _cooldown_expiries(self) -> dict[str, float]:
        """Each armed cooldown's expiry, in seconds on the simulated clock."""
        wall = self.clock.wall()
        return {
            tid: self.clock.now + (datetime.fromisoformat(cd.expires_at) - wall).total_seconds()
            for tid, cd in self.scheduler.get_state_snapshot().requeue_cooldowns.items()
        }

    def _due(self) -> tuple[str, ...]:
        expiries = self._cooldown_expiries()
        statuses = self.store.statuses()
        return tuple(
            m.task_id for m in self.store.visible()
            if statuses[m.task_id] == 'pending' and expiries.get(m.task_id, 0.0) <= self.clock.now
        )

    def _latest_cooldown_expiry(self) -> float:
        statuses = self.store.statuses()
        pending = [t for tid, t in self._cooldown_expiries().items() if statuses.get(tid) == 'pending']
        return max(pending, default=self.clock.now)

    def _all_escalations(self) -> tuple[Escalation, ...]:
        queue_dir = self.queue.queue_dir
        archive_dir = queue_dir / escalation_layout.ARCHIVE_SUBDIR
        archived = archive_dir.rglob('esc-*.json') if archive_dir.is_dir() else ()
        ids = {path.stem for path in (*queue_dir.glob('esc-*.json'), *archived)}
        records = (self.queue.get(esc_id) for esc_id in sorted(ids))
        return tuple(esc for esc in records if esc is not None)

    async def ledger(self, cost_store: CostStore) -> StormLedger:
        assert not self.boundary.unexpected, f'unexpected agent invocations: {self.boundary.unexpected}'
        rows = await cost_store.account_events_in_window(
            _ROWS_FROM, _ROWS_TO, event_type=API_ERROR_EVENT_TYPE,
        )
        api_errors = tuple(_decode_api_error(row) for row in rows)
        return StormLedger(
            config=self.config,
            cast=self.cast,
            park_stop_wired=self.scheduler.callbacks.on_park_stop_trip is not None,
            waves=tuple(self.waves),
            settles=tuple(self.settles),
            dispatches=tuple(self.dispatches),
            watchdog_runs=tuple(self.boundary.watchdog_runs),
            steward_calls=MappingProxyType({tid: tuple(f.calls) for tid, f in self.stewards.items()}),
            api_errors=api_errors,
            api_degraded=tuple(self.queue.get_by_task(Sentinel.API_DEGRADED)),
            escalations=self._all_escalations(),
            escalations_by_task=MappingProxyType({
                tid: tuple(self.queue.get_by_task(tid)) for tid in self.cast.all_ids
            }),
            status_writes=MappingProxyType(self.store.writes()),
            final_status=MappingProxyType(self.store.statuses()),
            paused_at_end=self.scheduler.is_paused,
            gate_closed_at_end=isinstance(self.policy.gate.state(), Closed),
            seeded_l1_id=self.seeded_l1_id,
            seeded_l1_at_start=self.seeded_l1_at_start,
            seeded_l1_at_end=self.queue.get(self.seeded_l1_id),
            watcher_passes=tuple(self.watcher_passes),
        )


def _decode_api_error(row: Mapping[str, object]) -> ApiErrorRow:
    details = json.loads(str(row['details']))
    return ApiErrorRow(
        status=int(details['status']),
        task_id=details['task_id'],
        role=str(details['role']),
        state_after=str(details['state_after']),
    )
