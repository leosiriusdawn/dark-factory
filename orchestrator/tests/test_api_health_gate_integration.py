"""The provider-health gate integrated end to end through the real harness (task 3327).

PRD plans/server-side-api-error-handling-prd.md C4: every invocation reports to
the harness's ApiHealthGate, and while it is degraded dispatch is throttled to
one probe, a 5xx-blocked task defers its steward, and a watcher rotation over
only the outage's own L1s is deferred; two consecutive OKs close the gate and
restore all three.

The outage files ONE ``api_degraded`` L1 under ``Sentinel.API_DEGRADED`` in
place of a per-task storm, and the gate's close resolves it (task 3328,
boundary row 11, escalation half).

Built on the ``_api_outage_sim`` substrate with ONE change: the agent boundary
moves down from ``invoke_with_cap_retry`` to the dispatched-attempt
``invoke_agent``, so the REAL executor classifies each attempt and reports it.
``harness.usage_gate`` is None, so that executor runs ungated.
"""

from __future__ import annotations

import asyncio
import itertools
from collections.abc import Callable
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from _api_outage_sim import (
    CliScript,
    OutageTaskStore,
    SimClock,
    build_outage_harness,
    cast_assignment,
    dispatch,
    healthy_implementer_result,
    incident_529_result,
    one_step_plan,
    open_lane,
    package_default_config,
    stub_lane_setup,
    stub_merge_landing,
    stub_recovery_probes,
    stub_review_passing,
    stub_verify_passing,
)
from _api_steward_scene import REASON, StewardScene
from _orch_helpers import wait_responsive
from _park_test_helpers import make_task
from _poll_responsive import poll_responsive
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers
from escalation.actionable_l1 import actionable_l1s
from escalation.categories import EscalationCategory
from escalation.models import Escalation, Sentinel
from escalation.queue import EscalationQueue
from shared.api_health import Closed, Open, Probing
from shared.invocation_outcome import OK, ServerError

from orchestrator.agents.invoke import AgentResult
from orchestrator.artifacts import TaskArtifacts
from orchestrator.config import OrchestratorConfig
from orchestrator.harness import Harness
from orchestrator.requeue_cause import RequeueCause
from orchestrator.scheduler import Scheduler, SchedulerCallbacks, TaskAssignment
from orchestrator.steward import TaskSteward
from orchestrator.workflow import TaskWorkflow, WorkflowOutcome
from orchestrator.workflow import build_workflow as real_build_workflow

pytestmark = pytest.mark.medium

_STORM_IDS = ('3301', '3302', '3303')
_HEALTHY_IDS = ('3311', '3312')
_STORM_ROUNDS = 3
_ROUND_GAP_SECS = 1_000.0
_SEED = 3327


class _AgentBoundary:
    """``invoke_agent`` for the cast: each dispatched attempt is answered by its lane's task.

    Below ``invoke_with_cap_retry``, so the real executor classifies and
    reports every attempt.  A successful session marks the plan step done, as
    the implementer does through plan-tools.
    """

    def __init__(self, results: dict[str, Callable[[], AgentResult]]) -> None:
        self._results = results
        self._lanes: dict[Path, tuple[str, TaskArtifacts]] = {}

    def register(self, lane: Path, task_id: str, artifacts: TaskArtifacts) -> None:
        self._lanes[lane] = (task_id, artifacts)

    async def __call__(self, **kwargs: object) -> AgentResult:
        task_id, artifacts = self._lanes[Path(str(kwargs['cwd']))]
        result = self._results[task_id]()
        if result.success:
            artifacts.update_step_status('step-1', 'done')
        return result


class _WorkflowFactory:
    """``build_workflow`` for ``_run_slot``: the real workflow, its peripheral phases stubbed.

    Keeps the harness's own steward factory for each task, and builds the
    workflow without it so a requeue never waits on a steward.
    """

    def __init__(self, root: Path, agent: _AgentBoundary, monkeypatch: pytest.MonkeyPatch) -> None:
        self._root = root
        self._agent = agent
        self._monkeypatch = monkeypatch
        self._sequence = itertools.count(1)
        self.steward_factories: dict[str, Callable[..., TaskSteward]] = {}
        self.lanes: dict[str, Path] = {}

    def __call__(self, **kwargs) -> TaskWorkflow:
        assignment: TaskAssignment = kwargs['assignment']
        task_id = assignment.task_id
        if kwargs.get('steward_factory') is not None:
            self.steward_factories[task_id] = kwargs['steward_factory']
        wf = real_build_workflow(**{
            **kwargs, 'steward_factory': None,
            'initial_plan': one_step_plan(assignment), 'initial_plan_origin': 'injected',
        })
        lane = self._root / f'{next(self._sequence):03d}-{task_id}' / 'lane'

        async def setup_worktree_and_artifacts(branch_name: str) -> None:
            lane.mkdir(parents=True)
            # The substrate's CliScript is never called here: this boundary is below it.
            artifacts = open_lane(wf, lane, CliScript({}))
            self._agent.register(lane, task_id, artifacts)
            self.lanes[task_id] = lane

        stub_lane_setup(wf, self._monkeypatch, setup_worktree_and_artifacts)
        stub_recovery_probes(wf, self._monkeypatch)
        stub_verify_passing(wf, self._monkeypatch)
        stub_review_passing(wf, self._monkeypatch)
        stub_merge_landing(wf, self._monkeypatch)
        return wf


def _api_l1(queue: EscalationQueue) -> str:
    esc = Escalation(
        id=queue.make_id('3399'),
        task_id='3399',
        agent_role='scheduler',
        severity='blocking',
        category='retry_cap_exhausted',
        summary='transient requeue cap spent on provider 5xx',
        level=1,
        retry_cap_trip={
            'requeue_cause': RequeueCause.PROVIDER_SERVER_ERROR.value, 'cap': 10, 'requeue_count': 10,
        },
    )
    queue.submit(esc)
    return esc.id


def _api_degraded(queue: EscalationQueue, *, status: str | None = None) -> list[Escalation]:
    """The harness lifecycle's records under the api_degraded sentinel, *status* filtering when given."""
    return queue.get_by_task(Sentinel.API_DEGRADED, status=status)


def _the_one_open_api_degraded_l1(queue: EscalationQueue) -> str:
    [record] = _api_degraded(queue, status='pending')
    assert (record.category, record.level) == (EscalationCategory.API_DEGRADED, 1)
    return record.id


def _throttled_scheduler(schedulers: Schedulers, harness: Harness) -> Scheduler:
    """A started Scheduler carrying only the harness bundle's two throttle callbacks, over six disjoint tasks."""
    bundle = harness.scheduler.callbacks
    scheduler = schedulers.own(Scheduler(
        OrchestratorConfig(),
        callbacks=SchedulerCallbacks(
            api_dispatch_throttle=bundle.api_dispatch_throttle,
            api_deferring_tasks=bundle.api_deferring_tasks,
        ),
    ))
    scheduler.finish_startup()
    scheduler.get_tasks = AsyncMock(
        side_effect=lambda *_a, **_k: [
            make_task(str(tid), 'medium', [f'pkg/mod_{tid}.py']) for tid in range(1, 7)
        ]
    )
    return scheduler


async def _acquire_id(scheduler: Scheduler) -> str | None:
    assignment = await scheduler.acquire_next()
    return None if assignment is None else assignment.task_id


@pytest.mark.asyncio
@pytest.mark.usefixtures('code_default_config')
async def test_a_storm_trips_the_harness_gate_and_two_oks_restore_every_consumer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, schedulers: Schedulers,
) -> None:
    clock = SimClock()
    config = package_default_config(tmp_path)
    queue = EscalationQueue(tmp_path / 'escalations')
    harness = build_outage_harness(
        config, OutageTaskStore(_STORM_IDS + _HEALTHY_IDS), clock, queue, seed=_SEED,
    )
    schedulers.own(harness.scheduler)
    harness.usage_gate = None
    agent = _AgentBoundary({
        **dict.fromkeys(_STORM_IDS, incident_529_result),
        **dict.fromkeys(_HEALTHY_IDS, healthy_implementer_result),
    })
    factory = _WorkflowFactory(tmp_path / 'dispatches', agent, monkeypatch)
    monkeypatch.setattr('orchestrator.harness.build_workflow', factory)
    monkeypatch.setattr('orchestrator.workflow.invoke_agent', agent)
    monkeypatch.setattr('orchestrator.steward.invoke_agent', AsyncMock(
        return_value=healthy_implementer_result(),
    ))
    policy = harness.api_health
    policy.attach_general_run_slots(config.max_concurrent_tasks)  # as Harness.run attaches its pool
    gate = policy.gate

    # (1) The harness built its gate from config.api_health.
    thresholds = config.api_health
    assert (gate.window_secs, gate.min_failures, gate.min_distinct_tasks) == (
        thresholds.window_secs, thresholds.min_failures, thresholds.min_distinct_tasks,
    )
    assert gate.failure_rate_threshold == thresholds.failure_rate_threshold
    assert _STORM_ROUNDS * len(_STORM_IDS) >= thresholds.min_failures, 'premise: storm size'
    assert len(_STORM_IDS) >= thresholds.min_distinct_tasks, 'premise: storm breadth'

    # (2) STORM: incident 529s through _run_slot -> TaskWorkflow._invoke -> the
    # real executor trip the harness's gate.
    # Once tripped, every further storm report leaves the one api_degraded L1.
    api_degraded_id: str | None = None
    for round_no in range(_STORM_ROUNDS):
        clock.advance_to(round_no * _ROUND_GAP_SECS)
        for task_id in _STORM_IDS:
            report = await dispatch(harness, cast_assignment(task_id, description='storm member'))
            assert report.outcome == WorkflowOutcome.REQUEUED, (task_id, report.outcome)
            if gate.is_degraded:
                open_id = _the_one_open_api_degraded_l1(queue)
                assert api_degraded_id in (None, open_id), 'one record for the whole outage'
                api_degraded_id = open_id
    assert isinstance(gate.state(), Open), f'the storm must trip the gate; state={gate.state()!r}'
    assert policy.throttles_dispatch() is True
    assert api_degraded_id is not None, 'the tripped storm must file the api_degraded L1'
    assert api_degraded_id == _the_one_open_api_degraded_l1(queue)

    # (3) THROTTLE: the harness bundle's throttle admits one probe at a time.
    throttled = _throttled_scheduler(schedulers, harness)
    probe = await _acquire_id(throttled)
    assert probe is not None
    assert await _acquire_id(throttled) is None, 'one probe in flight'
    throttled.release(probe, requeued=True)
    second_probe = await _acquire_id(throttled)
    assert second_probe is not None, 'the probe ended, so the next is admitted'
    assert await _acquire_id(throttled) is None

    # (4) STEWARD: a 5xx block's steward waits while the harness gate is degraded.
    scene = StewardScene(tmp_path / 'steward-scene')
    workflow = await scene.workflow(api_health=policy)
    mark = asyncio.create_task(workflow._mark_blocked(REASON, api_error_status=529))
    try:
        await poll_responsive(scene.pending_l0s, label='the 5xx block files its L0')
        for _ in range(20):
            await asyncio.sleep(0)
        assert scene.steward_cls.instances == [], 'the steward must wait for the gate'

        # (5) WATCHER: only the outage's own L1s are actionable, so the rotation waits.
        api_l1 = _api_l1(queue)
        actionable = [esc.id for esc in actionable_l1s(queue.get_pending(), now=clock.wall())]
        assert sorted(actionable) == sorted([api_l1, api_degraded_id]), (
            'premise: the storm filed no actionable L1 but its own api_degraded record'
        )
        assert harness._watcher_rotation_deferred_by_api_outage(harness._watcher_actionable_l1s()) is True

        # (6) STEWARD INVOCATIONS REPORT: a steward the harness's factory
        # builds reports to the same gate; its OK is the first probe success.
        storm_task = _STORM_IDS[0]
        steward = factory.steward_factories[storm_task](factory.lanes[storm_task])
        escalation = queue.get(api_l1)
        assert escalation is not None
        await steward._invoke_with_session(
            'handle the escalation', factory.lanes[storm_task], {}, 1.0, escalation,
        )
        assert isinstance(gate.state(), Probing), (
            f'a steward OK is a probe success on the harness gate; state={gate.state()!r}'
        )
        assert scene.steward_cls.instances == [], 'Probing is still degraded'
        assert not mark.done()

        # (7) RESTORE: healthy dispatches close the gate and every consumer resumes.
        for task_id in _HEALTHY_IDS:
            report = await dispatch(harness, cast_assignment(task_id, description='healthy probe'))
            assert report.outcome == WorkflowOutcome.DONE, (task_id, report.outcome)
        assert isinstance(gate.state(), Closed), f'two consecutive OKs close it; state={gate.state()!r}'
        assert policy.throttles_dispatch() is False
        assert _api_degraded(queue, status='pending') == [], 'the gate close resolves the record'

        outcome = await wait_responsive(mark, label='the deferred steward starts once the gate closes')
    finally:
        if not mark.done():
            mark.cancel()
    assert len(scene.steward_cls.instances) == 1, 'the deferred steward started once the gate closed'
    [resolved] = _api_degraded(queue)
    assert (resolved.id, resolved.status, resolved.resolution_class) == (
        api_degraded_id, 'resolved', 'benign',
    )
    assert outcome == WorkflowOutcome.REQUEUED

    handed_out = [await _acquire_id(throttled) for _ in range(3)]
    assert None not in handed_out, f'unthrottled again: {handed_out}'
    assert len(set(handed_out) | {second_probe}) == 4

    assert harness._watcher_rotation_deferred_by_api_outage(harness._watcher_actionable_l1s()) is False


@pytest.mark.asyncio
@pytest.mark.usefixtures('code_default_config')
@pytest.mark.defect('review:3327:b37395cf787b')
async def test_a_probe_that_defers_its_steward_frees_the_probe_slot(
    tmp_path: Path, schedulers: Schedulers,
) -> None:
    """A probe waiting in a steward deferral produces no evidence, so it stops being the probe."""
    config = package_default_config(tmp_path)
    harness = build_outage_harness(
        config, OutageTaskStore(_STORM_IDS), SimClock(), EscalationQueue(tmp_path / 'escalations'),
        seed=_SEED,
    )
    schedulers.own(harness.scheduler)
    policy = harness.api_health
    policy.attach_general_run_slots(config.max_concurrent_tasks)  # as Harness.run attaches its pool
    thresholds = config.api_health
    for i in range(max(thresholds.min_failures, thresholds.min_distinct_tasks)):
        await policy.report(
            ServerError(status=529), task_id=f'storm-{i % thresholds.min_distinct_tasks}',
            account='max-a', role='implementer',
        )
    assert isinstance(policy.gate.state(), Open), f'premise: the storm trips; state={policy.gate.state()!r}'

    throttled = _throttled_scheduler(schedulers, harness)
    probe = await _acquire_id(throttled)
    assert probe is not None
    assert await _acquire_id(throttled) is None, 'one probe in flight'

    scene = StewardScene(tmp_path / 'probe-steward-scene', task_id=probe)
    workflow = await scene.workflow(api_health=policy)
    mark = asyncio.create_task(workflow._mark_blocked(REASON, api_error_status=529))
    try:
        await poll_responsive(
            lambda: mark.done() or (bool(scene.pending_l0s()) and probe in policy.deferring_task_ids()),
            label='the probe files its L0 and defers its steward',
        )
        assert not mark.done(), f'the block must wait for the gate: {mark.result()!r}'
        assert scene.steward_cls.instances == [], 'the steward must wait for the gate'
        assert policy.throttles_dispatch() is True

        replacement = await _acquire_id(throttled)
        assert replacement is not None, 'a deferring probe must not hold the probe slot'
        assert replacement != probe
        assert await _acquire_id(throttled) is None, 'one evidence-producing probe at a time'

        for _ in range(2):
            await policy.report(OK(), task_id=replacement, account='max-a', role='implementer')
        assert isinstance(policy.gate.state(), Closed), f'two OKs close it; state={policy.gate.state()!r}'
        outcome = await wait_responsive(mark, label='the deferred steward starts once the gate closes')
    finally:
        if not mark.done():
            mark.cancel()
    assert len(scene.steward_cls.instances) == 1
    assert outcome == WorkflowOutcome.REQUEUED
    assert probe not in policy.deferring_task_ids()
