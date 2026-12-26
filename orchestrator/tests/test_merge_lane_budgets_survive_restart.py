"""The merge lane's budgets, recent-verify window and operator halt survive a restart (task 11061).

PRD ``plans/merge-pool-batches-prd.md`` ruling L12, row κ of section 8: what
the lane has spent or been told must not be refunded or forgotten because the
process that held it died.  Each restart here is a fresh load of the lane's
``orchestrator/src/orchestrator/merge_lane/durable_state.py::LaneDurableState``
from the same directory: at the registry and intake seams directly, and
through successive ``RestartScene`` lanes over one repository.
"""
from __future__ import annotations

import asyncio
import enum
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _git_fixtures import README_SEED, seed_repo
from _merge_intake_fixtures import INTAKE_GIT, RecordingLifecycle
from _merge_lane_fakes import (
    FakeVerifier,
    LaneRun,
    ProcessEnd,
    RestartScene,
    branch_merge_request,
    fails,
    hangs_until,
    killed,
    lane_entry,
    lane_scene_config,
    lane_state,
    running_lane,
    stopped,
    times_out,
)
from _merge_worker_drive import make_merge_request

from orchestrator.event_store import EventStore
from orchestrator.git_ops import AdvanceOutcome, GitOps
from orchestrator.harness import Harness
from orchestrator.merge_lane import MergeLane
from orchestrator.merge_lane.cas_loop import cas_exhausted_reason
from orchestrator.merge_lane.durable_state import BudgetKind, LaneDurableState
from orchestrator.merge_lane.halt import OPERATOR_TOOL_HOLDER, HaltState, OperatorHalt
from orchestrator.merge_lane.intake import MERGE_LANES, enqueue_merge_request
from orchestrator.merge_lane.intake_buffers import MergeIntake
from orchestrator.merge_lane.types import MergeBounceRegistry, MergeOutcome, MergeRequest
from orchestrator.merge_lane.worker import ABANDONED_REASON_PREFIX
from orchestrator.merge_pool_config import MergePoolConfig
from orchestrator.narrow_gate_config import (
    NarrowCommandSet,
    NarrowGlobalCommands,
    NarrowMergeGateConfig,
)

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

BRANCH = 'task/591'

PROCESS_ENDS = [pytest.param(killed, id='killed'), pytest.param(stopped, id='stopped')]


def _scene(tmp_path: Path, git_ops: GitOps | None = None, **config: Any) -> RestartScene:
    """A scene over a fresh repo, or over *git_ops*'s; *config* adds scene config fields."""
    ops = GitOps(INTAKE_GIT, seed_repo(tmp_path / 'repo', README_SEED)) if git_ops is None else git_ops
    return RestartScene(
        git_ops=ops,
        config=lane_scene_config(
            ops.project_root, INTAKE_GIT, merge_verify_min_free_disk_bytes=0, **config,
        ),
        events_db=tmp_path / 'events.db',
        journal=tmp_path / 'merge_queue.json',
    )


class Advance(enum.Enum):
    """What one scripted ``advance_main`` call does."""

    LOSE = 'lose'
    """Lose the CAS."""

    HOLD = 'hold'
    """Hold until the process dies."""

    REAL = 'real'
    """Advance main for real."""


class ScriptedAdvanceGitOps(GitOps):
    """The real GitOps whose ``advance_main`` follows a script set per process.

    ``next_process`` sets the steps the coming process's calls take in order,
    then *then* for every later call, and restarts the call count.  ``held``
    is set when a call starts holding.
    """

    def __init__(self, project_root: Path) -> None:
        super().__init__(INTAKE_GIT, project_root)
        self.next_process(then=Advance.LOSE)

    def next_process(self, *steps: Advance, then: Advance) -> None:
        self._steps = list(steps)
        self._then = then
        self.calls = 0
        self.held = asyncio.Event()

    async def advance_main(
        self,
        merge_sha: str,
        merge_worktree: Path | None = None,
        branch: str | None = None,
        max_attempts: int = 3,
        expected_main: str | None = None,
        reverify_on_rebase: bool = False,
    ) -> AdvanceOutcome:
        self.calls += 1
        step = self._steps.pop(0) if self._steps else self._then
        if step is Advance.HOLD:
            self.held.set()
            await asyncio.Event().wait()
        if step is Advance.REAL:
            return await super().advance_main(
                merge_sha, merge_worktree, branch, max_attempts, expected_main, reverify_on_rebase,
            )
        return AdvanceOutcome('cas_failed')


async def _first_process_resolves(
    scene: RestartScene, request: MergeRequest, end: ProcessEnd, **lane: Any,
) -> MergeOutcome:
    """Run a first lane until it resolves *request*, then *end* it; return the outcome."""
    queue: asyncio.Queue[Any] = asyncio.Queue()
    first = scene.lane(queue, run_id='first', **lane)
    run = asyncio.create_task(first.run())
    queue.put_nowait(request)
    try:
        return await LaneRun(run).outcome(request)
    finally:
        await end(first, run)


async def _spend_one_retry_then_kill(
    scene: RestartScene, git_ops: ScriptedAdvanceGitOps, request: MergeRequest,
) -> None:
    """Run a first lane whose landing of *request* loses one CAS and holds on the next, then kill it."""
    git_ops.next_process(Advance.LOSE, then=Advance.HOLD)
    queue: asyncio.Queue[Any] = asyncio.Queue()
    first = scene.lane(queue, run_id='first')
    first.MAX_CAS_RETRIES = 2
    run = asyncio.create_task(first.run())
    queue.put_nowait(request)
    try:
        await LaneRun(run).reaches(
            git_ops.held, label='the second advance held', unresolved=[request],
        )
    finally:
        await killed(first, run)
    assert git_ops.calls == 2


def _bounces(directory: Path) -> MergeBounceRegistry:
    return MergeBounceRegistry(LaneDurableState(directory).counters(BudgetKind.CONFLICT_BOUNCE))


def _intake(tmp_path: Path, bounce_registry: MergeBounceRegistry) -> MergeIntake:
    git_ops = GitOps(INTAKE_GIT, tmp_path)
    lifecycle = RecordingLifecycle()
    return MergeIntake(
        queue=asyncio.Queue(),
        lanes=MERGE_LANES,
        lifecycle=lifecycle.port(),
        halt=HaltState(MERGE_LANES, on_resume=lambda: None),
        admission_halted=lambda: False,
        merge_store=None,
        event_store=EventStore(db_path=tmp_path / 'intake.db', run_id='bounces'),
        escalation_queue=None,
        git_ops=lambda: git_ops,
        frozen_requests=lambda: (),
        frozen_prefix_tip=lambda sha: sha,
        retire_item=lifecycle.retire,
        assert_merger_owns=lambda structure: None,
        is_chain_reserved=lambda request_id: False,
        is_in_scan=lambda request_id: False,
        bounce_registry=bounce_registry,
    )


class TestConflictBouncesSurviveARestart:
    async def test_a_restarted_registry_counts_on_from_the_kept_bounces(
        self, tmp_path: Path,
    ) -> None:
        first = _bounces(tmp_path)
        first.record_bounce(BRANCH)
        first.record_bounce(BRANCH)

        restarted = _bounces(tmp_path)

        assert restarted.count(BRANCH) == 2
        assert restarted.record_bounce(BRANCH) == 3

    async def test_clearing_a_branch_is_durable(self, tmp_path: Path) -> None:
        first = _bounces(tmp_path)
        first.record_bounce(BRANCH)
        first.clear(BRANCH)

        assert _bounces(tmp_path).count(BRANCH) == 0

    async def test_the_intake_exposes_the_registry_it_was_given(self, tmp_path: Path) -> None:
        registry = _bounces(tmp_path / 'guards')

        intake = _intake(tmp_path, registry)

        assert intake.bounce_registry is registry

    async def test_a_registry_without_a_mapping_counts_in_memory(self) -> None:
        registry = MergeBounceRegistry()

        assert registry.record_bounce(BRANCH) == 1
        assert MergeBounceRegistry().count(BRANCH) == 0


class TestRetryBudgetsSurviveARestart:
    @pytest.mark.parametrize('end', PROCESS_ENDS)
    async def test_a_tasks_verify_timeouts_carry_into_the_next_process(
        self, tmp_path: Path, end: ProcessEnd,
    ) -> None:
        scene = _scene(tmp_path)
        timed_out = await branch_merge_request(scene.git_ops, scene.config, 'slow', filename='slow.txt')
        outcome = await _first_process_resolves(
            scene, timed_out, end, verifier=FakeVerifier(times_out()),
        )
        assert outcome.status == 'blocked'
        assert not outcome.reason.startswith(ABANDONED_REASON_PREFIX)

        verifier = FakeVerifier()
        lane, queue, recovered = await scene.restarted(run_id='second', verifier=verifier)
        lane.MAX_POST_MERGE_VERIFY_TIMEOUTS = 1
        resubmitted = make_merge_request(
            'slow', timed_out.branch.full_name, timed_out.worktree, scene.config,
        )
        control = await branch_merge_request(scene.git_ops, scene.config, 'quick', filename='quick.txt')
        async with running_lane(lane) as run:
            queue.put_nowait(resubmitted)
            queue.put_nowait(control)
            abandoned = await run.outcome(resubmitted)
            landed = await run.outcome(control)

        assert recovered == []
        assert abandoned.status == 'blocked'
        assert abandoned.reason.startswith(ABANDONED_REASON_PREFIX)
        assert landed.status == 'done'
        assert verifier.verified == ['quick']

    async def test_a_landing_keeps_the_cas_retries_it_spent_before_a_kill(
        self, tmp_path: Path,
    ) -> None:
        git_ops = ScriptedAdvanceGitOps(seed_repo(tmp_path / 'repo', README_SEED))
        scene = _scene(tmp_path, git_ops)
        request = await branch_merge_request(git_ops, scene.config, 'race', filename='race.txt')
        await _spend_one_retry_then_kill(scene, git_ops, request)

        git_ops.next_process(then=Advance.LOSE)
        lane, _, recovered = await scene.restarted(run_id='second')
        lane.MAX_CAS_RETRIES = 2
        assert [r.request_id for r in recovered] == [request.request_id]
        async with running_lane(lane) as second:
            outcome = await second.outcome(recovered[0])

        assert git_ops.calls == 2
        assert outcome.status == 'blocked'
        assert outcome.reason == cas_exhausted_reason('race', 2)

    @pytest.mark.defect('review:11061:54a07712f26e')
    async def test_a_requeue_gives_a_landing_its_full_budget_again(
        self, tmp_path: Path,
    ) -> None:
        git_ops = ScriptedAdvanceGitOps(seed_repo(tmp_path / 'repo', README_SEED))
        scene = _scene(tmp_path, git_ops)
        request = await branch_merge_request(git_ops, scene.config, 'race', filename='race.txt')
        await _spend_one_retry_then_kill(scene, git_ops, request)

        git_ops.next_process(Advance.LOSE, Advance.LOSE, then=Advance.REAL)
        release, entered = asyncio.Event(), asyncio.Event()
        verifier = FakeVerifier(sequence=[hangs_until(release, entered=entered)])
        lane, _, recovered = await scene.restarted(run_id='second', verifier=verifier)
        lane.MAX_CAS_RETRIES = 2
        assert [r.request_id for r in recovered] == [request.request_id]
        rid = recovered[0].request_id
        async with running_lane(lane) as run:
            await run.reaches(
                entered, label='the recovered request verifies', unresolved=[recovered[0]],
            )
            lane.operator_halt('requeue the recovered landing', holder=OPERATOR_TOOL_HOLDER)
            await run.until(
                lambda: lane_state(lane, rid) == 'queued',
                label='the halt requeued it', unresolved=[recovered[0]],
            )
            lane.unhalt_wip('operator lifted')
            outcome = await run.outcome(recovered[0])

        assert outcome.status == 'done', outcome
        assert git_ops.calls == 3
        assert verifier.verified == ['race', 'race']


DOCS_LANE = NarrowMergeGateConfig(
    enabled=True, docs_paths=['*.md'],
    global_commands=NarrowGlobalCommands(docs=NarrowCommandSet(test_command='true')),
)
"""The narrow gate on, with a docs command set, so a ``*.md``-only request lands inline on the docs gate."""


class TestDocsLandingRetriesSurviveARestart:
    """The docs lane's inline landing (``docs_landing.py``) spends the same per-request landing budget."""

    async def test_a_docs_landing_keeps_the_retries_it_spent_before_a_kill(
        self, tmp_path: Path,
    ) -> None:
        git_ops = ScriptedAdvanceGitOps(seed_repo(tmp_path / 'repo', README_SEED))
        scene = _scene(tmp_path, git_ops, narrow_merge_gate=DOCS_LANE)
        request = await branch_merge_request(git_ops, scene.config, 'readme', filename='README.md')

        git_ops.next_process(Advance.LOSE, then=Advance.HOLD)
        queue: asyncio.Queue[Any] = asyncio.Queue()
        first = scene.lane(queue, run_id='first')
        first.MAX_CAS_RETRIES = 2
        run = asyncio.create_task(first.run())
        await enqueue_merge_request(queue, request, None)
        try:
            await LaneRun(run).reaches(
                git_ops.held, label='the second docs advance held', unresolved=[request],
            )
        finally:
            await killed(first, run)
        first_calls = git_ops.calls

        git_ops.next_process(then=Advance.LOSE)
        second, _, recovered = await scene.restarted(run_id='second')
        second.MAX_CAS_RETRIES = 2
        async with running_lane(second) as run_two:
            exhausted = await run_two.outcome(recovered[0])
        second_calls = git_ops.calls

        git_ops.next_process(Advance.LOSE, then=Advance.REAL)
        third, third_queue, left_over = await scene.restarted(run_id='third')
        third.MAX_CAS_RETRIES = 2
        control = await branch_merge_request(git_ops, scene.config, 'control', filename='control.md')
        async with running_lane(third) as run_three:
            await enqueue_merge_request(third_queue, control, None)
            landed = await run_three.outcome(control)
        kept = LaneDurableState.for_project(git_ops.project_root).counters(BudgetKind.LANDING_RETRY)

        assert request.lane == 'docs'
        assert first_calls == 2
        assert [(r.request_id, r.lane) for r in recovered] == [(request.request_id, 'docs')]
        assert second_calls == 2
        assert exhausted.status == 'blocked'
        assert 'did not settle after 2 retries' in (exhausted.reason or '')
        assert left_over == []
        assert control.lane == 'docs'
        assert landed.status == 'done'
        assert git_ops.calls == 2
        assert dict(kept) == {}


T0 = datetime(2026, 12, 26, 9, 0, tzinfo=UTC)


def _durable_at(scene: RestartScene, instant: datetime) -> LaneDurableState:
    return LaneDurableState.for_project(scene.git_ops.project_root, now=lambda: instant)


def _recent_verify(lane: MergeLane) -> dict[str, Any]:
    return lane.snapshot()['speculation']['recent_verify']


class TestRecentVerifyWindowSurvivesARestart:
    async def test_the_window_comes_back_unless_it_is_stale(self, tmp_path: Path) -> None:
        scene = _scene(tmp_path)
        green = await branch_merge_request(scene.git_ops, scene.config, 'green', filename='green.txt')
        red = await branch_merge_request(scene.git_ops, scene.config, 'red', filename='red.txt')
        verifier = FakeVerifier(scripts={'red': fails(category='test_failure', summary='red is red')})
        queue: asyncio.Queue[Any] = asyncio.Queue()
        first = scene.lane(
            queue, run_id='first', verifier=verifier, durable_state=_durable_at(scene, T0),
        )
        async with running_lane(first) as run:
            queue.put_nowait(green)
            assert (await run.outcome(green)).status == 'done'
            queue.put_nowait(red)
            assert (await run.outcome(red)).status == 'blocked'
            before = _recent_verify(first)

        second, _, _ = await scene.restarted(
            run_id='second', durable_state=_durable_at(scene, T0 + timedelta(hours=1)),
        )
        third, _, _ = await scene.restarted(
            run_id='third', durable_state=_durable_at(scene, T0 + timedelta(hours=9)),
        )

        assert (before['outcomes'], before['fail_rate']) == ([True, False], 0.5)
        assert (_recent_verify(second)['outcomes'], _recent_verify(second)['fail_rate']) == (
            [True, False], 0.5,
        )
        assert (_recent_verify(third)['outcomes'], _recent_verify(third)['fail_rate']) == ([], None)


def _waits_in_its_buffer(lane: MergeLane, queue: asyncio.Queue[Any], request: MergeRequest) -> bool:
    return queue.empty() and lane_state(lane, request.request_id) == 'queued'


class TestOperatorHaltSurvivesARestart:
    @pytest.mark.parametrize('end', PROCESS_ENDS)
    async def test_the_halt_holds_until_it_is_lifted(self, tmp_path: Path, end: ProcessEnd) -> None:
        scene = _scene(tmp_path)
        first = scene.lane(asyncio.Queue(), run_id='first')
        run = asyncio.create_task(first.run())
        try:
            first.operator_halt('maintenance window', holder=OPERATOR_TOOL_HOLDER)
            since_ts = first.snapshot()['operator_halt']['since_ts']
        finally:
            await end(first, run)

        verifier = FakeVerifier()
        second, queue, _ = await scene.restarted(run_id='second', verifier=verifier)
        kept = second.snapshot()
        request = await branch_merge_request(scene.git_ops, scene.config, 'held', filename='held.txt')
        async with running_lane(second) as running:
            queue.put_nowait(request)
            await running.until(
                lambda: _waits_in_its_buffer(second, queue, request),
                label='the request waits behind the kept halt', unresolved=[request],
            )
            verified_while_halted = list(verifier.verified)
            second.unhalt_wip('operator lifted')
            outcome = await running.outcome(request)

        third, _, _ = await scene.restarted(run_id='third')

        assert kept['lane_halt_kind'] == 'operator'
        assert kept['operator_halt'] == {
            'reason': 'maintenance window', 'holder': OPERATOR_TOOL_HOLDER, 'since_ts': since_ts,
        }
        assert kept['halt_owner_esc_id'] is None
        assert verified_while_halted == []
        assert outcome.status == 'done'
        assert third.snapshot()['lane_halt_kind'] is None
        assert third.is_operator_halted is False


class TestBounceCountIsShownAfterARestart:
    async def test_a_waiting_request_shows_the_bounces_it_already_spent(
        self, tmp_path: Path,
    ) -> None:
        scene = _scene(tmp_path)
        bounced = await branch_merge_request(scene.git_ops, scene.config, 'bounced', filename='b.txt')
        fresh = await branch_merge_request(scene.git_ops, scene.config, 'fresh', filename='f.txt')
        earlier = LaneDurableState.for_project(scene.git_ops.project_root)
        earlier.counters(BudgetKind.CONFLICT_BOUNCE)[bounced.branch.bare_id] = 2

        lane, queue, _ = await scene.restarted(
            run_id='second', merge_pool=MergePoolConfig(bounce_cap=3),
        )
        lane.operator_halt('hold the buffer', holder=OPERATOR_TOOL_HOLDER)
        async with running_lane(lane) as run:
            queue.put_nowait(bounced)
            queue.put_nowait(fresh)
            await run.until(
                lambda: all(_waits_in_its_buffer(lane, queue, r) for r in (bounced, fresh)),
                label='both requests wait in the buffer', unresolved=[bounced, fresh],
            )
            shown = {
                r.task_id: (lane_entry(lane, r.request_id) or {}).get('bounces')
                for r in (bounced, fresh)
            }

        assert shown == {'bounced': 2, 'fresh': 0}


def _harness(mock_orch_config: Any) -> Harness:
    """A Harness over *mock_orch_config* with its heavy collaborators patched out."""
    mock_orch_config.max_concurrent_tasks = 2
    mock_orch_config.fused_memory.project_id = 'test'
    mock_orch_config.enabled_verify_runners = []
    with patch('orchestrator.harness.McpLifecycle'), \
         patch('orchestrator.harness.Scheduler'), \
         patch('orchestrator.harness.BriefingAssembler'):
        harness = Harness(mock_orch_config)
    harness.event_store = None
    harness.scheduler = MagicMock()
    return harness


class TestTheHarnessKeepsTheLaneStateUnderItsProjectRoot:
    async def test_the_worker_is_built_over_the_projects_store(
        self, mock_orch_config: Any, tmp_path: Path,
    ) -> None:
        harness = _harness(mock_orch_config)
        worker = MagicMock()
        worker.run = AsyncMock(return_value=None)
        with patch('orchestrator.harness.SpeculativeMergeWorker', return_value=worker) as worker_class, \
             patch('orchestrator.harness.enforce_merge_liveness_margin'), \
             patch('orchestrator.harness.enforce_persistent_worktree_serial_lane'), \
             patch('orchestrator.harness.StaleServiceRestartCoordinator'), \
             patch('orchestrator.harness.build_train_callback_factory', return_value=MagicMock()):
            await harness._start_merge_worker()

        halt = OperatorHalt('maintenance window', OPERATOR_TOOL_HOLDER, 123.0)
        worker_class.call_args.kwargs['durable_state'].operator_halt.save(halt)

        assert LaneDurableState.for_project(tmp_path).operator_halt.load() == halt
