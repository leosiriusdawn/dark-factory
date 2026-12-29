"""``TaskWorkflow._plan`` reads the plan's PlanState, never its raw markers.

PRD plans/review-all-s9-workflow-phase-spine-and-recovery-ledger-prd.md D2:
a PARTIAL plan takes the completion pass, a STAMPED plan whose base is on
main is revalidated, and anything else is planned afresh. A SHELL plan left
behind a stale plan.lock is deleted before fresh planning. The post-review
replan (boundary row 4) is a step-set pass like any other: an unconfirmed
replan gets one completion pass, and its stamp keeps the fingerprint and
base the plan carried before it.

The architect is scripted at the agent-dispatch seam (``_invoke``), and
each scripted pass calls the REAL plan-tools functions against the same
TaskArtifacts, so every plan.json write is the one production makes.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _orch_helpers import pydantic_spec
from _plan_model_helpers import read_model
from _session_trigger_doubles import DIRECT_REVIEW_CAUSE
from shared.cli_result import AgentResult, CliSubtype

from orchestrator.artifacts import (
    PLAN_BASE_COMMIT_KEY,
    PLAN_TASK_TEXT_FP_KEY,
    RESUMED_PLAN_STATES,
    PlanConfirmation,
    PlanState,
    TaskArtifacts,
)
from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.event_store import EventType
from orchestrator.mcp.plan_tools import _add_plan_step, _confirm_plan, _create_plan
from orchestrator.scheduler import BlastRadiusResult
from orchestrator.workflow import TaskWorkflow, WorkflowOutcome

pytestmark = pytest.mark.medium

_TASK_ID = '5356'
_FILES = ['mod_a/x.py']
_CONFIRMED_AT = '2026-12-01T00:00:00+00:00'
_CREATED_AT = '2026-12-01T00:00:01+00:00'
_PRIOR_SESSION = 'prior-session'
_PLAN_BASE = 'planbase000'

Action = Callable[[TaskArtifacts], object]


def _ok(envelope: dict[str, Any]) -> None:
    assert envelope.get('status') == 'ok', envelope


def create(artifacts: TaskArtifacts) -> None:
    _ok(_create_plan(artifacts, _TASK_ID, 'T', 'analysis', list(_FILES)))


def add_step(step_id: str, step_type: str = 'impl') -> Action:
    return lambda artifacts: _ok(_add_plan_step(artifacts, step_id, step_type, f'{step_id} work'))


def confirm(artifacts: TaskArtifacts) -> None:
    _ok(_confirm_plan(artifacts))


def succeeded() -> AgentResult:
    return AgentResult(success=True, output='done', cost_usd=1.2, duration_ms=90_000, turns=14)


def cut_off_at_max_turns() -> AgentResult:
    return AgentResult(
        success=False, output='', subtype=CliSubtype.ERROR_MAX_TURNS,
        cost_usd=3.0, duration_ms=600_000, turns=80,
    )


def cut_off_at_budget() -> AgentResult:
    return AgentResult(
        success=False, output='', subtype=CliSubtype.ERROR_MAX_BUDGET_USD,
        cost_usd=3.0, duration_ms=600_000, turns=80,
    )


def cut_off_by_timeout() -> AgentResult:
    """A productive kill: the transcript shows turns, so it is no zero-output wedge to retry."""
    return AgentResult(
        success=False, output='', timed_out=True, transcript_turns=40,
        cost_usd=3.0, duration_ms=600_000, turns=80,
    )


def refused_auth() -> AgentResult:
    """A run that failed for a reason other than a cut-off: the API refused its credentials."""
    return AgentResult(
        success=False, output='', api_error_status=401,
        cost_usd=3.0, duration_ms=600_000, turns=80,
    )


# A pass that ends PARTIAL without confirming, by a clean exit or one of
# workflow._CUT_OFF_FAILURE_KINDS (max_turns, budget, timed_out).
_PARTIAL_ENDINGS = [
    pytest.param(succeeded, id='no_confirm'),
    pytest.param(cut_off_at_max_turns, id='max_turns'),
    pytest.param(cut_off_at_budget, id='budget'),
    pytest.param(cut_off_by_timeout, id='timed_out'),
]


@dataclass
class Scene:
    wf: TaskWorkflow
    artifacts: TaskArtifacts
    briefing: MagicMock
    git_ops: MagicMock
    mark_blocked: AsyncMock
    passes: list[tuple[list[Action], AgentResult]] = field(default_factory=list)
    plan_on_disk_at_invoke: list[bool] = field(default_factory=list)

    def script(self, *passes: list[Action], result: Callable[[], AgentResult] = succeeded) -> None:
        """Architect invocation n runs ``passes[n]`` and returns *result*."""
        self.passes.extend((list(actions), result()) for actions in passes)

    def assert_stalled(self) -> None:
        """The task blocked ``planning_stalled``, naming the PARTIAL state it found."""
        self.mark_blocked.assert_awaited_once()
        call = self.mark_blocked.await_args
        assert call.kwargs['category'] == 'planning_stalled'
        assert 'PlanState partial' in call.kwargs['detail']

    @property
    def invocations(self) -> int:
        return len(self.plan_on_disk_at_invoke)


def _pending(step_id: str, step_type: str) -> dict[str, Any]:
    return {'id': step_id, 'type': step_type, 'description': step_type, 'status': 'pending', 'commit': None}


def seed_plan(
    artifacts: TaskArtifacts, *, confirmed: bool, session: str | None, base: str | None = _PLAN_BASE,
    task_text_fp: str | None = None,
) -> None:
    plan: dict[str, Any] = {
        'task_id': _TASK_ID, 'title': 'T', 'analysis': 'analysis', 'files': list(_FILES),
        'prerequisites': [], 'steps': [_pending('step-1', 'test'), _pending('step-2', 'impl')],
    }
    if confirmed:
        plan['_finalized_at'] = _CONFIRMED_AT
    if session is not None:
        plan['_session_id'] = session
        plan['_created_at'] = _CREATED_AT
    if base is not None:
        plan[PLAN_BASE_COMMIT_KEY] = base
    if task_text_fp is not None:
        plan[PLAN_TASK_TEXT_FP_KEY] = task_text_fp
    artifacts.write_plan(plan)


def make_scene(tmp_path: Path, **workflow_kwargs: Any) -> Scene:
    assignment = MagicMock()
    assignment.task_id = _TASK_ID
    assignment.task = {'id': _TASK_ID, 'title': 'T', 'description': 'd', 'metadata': {}}
    assignment.modules = ['mod_a']

    config = MagicMock(spec_set=pydantic_spec(OrchestratorConfig))
    config.fused_memory.project_id = 'dark_factory'
    config.fused_memory.url = 'http://localhost:8002'
    config.lock_depth = 2
    config.project_root = tmp_path / 'proj'
    config.max_review_cycles = 2
    config.git = GitConfig(main_branch='main')
    config.revalidation_skip_enabled = False
    config.plan_text_fp_gate_enabled = False

    scheduler = MagicMock()
    scheduler.set_task_status = AsyncMock()
    scheduler.update_task = AsyncMock(return_value=True)
    scheduler.get_status = AsyncMock(return_value='in-progress')
    scheduler.get_task = AsyncMock(return_value={'id': _TASK_ID, 'metadata': {}})

    git_ops = MagicMock()
    git_ops.get_main_sha = AsyncMock(return_value='currentmain')
    git_ops.get_changed_files = AsyncMock(return_value=list(_FILES))
    git_ops.is_ancestor_checked = AsyncMock(return_value=True)

    escalation_queue = MagicMock()
    escalation_queue.get_by_task = MagicMock(return_value=[])

    briefing = MagicMock()
    briefing.build_architect_prompt = AsyncMock(return_value='ARCHITECT PROMPT')
    briefing.build_revalidation_prompt = AsyncMock(return_value='REVALIDATION PROMPT')
    briefing.build_plan_completion_prompt = AsyncMock(return_value='COMPLETION PROMPT')
    briefing.build_plan_schema_repair_prompt = AsyncMock(return_value='REPAIR PROMPT')
    briefing.build_replan_prompt = AsyncMock(return_value='REPLAN PROMPT')

    wf = TaskWorkflow(
        assignment=assignment, config=config, git_ops=git_ops, scheduler=scheduler,
        briefing=briefing, mcp=MagicMock(), escalation_queue=escalation_queue,
        **workflow_kwargs,
    )
    worktree = tmp_path / 'wt'
    worktree.mkdir(parents=True)
    artifacts = TaskArtifacts(worktree)
    artifacts.init(_TASK_ID, 'T', 'd', base_commit='dispatchbase')
    wf.artifacts = artifacts
    wf.worktree = worktree
    wf._old_plan_base = 'priorlane000'

    mark_blocked = AsyncMock(return_value=WorkflowOutcome.BLOCKED)
    scene = Scene(wf=wf, artifacts=artifacts, briefing=briefing, git_ops=git_ops, mark_blocked=mark_blocked)

    async def dispatch(_role, build_prompt, *_args, **_kwargs) -> AgentResult:
        scene.plan_on_disk_at_invoke.append(artifacts.artifact_path('plan.json').exists())
        await build_prompt()
        actions, result = scene.passes.pop(0)
        for action in actions:
            action(artifacts)
        return result

    wf._invoke = AsyncMock(side_effect=dispatch)
    wf._mark_blocked = mark_blocked
    wf._reconcile_scope_locks = AsyncMock(
        return_value=BlastRadiusResult(applied=True),
    )
    wf._write_decisions_to_memory = AsyncMock()
    return scene


@pytest.fixture
def scene(tmp_path: Path) -> Scene:
    return make_scene(tmp_path)


_SEED_IN_STATE: dict[PlanState, Action] = {
    PlanState.SHELL: create,
    PlanState.PARTIAL: lambda artifacts: seed_plan(artifacts, confirmed=False, session=_PRIOR_SESSION),
    PlanState.CONFIRMED: lambda artifacts: seed_plan(artifacts, confirmed=True, session=None),
    PlanState.STAMPED: lambda artifacts: seed_plan(artifacts, confirmed=True, session=_PRIOR_SESSION),
}


@pytest.mark.asyncio
class TestPlanDispatchesOnState:
    async def test_an_owned_but_unconfirmed_plan_takes_the_completion_pass(self, scene: Scene):
        seed_plan(scene.artifacts, confirmed=False, session=_PRIOR_SESSION)
        scene.script([confirm])

        outcome = await scene.wf._plan()

        assert outcome is WorkflowOutcome.PLANNED
        scene.briefing.build_plan_completion_prompt.assert_awaited_once()
        scene.briefing.build_revalidation_prompt.assert_not_awaited()
        scene.briefing.build_architect_prompt.assert_not_awaited()
        plan = read_model(scene.artifacts)
        assert plan.state is PlanState.STAMPED
        assert plan.lifecycle.session_id == scene.wf.session_id

    async def test_a_stamped_plan_whose_base_is_on_main_is_revalidated(self, scene: Scene):
        seed_plan(scene.artifacts, confirmed=True, session=_PRIOR_SESSION)
        scene.script([confirm])

        outcome = await scene.wf._plan()

        assert outcome is WorkflowOutcome.PLANNED
        scene.briefing.build_revalidation_prompt.assert_awaited_once()
        scene.briefing.build_plan_completion_prompt.assert_not_awaited()
        scene.briefing.build_architect_prompt.assert_not_awaited()
        scene.git_ops.get_changed_files.assert_awaited_once_with(_PLAN_BASE, 'currentmain')

    async def test_a_confirmed_unowned_plan_is_planned_afresh_with_prior_proposals(self, scene: Scene):
        seed_plan(scene.artifacts, confirmed=True, session=None)
        scene.script([confirm])

        outcome = await scene.wf._plan()

        assert outcome is WorkflowOutcome.PLANNED
        scene.briefing.build_architect_prompt.assert_awaited_once()
        assert scene.briefing.build_architect_prompt.await_args.kwargs['include_prior_proposals'] is True
        scene.briefing.build_revalidation_prompt.assert_not_awaited()
        scene.briefing.build_plan_completion_prompt.assert_not_awaited()

    @pytest.mark.parametrize('state', list(PlanState))
    async def test_plan_resumes_exactly_the_resumed_plan_states(self, scene: Scene, state: PlanState):
        """RESUMED_PLAN_STATES, which crash recovery reads, names what _plan resumes, so a drift fails here."""
        _SEED_IN_STATE[state](scene.artifacts)
        assert read_model(scene.artifacts).state is state
        scene.script(
            [create, add_step('step-1', 'test'), add_step('step-2'), confirm]
            if state is PlanState.SHELL else [confirm],
        )

        outcome = await scene.wf._plan()

        assert outcome is WorkflowOutcome.PLANNED
        resumed = scene.briefing.build_architect_prompt.await_count == 0
        assert resumed is (state in RESUMED_PLAN_STATES)

    async def test_a_shell_plan_behind_a_stale_lock_is_deleted_before_fresh_planning(self, scene: Scene):
        create(scene.artifacts)
        assert read_model(scene.artifacts).state is PlanState.SHELL
        assert scene.artifacts.lock_plan(f'{_TASK_ID}-crashed0')
        scene.script([create, add_step('step-1', 'test'), add_step('step-2'), confirm])

        outcome = await scene.wf._plan()

        assert outcome is WorkflowOutcome.PLANNED
        assert scene.plan_on_disk_at_invoke == [False]
        scene.briefing.build_architect_prompt.assert_awaited_once()
        assert scene.briefing.build_architect_prompt.await_args.kwargs['include_prior_proposals'] is False


@pytest.mark.asyncio
class TestAPartialPassGetsOneCompletionPass:
    """OQ-2: a structuring pass that ends PARTIAL is finished once in process, then blocks planning_stalled."""

    @pytest.mark.parametrize('result', _PARTIAL_ENDINGS)
    async def test_a_revalidation_that_restructures_without_confirming_is_restored_after_one_completion_pass(
        self, scene: Scene, result: Callable[[], AgentResult],
    ):
        seed_plan(scene.artifacts, confirmed=True, session=_PRIOR_SESSION)
        before = scene.artifacts.read_plan()
        scene.script([add_step('step-3')], result=result)
        scene.script([])

        outcome = await scene.wf._plan()

        assert outcome is WorkflowOutcome.BLOCKED
        scene.briefing.build_revalidation_prompt.assert_awaited_once()
        scene.briefing.build_plan_completion_prompt.assert_awaited_once()
        assert scene.invocations == 2
        scene.assert_stalled()
        assert scene.artifacts.read_plan() == before
        assert read_model(scene.artifacts).lifecycle.session_id == _PRIOR_SESSION

    @pytest.mark.parametrize('result', _PARTIAL_ENDINGS)
    async def test_a_fresh_plan_cut_off_before_confirming_gets_one_completion_pass_then_stalls(
        self, scene: Scene, result: Callable[[], AgentResult],
    ):
        scene.script([create, add_step('step-1', 'test'), add_step('step-2')], result=result)
        scene.script([])

        outcome = await scene.wf._plan()

        assert outcome is WorkflowOutcome.BLOCKED
        assert scene.invocations == 2
        scene.briefing.build_plan_completion_prompt.assert_awaited_once()
        scene.assert_stalled()
        plan = read_model(scene.artifacts)
        assert plan.state is PlanState.PARTIAL
        assert plan.lifecycle.session_id is None

    async def test_a_partial_plan_left_by_a_failure_that_is_no_cut_off_blocks_without_a_completion_pass(
        self, scene: Scene,
    ):
        scene.script([create, add_step('step-1', 'test'), add_step('step-2')], result=refused_auth)

        outcome = await scene.wf._plan()

        assert outcome is WorkflowOutcome.BLOCKED
        assert scene.invocations == 1
        scene.briefing.build_plan_completion_prompt.assert_not_awaited()
        scene.mark_blocked.assert_awaited_once()
        assert scene.mark_blocked.await_args.args[0].startswith('Planning failed')
        assert read_model(scene.artifacts).state is PlanState.PARTIAL

    async def test_a_completion_pass_that_confirms_plans_the_task(self, scene: Scene):
        scene.script([create, add_step('step-1', 'test'), add_step('step-2')], [confirm])

        outcome = await scene.wf._plan()

        assert outcome is WorkflowOutcome.PLANNED
        assert scene.invocations == 2
        scene.mark_blocked.assert_not_awaited()
        plan = read_model(scene.artifacts)
        assert plan.state is PlanState.STAMPED
        assert plan.lifecycle.session_id == scene.wf.session_id

    async def test_a_partial_plan_whose_own_completion_pass_leaves_it_partial_stalls_without_a_second(
        self, scene: Scene,
    ):
        seed_plan(scene.artifacts, confirmed=False, session=None)
        scene.script([add_step('step-3')])

        outcome = await scene.wf._plan()

        assert outcome is WorkflowOutcome.BLOCKED
        assert scene.invocations == 1
        scene.briefing.build_plan_completion_prompt.assert_awaited_once()
        scene.assert_stalled()


_OLD_FP = 'fp-old'
_OLD_BASE = 'base-old'


def review_feedback() -> MagicMock:
    reviews = MagicMock()
    reviews.format_for_replan = MagicMock(return_value='REVIEW FEEDBACK')
    return reviews


@pytest.mark.asyncio
class TestThePostReviewReplan:
    """Row 4: ``_apply_review_replan`` over a STAMPED plan stamped against an older text and base."""

    @pytest.fixture(autouse=True)
    def stamped_plan(self, scene: Scene) -> None:
        seed_plan(
            scene.artifacts, confirmed=True, session=_PRIOR_SESSION, base=_OLD_BASE, task_text_fp=_OLD_FP,
        )
        self.set_task_scope = AsyncMock(return_value=BlastRadiusResult(applied=True))
        scene.wf._set_task_scope = self.set_task_scope

    async def test_a_replan_cut_off_before_confirming_gets_one_completion_pass_then_stalls(self, scene: Scene):
        scene.script([add_step('step-3')], result=cut_off_at_max_turns)
        scene.script([])

        outcome = await scene.wf._apply_review_replan(review_feedback(), cause=DIRECT_REVIEW_CAUSE)

        assert outcome is WorkflowOutcome.BLOCKED
        scene.briefing.build_replan_prompt.assert_awaited_once()
        scene.briefing.build_plan_completion_prompt.assert_awaited_once()
        assert scene.invocations == 2
        scene.assert_stalled()
        plan = read_model(scene.artifacts)
        assert plan.state is PlanState.PARTIAL
        assert (plan.lifecycle.session_id, plan.lifecycle.created_at) == (_PRIOR_SESSION, _CREATED_AT)
        self.set_task_scope.assert_not_awaited()

    @pytest.mark.parametrize('replan', [
        pytest.param([add_step('step-3'), confirm], id='adds_a_step'),
        pytest.param(
            [create, add_step('step-1', 'test'), add_step('step-2'), add_step('step-3'), confirm],
            id='rebuilds_from_create_plan',
        ),
    ])
    async def test_a_confirmed_replan_is_stamped_keeping_the_prior_fingerprint_and_base(
        self, scene: Scene, replan: list[Action],
    ):
        scene.script(replan)

        outcome = await scene.wf._apply_review_replan(review_feedback(), cause=DIRECT_REVIEW_CAUSE)

        assert outcome is None
        assert scene.invocations == 1
        scene.briefing.build_plan_completion_prompt.assert_not_awaited()
        scene.mark_blocked.assert_not_awaited()
        plan = read_model(scene.artifacts)
        assert plan.state is PlanState.STAMPED
        assert plan.lifecycle.session_id == scene.wf.session_id
        assert (plan.lifecycle.task_text_fp, plan.lifecycle.base_commit) == (_OLD_FP, _OLD_BASE)
        assert [step['id'] for step in plan.steps] == ['step-1', 'step-2', 'step-3']
        assert scene.wf.plan == scene.artifacts.read_plan()

    async def test_a_replan_that_leaves_the_plan_untouched_keeps_it_stamped(self, scene: Scene):
        scene.script([])

        outcome = await scene.wf._apply_review_replan(review_feedback(), cause=DIRECT_REVIEW_CAUSE)

        assert outcome is None
        scene.briefing.build_plan_completion_prompt.assert_not_awaited()
        plan = read_model(scene.artifacts)
        assert plan.state is PlanState.STAMPED
        assert (plan.lifecycle.task_text_fp, plan.lifecycle.base_commit) == (_OLD_FP, _OLD_BASE)

    async def test_a_replan_that_empties_the_steps_blocks(self, scene: Scene):
        scene.script([create])

        outcome = await scene.wf._apply_review_replan(review_feedback(), cause=DIRECT_REVIEW_CAUSE)

        assert outcome is WorkflowOutcome.BLOCKED
        scene.briefing.build_plan_completion_prompt.assert_not_awaited()
        scene.mark_blocked.assert_awaited_once()
        assert scene.mark_blocked.await_args.args[0] == 'Architect replan produced no valid steps'
        assert read_model(scene.artifacts).state is PlanState.SHELL


def raw_rewrite_without(artifacts: TaskArtifacts, keys: set[str]) -> None:
    """Rewrite plan.json directly without *keys*, as a model editing the file itself would."""
    path = artifacts.artifact_path('plan.json')
    document = json.loads(path.read_text())
    path.write_text(json.dumps({key: value for key, value in document.items() if key not in keys}))


def delete_plan(artifacts: TaskArtifacts) -> None:
    artifacts.artifact_path('plan.json').unlink()


def strip_steps(artifacts: TaskArtifacts) -> None:
    raw_rewrite_without(artifacts, {'steps'})


@pytest.mark.asyncio
class TestTheImplementerRestamp:
    """Rows 5c/5d at the workflow seam: what the per-iteration re-stamp reports."""

    @pytest.fixture(autouse=True)
    def stamped_plan(self, scene: Scene) -> None:
        seed_plan(scene.artifacts, confirmed=True, session=_PRIOR_SESSION, task_text_fp=_OLD_FP)
        self.event_store = MagicMock()
        scene.wf.event_store = self.event_store

    async def test_a_stripped_lifecycle_is_restored_with_a_warning_and_an_event(
        self, scene: Scene, caplog: pytest.LogCaptureFixture,
    ):
        pre = read_model(scene.artifacts)
        raw_rewrite_without(scene.artifacts, set(pre.lifecycle.markers_present()))

        with caplog.at_level(logging.WARNING, logger='orchestrator.workflow'):
            outcome = await scene.wf._restamp_after_implementer(pre)

        assert outcome is None
        [warning] = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert _TASK_ID in warning.getMessage()
        self.event_store.emit.assert_called_once_with(
            EventType.plan_lifecycle_restored, task_id=_TASK_ID, phase='execute',
            data={'restored_markers': list(pre.lifecycle.markers_present())},
        )
        assert {'_finalized_at', PLAN_TASK_TEXT_FP_KEY, PLAN_BASE_COMMIT_KEY} <= set(
            pre.lifecycle.markers_present(),
        )
        plan = read_model(scene.artifacts)
        assert plan.state is PlanState.STAMPED
        assert plan.lifecycle.session_id == scene.wf.session_id

    async def test_an_unconfirmed_plan_is_left_with_a_warning_and_no_event(
        self, scene: Scene, caplog: pytest.LogCaptureFixture,
    ):
        pre = read_model(scene.artifacts)
        raw_rewrite_without(scene.artifacts, {'_finalized_at'})

        with caplog.at_level(logging.WARNING, logger='orchestrator.workflow'):
            outcome = await scene.wf._restamp_after_implementer(pre)

        assert outcome is None
        [warning] = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert _TASK_ID in warning.getMessage()
        self.event_store.emit.assert_not_called()
        scene.mark_blocked.assert_not_awaited()
        assert read_model(scene.artifacts).state is PlanState.PARTIAL

    @pytest.mark.parametrize(('damage', 'found'), [
        pytest.param(delete_plan, 'no plan.json', id='plan_deleted'),
        pytest.param(strip_steps, 'PlanState shell', id='steps_removed'),
    ])
    async def test_a_confirmed_plan_the_iteration_left_without_steps_blocks_with_a_warning(
        self, scene: Scene, caplog: pytest.LogCaptureFixture, damage: Action, found: str,
    ):
        pre = read_model(scene.artifacts)
        damage(scene.artifacts)

        with caplog.at_level(logging.WARNING, logger='orchestrator.workflow'):
            outcome = await scene.wf._restamp_after_implementer(pre)

        assert outcome is WorkflowOutcome.BLOCKED
        [warning] = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert _TASK_ID in warning.getMessage()
        assert found in warning.getMessage()
        scene.mark_blocked.assert_awaited_once()
        assert scene.mark_blocked.await_args.args[0] == 'Implementer iteration left no confirmed plan'
        assert found in scene.mark_blocked.await_args.kwargs['detail']

    async def test_no_plan_before_the_iteration_and_none_after_is_left_quietly(self, scene: Scene):
        delete_plan(scene.artifacts)

        outcome = await scene.wf._restamp_after_implementer(None)

        assert outcome is None
        scene.mark_blocked.assert_not_awaited()
        self.event_store.emit.assert_not_called()


def scene_adopting(tmp_path: Path, origin: str, seed: Callable[[TaskArtifacts], None]) -> Scene:
    """A workflow handed the plan *seed* leaves on disk as its ``initial_plan``, from *origin*."""
    scratch = TaskArtifacts(tmp_path / 'handed-in')
    scratch.init(_TASK_ID, 'T', 'd')
    seed(scratch)
    return make_scene(tmp_path, initial_plan=scratch.read_plan(), initial_plan_origin=origin)


def partial_with_a_committed_step(artifacts: TaskArtifacts) -> None:
    """An architect authored two steps, pre-satisfied step-1, and died before confirm_plan (row 5b)."""
    create(artifacts)
    add_step('step-1', 'test')(artifacts)
    add_step('step-2')(artifacts)
    assert artifacts.mark_step_committed('step-1', 'a' * 40)


@pytest.mark.asyncio
class TestAdoptingAnInitialPlan:
    """D3: only an orchestrator-injected plan is confirmed INJECTED; a recovered plan keeps its lifecycle."""

    async def test_an_injected_partial_plan_is_confirmed_injected_and_stamped(self, tmp_path: Path):
        scene = scene_adopting(tmp_path, 'injected', lambda a: seed_plan(a, confirmed=False, session=None))

        assert await scene.wf._adopt_initial_plan() is True

        plan = read_model(scene.artifacts)
        assert plan.state is PlanState.STAMPED
        assert plan.lifecycle.session_id == scene.wf.session_id
        assert plan.lifecycle.confirmation is PlanConfirmation.INJECTED
        assert scene.wf.plan == scene.artifacts.read_plan()

    @pytest.mark.parametrize('session', [_PRIOR_SESSION, None], ids=['stamped', 'confirmed'])
    async def test_a_recovered_confirmed_plan_is_stamped_by_this_session_keeping_its_confirmer(
        self, tmp_path: Path, session: str | None,
    ):
        scene = scene_adopting(tmp_path, 'recovered', lambda a: seed_plan(a, confirmed=True, session=session))

        assert await scene.wf._adopt_initial_plan() is True

        plan = read_model(scene.artifacts)
        assert plan.state is PlanState.STAMPED
        assert plan.lifecycle.session_id == scene.wf.session_id
        assert plan.lifecycle.confirmed_at == _CONFIRMED_AT
        assert plan.lifecycle.confirmation is PlanConfirmation.ARCHITECT
        assert '_confirmed_by' not in scene.artifacts.read_plan()

    async def test_a_recovered_partial_plan_with_a_done_step_is_not_adopted_or_confirmed(self, tmp_path: Path):
        scene = scene_adopting(tmp_path, 'recovered', partial_with_a_committed_step)

        assert await scene.wf._adopt_initial_plan() is False

        on_disk = scene.artifacts.read_plan()
        assert read_model(scene.artifacts).state is PlanState.PARTIAL
        assert on_disk['steps'][0]['status'] == 'done'
        assert '_finalized_at' not in on_disk
        assert '_confirmed_by' not in on_disk
