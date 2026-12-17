"""``TaskWorkflow._plan`` reads the plan's PlanState, never its raw markers.

PRD plans/review-all-s9-workflow-phase-spine-and-recovery-ledger-prd.md D2:
a PARTIAL plan takes the completion pass, a STAMPED plan whose base is on
main is revalidated, and anything else is planned afresh. A SHELL plan left
behind a stale plan.lock is deleted before fresh planning.

The architect is scripted at the agent-dispatch seam (``_invoke``), and
each scripted pass calls the REAL plan-tools functions against the same
TaskArtifacts, so every plan.json write is the one production makes.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _orch_helpers import pydantic_spec
from _plan_model_helpers import read_model
from shared.cli_invoke import AgentResult

from orchestrator.artifacts import PLAN_BASE_COMMIT_KEY, PlanState, TaskArtifacts
from orchestrator.config import GitConfig, OrchestratorConfig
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


@dataclass
class Scene:
    wf: TaskWorkflow
    artifacts: TaskArtifacts
    briefing: MagicMock
    mark_blocked: AsyncMock
    passes: list[tuple[list[Action], AgentResult]] = field(default_factory=list)
    plan_on_disk_at_invoke: list[bool] = field(default_factory=list)

    def script(self, *passes: list[Action], result: Callable[[], AgentResult] = succeeded) -> None:
        """Architect invocation n runs ``passes[n]`` and returns *result*."""
        self.passes.extend((list(actions), result()) for actions in passes)

    @property
    def invocations(self) -> int:
        return len(self.plan_on_disk_at_invoke)


def _pending(step_id: str, step_type: str) -> dict[str, Any]:
    return {'id': step_id, 'type': step_type, 'description': step_type, 'status': 'pending', 'commit': None}


def seed_plan(
    artifacts: TaskArtifacts, *, confirmed: bool, session: str | None, base: str | None = _PLAN_BASE,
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
    artifacts.write_plan(plan)


def make_scene(tmp_path: Path) -> Scene:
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
    )
    worktree = tmp_path / 'wt'
    worktree.mkdir(parents=True)
    artifacts = TaskArtifacts(worktree)
    artifacts.init(_TASK_ID, 'T', 'd', base_commit='dispatchbase')
    wf.artifacts = artifacts
    wf.worktree = worktree
    wf._old_plan_base = 'priorlane000'

    mark_blocked = AsyncMock(return_value=WorkflowOutcome.BLOCKED)
    scene = Scene(wf=wf, artifacts=artifacts, briefing=briefing, mark_blocked=mark_blocked)

    async def dispatch(_role, build_prompt, *_args, **_kwargs) -> AgentResult:
        scene.plan_on_disk_at_invoke.append(artifacts.artifact_path('plan.json').exists())
        await build_prompt()
        actions, result = scene.passes.pop(0)
        for action in actions:
            action(artifacts)
        return result

    wf._invoke = AsyncMock(side_effect=dispatch)  # type: ignore[method-assign]
    wf._mark_blocked = mark_blocked  # type: ignore[method-assign]
    wf._reconcile_scope_locks = AsyncMock(  # type: ignore[method-assign]
        return_value=BlastRadiusResult(applied=True),
    )
    wf._write_decisions_to_memory = AsyncMock()  # type: ignore[method-assign]
    return scene


@pytest.fixture
def scene(tmp_path: Path) -> Scene:
    return make_scene(tmp_path)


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
        scene.wf.git_ops.get_changed_files.assert_awaited_once_with(_PLAN_BASE, 'currentmain')

    async def test_a_confirmed_unowned_plan_is_planned_afresh_with_prior_proposals(self, scene: Scene):
        seed_plan(scene.artifacts, confirmed=True, session=None)
        scene.script([confirm])

        outcome = await scene.wf._plan()

        assert outcome is WorkflowOutcome.PLANNED
        scene.briefing.build_architect_prompt.assert_awaited_once()
        assert scene.briefing.build_architect_prompt.await_args.kwargs['include_prior_proposals'] is True
        scene.briefing.build_revalidation_prompt.assert_not_awaited()
        scene.briefing.build_plan_completion_prompt.assert_not_awaited()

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
