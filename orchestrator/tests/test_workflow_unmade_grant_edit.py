"""A resume grant folded into a finished plan still reaches an implementer (task 10298).

Task 4669's shape: every plan step was done when an L2 resolution granted a new
file. The fold widened plan.files only, so EXECUTE found nothing pending, and the
merge gate blocked on the untouched granted file. EXECUTE entry must turn each
granted-but-untouched plan file into a pending step the implementer runs.

The worktree, GitOps and escalation queue are real. Only the implementer turn,
its prompt builder and the escalation gate are stubbed. GitOps comes from
``_workflow_helpers._make_git_ops`` so this file imports no merge-lane module:
it tests EXECUTE, not the lane.
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
from _git_fixtures import LIB_VARIABLE_SEED, seed_repo
from _recording_event_store import _RecordingEventStore
from _workflow_helpers import _make_git_ops
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.cli_invoke import AgentResult

from orchestrator.artifacts import TaskArtifacts
from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.scheduler import TaskAssignment
from orchestrator.workflow import TaskWorkflow, WorkflowOutcome

pytestmark = pytest.mark.medium

_RESOLUTION = 'Resume: add the history-leg assertion to lib.py; the merge gate needs it.'


class _Scene:
    def __init__(self, workflow: TaskWorkflow, artifacts: TaskArtifacts, queue: EscalationQueue,
                 worktree: Path, escalation_id: str, invoke: AsyncMock, build_prompt: AsyncMock) -> None:
        self.workflow = workflow
        self.artifacts = artifacts
        self.queue = queue
        self.worktree = worktree
        self.escalation_id = escalation_id
        self.invoke = invoke
        self.build_prompt = build_prompt

    @property
    def grant_step_id(self) -> str:
        return f'grant-{self.escalation_id}'

    def grant_steps(self) -> list[dict]:
        return [step for step in self.artifacts.read_plan()['steps'] if str(step['id']).startswith('grant-')]

    def execute_skips(self) -> list[dict]:
        store = self.workflow.event_store
        assert isinstance(store, _RecordingEventStore)
        return [data for kind, data in store.events if kind == 'phase_skipped' and data['data'].get('reason') == 'no_pending_steps']


async def _scene(tmp_path: Path, *, touch_lib_on_branch: bool = False,
                 plan_files: tuple[str, ...] = ('red.py', 'impl.py', 'lib.py')) -> _Scene:
    repo = seed_repo(tmp_path / 'repo', LIB_VARIABLE_SEED)
    config = OrchestratorConfig(
        project_root=repo,
        git=GitConfig(main_branch='main', branch_prefix='task/', remote='origin', worktree_dir='.worktrees'),
    )
    git_ops = _make_git_ops(repo)
    queue = EscalationQueue(tmp_path / 'queue')
    assignment = TaskAssignment(
        task_id='42',
        task={'id': '42', 'title': 'X', 'description': '', 'status': 'pending',
              'metadata': {'files': ['red.py', 'impl.py']}, 'dependencies': []},
        modules=['lib'],
    )
    workflow = TaskWorkflow(
        assignment=assignment, config=config, git_ops=git_ops,
        scheduler=MagicMock(), briefing=MagicMock(), mcp=MagicMock(),  # type: ignore[arg-type]
        escalation_queue=queue,
    )
    wt_info = await git_ops.create_worktree('42')
    worktree = wt_info.path
    workflow.worktree = worktree
    artifacts = TaskArtifacts(worktree)
    artifacts.init('42', 'X', 'desc')
    artifacts.update_base_commit(wt_info.base_commit)
    workflow.artifacts = artifacts
    workflow.event_store = _RecordingEventStore()

    (worktree / 'red.py').write_text('def test_x(): assert True\n')
    red_sha = await git_ops.commit(worktree, 'test: RED — x')
    (worktree / 'impl.py').write_text('y = 2\n')
    impl_sha = await git_ops.commit(worktree, 'feat: GREEN — x')
    if touch_lib_on_branch:
        (worktree / 'lib.py').write_text('x = 3\n')
        assert await git_ops.commit(worktree, 'feat: lib edit made by the resumed implementer')
    assert red_sha and impl_sha
    artifacts.write_plan({
        'task_id': '42', 'title': 'X', 'analysis': 'A', 'files': ['red.py', 'impl.py'], 'prerequisites': [],
        'steps': [
            {'id': 'step-1', 'type': 'test', 'description': 'red', 'status': 'pending', 'commit': None},
            {'id': 'step-2', 'type': 'impl', 'description': 'green', 'status': 'pending', 'commit': None},
        ],
    })
    artifacts.stamp_plan_provenance(workflow.session_id)
    artifacts.update_step_status('step-1', 'done', red_sha)
    artifacts.update_step_status('step-2', 'done', impl_sha)

    escalation_id = queue.make_id('42')
    queue.submit(Escalation(
        id=escalation_id, task_id='42', agent_role='escalation-watcher-auto', severity='blocking',
        category='integration_skew', summary='merge gate needs a lib.py edit', level=2,
    ))
    queue.resolve(escalation_id, _RESOLUTION, resolved_by='escalation-watcher', resolution_class='actionable',
                  granted_files=['lib.py'], resolution_action='resume')
    artifacts.set_plan_files(list(plan_files), workflow.session_id)
    workflow.plan = artifacts.read_plan()

    build_prompt = AsyncMock(return_value='impl')
    workflow.briefing.build_implementer_prompt = build_prompt
    workflow._check_escalations = MagicMock(return_value=[])  # type: ignore[method-assign]
    invoke = AsyncMock()
    workflow._invoke = invoke  # type: ignore[method-assign]
    scene = _Scene(workflow, artifacts, queue, worktree, escalation_id, invoke, build_prompt)

    async def _make_the_granted_edit(_role, build, *_args, **_kwargs) -> AgentResult:
        await build()
        (worktree / 'lib.py').write_text('x = 1\nhistory_leg = True\n')
        sha = await git_ops.commit(worktree, 'feat: make the granted lib.py edit')
        artifacts.update_step_status(scene.grant_step_id, 'done', sha)
        return AgentResult(success=True, output='')

    invoke.side_effect = _make_the_granted_edit
    return scene


@pytest.mark.asyncio
class TestUnmadeGrantEditReachesTheImplementer:
    async def test_a_finished_plan_with_an_untouched_granted_file_runs_the_implementer(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path)
        assert scene.artifacts.get_pending_steps() == []

        outcome = await scene.workflow._execute_iterations()

        assert outcome == WorkflowOutcome.DONE
        assert scene.invoke.await_count == 1
        handed_plan = scene.build_prompt.call_args.args[0]
        grant_steps = [step for step in handed_plan['steps'] if str(step['id']).startswith('grant-')]
        assert [(step['id'], step['status'], step['files']) for step in grant_steps] == [
            (scene.grant_step_id, 'pending', ['lib.py']),
        ]
        assert _RESOLUTION in grant_steps[0]['description']
        assert scene.execute_skips() == []

    async def test_a_granted_file_the_branch_already_touched_adds_no_step(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, touch_lib_on_branch=True)

        outcome = await scene.workflow._execute_iterations()

        assert outcome == WorkflowOutcome.DONE
        assert scene.grant_steps() == []
        assert scene.invoke.await_count == 0
        assert len(scene.execute_skips()) == 1

    async def test_a_done_grant_step_is_not_added_again_even_with_the_file_still_untouched(
        self, tmp_path: Path,
    ) -> None:
        scene = await _scene(tmp_path)

        async def _mark_done_without_the_edit(_role, build, *_args, **_kwargs) -> AgentResult:
            await build()
            scene.artifacts.update_step_status(scene.grant_step_id, 'done', 'no-edit')
            return AgentResult(success=True, output='')

        scene.invoke.side_effect = _mark_done_without_the_edit
        await scene.workflow._execute_iterations()
        steps_after_first_pass = scene.artifacts.read_plan()['steps']

        await scene.workflow._execute_iterations()

        assert scene.artifacts.read_plan()['steps'] == steps_after_first_pass
        assert [step['status'] for step in scene.grant_steps()] == ['done']
        assert scene.invoke.await_count == 1

    async def test_a_granted_file_dropped_from_plan_files_is_not_demanded(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, plan_files=('red.py', 'impl.py'))

        await scene.workflow._execute_iterations()

        assert scene.grant_steps() == []
        assert scene.invoke.await_count == 0

    async def test_no_escalation_queue_leaves_the_plan_unchanged(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path)
        scene.workflow.escalation_queue = None
        plan_before = scene.artifacts.read_plan()

        await scene.workflow._execute_iterations()

        assert scene.artifacts.read_plan()['steps'] == plan_before['steps']
        assert scene.invoke.await_count == 0
