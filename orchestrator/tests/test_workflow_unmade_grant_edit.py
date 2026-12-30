"""A resume grant folded into a finished plan still reaches an implementer (task 10298).

Task 4669's shape: every plan step was done when an L2 resolution granted a new
file. The fold widened plan.files only, so EXECUTE found nothing pending, and the
merge gate blocked on the untouched granted file. Whenever EXECUTE finds nothing
pending, each granted-but-untouched plan file must first become a pending step.

``TestARecoveredRunMakesTheGrantedEdit`` drives the public ``TaskWorkflow.run()``
down the measured route: the restart-recovered ``initial_plan``, plus the durable
merge-retry fast path. ``TestUnmadeGrantEditReachesTheImplementer`` pins the edge
cases on ``_execute_iterations``, where only the implementer turn and its prompt
builder are stubbed. Worktrees, GitOps and escalation queues are real. GitOps
comes from ``_workflow_helpers._make_git_ops``, so this file imports no
merge-lane module.
"""

from __future__ import annotations

import copy
import subprocess
from collections.abc import Sequence
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _git_fixtures import LIB_VARIABLE_SEED, seed_repo
from _info_l0_router_fixtures import TASK_ID, assignment
from _recording_event_store import _RecordingEventStore
from _workflow_helpers import PLAN, AgentStub, FakeBriefing, _make_git_ops, agent_side_artifacts
from _workflow_run import WorkflowRun
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.cli_result import AgentResult
from shared.task_text_fingerprint import task_text_fingerprint

from orchestrator.agents.review_briefing import ReviewBriefing
from orchestrator.artifacts import PLAN_TASK_TEXT_FP_KEY, TaskArtifacts
from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.escalation_rulings import Ruling
from orchestrator.event_store import EventType
from orchestrator.grant_edits import GRANT_STEP_ID_PREFIX
from orchestrator.mcp.plan_tools import _close_grant_step_unchanged
from orchestrator.scheduler import TaskAssignment
from orchestrator.workflow import TaskWorkflow, WorkflowOutcome

pytestmark = pytest.mark.medium

_RESOLUTION = 'Resume: add the history-leg assertion to lib.py; the merge gate needs it.'
_CENSUS_STEP = 'step-census'
_CENSUS_REASON = 'the census step found lib.py needs no change'


def _empty_commit(worktree: Path, message: str) -> str:
    subprocess.run(['git', 'commit', '-q', '--allow-empty', '-m', message], cwd=worktree, check=True)
    return subprocess.run(
        ['git', 'rev-parse', 'HEAD'], cwd=worktree, capture_output=True, text=True, check=True,
    ).stdout.strip()


def _resolve_grant(queue: EscalationQueue, granted: str) -> str:
    escalation_id = queue.make_id(TASK_ID)
    queue.submit(Escalation(
        id=escalation_id, task_id=TASK_ID, agent_role='escalation-watcher-auto', severity='blocking',
        category='integration_skew', summary=f'merge gate needs a {granted} edit', level=2,
    ))
    queue.resolve(escalation_id, _RESOLUTION, resolved_by='escalation-watcher', resolution_class='actionable',
                  granted_files=[granted], resolution_action='resume')
    return escalation_id


def _steps_of_grant(plan: dict, escalation_id: str) -> list[dict]:
    return [step for step in plan.get('steps', []) if step.get('escalation_id') == escalation_id]


def _pending_ids(plan: dict) -> list[str]:
    return [step['id'] for step in plan.get('steps', []) if step.get('status') == 'pending']


class _PlanRecordingBriefing(FakeBriefing):
    def __init__(self) -> None:
        self.implementer_plans: list[dict] = []

    async def build_implementer_prompt(
        self, plan: dict, context: str | None = None,
        rebase_notice: dict | None = None, task_id: str | None = None,
        wip_notice: list[dict] | None = None,
        *, rulings: Sequence[Ruling] = (),
        scope_drift=None,
        hint_queries: Sequence[str] = (),
    ) -> str:
        self.implementer_plans.append(copy.deepcopy(plan))
        return await super().build_implementer_prompt(plan, context)


class _RecoveredRun:
    """Task 4669's redispatch: a finished plan recovered from disk, plan.files widened by a grant of lib.py."""

    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, stub: AgentStub | None = None) -> None:
        self.stub = stub or AgentStub()
        self.briefing = _PlanRecordingBriefing()
        self.run = WorkflowRun(
            tmp_path, monkeypatch, self.stub, self.briefing, assignment(),
            briefing=ReviewBriefing.DIFF_ONLY, router_enabled=False,
        )
        self.repo = tmp_path / 'repo'
        self.escalation_id = _resolve_grant(self.run.queue, 'lib.py')
        self.grant_step_id = GRANT_STEP_ID_PREFIX + self.escalation_id
        self.plan: dict[str, Any] = {}

    async def make_the_prior_dispatch(self) -> Path:
        """Step-1's commit on the branch, and its finished plan as harness recovery hands it back."""
        git_ops = self.run.workflow.git_ops
        worktree = (await git_ops.create_worktree(TASK_ID)).path
        (worktree / 'test_lib.py').write_text(
            'from lib import farewell\n\ndef test_farewell():\n    assert farewell("world") == "Goodbye, world"\n',
        )
        step_1_sha = await git_ops.commit(worktree, 'test: RED farewell')
        assert step_1_sha
        self.plan = {
            **copy.deepcopy(PLAN), 'task_id': TASK_ID, 'files': ['test_lib.py', 'lib.py'],
            'steps': [{'id': 'step-1', 'type': 'test', 'description': 'Write failing test for farewell()',
                       'status': 'done', 'commit': step_1_sha}],
            PLAN_TASK_TEXT_FP_KEY: self._task_text_fp(),
        }
        self.run.workflow.initial_plan = copy.deepcopy(self.plan)
        return worktree

    async def make_a_census_confirmed_dispatch(self) -> None:
        """A passing test on the branch plus a done census step whose commit left lib.py alone."""
        git_ops = self.run.workflow.git_ops
        worktree = (await git_ops.create_worktree(TASK_ID)).path
        (worktree / 'test_lib.py').write_text(
            'from lib import greet\n\ndef test_greet_again():\n    assert greet("you") == "Hello, you"\n',
        )
        step_1_sha = await git_ops.commit(worktree, 'test: greet again')
        assert step_1_sha
        census_sha = _empty_commit(worktree, 'census: lib.py needs no change')
        self.plan = {
            **copy.deepcopy(PLAN), 'task_id': TASK_ID, 'files': ['test_lib.py', 'lib.py'],
            'steps': [
                {'id': 'step-1', 'type': 'test', 'description': 'Add a greet test',
                 'status': 'done', 'commit': step_1_sha},
                {'id': _CENSUS_STEP, 'type': 'impl', 'description': 'Census lib.py; edit only if needed',
                 'status': 'done', 'commit': census_sha},
            ],
            PLAN_TASK_TEXT_FP_KEY: self._task_text_fp(),
        }
        self.run.workflow.initial_plan = copy.deepcopy(self.plan)

    def _task_text_fp(self) -> str:
        """The fingerprint the prior dispatch's plan was authored against: this run's task text."""
        task = self.run.workflow.task
        return task_text_fingerprint(task.get('description'), task.get('details'))

    def main_file(self, name: str) -> str:
        return subprocess.run(
            ['git', 'show', f'main:{name}'], cwd=self.repo, capture_output=True, text=True, check=True,
        ).stdout

    def implementer_turns_before_the_first_merge_submission(self) -> int:
        store = self.run.event_store
        merges = [row['id'] for row in store.fetch_events_by_type(EventType.merge_queued)]
        assert merges
        return sum(
            1 for row in store.fetch_events_by_type(EventType.invocation_end)
            if row['role'] == 'implementer' and row['id'] < merges[0]
        )


@pytest.mark.asyncio
class TestARecoveredRunMakesTheGrantedEdit:
    async def test_the_implementer_makes_the_granted_edit_before_the_merge(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        scene = _RecoveredRun(tmp_path, monkeypatch)
        await scene.make_the_prior_dispatch()

        assert await scene.run.run() == WorkflowOutcome.DONE

        assert scene.stub.calls.count('architect') == 0
        assert len(scene.briefing.implementer_plans) == 1
        handed = scene.briefing.implementer_plans[0]
        assert _pending_ids(handed) == [scene.grant_step_id]
        assert [step['files'] for step in _steps_of_grant(handed, scene.escalation_id)] == [['lib.py']]
        assert scene.implementer_turns_before_the_first_merge_submission() == 1
        assert 'farewell' in scene.main_file('lib.py')

    async def test_a_merge_retry_stamp_does_not_skip_the_unmade_granted_edit(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        scene = _RecoveredRun(tmp_path, monkeypatch)
        worktree = await scene.make_the_prior_dispatch()
        prior_artifacts = TaskArtifacts.for_task(worktree, TASK_ID)
        prior_artifacts.init(TASK_ID, 'X', 'Y')
        prior_artifacts.write_plan(copy.deepcopy(scene.plan))
        head = subprocess.run(
            ['git', 'rev-parse', 'HEAD'], cwd=worktree, capture_output=True, text=True, check=True,
        ).stdout.strip()
        scene.run.workflow.task['metadata'] = {
            **scene.run.workflow.task['metadata'],
            'merge_retry_pending': {
                'branch_head': head, 'base_sha': 'main', 'resolved_at': '2026-11-14T21:38:13+00:00',
            },
        }

        assert await scene.run.run() == WorkflowOutcome.DONE

        assert scene.stub.calls.count('architect') == 0
        assert [_pending_ids(plan) for plan in scene.briefing.implementer_plans] == [[scene.grant_step_id]]
        assert scene.implementer_turns_before_the_first_merge_submission() == 1
        assert 'farewell' in scene.main_file('lib.py')


class _ClosingAgentStub(AgentStub):
    """An implementer that closes each pending grant step by citing the census step, editing nothing."""

    async def _implementer(self, cwd: Path) -> AgentResult:
        artifacts = agent_side_artifacts(cwd)
        closed = [
            _close_grant_step_unchanged(artifacts, step['id'], _CENSUS_STEP, _CENSUS_REASON)
            for step in artifacts.get_pending_steps()
            if step['id'].startswith(GRANT_STEP_ID_PREFIX)
        ]
        assert all(result['status'] == 'ok' for result in closed), closed
        return AgentResult(success=True, output=f'Closed {len(closed)} grant step(s)')


@pytest.mark.asyncio
class TestARecoveredRunClosesACensusedGrant:
    async def test_a_grant_the_census_found_unneeded_is_closed_and_the_branch_merges(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        scene = _RecoveredRun(tmp_path, monkeypatch, stub=_ClosingAgentStub())
        await scene.make_a_census_confirmed_dispatch()
        seeded_lib = scene.main_file('lib.py')

        assert await scene.run.run() == WorkflowOutcome.DONE

        assert scene.stub.calls.count('architect') == 0
        assert scene.implementer_turns_before_the_first_merge_submission() == 1
        assert scene.main_file('lib.py') == seeded_lib
        worktree = scene.run.workflow.worktree
        assert worktree is not None
        final_plan = agent_side_artifacts(worktree).read_plan()
        assert 'lib.py' not in final_plan['files']
        assert [
            (drop['path'], drop['confirmed_by_step'], drop['grant_step']) for drop in final_plan['dropped_files']
        ] == [('lib.py', _CENSUS_STEP, scene.grant_step_id)]


class _Scene:
    def __init__(self, workflow: TaskWorkflow, artifacts: TaskArtifacts, queue: EscalationQueue,
                 escalation_id: str, invoke: AsyncMock, build_prompt: AsyncMock) -> None:
        self.workflow = workflow
        self.artifacts = artifacts
        self.queue = queue
        self.escalation_id = escalation_id
        self.invoke = invoke
        self.build_prompt = build_prompt
        self.grant_step_id = GRANT_STEP_ID_PREFIX + escalation_id

    def grant_steps(self) -> list[dict]:
        return _steps_of_grant(self.artifacts.read_plan(), self.escalation_id)

    def handed_plans(self) -> list[dict]:
        return [call.args[0] for call in self.build_prompt.call_args_list]

    def execute_skips(self) -> list[dict]:
        store = self.workflow.event_store
        assert isinstance(store, _RecordingEventStore)
        return [data for kind, data in store.events if kind == 'phase_skipped' and data['data'].get('reason') == 'no_pending_steps']


async def _scene(tmp_path: Path, *, touch_lib_on_branch: bool = False, branch_commits: bool = True,
                 step_2_done: bool = True, plan_files: tuple[str, ...] = ('red.py', 'impl.py', 'lib.py'),
                 edits: dict[str, str] | None = None, census_step: bool = False) -> _Scene:
    """Task 42 with a granted lib.py; each implementer turn edits the file *edits* maps its first pending step to.

    A grant step always edits lib.py. *census_step* adds a done step whose commit leaves lib.py alone.
    """
    repo = seed_repo(tmp_path / 'repo', LIB_VARIABLE_SEED)
    config = OrchestratorConfig(
        project_root=repo,
        git=GitConfig(main_branch='main', branch_prefix='task/', remote='origin', worktree_dir='.worktrees'),
    )
    git_ops = _make_git_ops(repo)
    queue = EscalationQueue(tmp_path / 'queue')
    workflow = TaskWorkflow(
        assignment=TaskAssignment(
            task_id=TASK_ID,
            task={'id': TASK_ID, 'title': 'X', 'description': '', 'status': 'pending',
                  'metadata': {'files': ['red.py', 'impl.py']}, 'dependencies': []},
            modules=['lib'],
        ),
        config=config, git_ops=git_ops,
        scheduler=MagicMock(), briefing=MagicMock(), mcp=MagicMock(),
        escalation_queue=queue,
    )
    wt_info = await git_ops.create_worktree(TASK_ID)
    worktree = wt_info.path
    workflow.worktree = worktree
    artifacts = TaskArtifacts(worktree)
    artifacts.init(TASK_ID, 'X', 'desc')
    artifacts.update_base_commit(wt_info.base_commit)
    workflow.artifacts = artifacts
    workflow.event_store = _RecordingEventStore()

    async def _commit(name: str, text: str, message: str) -> str | None:
        (worktree / name).write_text(text)
        return await git_ops.commit(worktree, message)

    step_shas: list[str | None] = [None, None]
    if branch_commits:
        step_shas = [await _commit('red.py', 'def test_x(): assert True\n', 'test: RED — x'),
                     await _commit('impl.py', 'y = 2\n', 'feat: GREEN — x')]
        assert all(step_shas)
    if touch_lib_on_branch:
        assert await _commit('lib.py', 'x = 3\n', 'feat: lib edit made by the resumed implementer')
    census = [{'id': _CENSUS_STEP, 'type': 'impl', 'description': 'census lib.py', 'status': 'pending',
               'commit': None}] if census_step else []
    artifacts.write_plan({
        'task_id': TASK_ID, 'title': 'X', 'analysis': 'A', 'files': ['red.py', 'impl.py'], 'prerequisites': [],
        'steps': [
            {'id': 'step-1', 'type': 'test', 'description': 'red', 'status': 'pending', 'commit': None},
            {'id': 'step-2', 'type': 'impl', 'description': 'green', 'status': 'pending', 'commit': None},
            *census,
        ],
    })
    artifacts.confirm_injected_plan()
    artifacts.stamp_plan_provenance(workflow.session_id)
    artifacts.update_step_status('step-1', 'done', step_shas[0])
    if step_2_done:
        artifacts.update_step_status('step-2', 'done', step_shas[1])
    if census_step:
        artifacts.update_step_status(_CENSUS_STEP, 'done', _empty_commit(worktree, 'census: lib.py needs no change'))

    escalation_id = _resolve_grant(queue, 'lib.py')
    artifacts.set_plan_files(list(plan_files), workflow.session_id)
    workflow.plan = artifacts.read_plan()

    build_prompt = AsyncMock(return_value='impl')
    workflow.briefing.build_implementer_prompt = build_prompt
    workflow._check_escalations = MagicMock(return_value=[])
    invoke = AsyncMock()
    workflow._invoke = invoke
    scene = _Scene(workflow, artifacts, queue, escalation_id, invoke, build_prompt)
    edit_for_step = {**(edits or {}), scene.grant_step_id: 'lib.py'}

    async def _implement_the_first_pending_step(_role, build, *_args, **_kwargs) -> AgentResult:
        await build()
        step_id = artifacts.get_pending_steps()[0]['id']
        sha = await _commit(edit_for_step[step_id], f'edited_by = {step_id!r}\n', f'feat: {step_id}')
        artifacts.update_step_status(step_id, 'done', sha)
        return AgentResult(success=True, output='')

    invoke.side_effect = _implement_the_first_pending_step
    return scene


@pytest.mark.asyncio
class TestUnmadeGrantEditReachesTheImplementer:
    async def test_a_finished_plan_with_an_untouched_granted_file_runs_the_implementer(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path)
        assert scene.artifacts.get_pending_steps() == []

        outcome = await scene.workflow._execute_iterations()

        assert outcome == WorkflowOutcome.DONE
        assert scene.invoke.await_count == 1
        [handed_plan] = scene.handed_plans()
        grant_steps = _steps_of_grant(handed_plan, scene.escalation_id)
        assert [(step['id'], step['status'], step['files']) for step in grant_steps] == [
            (scene.grant_step_id, 'pending', ['lib.py']),
        ]
        assert _RESOLUTION in grant_steps[0]['description']
        assert scene.execute_skips() == []

    async def test_a_planned_step_still_pending_runs_before_any_grant_step(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, step_2_done=False, edits={'step-2': 'impl.py'})

        await scene.workflow._execute_iterations()

        assert [_pending_ids(plan) for plan in scene.handed_plans()] == [['step-2'], [scene.grant_step_id]]
        assert [step['status'] for step in scene.grant_steps()] == ['done']

    async def test_a_planned_step_that_makes_the_granted_edit_leaves_no_grant_step(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, step_2_done=False, edits={'step-2': 'lib.py'})

        await scene.workflow._execute_iterations()

        assert [_pending_ids(plan) for plan in scene.handed_plans()] == [['step-2']]
        assert scene.grant_steps() == []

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

    async def test_the_implementer_closes_a_grant_step_a_census_step_confirmed(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, census_step=True)
        census_commit = next(
            step['commit'] for step in scene.artifacts.read_plan()['steps'] if step['id'] == _CENSUS_STEP
        )

        async def _close_instead_of_editing(_role, build, *_args, **_kwargs) -> AgentResult:
            await build()
            [step] = scene.artifacts.get_pending_steps()
            result = _close_grant_step_unchanged(scene.artifacts, step['id'], _CENSUS_STEP, _CENSUS_REASON)
            assert result['status'] == 'ok', result
            return AgentResult(success=True, output='')

        scene.invoke.side_effect = _close_instead_of_editing

        outcome = await scene.workflow._execute_iterations()

        assert outcome == WorkflowOutcome.DONE
        assert scene.invoke.await_count == 1
        [grant_step] = scene.grant_steps()
        assert (grant_step['status'], grant_step['commit']) == ('done', census_commit)
        assert [(drop['path'], drop['reason']) for drop in scene.artifacts.read_plan()['dropped_files']] == [
            ('lib.py', _CENSUS_REASON),
        ]

        await scene.workflow._execute_iterations()

        assert len(scene.grant_steps()) == 1
        assert scene.invoke.await_count == 1

    async def test_a_granted_file_dropped_from_plan_files_is_not_demanded(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, plan_files=('red.py', 'impl.py'))

        await scene.workflow._execute_iterations()

        assert scene.grant_steps() == []
        assert scene.invoke.await_count == 0

    async def test_an_unreadable_touched_set_adds_no_step(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, branch_commits=False)
        scene.artifacts.update_base_commit('f' * 40)

        outcome = await scene.workflow._execute_iterations()

        assert outcome == WorkflowOutcome.DONE
        assert scene.grant_steps() == []
        assert scene.invoke.await_count == 0
        assert len(scene.execute_skips()) == 1

    async def test_a_failed_check_leaves_execute_as_it_was(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        scene = await _scene(tmp_path)

        def _unreadable(*_args, **_kwargs):
            raise OSError('escalation queue unreadable')

        monkeypatch.setattr(scene.queue, 'get_by_task', _unreadable)

        outcome = await scene.workflow._execute_iterations()

        assert outcome == WorkflowOutcome.DONE
        assert scene.grant_steps() == []
        assert scene.invoke.await_count == 0
        assert len(scene.execute_skips()) == 1

    async def test_no_escalation_queue_leaves_the_plan_unchanged(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path)
        scene.workflow.escalation_queue = None
        plan_before = scene.artifacts.read_plan()

        await scene.workflow._execute_iterations()

        assert scene.artifacts.read_plan()['steps'] == plan_before['steps']
        assert scene.invoke.await_count == 0
