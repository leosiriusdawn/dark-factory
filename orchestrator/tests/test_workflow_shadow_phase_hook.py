"""The workflow reports every raw machine move to its shadow coordinator (task 5388).

``TaskWorkflow._enter_phase`` is the one place a phase move happens. With a
``shadow_coordinator`` it tells that sink ``(task_id, prev, new)`` after the
phase events are written, and applies no shadow policy of its own: deciding
which move is a phase edge is the coordinator's job
(``shadow_eval.py::phase_edges``). A sink that raises never breaks the move.

The workflow is real and built through ``build_workflow`` with an eval-mode
MCP stub and a real ``EventStore``. Only the agent subprocess is faked, in the
one test that drives ``run()``.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from _eval_config_lookup import named_eval_config
from _merge_lane_fakes import lane_scene_config
from _workflow_helpers import (
    AgentStub,
    FakeScheduler,
    _derive_meta_root_like_production,
    _init_repo,
)

from orchestrator.agents import memory_recall
from orchestrator.agents.briefing import BriefingAssembler
from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.evals.runner import build_eval_orch_config, eval_mcp_lifecycle
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane import MergeLane
from orchestrator.scheduler import TaskAssignment
from orchestrator.verify import VerifyResult
from orchestrator.workflow import TaskWorkflow, build_workflow
from orchestrator.workflow_types import IllegalTransition, WorkflowState

pytestmark = [pytest.mark.usefixtures(
    'code_default_config', _derive_meta_root_like_production.__name__,
), pytest.mark.medium]

TASK_ID = 'df_shadow_hook'
PLAN = WorkflowState.PLAN
EXECUTE = WorkflowState.EXECUTE


@dataclass(frozen=True)
class SeenMove:
    task_id: str
    prev: WorkflowState
    new: WorkflowState
    plan_on_disk: bool
    phase_rows_at_call: tuple[tuple[str, str], ...]


def phase_rows(store: EventStore) -> tuple[tuple[str, str], ...]:
    """Every phase_exit / phase_enter row of the run, in write order."""
    rows = [
        *store.fetch_events_by_type(EventType.phase_exit),
        *store.fetch_events_by_type(EventType.phase_enter),
    ]
    rows.sort(key=lambda row: row['id'])
    return tuple((row['event_type'], row['phase']) for row in rows)


class RecordingSink:
    """A shadow coordinator double that records each reported move."""

    def __init__(self, store: EventStore) -> None:
        self.store = store
        self.workflow: TaskWorkflow | None = None
        self.seen: list[SeenMove] = []

    def notify_transition(self, task_id: str, prev: WorkflowState, new: WorkflowState) -> None:
        self.seen.append(SeenMove(
            task_id=task_id, prev=prev, new=new,
            plan_on_disk=self._plan_on_disk(),
            phase_rows_at_call=phase_rows(self.store),
        ))

    def _plan_on_disk(self) -> bool:
        artifacts = self.workflow.artifacts if self.workflow is not None else None
        return artifacts is not None and artifacts.artifact_path('plan.json').exists()


class RaisingSink:
    def __init__(self) -> None:
        self.calls = 0

    def notify_transition(self, task_id: str, prev: WorkflowState, new: WorkflowState) -> None:
        self.calls += 1
        raise RuntimeError('shadow sink exploded')


def _assignment(plan: dict | None = None) -> TaskAssignment:
    files = (plan or {}).get('files', [])
    return TaskAssignment(
        task_id=TASK_ID,
        task={
            'id': TASK_ID,
            'title': 'Shadow hook task',
            'description': 'Reports its phase moves',
            'status': 'pending',
            'metadata': {'files': files},
            'dependencies': [],
        },
        modules=['lib'],
    )


def _plain_config(root: Path) -> OrchestratorConfig:
    return OrchestratorConfig(
        project_root=root, max_concurrent_tasks=1,
        git=GitConfig(main_branch='main', branch_prefix='task/', remote='origin',
                      worktree_dir='.worktrees'),
    )


def _workflow(
    orch: OrchestratorConfig, store: EventStore, sink=None, *,
    plan: dict | None = None, merge_queue: asyncio.Queue | None = None,
) -> TaskWorkflow:
    extra = {} if sink is None else {'shadow_coordinator': sink}
    return build_workflow(
        assignment=_assignment(plan),
        config=orch,
        git_ops=GitOps(orch.git, orch.project_root),
        scheduler=FakeScheduler(),
        briefing=BriefingAssembler(orch),
        mcp=eval_mcp_lifecycle(orch),
        event_store=store,
        initial_plan=plan,
        merge_queue=merge_queue,
        **extra,
    )


@pytest.fixture
def store(tmp_path: Path) -> EventStore:
    return EventStore(tmp_path / 'runs.db', run_id='run-hook')


class TestRawMovesReachTheSink:
    def test_leaving_planning_is_one_call_after_both_phase_rows(self, tmp_path, store):
        sink = RecordingSink(store)
        workflow = _workflow(_plain_config(tmp_path), store, sink)

        workflow._enter_phase(EXECUTE)

        assert [(s.task_id, s.prev, s.new) for s in sink.seen] == [(TASK_ID, PLAN, EXECUTE)]
        assert sink.seen[0].phase_rows_at_call == (
            ('phase_exit', 'plan'), ('phase_enter', 'execute'),
        )

    def test_the_task_start_self_move_is_reported_unfiltered(self, tmp_path, store):
        sink = RecordingSink(store)
        workflow = _workflow(_plain_config(tmp_path), store, sink)

        workflow._enter_phase(PLAN)

        assert [(s.task_id, s.prev, s.new) for s in sink.seen] == [(TASK_ID, PLAN, PLAN)]

    def test_an_illegal_move_is_not_reported(self, tmp_path, store):
        sink = RecordingSink(store)
        workflow = _workflow(_plain_config(tmp_path), store, sink)
        workflow.state = WorkflowState.DONE

        with pytest.raises(IllegalTransition):
            workflow._enter_phase(EXECUTE)

        assert sink.seen == []
        assert phase_rows(store) == ()


class TestASinkCannotBreakAMove:
    def test_a_raising_sink_is_logged_and_the_move_completes(self, tmp_path, store, caplog):
        sink = RaisingSink()
        workflow = _workflow(_plain_config(tmp_path), store, sink)

        with caplog.at_level(logging.WARNING, logger='orchestrator.workflow'):
            workflow._enter_phase(EXECUTE)

        assert sink.calls == 1
        assert workflow.state is EXECUTE
        assert phase_rows(store) == (('phase_exit', 'plan'), ('phase_enter', 'execute'))
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert any(r.exc_info and r.exc_info[0] is RuntimeError for r in warnings)


class TestNoSinkIsTheOldBehaviour:
    def test_without_a_sink_the_events_are_identical(self, tmp_path):
        with_sink = EventStore(tmp_path / 'with.db', run_id='run-with')
        without_sink = EventStore(tmp_path / 'without.db', run_id='run-without')
        sink = RecordingSink(with_sink)
        observed = _workflow(_plain_config(tmp_path), with_sink, sink)
        plain = _workflow(_plain_config(tmp_path), without_sink)

        for workflow in (observed, plain):
            workflow._enter_phase(PLAN)
            workflow._enter_phase(EXECUTE)

        assert plain.shadow_coordinator is None
        assert len(sink.seen) == 2
        assert phase_rows(without_sink) == phase_rows(with_sink)


def _item(item_id: str, kind: str) -> dict:
    return {'id': item_id, 'type': kind, 'description': f'{kind} {item_id}',
            'status': 'pending', 'commit': None}


def _initial_plan() -> dict:
    return {
        'task_id': TASK_ID,
        'title': 'Add farewell',
        'files': ['lib.py', 'test_lib.py'],
        'analysis': 'Add a farewell beside greet.',
        'prerequisites': [],
        'steps': [_item('step-1', 'test'), _item('step-2', 'impl')],
        'design_decisions': [],
        'reuse': [],
        '_finalized_at': '2026-01-01T00:00:00+00:00',
    }


@pytest.mark.asyncio
async def test_a_run_from_an_initial_plan_reports_leaving_planning_with_the_plan_on_disk(
    tmp_path, monkeypatch,
):
    repo = tmp_path / 'repo'
    repo.mkdir()
    _init_repo(repo)
    base = lane_scene_config(
        repo,
        GitConfig(main_branch='main', branch_prefix='task/', remote='origin',
                  worktree_dir='.worktrees'),
        max_concurrent_tasks=1,
    )
    orch = build_eval_orch_config(
        named_eval_config('claude-sonnet-max'),
        {'id': TASK_ID, 'project_root': str(repo)},
        base_config=base,
    )
    store = EventStore(tmp_path / 'runs.db', run_id='run-initial-plan')
    sink = RecordingSink(store)
    merge_queue: asyncio.Queue = asyncio.Queue()
    asyncio.create_task(
        MergeLane(GitOps(orch.git, orch.project_root), merge_queue).run(),
        name='test-merge-worker',
    )
    workflow = _workflow(orch, store, sink, plan=_initial_plan(), merge_queue=merge_queue)
    sink.workflow = workflow
    monkeypatch.setattr('orchestrator.workflow.invoke_agent', AgentStub().invoke_agent)
    monkeypatch.setattr(
        memory_recall, 'mcp_call',
        AsyncMock(side_effect=ConnectionRefusedError('null sentinel')),
    )
    monkeypatch.setattr(
        'orchestrator.workflow.run_scoped_verification',
        AsyncMock(return_value=VerifyResult(
            passed=True, test_output='OK', lint_output='', type_output='',
            summary='All checks passed',
        )),
    )

    await workflow.run()

    first = sink.seen[0]
    assert (first.task_id, first.prev, first.new) == (TASK_ID, PLAN, EXECUTE)
    assert first.plan_on_disk is True
