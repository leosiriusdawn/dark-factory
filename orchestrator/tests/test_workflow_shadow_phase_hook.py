"""The workflow reports every raw machine move to its shadow coordinator (task 5388).

A phase move happens in one place inside the workflow. With a
``shadow_coordinator`` it tells that sink ``(task_id, prev, new)`` after the
phase events are written, and applies no shadow policy of its own: deciding
which move is a phase edge is the coordinator's job
(``shadow_open_policy.py::phase_edges``). A sink that raises never breaks a run.

Every test drives a whole ``TaskWorkflow.run()``. The workflow is real and
built through ``build_workflow`` with an eval-mode MCP stub and a real
``EventStore``, in a repo of its own; only the agent subprocess, memory recall
and scoped verification are faked, and the run has no merge queue. Nothing
here imports a merge-lane module, so the lane ratchet does not count this
file.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from _eval_config_lookup import named_eval_config
from _workflow_helpers import (
    AgentStub,
    FakeScheduler,
    _derive_meta_root_like_production,
    _init_repo,
    _make_git_ops,
)

from orchestrator.agents import memory_recall
from orchestrator.agents.briefing import BriefingAssembler
from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.evals.runner import build_eval_orch_config, eval_mcp_lifecycle
from orchestrator.event_store import EventStore, EventType
from orchestrator.scheduler import TaskAssignment
from orchestrator.verify import VerifyResult
from orchestrator.workflow import TaskWorkflow, build_workflow
from orchestrator.workflow_types import TerminalReport, WorkflowState

pytestmark = [pytest.mark.usefixtures(
    'code_default_config', _derive_meta_root_like_production.__name__,
), pytest.mark.medium, pytest.mark.asyncio]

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


def entered_phases(store: EventStore) -> list[str]:
    return [phase for kind, phase in phase_rows(store) if kind == 'phase_enter']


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
    orch: OrchestratorConfig, store: EventStore, sink=None, *, plan: dict | None = None,
) -> TaskWorkflow:
    extra = {} if sink is None else {'shadow_coordinator': sink}
    return build_workflow(
        assignment=_assignment(plan),
        config=orch,
        git_ops=_make_git_ops(orch.project_root),
        scheduler=FakeScheduler(),
        briefing=BriefingAssembler(orch),
        mcp=eval_mcp_lifecycle(orch),
        event_store=store,
        initial_plan=plan,
        **extra,
    )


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


@dataclass(frozen=True)
class Run:
    workflow: TaskWorkflow
    report: TerminalReport
    store: EventStore


async def _run(
    root: Path, monkeypatch: pytest.MonkeyPatch,
    make_sink: Callable[[EventStore], object] | None = None, *, plan: dict | None = None,
) -> Run:
    """Drive one whole ``run()`` in a repo of its own under *root*."""
    repo = root / 'repo'
    repo.mkdir(parents=True)
    _init_repo(repo)
    orch = build_eval_orch_config(
        named_eval_config('claude-sonnet-max'),
        {'id': TASK_ID, 'project_root': str(repo)},
        base_config=_plain_config(repo),
    )
    store = EventStore(root / 'runs.db', run_id=f'run-{root.name}')
    sink = None if make_sink is None else make_sink(store)
    workflow = _workflow(orch, store, sink, plan=plan)
    if isinstance(sink, RecordingSink):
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
    report = await workflow.run()
    return Run(workflow=workflow, report=report, store=store)


async def _recorded_run(
    root: Path, monkeypatch: pytest.MonkeyPatch, *, plan: dict | None = None,
) -> tuple[Run, RecordingSink]:
    sinks: list[RecordingSink] = []

    def make_sink(store: EventStore) -> RecordingSink:
        sinks.append(RecordingSink(store))
        return sinks[-1]

    run = await _run(root, monkeypatch, make_sink, plan=plan)
    return run, sinks[0]


class TestRawMovesReachTheSink:
    async def test_the_task_start_self_move_is_reported_unfiltered(self, tmp_path, monkeypatch):
        _, sink = await _recorded_run(tmp_path / 'architect', monkeypatch)

        first = sink.seen[0]
        assert (first.task_id, first.prev, first.new) == (TASK_ID, PLAN, PLAN)

    async def test_every_entered_phase_is_reported_once_after_its_rows(
        self, tmp_path, monkeypatch,
    ):
        run, sink = await _recorded_run(tmp_path / 'planned', monkeypatch, plan=_initial_plan())

        assert [s.new.value for s in sink.seen] == entered_phases(run.store)
        for move in sink.seen:
            assert move.phase_rows_at_call[-1] == ('phase_enter', move.new.value)


class TestASinkCannotBreakARun:
    async def test_a_raising_sink_is_logged_and_the_run_is_unchanged(
        self, tmp_path, monkeypatch, caplog,
    ):
        raising = RaisingSink()
        with caplog.at_level(logging.WARNING, logger='orchestrator.workflow'):
            observed = await _run(
                tmp_path / 'raising', monkeypatch, lambda store: raising, plan=_initial_plan(),
            )
        plain = await _run(tmp_path / 'plain', monkeypatch, plan=_initial_plan())

        assert observed.report.outcome == plain.report.outcome
        assert phase_rows(observed.store) == phase_rows(plain.store)
        assert raising.calls == len(entered_phases(observed.store))
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert any(r.exc_info and r.exc_info[0] is RuntimeError for r in warnings)


class TestNoSinkIsTheOldBehaviour:
    async def test_without_a_sink_the_events_are_identical(self, tmp_path, monkeypatch):
        observed, _ = await _recorded_run(tmp_path / 'with', monkeypatch, plan=_initial_plan())
        plain = await _run(tmp_path / 'without', monkeypatch, plan=_initial_plan())

        assert plain.workflow.shadow_coordinator is None
        assert phase_rows(plain.store) == phase_rows(observed.store)


async def test_a_run_from_an_initial_plan_reports_leaving_planning_after_both_phase_rows(
    tmp_path, monkeypatch,
):
    _, sink = await _recorded_run(tmp_path / 'initial-plan', monkeypatch, plan=_initial_plan())

    first = sink.seen[0]
    assert (first.task_id, first.prev, first.new) == (TASK_ID, PLAN, EXECUTE)
    assert first.phase_rows_at_call == (('phase_exit', 'plan'), ('phase_enter', 'execute'))
    assert first.plan_on_disk is True
