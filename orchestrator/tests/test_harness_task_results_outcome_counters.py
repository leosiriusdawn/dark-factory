"""task_results' outcome counters round-trip from the workflow to the persisted row (task 5353).

Each test drives the real ``Harness._run_slot`` with a stub workflow that
returns a given ``TerminalReport`` and carries a real ``WorkflowMetrics``,
persists the resulting ``TaskReport`` through a real ``RunStore``, and reads
the ``task_results`` row back.  The columns covered are the ones this task
owns: ``steward_invocations``, ``steward_cost_usd``, ``verify_attempts``,
``block_reason`` and ``block_phase``.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import NamedTuple
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from orchestrator.event_store import EventStore
from orchestrator.harness import Harness
from orchestrator.run_reports import TaskReport
from orchestrator.run_store import RunStore
from orchestrator.slot_lease import SlotLease
from orchestrator.workflow import TerminalReport, WorkflowMetrics, WorkflowOutcome, WorkflowState

pytestmark = pytest.mark.asyncio

TASK_ID = '5353'
RUN_ID = 'run-5353'


class _Row(NamedTuple):
    steward_invocations: int
    steward_cost_usd: float
    verify_attempts: int
    block_reason: str
    block_phase: str


class _Rig(NamedTuple):
    harness: Harness
    events: EventStore
    db_path: Path


def _rig(tmp_path: Path, mock_orch_config: MagicMock) -> _Rig:
    db_path = tmp_path / 'runs.db'
    events = EventStore(db_path, RUN_ID)
    store = RunStore(db_path)
    store.start_run(RUN_ID, 'dark_factory', '2026-12-21T00:00:00+00:00')
    mock_orch_config.fused_memory.project_id = 'dark_factory'
    with (
        patch('orchestrator.harness.McpLifecycle'),
        patch('orchestrator.harness.OverrideStore'),
        patch('orchestrator.harness.Scheduler'),
        patch('orchestrator.harness.BriefingAssembler'),
    ):
        h = Harness(mock_orch_config)
    h.scheduler = MagicMock()
    h.scheduler.is_deterministic = MagicMock(return_value=False)
    h.scheduler.get_status = AsyncMock(return_value='in-progress')
    h.scheduler.set_task_status = AsyncMock()
    h.scheduler.get_task = AsyncMock(return_value={'id': TASK_ID, 'metadata': {}})
    h.scheduler.update_task = AsyncMock(return_value=True)
    h.scheduler.release = MagicMock()
    h._run_store = store
    h._run_id = RUN_ID
    h.event_store = events
    return _Rig(h, events, db_path)


def _stub_workflow(terminal_report: TerminalReport, metrics: WorkflowMetrics) -> AsyncMock:
    """A finished workflow double whose ``run`` returns *terminal_report*, carrying real *metrics*."""
    workflow = AsyncMock()
    workflow.artifacts = None
    workflow.run = AsyncMock(return_value=terminal_report)
    workflow.state = WorkflowState.DONE
    workflow.metrics = metrics
    workflow._steward = None
    return workflow


async def _run_and_persist(
    rig: _Rig, terminal_report: TerminalReport, metrics: WorkflowMetrics,
) -> TaskReport:
    assignment = MagicMock()
    assignment.task_id = TASK_ID
    assignment.task = {'title': 'outcome counters'}
    with patch(
        'orchestrator.harness.build_workflow',
        return_value=_stub_workflow(terminal_report, metrics),
    ):
        report = await rig.harness._run_slot(
            assignment, SlotLease(TASK_ID, rig.harness.scheduler, MagicMock()),
        )
    assert report is not None
    rig.harness._persist_task_result(report)
    return report


def _persisted_row(db_path: Path) -> _Row:
    conn = sqlite3.connect(str(db_path))
    try:
        row = conn.execute(
            'SELECT steward_invocations, steward_cost_usd, verify_attempts, '
            'block_reason, block_phase FROM task_results WHERE run_id = ? AND task_id = ?',
            (RUN_ID, TASK_ID),
        ).fetchone()
    finally:
        conn.close()
    assert row is not None, 'the slot must persist a task_results row'
    return _Row(*row)


def _completed_event_data(events: EventStore) -> dict:
    [completed] = [
        row for row in events.fetch_events_by_type('task_completed') if row['task_id'] == TASK_ID
    ]
    return completed['data']


def _done() -> TerminalReport:
    return TerminalReport(
        outcome=WorkflowOutcome.DONE, reason='', phase=WorkflowState.DONE, detail='', category=None,
    )


async def test_steward_totals_on_the_metrics_reach_the_row(
    tmp_path: Path, mock_orch_config: MagicMock,
) -> None:
    rig = _rig(tmp_path, mock_orch_config)

    report = await _run_and_persist(
        rig, _done(), WorkflowMetrics(steward_invocations=2, steward_cost_usd=1.5),
    )

    data = _completed_event_data(rig.events)
    row = _persisted_row(rig.db_path)
    assert report.steward_invocations == 2
    assert data['steward_invocations'] == 2
    assert data['steward_cost_usd'] == pytest.approx(1.5)
    assert row.steward_invocations == 2
    assert row.steward_cost_usd == pytest.approx(1.5)


async def test_a_cancelled_run_persists_its_interrupted_phase(
    tmp_path: Path, mock_orch_config: MagicMock,
) -> None:
    rig = _rig(tmp_path, mock_orch_config)
    cancelled = TerminalReport(
        outcome=WorkflowOutcome.CANCELLED, reason='', phase=WorkflowState.CANCELLED, detail='',
        category=None, blocked_from_phase=WorkflowState.VERIFY, hard_cancelled=True,
    )

    await _run_and_persist(rig, cancelled, WorkflowMetrics())

    assert _persisted_row(rig.db_path).block_phase == 'verify'


async def test_verify_attempts_on_the_metrics_reach_the_row(
    tmp_path: Path, mock_orch_config: MagicMock,
) -> None:
    rig = _rig(tmp_path, mock_orch_config)
    blocked = TerminalReport(
        outcome=WorkflowOutcome.BLOCKED, reason='verify failed', phase=WorkflowState.BLOCKED,
        detail='', category=None, blocked_from_phase=WorkflowState.VERIFY,
    )

    await _run_and_persist(rig, blocked, WorkflowMetrics(verify_attempts=5))

    row = _persisted_row(rig.db_path)
    assert row.verify_attempts == 5
    assert row.block_phase == 'verify'
