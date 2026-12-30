"""A retired steward's counters survive on the workflow's metrics (task 5353).

``TaskWorkflow._stop_and_clear_steward`` retires a steward mid-run at several
sites (the merge-entry gate's exits, a wait give-up, a park), and the
terminal cleanup stops the steward still live at exit.  The dispatch's
``task_results`` row reads ``steward_invocations`` and ``steward_cost_usd``
from ``WorkflowMetrics``, so every retirement must fold the retiring
steward's counters there before the reference is cleared.  Otherwise a
dispatch whose steward ran and was retired before exit reports 0.
"""

from __future__ import annotations

import logging
from pathlib import Path
from types import SimpleNamespace

import pytest
from _merge_phase_fixtures import (
    _build_workflow,
    _make_advanced_worktree,
    _stub_merge_internals,
    _submit_gating_l0,
    _wire_resolve_callback,
)
from _merge_phase_fixtures import config as config
from _merge_phase_fixtures import git_ops as git_ops
from _merge_phase_fixtures import git_repo as git_repo
from _merge_phase_fixtures import task_assignment as task_assignment
from _orch_helpers import wait_responsive
from _workflow_helpers import _make_resolving_steward
from escalation.queue import EscalationQueue

from orchestrator.steward import StewardMetrics
from orchestrator.workflow import TaskWorkflow

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]


def _counting_resolving_steward(queue: EscalationQueue, task_id: str) -> type:
    """The shared resolving steward double, carrying the counters a real steward keeps."""

    class _CountingSteward(_make_resolving_steward(queue, task_id)):
        def __init__(self, wt_path: Path, cfg_dir: Path) -> None:
            super().__init__(wt_path, cfg_dir)
            self.metrics = StewardMetrics(invocations=2, total_cost_usd=1.5)

    return _CountingSteward


async def _no_op() -> None:
    return None


async def _stop_that_fails() -> None:
    raise RuntimeError('the agent process group would not die')


def _stub_terminal_side_effects(workflow: TaskWorkflow, monkeypatch: pytest.MonkeyPatch) -> None:
    """Neutralise the terminal cleanups that touch disk or git, leaving stop_steward real."""

    async def _cleanup_worktree() -> None:
        return None

    def _cleanup_config() -> None:
        return None

    async def _release_lane(_task_id: str) -> bool:
        return True

    monkeypatch.setattr(workflow, '_maybe_cleanup_done_worktree', _cleanup_worktree)
    monkeypatch.setattr(workflow, '_cleanup_config_dir', _cleanup_config)
    monkeypatch.setattr(workflow.git_ops, 'release_lane_for_terminal_task', _release_lane)


async def _run_terminal_cleanups(workflow: TaskWorkflow) -> None:
    for _name, fn in workflow._on_terminal_cleanups():
        await fn(None)


def _workflow_at_exit(
    config, git_ops, task_assignment, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    steward: object,
) -> TaskWorkflow:
    wf, _scheduler = _build_workflow(
        config, git_ops, task_assignment, EscalationQueue(tmp_path / 'queue'), tmp_path,
    )
    _stub_terminal_side_effects(wf, monkeypatch)
    wf._steward = steward
    return wf


async def test_a_steward_retired_at_the_merge_gate_keeps_its_invocations_on_the_metrics(
    config, git_ops, task_assignment, monkeypatch, tmp_path,
):
    queue = EscalationQueue(tmp_path / 'queue')
    task_id = task_assignment.task_id
    worktree = await _make_advanced_worktree(git_ops, task_id)
    wf, _scheduler = _build_workflow(config, git_ops, task_assignment, queue, worktree)
    _wire_resolve_callback(queue, wf)
    _stub_merge_internals(wf, monkeypatch)
    _submit_gating_l0(queue, task_id)
    wf._steward_factory = _counting_resolving_steward(queue, task_id)

    await wait_responsive(
        wf._run_merge_phase(f'task/{task_id}'), label='merge phase past the cleared gate',
    )

    assert wf._steward is None, 'the gate-cleared exit retires the steward before the merge tail'
    assert wf.metrics.steward_invocations == 2
    assert wf.metrics.steward_cost_usd == pytest.approx(1.5)


async def test_the_steward_live_at_exit_is_folded_by_terminal_cleanup(
    config, git_ops, task_assignment, tmp_path, monkeypatch,
):
    wf = _workflow_at_exit(
        config, git_ops, task_assignment, tmp_path, monkeypatch,
        SimpleNamespace(stop=_no_op, metrics=StewardMetrics(invocations=3, total_cost_usd=0.75)),
    )
    # An earlier steward this dispatch already retired.
    wf.metrics.steward_invocations = 2
    wf.metrics.steward_cost_usd = 1.5

    await _run_terminal_cleanups(wf)

    assert wf.metrics.steward_invocations == 5
    assert wf.metrics.steward_cost_usd == pytest.approx(2.25)
    assert wf._steward is None


async def test_a_steward_without_counters_folds_nothing(
    config, git_ops, task_assignment, tmp_path, monkeypatch,
):
    wf = _workflow_at_exit(
        config, git_ops, task_assignment, tmp_path, monkeypatch, SimpleNamespace(stop=_no_op),
    )

    await _run_terminal_cleanups(wf)

    assert wf.metrics.steward_invocations == 0
    assert wf.metrics.steward_cost_usd == 0.0
    assert wf._steward is None


async def test_a_failing_steward_stop_is_logged_and_its_counters_still_fold(
    config, git_ops, task_assignment, tmp_path, monkeypatch, caplog,
):
    wf = _workflow_at_exit(
        config, git_ops, task_assignment, tmp_path, monkeypatch,
        SimpleNamespace(
            stop=_stop_that_fails, metrics=StewardMetrics(invocations=1, total_cost_usd=0.5),
        ),
    )

    with caplog.at_level(logging.WARNING, logger='orchestrator.workflow'):
        await _run_terminal_cleanups(wf)

    assert wf.metrics.steward_invocations == 1
    assert wf.metrics.steward_cost_usd == pytest.approx(0.5)
    assert wf._steward is None
    failures = [
        record for record in caplog.records
        if record.levelno == logging.WARNING and record.exc_info is not None
        and 'stopping the steward failed' in record.getMessage()
    ]
    assert len(failures) == 1, 'a steward stop that raised must leave a warning with its traceback'
    assert task_assignment.task_id in failures[0].getMessage()
