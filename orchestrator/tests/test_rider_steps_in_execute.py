"""EXECUTE and a carried rider's steps: they may stay undone without blocking the host (plans/followup-riders-prd.md §3 decision 13)."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _rider_plan_scene import R1, RiderPlanScene, make_scene
from shared.cli_result import AgentResult

from orchestrator.artifacts import TaskArtifacts
from orchestrator.workflow import WorkflowOutcome, WorkflowState

pytestmark = pytest.mark.medium

ITERATION_CAP = 2


def _step(step_id: str, **extra: Any) -> dict[str, Any]:
    return {'id': step_id, 'type': 'impl', 'description': step_id, 'status': 'pending', 'commit': None, **extra}


def _executing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, implement: Callable[[TaskArtifacts, int], None],
) -> RiderPlanScene:
    """A host at EXECUTE with one step of its own and one rider step; *implement* is each session's work, by its 1-based number."""
    f = make_scene(tmp_path, monkeypatch)
    f.config.max_execute_iterations = ITERATION_CAP
    f.config.judge_after_each_iteration = False
    f.config.inter_iteration_rebase = False
    f.config.plan_growth_revalidation_commits = 0
    f.stage_stamped_plan(
        _session_id=f.wf.session_id, steps=[_step('step-1'), _step('rider-1', rider_id=R1)],
    )
    f.wf.plan = f.plan()

    async def implementer(_role: Any, build_prompt: Any, *_args: Any, **_kwargs: Any) -> AgentResult:
        await build_prompt()
        implement(f.artifacts, f.invoke.await_count)
        return AgentResult(success=True, output='done')

    f.invoke.side_effect = implementer
    f.briefing.build_implementer_prompt = AsyncMock(return_value='IMPLEMENTER PROMPT')
    monkeypatch.setattr(f.wf, '_check_escalations', MagicMock(return_value=[]))
    monkeypatch.setattr(f.wf, '_get_head_commit', AsyncMock(return_value='head0000'))
    monkeypatch.setattr(f.wf, '_reconcile_done_step_commits', AsyncMock())
    f.wf.git_ops.has_uncommitted_work = AsyncMock(return_value=False)
    f.wf.git_ops.own_delta_cut = AsyncMock(return_value=None)
    return f


def _host_step_first(artifacts: TaskArtifacts, session: int) -> None:
    if session == 1:
        artifacts.update_step_status('step-1', 'done', 'c0ffee1')


def _pending(f: RiderPlanScene) -> list[str]:
    return [step['id'] for step in f.artifacts.get_pending_steps()]


@pytest.mark.asyncio
class TestRiderStepsAtTheIterationCap:
    async def test_only_rider_steps_left_ends_execute_done(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = _executing(tmp_path, monkeypatch, _host_step_first)

        assert await f.wf._execute_iterations() is WorkflowOutcome.DONE

        assert _pending(f) == ['rider-1']

    async def test_the_host_goes_on_to_verify(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        f = _executing(tmp_path, monkeypatch, _host_step_first)
        states: list[WorkflowState] = []

        async def verify(*_args: Any, **_kwargs: Any) -> WorkflowOutcome:
            states.append(f.wf.state)
            return WorkflowOutcome.ESCALATED

        monkeypatch.setattr(f.wf, '_verify_debugfix_loop', verify)

        assert await f.wf._execute_verify_review_loop() is WorkflowOutcome.ESCALATED

        assert states == [WorkflowState.VERIFY]

    async def test_a_host_step_left_too_blocks_as_before(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = _executing(tmp_path, monkeypatch, lambda _artifacts, _session: None)

        assert await f.wf._execute_iterations() is WorkflowOutcome.BLOCKED

        assert _pending(f) == ['step-1', 'rider-1']
        assert f.invoke.await_count == ITERATION_CAP

    async def test_below_the_cap_a_rider_step_still_gets_a_session(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def one_step_a_session(artifacts: TaskArtifacts, _session: int) -> None:
            artifacts.update_step_status(artifacts.get_pending_steps()[0]['id'], 'done', 'c0ffee1')

        f = _executing(tmp_path, monkeypatch, one_step_a_session)

        assert await f.wf._execute_iterations() is WorkflowOutcome.DONE

        assert f.invoke.await_count == 2
        assert _pending(f) == []
