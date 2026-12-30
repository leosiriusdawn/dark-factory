"""A cancelled eval cell still delivers its plan-tools markup outbox (task 9810).

``orchestrator/src/orchestrator/evals/architect_eval.py::_ArchitectCall._ask``
delivers what the sandboxed architect's plan-tools spooled on a worker thread
in its ``finally``, because the filing door refuses a blocking filing on a
thread running an event loop. It awaits that hop under ``asyncio.shield``, as
the workflow's relay does, so a cancellation that arrives while the job is
still queued does not drop the cell's entries.

``test_eval_architect_sandbox.py`` pins that an uncancelled cell delivers.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from _git_checkouts import main_checkout_with_lane
from _held_worker import install_held_worker
from _markup_helpers import closer
from _markup_records import residue_record
from _markup_sink_rig import LossRecorder
from escalation.queue import EscalationQueue
from shared.cli_result import AgentResult
from shared.project_layout import escalation_queue_dir

from orchestrator.artifacts import MARKUP_OUTBOX
from orchestrator.config import OrchestratorConfig, SandboxConfig
from orchestrator.evals.architect_eval import (
    ArchitectEvalDeps,
    invoke_architect,
    open_eval_artifacts,
)
from orchestrator.evals.configs import EvalConfig
from orchestrator.evals.results import ResultStore
from orchestrator.mcp import markup_outbox, plan_tools

pytestmark = pytest.mark.medium

SPEC = plan_tools.MARKUP_SINK_SPEC


@pytest.mark.asyncio
async def test_a_cancellation_while_the_delivery_is_queued_does_not_skip_it(
    tmp_path: Path, monkeypatch,
):
    """The row holds the loop's only worker until the delivery is queued behind it, then cancels the cell."""
    monkeypatch.setenv('HOME', str(tmp_path / 'home'))
    worker = install_held_worker()
    checkout, worktree = main_checkout_with_lane(tmp_path)
    outbox = markup_outbox.MarkupOutbox(
        open_eval_artifacts(worktree).artifact_path(MARKUP_OUTBOX), SPEC,
    )

    async def spool_then_hold(*_args: object, **_kwargs: object) -> AgentResult:
        """The architect's plan-tools spools one residue; then the worker is held for the relay."""
        sink = markup_outbox.outbox_escalation_sink(
            outbox, worktree=worktree, subject_task_id=lambda: '9810', loss_sink=LossRecorder(),
        )
        assert await sink(residue_record('leaked ' + closer('decision'))) is not None
        worker.hold()
        return AgentResult(success=True, output='')

    deps = ArchitectEvalDeps(
        store=ResultStore(tmp_path / 'results'),
        create_worktree=AsyncMock(return_value=(worktree, 'run-abc')),
        cleanup_worktree=AsyncMock(),
        build_prompt=AsyncMock(return_value='ARCH PROMPT'),
        cap_retry=spool_then_hold,
    )
    task = {
        'id': 'df_task_9810',
        'project_root': str(checkout),
        'pre_task_commit': 'HEAD',
        'task_definition': {'title': 'Widget', 'description': 'implement the widget'},
    }
    orch = OrchestratorConfig(
        project_root=checkout, sandbox=SandboxConfig(enabled=True, backend='none'),
    )

    try:
        cell = asyncio.create_task(invoke_architect(
            task, EvalConfig('probe', 'claude', 'sonnet', 'high'), deps,
            build_orch_config=lambda: orch, usage_gate=None, timeout_minutes=60,
        ))
        await worker.job_queued.wait()
        cell.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cell
    finally:
        worker.release()

    assert worker.queued is not None
    assert not worker.queued.cancelled(), 'the cancellation dropped the queued delivery'
    await asyncio.wrap_future(worker.queued)
    queue = EscalationQueue(escalation_queue_dir(checkout.resolve()))
    assert len(queue.get_by_task(SPEC.residue_anchor_task_id, status='pending')) == 1
    assert sorted(outbox.records_dir.glob('*.json')) == []
