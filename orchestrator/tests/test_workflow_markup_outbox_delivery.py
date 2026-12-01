"""TaskWorkflow._invoke's finally delivers the plan-tools markup outbox (task 7927).

A sandboxed invocation's plan-tools cannot write the main checkout's
escalation queue, so it spools its markup escalation records under the task
root. The unsandboxed orchestrator files them when the invocation ends, beside
the transcript-archive producer hook and in the same shape: synchronous, run
on cancellation, never masking the in-flight outcome.

Reuses the _invoke-probe harness of test_transcript_archive_producer_hook.py:
a TaskWorkflow over a real worktree, with ``invoke_with_cap_retry`` patched to
act as the agent would. Here the agent's plan-tools spools one residue.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from _markup_helpers import closer, param_opener
from _markup_sink_rig import LossRecorder
from _workflow_helpers import (
    _config,
    _init_transcript_repo,
    _make_git_ops,
    _make_transcript_workflow,
    fixed_prompt,
)
from escalation.queue import EscalationQueue
from shared.mcp_markup_middleware import MARKUP_UNREPAIRABLE_ERROR_TYPE
from shared.project_layout import escalation_queue_dir

from orchestrator.agents.invoke import AgentResult
from orchestrator.agents.roles import SIMPLE_TASK
from orchestrator.artifacts import MARKUP_OUTBOX, TaskArtifacts
from orchestrator.git_ops import GitOps
from orchestrator.mcp import markup_outbox, plan_tools
from orchestrator.scheduler import TaskAssignment

TASK_ID = '42'
LEAKED = 'a decision ' + closer('decision') + param_opener('rationale') + 'swallowed'


@pytest.fixture
def git_repo(tmp_path: Path) -> Path:
    repo = tmp_path / 'repo'
    repo.mkdir()
    _init_transcript_repo(repo)
    return repo


@pytest.fixture
def git_ops(git_repo: Path) -> GitOps:
    return _make_git_ops(git_repo)


@pytest.fixture
def task_assignment() -> TaskAssignment:
    return TaskAssignment(
        task_id=TASK_ID,
        task={
            'id': TASK_ID,
            'title': 'X',
            'description': 'Y',
            'status': 'pending',
            'metadata': {'files': ['lib']},
            'dependencies': [],
        },
        modules=['lib'],
    )


def residue_record() -> dict[str, Any]:
    return {
        'error_type': MARKUP_UNREPAIRABLE_ERROR_TYPE,
        'tool': 'add_design_decision',
        'field': 'decision',
        'raw_value': LEAKED,
    }


async def workflow_with_artifacts(git_repo, git_ops, task_assignment):
    workflow, cwd = await _make_transcript_workflow(_config(git_repo), git_ops, task_assignment)
    workflow.artifacts = TaskArtifacts.for_task(cwd, TASK_ID)
    return workflow, cwd


async def invoke_simple_task(workflow, cwd: Path) -> AgentResult:
    return await workflow._invoke(SIMPLE_TASK, fixed_prompt('p'), cwd)


def outbox_of(workflow) -> markup_outbox.MarkupOutbox:
    return markup_outbox.MarkupOutbox(
        workflow.artifacts.artifact_path(MARKUP_OUTBOX), plan_tools.MARKUP_SINK_SPEC,
    )


def spools_then(workflow, cwd: Path, then: Callable[[], AgentResult]):
    """An invoke that spools one residue, as a sandboxed plan-tools would, then does *then*()."""
    async def _side_effect(**kwargs):
        sink = markup_outbox.outbox_escalation_sink(
            outbox_of(workflow), worktree=cwd, subject_task_id=lambda: TASK_ID,
            loss_sink=LossRecorder(),
        )
        spooled = await sink(residue_record())
        assert spooled is not None
        return then()
    return _side_effect


def queued_residue(git_repo: Path) -> list[Any]:
    queue = EscalationQueue(escalation_queue_dir(git_repo.resolve()))
    return queue.get_by_task(plan_tools.MARKUP_SINK_SPEC.residue_anchor_task_id, status='pending')


def outbox_entries(workflow) -> list[Path]:
    records = outbox_of(workflow).records_dir
    return sorted(records.glob('*.json')) if records.is_dir() else []


@pytest.mark.asyncio
@pytest.mark.usefixtures('code_default_config')
class TestTheInvocationDeliversItsOutbox:
    async def test_a_spooled_residue_reaches_the_queue(self, git_repo, git_ops, task_assignment):
        workflow, cwd = await workflow_with_artifacts(git_repo, git_ops, task_assignment)

        with patch(
            'orchestrator.workflow.invoke_with_cap_retry',
            new_callable=AsyncMock,
            side_effect=spools_then(workflow, cwd, lambda: AgentResult(success=True, output='')),
        ):
            await invoke_simple_task(workflow, cwd)

        (filed,) = queued_residue(git_repo)
        assert filed.detail.endswith(LEAKED)
        assert outbox_entries(workflow) == []

    async def test_a_cancelled_invocation_still_delivers(self, git_repo, git_ops, task_assignment):
        workflow, cwd = await workflow_with_artifacts(git_repo, git_ops, task_assignment)

        def _boom() -> AgentResult:
            raise asyncio.CancelledError

        with patch(
            'orchestrator.workflow.invoke_with_cap_retry',
            new_callable=AsyncMock,
            side_effect=spools_then(workflow, cwd, _boom),
        ), pytest.raises(asyncio.CancelledError):
            await invoke_simple_task(workflow, cwd)

        assert len(queued_residue(git_repo)) == 1
        assert outbox_entries(workflow) == []

    async def test_a_failed_delivery_does_not_mask_the_agents_result(
        self, git_repo, git_ops, task_assignment, caplog,
    ):
        workflow, cwd = await workflow_with_artifacts(git_repo, git_ops, task_assignment)

        with patch(
            'orchestrator.workflow.deliver_markup_outbox',
            side_effect=RuntimeError('outbox boom'),
        ), patch(
            'orchestrator.workflow.invoke_with_cap_retry',
            new_callable=AsyncMock,
            return_value=AgentResult(success=True, output='the agent spoke'),
        ), caplog.at_level(logging.WARNING, logger='orchestrator.workflow'):
            result = await invoke_simple_task(workflow, cwd)

        assert result.success is True
        assert result.output == 'the agent spoke'
        (warning,) = [
            r for r in caplog.records
            if r.name == 'orchestrator.workflow' and 'markup outbox' in r.getMessage()
        ]
        assert warning.levelno == logging.WARNING
        assert TASK_ID in warning.getMessage()
        assert isinstance(warning.exc_info[1], RuntimeError)

    async def test_an_invocation_that_spooled_nothing_touches_no_queue(
        self, git_repo, git_ops, task_assignment,
    ):
        workflow, cwd = await workflow_with_artifacts(git_repo, git_ops, task_assignment)

        with patch(
            'orchestrator.workflow.invoke_with_cap_retry',
            new_callable=AsyncMock,
            return_value=AgentResult(success=True, output=''),
        ):
            result = await invoke_simple_task(workflow, cwd)

        assert result.success is True
        assert not escalation_queue_dir(git_repo.resolve()).exists()
