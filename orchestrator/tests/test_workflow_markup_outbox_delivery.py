"""TaskWorkflow._invoke's finally delivers the markup outboxes (tasks 7927, 3262).

A sandboxed invocation's plan-tools and verdict-tools cannot write the main
checkout's escalation queue, so each spools its markup escalation records under
the task root. The unsandboxed orchestrator files them when the invocation ends, after
the transcript-archive producer hook: on a worker thread, shielded so it runs
on cancellation, never masking the in-flight outcome.

Runs on the _invoke-probe fixtures of ``_invoke_probe_fixtures.py``: a
TaskWorkflow over a real worktree, with ``invoke_with_cap_retry`` patched to
act as the agent would. Here the agent's plan-tools spools one residue.
"""

from __future__ import annotations

import asyncio
import logging
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from _held_worker import install_held_worker
from _invoke_probe_fixtures import TASK_ID
from _invoke_probe_fixtures import git_ops as git_ops
from _invoke_probe_fixtures import git_repo as git_repo
from _invoke_probe_fixtures import task_assignment as task_assignment
from _markup_helpers import closer, param_opener
from _markup_records import residue_record
from _markup_sink_rig import LossRecorder
from _session_trigger_doubles import DIRECT_INVOKE_TRIGGER
from _workflow_helpers import _config, _make_transcript_workflow, fixed_prompt
from escalation.queue import EscalationQueue
from shared.project_layout import escalation_queue_dir

from orchestrator.agents.invoke import AgentResult
from orchestrator.agents.roles import REVIEWER_COMPREHENSIVE, SIMPLE_TASK
from orchestrator.artifacts import MARKUP_OUTBOX, TaskArtifacts
from orchestrator.mcp import markup_outbox, markup_sink, plan_tools, verdict_tools
from orchestrator.mcp_lifecycle import compose_invocation_mcp_config

pytestmark = pytest.mark.medium

LEAKED = 'a decision ' + closer('decision') + param_opener('rationale') + 'swallowed'


async def workflow_with_artifacts(git_repo, git_ops, task_assignment):
    workflow, cwd = await _make_transcript_workflow(_config(git_repo), git_ops, task_assignment)
    workflow.artifacts = TaskArtifacts.for_task(cwd, TASK_ID)
    return workflow, cwd


async def invoke_simple_task(workflow, cwd: Path) -> AgentResult:
    return await workflow._invoke(SIMPLE_TASK, fixed_prompt('p'), cwd, trigger=DIRECT_INVOKE_TRIGGER)


def give_an_outbox(workflow) -> None:
    """Create the task's outbox root, as its first spool would, so the invocation delivers."""
    workflow.artifacts.artifact_path(MARKUP_OUTBOX).mkdir(parents=True)


def outbox_of(
    workflow, spec: markup_sink.MarkupSinkSpec = plan_tools.MARKUP_SINK_SPEC,
) -> markup_outbox.MarkupOutbox:
    return markup_outbox.MarkupOutbox(workflow.artifacts.artifact_path(MARKUP_OUTBOX), spec)


def spools_then(
    workflow, cwd: Path, then: Callable[[], AgentResult],
    spec: markup_sink.MarkupSinkSpec = plan_tools.MARKUP_SINK_SPEC,
):
    """An invoke that spools one residue, as a sandboxed *spec* server would, then does *then*()."""
    async def _side_effect(**kwargs):
        sink = markup_outbox.outbox_escalation_sink(
            outbox_of(workflow, spec), worktree=cwd, subject_task_id=lambda: TASK_ID,
            loss_sink=LossRecorder(),
        )
        spooled = await sink(residue_record(LEAKED))
        assert spooled is not None
        return then()
    return _side_effect


def queued_residue(
    git_repo: Path, spec: markup_sink.MarkupSinkSpec = plan_tools.MARKUP_SINK_SPEC,
) -> list[Any]:
    queue = EscalationQueue(escalation_queue_dir(git_repo.resolve()))
    return queue.get_by_task(spec.residue_anchor_task_id, status='pending')


def outbox_entries(
    workflow, spec: markup_sink.MarkupSinkSpec = plan_tools.MARKUP_SINK_SPEC,
) -> list[Path]:
    records = outbox_of(workflow, spec).records_dir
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

    async def test_a_cancellation_while_the_delivery_is_queued_does_not_skip_it(
        self, git_repo, git_ops, task_assignment,
    ):
        """The ``asyncio.shield``: a cancellation that reaches a still-queued delivery leaves it to run.

        A delivery already running finishes regardless, so the row holds the
        loop's only worker until the delivery is queued behind it, then
        cancels the invocation.
        """
        worker = install_held_worker()
        workflow, cwd = await workflow_with_artifacts(git_repo, git_ops, task_assignment)
        has_outbox = workflow._has_markup_outbox

        def _hold_then_answer() -> bool:
            worker.hold()
            return has_outbox()

        try:
            with patch.object(
                workflow, '_has_markup_outbox', side_effect=_hold_then_answer,
            ), patch(
                'orchestrator.workflow.invoke_with_cap_retry',
                new_callable=AsyncMock,
                side_effect=spools_then(
                    workflow, cwd, lambda: AgentResult(success=True, output=''),
                ),
            ):
                invocation = asyncio.create_task(invoke_simple_task(workflow, cwd))
                await worker.job_queued.wait()
                invocation.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await invocation
        finally:
            worker.release()

        assert worker.queued is not None
        assert not worker.queued.cancelled(), 'the cancellation dropped the queued delivery'
        await asyncio.wrap_future(worker.queued)
        assert len(queued_residue(git_repo)) == 1
        assert outbox_entries(workflow) == []

    async def test_the_delivery_runs_off_the_event_loop_thread(
        self, git_repo, git_ops, task_assignment,
    ):
        workflow, cwd = await workflow_with_artifacts(git_repo, git_ops, task_assignment)
        give_an_outbox(workflow)
        loop_thread = threading.get_ident()
        delivered_on: list[int] = []

        def _record_thread(*args: object, **kwargs: object) -> markup_outbox.OutboxDelivery:
            delivered_on.append(threading.get_ident())
            return markup_outbox.OutboxDelivery(0, 0, 0)

        with patch(
            'orchestrator.workflow.deliver_plan_tools_markup_outbox', side_effect=_record_thread,
        ), patch(
            'orchestrator.workflow.invoke_with_cap_retry',
            new_callable=AsyncMock,
            return_value=AgentResult(success=True, output=''),
        ):
            await invoke_simple_task(workflow, cwd)

        assert len(delivered_on) == 1
        assert delivered_on[0] != loop_thread

    async def test_a_failed_delivery_does_not_mask_the_agents_result(
        self, git_repo, git_ops, task_assignment, caplog,
    ):
        workflow, cwd = await workflow_with_artifacts(git_repo, git_ops, task_assignment)
        give_an_outbox(workflow)

        with patch(
            'orchestrator.workflow.deliver_plan_tools_markup_outbox',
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
        assert 'plan-tools' in warning.getMessage()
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

    async def test_a_task_with_no_outbox_skips_the_delivery(
        self, git_repo, git_ops, task_assignment,
    ):
        """No worker-thread hop, so the ``finally`` does not yield the loop to other tasks."""
        workflow, cwd = await workflow_with_artifacts(git_repo, git_ops, task_assignment)

        with patch(
            'orchestrator.workflow.deliver_plan_tools_markup_outbox',
        ) as plan_delivery, patch(
            'orchestrator.workflow.deliver_verdict_tools_markup_outbox',
        ) as verdict_delivery, patch(
            'orchestrator.workflow.invoke_with_cap_retry',
            new_callable=AsyncMock,
            return_value=AgentResult(success=True, output=''),
        ):
            await invoke_simple_task(workflow, cwd)

        plan_delivery.assert_not_called()
        verdict_delivery.assert_not_called()

    async def test_a_spooled_verdict_tools_residue_reaches_the_queue(
        self, git_repo, git_ops, task_assignment,
    ):
        workflow, cwd = await workflow_with_artifacts(git_repo, git_ops, task_assignment)
        spec = verdict_tools.MARKUP_SINK_SPEC

        with patch(
            'orchestrator.workflow.invoke_with_cap_retry',
            new_callable=AsyncMock,
            side_effect=spools_then(
                workflow, cwd, lambda: AgentResult(success=True, output=''), spec,
            ),
        ):
            await invoke_simple_task(workflow, cwd)

        (filed,) = queued_residue(git_repo, spec)
        assert filed.detail.endswith(LEAKED)
        assert outbox_entries(workflow, spec) == []

    async def test_a_failed_plan_tools_delivery_does_not_skip_verdict_tools(
        self, git_repo, git_ops, task_assignment,
    ):
        workflow, cwd = await workflow_with_artifacts(git_repo, git_ops, task_assignment)
        spec = verdict_tools.MARKUP_SINK_SPEC

        with patch(
            'orchestrator.workflow.deliver_plan_tools_markup_outbox',
            side_effect=RuntimeError('plan-tools outbox boom'),
        ), patch(
            'orchestrator.workflow.invoke_with_cap_retry',
            new_callable=AsyncMock,
            side_effect=spools_then(
                workflow, cwd, lambda: AgentResult(success=True, output=''), spec,
            ),
        ):
            await invoke_simple_task(workflow, cwd)

        assert len(queued_residue(git_repo, spec)) == 1

    async def test_a_failed_verdict_tools_delivery_is_logged_as_verdict_tools(
        self, git_repo, git_ops, task_assignment, caplog,
    ):
        workflow, cwd = await workflow_with_artifacts(git_repo, git_ops, task_assignment)
        give_an_outbox(workflow)

        with patch(
            'orchestrator.workflow.deliver_verdict_tools_markup_outbox',
            side_effect=RuntimeError('verdict-tools outbox boom'),
        ), patch(
            'orchestrator.workflow.invoke_with_cap_retry',
            new_callable=AsyncMock,
            return_value=AgentResult(success=True, output=''),
        ), caplog.at_level(logging.WARNING, logger='orchestrator.workflow'):
            await invoke_simple_task(workflow, cwd)

        (warning,) = [
            r for r in caplog.records
            if r.name == 'orchestrator.workflow' and 'markup outbox' in r.getMessage()
        ]
        assert 'verdict-tools' in warning.getMessage()
        assert isinstance(warning.exc_info[1], RuntimeError)


class TestASandboxedReviewerSpoolsItsMarkupRecords:
    """A sandboxed reviewer's verdict-tools cannot write the main checkout's
    escalation queue either, so it is launched with ``--markup-outbox`` too
    (task 3262)."""

    def verdict_tools_args(self, *, sandboxed: bool) -> list[str]:
        config = compose_invocation_mcp_config(
            REVIEWER_COMPREHENSIVE, mcp=None, escalation_url=None, escalation_identity=None,
            cwd=Path('/base/wt'),
            task_root=Path('/base/.task-meta/task-1'), strict_mcp_config=False,
            sandboxed=sandboxed,
        )
        assert config is not None
        return config['mcpServers']['verdict-tools']['args']

    def test_a_sandboxed_invocation_launches_with_the_outbox(self):
        assert self.verdict_tools_args(sandboxed=True).count('--markup-outbox') == 1

    def test_an_unsandboxed_invocation_files_directly(self):
        assert '--markup-outbox' not in self.verdict_tools_args(sandboxed=False)
