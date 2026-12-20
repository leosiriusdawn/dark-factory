"""A task's fused-memory completion record is written only when its run ends DONE (task 7245).

A merge success with no merge sha that nothing attributes ends BLOCKED, and so
does a merge whose done write the task store refuses; neither may leave a
completion record behind. Every run goes through the public
``TaskWorkflow.run()`` and reads the record off the MCP wire.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest
from _info_l0_router_fixtures import TASK_ID, assignment
from _workflow_helpers import AgentStub, FakeBriefing, FakeMcp
from _workflow_run import WorkflowRun
from shared.testing_mcp_stub import StubMcpServer

from orchestrator.agents.review_briefing import ReviewBriefing
from orchestrator.completion_record import completion_record_metadata
from orchestrator.merge_lane.types import MergeOutcome
from orchestrator.scheduler import DoneGateRejection
from orchestrator.workflow import WorkflowOutcome

pytestmark = pytest.mark.medium


def _completion_records(server: StubMcpServer) -> list[Mapping[str, Any]]:
    expected = completion_record_metadata(TASK_ID)
    return [call for call in server.tool_call_arguments('add_memory') if call.get('metadata') == expected]


def _pending_l1s(run: WorkflowRun[FakeBriefing], summary_fragment: str) -> list:
    return [
        escalation for escalation in run.queue.get_by_task(TASK_ID, status='pending')
        if escalation.level == 1 and summary_fragment in escalation.summary
    ]


def _run(tmp_path: Path, monkeypatch, *, spawn_merge_worker: bool) -> WorkflowRun[FakeBriefing]:
    return WorkflowRun(
        tmp_path, monkeypatch, AgentStub(), FakeBriefing(), assignment(),
        briefing=ReviewBriefing.DIFF_ONLY, router_enabled=False,
        spawn_merge_worker=spawn_merge_worker,
    )


async def _answer_already_merged(merge_queue: asyncio.Queue) -> None:
    request = await merge_queue.get()
    request.result.set_result(MergeOutcome(status='already_merged'))


@pytest.mark.asyncio
async def test_a_merged_task_writes_its_completion_record_once(tmp_path, monkeypatch):
    with StubMcpServer(stateful=False) as server:
        run = _run(tmp_path, monkeypatch, spawn_merge_worker=True)
        run.workflow.mcp = FakeMcp(url=server.url)

        outcome = await run.run()

    assert outcome is WorkflowOutcome.DONE
    assert len(_completion_records(server)) == 1


@pytest.mark.asyncio
async def test_a_sha_less_merge_success_that_blocks_writes_no_completion_record(tmp_path, monkeypatch):
    with StubMcpServer(stateful=False) as server:
        run = _run(tmp_path, monkeypatch, spawn_merge_worker=False)
        run.workflow.mcp = FakeMcp(url=server.url)
        merge_queue = run.workflow.merge_queue
        assert merge_queue is not None
        replier = asyncio.create_task(_answer_already_merged(merge_queue))
        try:
            outcome = await run.run()
        finally:
            if not replier.done():
                replier.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await replier

    assert replier.done() and not replier.cancelled()
    assert server.tool_call_arguments('add_memory')
    assert outcome is WorkflowOutcome.BLOCKED
    assert _completion_records(server) == []
    assert len(_pending_l1s(run, 'no merge_sha')) == 1


@pytest.mark.asyncio
async def test_a_merge_whose_done_write_is_refused_writes_no_completion_record(tmp_path, monkeypatch):
    async def refuse_done(task_id: str, *, kind: str, sha: str, note: str | None = None) -> None:
        raise DoneGateRejection(task_id, ['missing.py'], raw='missing.py is not on main')

    with StubMcpServer(stateful=False) as server:
        run = _run(tmp_path, monkeypatch, spawn_merge_worker=True)
        run.workflow.mcp = FakeMcp(url=server.url)
        monkeypatch.setattr(run.scheduler, 'mark_done', refuse_done)

        outcome = await run.run()

    assert server.tool_call_arguments('add_memory')
    assert outcome is WorkflowOutcome.BLOCKED
    assert _completion_records(server) == []
    assert len(_pending_l1s(run, 'done_gate_missing_files')) == 1
