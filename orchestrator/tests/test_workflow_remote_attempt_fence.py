"""A workflow launches nothing beside an unresolved remote attempt (remote-agent-workers-prd.md §2, task 15641)."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _agent_attempt_fakes import attempt_spec, binding, workspace_ready
from _queued_work_launch_rig import LaunchRig, StopAtFirstAgent, build_launch_rig, pending
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers
from shared.project_layout import agent_attempts_db

from orchestrator.agent_attempt_state import Owner, StartIntended
from orchestrator.agent_ledger import AgentLedger
from orchestrator.requeue_cause import RequeueCause
from orchestrator.run_reports import TaskReport
from orchestrator.slot_lease import SlotLease
from orchestrator.workflow_types import WorkflowOutcome

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]


@dataclass
class _Slot:
    rig: LaunchRig
    prompts: list[str] = field(default_factory=list)
    """What an agent process was started with."""

    async def invoke_agent(self, *, prompt: str, **_: Any) -> Any:
        self.prompts.append(prompt)
        raise StopAtFirstAgent('the agent started')

    async def run(self, task_id: str) -> TaskReport | None:
        assignment = await self.rig.claim(pending(task_id, 'src/a.py'))
        assert assignment is not None
        permit = asyncio.Semaphore(1)
        await permit.acquire()
        return await self.rig.harness._run_slot(assignment, SlotLease(task_id, self.rig.scheduler, permit))

    async def starting_elsewhere(self, task_id: str) -> None:
        """An attempt of *task_id* whose start was sent by a controller that is gone."""
        ledger = AgentLedger(agent_attempts_db(self.rig.repo))
        record = await ledger.acquire(attempt_spec(task=task_id), binding(), slots=1)
        for event in (workspace_ready(record), StartIntended()):
            await ledger.apply(record.ref, event, by=Owner.WORKFLOW)


@pytest_asyncio.fixture
async def slot(schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Slot:
    slot = _Slot(await build_launch_rig(schedulers, tmp_path, monkeypatch))
    slot.rig.harness.usage_gate = None
    monkeypatch.setattr('orchestrator.workflow.invoke_agent', slot.invoke_agent)
    return slot


async def test_while_one_is_unresolved_the_slot_is_given_back_uncounted(slot: _Slot) -> None:
    await slot.starting_elsewhere('1')

    report = await slot.run('1')

    assert report is not None
    assert slot.prompts == []
    assert (report.outcome, report.requeue_cause) == (
        WorkflowOutcome.REQUEUED, RequeueCause.REMOTE_ATTEMPT_UNRESOLVED)
    assert report.counts_against_requeue_cap is False
    assert not RequeueCause.REMOTE_ATTEMPT_UNRESOLVED.counts_toward_no_progress
    assert slot.rig.status_writes[-1].status == 'pending'
    assert slot.rig.escalations.get_pending() == []


async def test_without_one_the_agent_starts(slot: _Slot) -> None:
    await slot.starting_elsewhere('2')
    await slot.run('1')
    assert slot.prompts != []
