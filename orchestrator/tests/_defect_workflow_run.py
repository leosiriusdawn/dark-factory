"""One real TaskWorkflow.run() over a task seeded into the FakeScheduler's store, for the defect-test workflow tests.

The task's defect records live in FakeScheduler.task_data, folded by
_defect_records_fake.FakeDefectRecords under shared.defects' transition rules.
"""

from __future__ import annotations

import copy
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

from _info_l0_router_fixtures import TASK_ID, assignment
from _workflow_helpers import PLAN, AgentStub, FakeBriefing, _make_status_setting_steward
from _workflow_run import WorkflowRun
from shared.defects import (
    DEFECT_TEST_RETIREMENTS_METADATA_KEY,
    DEFECTS_METADATA_KEY,
    DefectDeclaration,
    Retirement,
)

from orchestrator.agents.review_briefing import ReviewBriefing
from orchestrator.defect_record_writes import RECORD_DEFECT_OUTCOME_TOOL
from orchestrator.scheduler import TaskAssignment
from orchestrator.workflow import WorkflowOutcome


def dispatched_task() -> TaskAssignment:
    """The router fixtures' task, declaring the files PLAN changes so the merge-entry scope check passes."""
    task = assignment()
    files = list(PLAN['files'])
    return replace(
        task, task={**task.task, 'metadata': {**task.task['metadata'], 'files': files}}, modules=files,
    )


def _deferring_steward(run: DefectRun) -> type:
    """A steward that settles the cap exit's escalation by deferring the task, a terminal decision that ends the run.

    Without one the ESCALATED wait times out, dismisses the escalation and
    resumes the loop, which reaches the spent cap again on every pass.
    """

    class _DeferringSteward:
        def __init__(self, wt_path: Path, cfg_dir: Path | None) -> None:
            steward = _make_status_setting_steward(run.queue, run.scheduler, TASK_ID, 'deferred')
            self._delegate = steward(wt_path, cfg_dir)

        def set_outcome_channel(self, channel) -> None:
            self._delegate.set_outcome_channel(channel)

        def set_wip_probe(self, probe) -> None:
            self._delegate.set_wip_probe(probe)

        def set_cause_resolver(self, resolver) -> None:
            self._delegate.set_cause_resolver(resolver)

        async def start(self) -> None:
            await self._delegate.start()

        async def stop(self) -> None:
            await self._delegate.stop()

    return _DeferringSteward


class DefectRun(WorkflowRun[FakeBriefing]):
    """One TaskWorkflow.run() whose task is seeded into the FakeScheduler's store."""

    def __init__(
        self, tmp_path: Path, monkeypatch, stub: AgentStub, *,
        max_review_cycles: int, briefing: ReviewBriefing = ReviewBriefing.DIFF_ONLY,
        recorder: FakeBriefing | None = None,
    ) -> None:
        dispatched = dispatched_task()
        super().__init__(
            tmp_path, monkeypatch, stub, recorder or FakeBriefing(), dispatched,
            briefing=briefing, router_enabled=False, steward_factory=_deferring_steward(self),
        )
        self.workflow.config.max_review_cycles = max_review_cycles
        self.scheduler.task_data[TASK_ID] = copy.deepcopy(dispatched.task)

    async def run_to_the_review_cap(self) -> None:
        """Run until the cap exit's review_issues escalation, which the deferring steward settles."""
        assert await self.run() == WorkflowOutcome.BLOCKED
        categories = [esc.category for esc in self.queue.get_by_task(TASK_ID)]
        assert 'review_issues' in categories

    def seed(
        self, *, defects: Sequence[DefectDeclaration] = (), retirements: Sequence[Retirement] = (),
    ) -> None:
        """Store *defects* and *retirements* on the task, where the workflow reads them live."""
        metadata = self.scheduler.task_data[TASK_ID]['metadata']
        metadata[DEFECTS_METADATA_KEY] = [entry.model_dump(mode='json') for entry in defects]
        metadata[DEFECT_TEST_RETIREMENTS_METADATA_KEY] = [
            record.model_dump(mode='json') for record in retirements
        ]

    async def metadata(self) -> dict[str, Any]:
        task = await self.scheduler.get_task(TASK_ID)
        assert task is not None
        return task['metadata']

    async def defects(self) -> list[DefectDeclaration]:
        return [
            DefectDeclaration.model_validate(entry)
            for entry in (await self.metadata()).get(DEFECTS_METADATA_KEY, [])
        ]

    async def retirements(self) -> list[Retirement]:
        return [
            Retirement.model_validate(record)
            for record in (await self.metadata()).get(DEFECT_TEST_RETIREMENTS_METADATA_KEY, [])
        ]

    def outcome_tools_called(self) -> list[str]:
        return [name for name, _ in self.scheduler.defect_records.calls if name == RECORD_DEFECT_OUTCOME_TOOL]
