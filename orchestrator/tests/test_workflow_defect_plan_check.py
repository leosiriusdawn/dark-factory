"""The declared-defect plan check at the workflow's plan sites (task 7052, defect-tests ε).

plans/defect-tests-prd.md B2 and I5, and the declaration half of B8, B9 and
B23. ``_plan()`` is driven with the agent-dispatch seam (``_invoke``)
scripted, as test_workflow_plan_repair_replan.py does; the task's defect
records live in FakeScheduler.task_data, folded by FakeDefectRecords.
"""

from __future__ import annotations

import copy
import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import MappingProxyType
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _defect_workflow_run import DefectRun
from _info_l0_router_fixtures import TASK_ID as RUN_TASK_ID
from _orch_helpers import pydantic_spec
from _replanning_review_stub import ReplanningReviewStub
from _workflow_helpers import FakeBriefing, FakeScheduler, agent_side_artifacts
from shared.cli_result import AgentResult
from shared.defects import (
    DEFECT_TEST_RETIREMENTS_METADATA_KEY,
    DEFECTS_METADATA_KEY,
    DeclareClosure,
    DefectDeclaration,
    DefectOrigin,
    DefectStatus,
    Exemption,
    ExemptionReason,
    IssueKind,
    PlanCheck,
    PlanCheckOutcome,
    Retirement,
    RetirementCode,
    RetirementState,
    WithdrawalCode,
    apply_event,
    mint_human_ref,
    mint_review_ref,
)
from shared.execution_path import ExecutionPath
from shared.governed_exceptions import Debt, TicketRef

from orchestrator.artifacts import Plan, PlanConfirmation, TaskArtifacts
from orchestrator.config import OrchestratorConfig
from orchestrator.defect_tests_config import DefectTestsConfig, DefectTestsMode
from orchestrator.event_store import EventStore, EventType
from orchestrator.mcp import plan_tools
from orchestrator.workflow import TaskWorkflow, WorkflowOutcome

pytestmark = pytest.mark.medium

TASK_ID = '7052'
DECLARED_AT = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
ADDED_AT = (DECLARED_AT + timedelta(hours=1)).isoformat()
REF = mint_human_ref(datetime(2026, 12, 1, 11, 0, tzinfo=UTC), 'farewell crashes')
SECOND_REF = mint_human_ref(datetime(2026, 12, 1, 11, 30, tzinfo=UTC), 'greeting drops a comma')
RETIRED_REF = mint_human_ref(datetime(2026, 11, 1, 11, 0, tzinfo=UTC), 'shout was too loud')
TICKET_OWNER = {'type': 'ticket', 'id': 'tkt_0RW782Z6RY3X8W8Q3NX8J1EKD0'}
_ARCHITECT_CONFIRMED_AT = '2026-12-01T13:00:00+00:00'
_REPAIR_CONFIRMED_AT = '2026-12-01T14:00:00+00:00'


def _defect(ref: str) -> dict[str, Any]:
    return DefectDeclaration(
        ref=ref, origin=DefectOrigin.HUMAN, summary='farewell crashes', declared_at=DECLARED_AT,
        declared_by='leo', status=DefectStatus.OPEN,
    ).model_dump(mode='json')


def _task(defects: Sequence[str], extra_metadata: Mapping[str, Any]) -> dict[str, Any]:
    metadata: dict[str, Any] = {'files': ['mod_a/x.py']}
    if defects:
        metadata[DEFECTS_METADATA_KEY] = [_defect(ref) for ref in defects]
    return {'id': TASK_ID, 'title': 'T', 'description': 'd', 'metadata': {**metadata, **extra_metadata}}


def _write_plan(
    artifacts: TaskArtifacts, *, reproduces: Sequence[str] = (), confirmed_at: str = _ARCHITECT_CONFIRMED_AT,
) -> None:
    """A confirmed two-step plan; its test step reproduces *reproduces*."""
    artifacts.write_plan({
        'task_id': TASK_ID,
        'title': 'T',
        'analysis': 'a',
        'files': ['mod_a/x.py'],
        'prerequisites': [],
        'steps': [
            {'id': 'step-1', 'type': 'test', 'description': 'reproduce', 'status': 'pending',
             'commit': None, 'reproduces': list(reproduces), 'added_at': ADDED_AT},
            {'id': 'step-2', 'type': 'impl', 'description': 'fix', 'status': 'pending',
             'commit': None, 'reproduces': [], 'added_at': ADDED_AT},
        ],
        'design_decisions': [],
        'reuse': [],
        '_finalized_at': confirmed_at,
    })


Architect = Callable[[TaskArtifacts], AgentResult | None]
_ARCHITECT_SUCCESS = AgentResult(success=True, output='done', cost_usd=1.0, duration_ms=1000, turns=3)


@dataclass
class _Fixture:
    wf: TaskWorkflow
    artifacts: TaskArtifacts
    scheduler: FakeScheduler
    events: EventStore
    briefing: MagicMock
    invoke: AsyncMock
    mark_blocked: AsyncMock

    def plan_checks(self) -> list[dict[str, Any]]:
        return [row['data'] for row in self.events.fetch_events_by_type(EventType.defect_plan_check)]

    def metadata(self) -> dict[str, Any]:
        return self.scheduler.task_data[TASK_ID]['metadata']


def _make(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: DefectTestsMode, *, defects: Sequence[str] = (REF,), architects: Sequence[Architect] = (),
    extra_metadata: Mapping[str, Any] = MappingProxyType({}),
) -> _Fixture:
    """A workflow over *defects* whose n-th agent dispatch runs ``architects[n]``."""
    task = _task(defects, extra_metadata)
    assignment = MagicMock()
    assignment.task_id = TASK_ID
    assignment.task = copy.deepcopy(task)
    assignment.modules = ['mod_a']

    config = MagicMock(spec_set=pydantic_spec(OrchestratorConfig))
    config.fused_memory.project_id = 'dark_factory'
    config.fused_memory.url = 'http://localhost:8002'
    config.lock_depth = 2
    config.project_root = tmp_path / 'proj'
    config.defect_tests = DefectTestsConfig(mode=mode)
    config.revalidation_skip_enabled = False
    config.plan_text_fp_gate_enabled = False

    scheduler = FakeScheduler()
    scheduler.task_data[TASK_ID] = copy.deepcopy(task)

    git_ops = MagicMock()
    git_ops.get_main_sha = AsyncMock(return_value='currentmain')
    git_ops.is_ancestor_checked = AsyncMock(return_value=True)
    git_ops.get_changed_files = AsyncMock(return_value=[])

    escalation_queue = MagicMock()
    escalation_queue.get_by_task = MagicMock(return_value=[])

    briefing = MagicMock()
    briefing.build_architect_prompt = AsyncMock(return_value='ARCHITECT PROMPT')
    briefing.build_defect_plan_repair_prompt = AsyncMock(return_value='DEFECT REPAIR PROMPT')
    briefing.build_revalidation_prompt = AsyncMock(return_value='REVALIDATION PROMPT')

    events = EventStore(tmp_path / 'events.db', 'run-1')
    wf = TaskWorkflow(
        assignment=assignment, config=config, git_ops=git_ops, scheduler=scheduler,
        briefing=briefing, mcp=MagicMock(), escalation_queue=escalation_queue, event_store=events,
    )
    worktree = tmp_path / 'wt'
    worktree.mkdir(parents=True)
    artifacts = TaskArtifacts(worktree)
    artifacts.init(TASK_ID, 'T', 'd', base_commit='oldbase')
    wf.artifacts = artifacts
    wf.worktree = worktree

    scripted = list(architects)

    async def dispatch(_role, build_prompt, *_args, **_kwargs) -> AgentResult:
        await build_prompt()
        return scripted.pop(0)(artifacts) or _ARCHITECT_SUCCESS

    invoke = AsyncMock(side_effect=dispatch)
    monkeypatch.setattr(wf, '_invoke', invoke)
    mark_blocked = AsyncMock(return_value=WorkflowOutcome.BLOCKED)
    monkeypatch.setattr(wf, '_mark_blocked', mark_blocked)
    monkeypatch.setattr(wf, '_handle_no_plan_failure', AsyncMock(return_value=WorkflowOutcome.BLOCKED))
    monkeypatch.setattr(wf, '_write_decisions_to_memory', AsyncMock())
    return _Fixture(
        wf=wf, artifacts=artifacts, scheduler=scheduler, events=events, briefing=briefing,
        invoke=invoke, mark_blocked=mark_blocked,
    )


def _missing_plan(artifacts: TaskArtifacts) -> None:
    _write_plan(artifacts)


def _reproducing_plan(artifacts: TaskArtifacts) -> None:
    _write_plan(artifacts, reproduces=(REF,))


def _repair_reproducing(artifacts: TaskArtifacts) -> None:
    _write_plan(artifacts, reproduces=(REF,), confirmed_at=_REPAIR_CONFIRMED_AT)


def _repair_still_missing(artifacts: TaskArtifacts) -> None:
    _write_plan(artifacts, confirmed_at=_REPAIR_CONFIRMED_AT)


def _repair_hits_a_server_error(_artifacts: TaskArtifacts) -> AgentResult:
    return AgentResult(
        success=False, output='API Error: 500', cost_usd=0.0, duration_ms=10, turns=0,
        api_error_status=500, subtype='error_during_execution',
    )


def _repair_reports_ready_to_merge(artifacts: TaskArtifacts) -> None:
    artifacts.write_ready_to_merge('c0ffee', 'the branch already fixes it')


def _check_record(
    *, site: str, mode: str, outcome: str, refs: Sequence[str], action: str, repairs: int, live: bool = True,
) -> dict:
    return {
        'site': site, 'mode': mode, 'outcome': outcome, 'defect_refs': list(refs),
        'action': action, 'defect_plan_repairs_total': repairs, 'live_records': live,
    }


@pytest.mark.asyncio
class TestPlanSite:
    async def test_shadow_records_a_missing_reproduction_and_proceeds(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch, DefectTestsMode.SHADOW, architects=[_missing_plan])

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.plan_checks() == [_check_record(
            site='plan', mode='shadow', outcome='missing', refs=[REF], action='proceed', repairs=0,
        )]
        assert f.invoke.await_count == 1
        f.briefing.build_defect_plan_repair_prompt.assert_not_awaited()

    async def test_enforce_repairs_a_missing_reproduction_once(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch, DefectTestsMode.ENFORCE, architects=[_missing_plan, _repair_reproducing])

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.invoke.await_count == 2
        f.briefing.build_defect_plan_repair_prompt.assert_awaited_once()
        task, check = f.briefing.build_defect_plan_repair_prompt.await_args.args[:2]
        assert task['id'] == TASK_ID
        assert _declared_refs(task) == [REF]
        assert check == PlanCheck(outcome=PlanCheckOutcome.MISSING, defect_refs=(REF,))
        assert f.artifacts.get_defect_plan_repairs_total() == 1
        assert [record['action'] for record in f.plan_checks()] == ['repair', 'proceed']
        f.mark_blocked.assert_not_awaited()

    async def test_enforce_blocks_when_the_repair_still_misses(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch, DefectTestsMode.ENFORCE, architects=[_missing_plan, _repair_still_missing])

        assert await f.wf._plan() is WorkflowOutcome.BLOCKED

        assert f.invoke.await_count == 2
        f.mark_blocked.assert_awaited_once()
        blocking = f.plan_checks()[-1]
        assert blocking == _check_record(
            site='plan', mode='enforce', outcome='missing', refs=[REF], action='block', repairs=1,
        )
        assert json.loads(f.mark_blocked.await_args.kwargs['detail']) == blocking

    async def test_enforce_blocks_without_repair_once_the_budget_is_spent(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch, DefectTestsMode.ENFORCE, architects=[_missing_plan])
        f.artifacts.set_review_counters(defect_plan_repairs_total=1)

        assert await f.wf._plan() is WorkflowOutcome.BLOCKED

        assert f.invoke.await_count == 1
        f.briefing.build_defect_plan_repair_prompt.assert_not_awaited()
        assert [record['action'] for record in f.plan_checks()] == ['block']

    async def test_enforce_does_not_act_on_a_check_against_the_dispatch_snapshot(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch, DefectTestsMode.ENFORCE, architects=[_missing_plan])
        monkeypatch.setattr(f.scheduler, 'get_task', AsyncMock(side_effect=RuntimeError('task store down')))

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.plan_checks() == [_check_record(
            site='plan', mode='enforce', outcome='missing', refs=[REF], action='proceed', repairs=0, live=False,
        )]
        f.briefing.build_defect_plan_repair_prompt.assert_not_awaited()
        f.mark_blocked.assert_not_awaited()

    async def test_a_repair_ended_by_a_server_error_requeues_without_spending_the_budget(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch, DefectTestsMode.ENFORCE, architects=[_missing_plan, _repair_hits_a_server_error])
        requeue = AsyncMock(return_value=WorkflowOutcome.REQUEUED)
        monkeypatch.setattr(f.wf, '_requeue_on_server_error', requeue)

        assert await f.wf._plan() is WorkflowOutcome.REQUEUED

        requeue.assert_awaited_once()
        assert f.artifacts.get_defect_plan_repairs_total() == 0
        f.mark_blocked.assert_not_awaited()

    async def test_a_repair_that_reports_ready_to_merge_is_routed_as_a_first_pass_is(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch, DefectTestsMode.ENFORCE, architects=[_missing_plan, _repair_reports_ready_to_merge])
        ready = AsyncMock(return_value=WorkflowOutcome.DONE)
        monkeypatch.setattr(f.wf, '_handle_ready_to_merge_report', ready)

        assert await f.wf._plan() is WorkflowOutcome.DONE

        ready.assert_awaited_once()
        assert f.artifacts.get_defect_plan_repairs_total() == 1
        f.mark_blocked.assert_not_awaited()

    async def test_off_records_nothing_and_repairs_nothing(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch, DefectTestsMode.OFF, architects=[_missing_plan])

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.plan_checks() == []
        assert f.invoke.await_count == 1

    async def test_a_task_without_defects_or_reproductions_records_nothing(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch, DefectTestsMode.ENFORCE, defects=(), architects=[_missing_plan])

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.plan_checks() == []

    async def test_a_reproducing_plan_proceeds_in_enforce(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch, DefectTestsMode.ENFORCE, architects=[_reproducing_plan])

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert [record['outcome'] for record in f.plan_checks()] == ['ok']
        assert f.invoke.await_count == 1


def _declaring_plan(artifacts: TaskArtifacts) -> None:
    """A plan that reproduces nothing but closes both defects and retires another's test."""
    _write_plan(artifacts)
    plan_tools._declare_not_reproducible(artifacts, REF, ExemptionReason.NEEDS_EXTERNAL_SYSTEM.value, TICKET_OWNER)
    plan_tools._declare_withdrawn(artifacts, SECOND_REF, WithdrawalCode.TEST_WAS_WRONG.value)
    plan_tools._retire_defect_test(artifacts, RETIRED_REF, RetirementCode.FEATURE_REMOVED.value)


@pytest.mark.asyncio
class TestPlanDeclarationsReachTheTask:
    async def test_closures_and_retirements_are_copied_and_a_pending_defect_is_not_checked(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch, DefectTestsMode.ENFORCE, defects=(REF, SECOND_REF), architects=[_declaring_plan])

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        defects = {
            entry.ref: entry
            for entry in map(DefectDeclaration.model_validate, f.metadata()[DEFECTS_METADATA_KEY])
        }
        assert defects[REF].status is DefectStatus.PENDING
        assert defects[REF].closure is not None
        assert defects[SECOND_REF].status is DefectStatus.PENDING
        (retirement,) = map(Retirement.model_validate, f.metadata()[DEFECT_TEST_RETIREMENTS_METADATA_KEY])
        assert retirement.ref == RETIRED_REF
        assert retirement.state is RetirementState.PENDING
        assert f.invoke.await_count == 1
        assert [record['outcome'] for record in f.plan_checks()] == ['ok']


REVIEW_LOCATION = 'lib.py:5'
REVIEW_DESCRIPTION = 'farewell crashes on an empty name'
REVIEW_REF = mint_review_ref(int(RUN_TASK_ID), REVIEW_LOCATION, REVIEW_DESCRIPTION)
_REVIEW_DEFECT = {
    'severity': 'blocking',
    'kind': IssueKind.DEFECT.value,
    'location': REVIEW_LOCATION,
    'category': 'correctness',
    'description': REVIEW_DESCRIPTION,
    'suggested_fix': 'Guard the empty name',
}


class _RepairKeepingStub(ReplanningReviewStub):
    """The first review declares a defect; the replan reproduces nothing and a repair only re-confirms the plan."""

    def __init__(self) -> None:
        super().__init__(blocking_issue=_REVIEW_DEFECT)
        self.repairs = 0

    async def invoke_agent(self, prompt: str, system_prompt: str, cwd: Path, *args, **kwargs) -> AgentResult:
        if 'Repair the plan for declared defects' in prompt:
            self.repairs += 1
            artifacts = agent_side_artifacts(cwd)
            kept = artifacts.read_plan_model()
            assert kept is not None
            artifacts.write_plan_model(kept.confirmed(at=_REPAIR_CONFIRMED_AT, by=PlanConfirmation.ARCHITECT))
            return AgentResult(success=True, output='Plan kept', cost_usd=0.40)
        return await super().invoke_agent(prompt, system_prompt, cwd, *args, **kwargs)


@pytest.mark.asyncio
class TestReplanSite:
    def _run(self, tmp_path, monkeypatch, mode: DefectTestsMode) -> tuple[DefectRun, _RepairKeepingStub]:
        stub = _RepairKeepingStub()
        run = DefectRun(tmp_path, monkeypatch, stub, max_review_cycles=2)
        run.workflow.config.defect_tests = DefectTestsConfig(mode=mode)
        return run, stub

    def _replan_checks(self, run: DefectRun) -> list[dict[str, Any]]:
        rows = run.event_store.fetch_events_by_type(EventType.defect_plan_check)
        return [row['data'] for row in rows if row['data']['site'] == 'replan']

    async def test_enforce_repairs_a_missing_reproduction_once_then_blocks(self, tmp_path, monkeypatch):
        run, stub = self._run(tmp_path, monkeypatch, DefectTestsMode.ENFORCE)

        assert await run.run() is WorkflowOutcome.BLOCKED

        assert stub.repairs == 1
        checks = self._replan_checks(run)
        assert [(record['outcome'], record['defect_refs'], record['action']) for record in checks] == [
            ('missing', [REVIEW_REF], 'repair'), ('missing', [REVIEW_REF], 'block'),
        ]

    async def test_shadow_records_the_replan_and_proceeds(self, tmp_path, monkeypatch):
        run, stub = self._run(tmp_path, monkeypatch, DefectTestsMode.SHADOW)

        assert await run.run() is WorkflowOutcome.DONE

        assert stub.repairs == 0
        assert [(record['outcome'], record['action']) for record in self._replan_checks(run)] == [
            ('missing', 'proceed'),
        ]


class _ReplanTaskRecorder(FakeBriefing):
    """Records the task each replan is briefed with."""

    def __init__(self) -> None:
        self.replan_tasks: list[dict[str, Any]] = []

    async def build_replan_prompt(self, task: dict, review_feedback: str, *args, **kwargs) -> str:
        self.replan_tasks.append(copy.deepcopy(task))
        return await super().build_replan_prompt(task, review_feedback, *args, **kwargs)


def _declared_refs(task: Mapping[str, Any]) -> list[str]:
    return [entry['ref'] for entry in task.get('metadata', {}).get(DEFECTS_METADATA_KEY, [])]


def _latest_declaration(task: Mapping[str, Any]) -> str:
    """When the briefed task's newest defect was declared: a step added then is in scope for every one of them."""
    return max(
        datetime.fromisoformat(entry['declared_at'])
        for entry in task.get('metadata', {}).get(DEFECTS_METADATA_KEY, [])
    ).isoformat()


class _BriefedRefReproducingStub(ReplanningReviewStub):
    """The first review declares a defect; the replan reproduces exactly the refs its briefing carried."""

    def __init__(self, recorder: _ReplanTaskRecorder) -> None:
        super().__init__(blocking_issue=_REVIEW_DEFECT)
        self._recorder = recorder
        self.repairs = 0

    async def invoke_agent(self, prompt: str, system_prompt: str, cwd: Path, *args, **kwargs) -> AgentResult:
        if 'Repair the plan for declared defects' in prompt:
            self.repairs += 1
        return await super().invoke_agent(prompt, system_prompt, cwd, *args, **kwargs)

    async def _architect(self, cwd: Path) -> AgentResult:
        result = await super()._architect(cwd)
        if self._recorder.replan_tasks:
            artifacts = agent_side_artifacts(cwd)
            plan = artifacts.read_plan()
            replanned = next(step for step in plan['steps'] if step['id'] == 'step-3')
            briefed = self._recorder.replan_tasks[-1]
            replanned['reproduces'] = _declared_refs(briefed)
            replanned['added_at'] = _latest_declaration(briefed)
            artifacts.write_plan(plan)
        return result


@pytest.mark.asyncio
class TestReplanBriefing:
    @pytest.mark.defect('review:7052:0fe90a9c6d9b')
    async def test_the_replan_is_briefed_with_the_review_declared_defect_and_can_satisfy_enforce(
        self, tmp_path, monkeypatch,
    ):
        recorder = _ReplanTaskRecorder()
        stub = _BriefedRefReproducingStub(recorder)
        run = DefectRun(tmp_path, monkeypatch, stub, max_review_cycles=2, recorder=recorder)
        run.workflow.config.defect_tests = DefectTestsConfig(mode=DefectTestsMode.ENFORCE)

        assert await run.run() is WorkflowOutcome.DONE

        assert [_declared_refs(task) for task in recorder.replan_tasks] == [[REVIEW_REF]]
        assert stub.repairs == 0
        replan_checks = [
            row['data'] for row in run.event_store.fetch_events_by_type(EventType.defect_plan_check)
            if row['data']['site'] == 'replan'
        ]
        assert [(record['outcome'], record['action']) for record in replan_checks] == [('ok', 'proceed')]


def _stamped_missing_plan(artifacts: TaskArtifacts) -> dict[str, Any]:
    """A prior session's stamped plan that does not reproduce REF, as the revalidation skip receives it."""
    _write_plan(artifacts)
    artifacts.stamp_plan_provenance('prior-session', task_text_fp='tfp:prior', base_commit='oldbase')
    return artifacts.read_plan()


@pytest.mark.asyncio
class TestRevalidationSkipSite:
    async def test_enforce_falls_through_before_stamping_or_locking(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch, DefectTestsMode.ENFORCE)
        plan = _stamped_missing_plan(f.artifacts)

        assert await f.wf._apply_revalidation_skip(Plan.from_json(plan), 'currentmain') is None

        assert f.artifacts.read_plan() == plan
        assert not f.artifacts.is_plan_locked()
        assert f.plan_checks() == [_check_record(
            site='revalidation_skip', mode='enforce', outcome='missing', refs=[REF],
            action='fall_through', repairs=0,
        )]

    async def test_shadow_records_and_skips(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch, DefectTestsMode.SHADOW)
        plan = _stamped_missing_plan(f.artifacts)

        assert await f.wf._apply_revalidation_skip(Plan.from_json(plan), 'currentmain') is WorkflowOutcome.PLANNED

        assert [(record['site'], record['action']) for record in f.plan_checks()] == [
            ('revalidation_skip', 'proceed'),
        ]


_DONE_COMMIT = 'd0' * 20


def _stamped_plan_with_done_step(artifacts: TaskArtifacts) -> dict[str, Any]:
    """A prior session's stamped plan whose test step-1 is done; it misses REF, as the revalidation branch receives it."""
    _write_plan(artifacts)
    plan = artifacts.read_plan()
    plan['steps'][0] = {**plan['steps'][0], 'status': 'done', 'commit': _DONE_COMMIT}
    artifacts.write_plan(plan)
    artifacts.stamp_plan_provenance('prior-session', task_text_fp='tfp:prior', base_commit='oldbase')
    return artifacts.read_plan()


def _keep_plan(_artifacts: TaskArtifacts) -> None:
    """A revalidation pass that leaves plan.json as it is."""


def _rewrite_keeping_done_step(artifacts: TaskArtifacts) -> None:
    """A revalidation pass or repair that keeps done step-1, still misses REF, and rewords step-2."""
    plan = artifacts.read_plan()
    plan['steps'][1] = {**plan['steps'][1], 'description': 'fix the farewell'}
    plan['_finalized_at'] = _REPAIR_CONFIRMED_AT
    artifacts.write_plan(plan)


def _remedy_restoring_done_step(artifacts: TaskArtifacts) -> None:
    """A β remedy pass: done step-1 back, then a pending test reproducing REF, then the pending impl step."""
    plan = artifacts.read_plan()
    reproducing, fix = plan['steps']
    plan['steps'] = [
        {**reproducing, 'id': 'step-1', 'reproduces': [], 'status': 'done', 'commit': _DONE_COMMIT},
        {**reproducing, 'id': 'step-3'},
        fix,
    ]
    artifacts.write_plan(plan)


@pytest.mark.asyncio
class TestRevalidationPlanSite:
    """``_plan()`` down the revalidation branch in enforce: the defect repair is held to β and the prerequisite check."""

    @pytest.mark.defect('review:7052:0de7bc3790d6')
    async def test_a_repair_dropping_the_done_step_is_refused_by_beta(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(
            tmp_path, monkeypatch, DefectTestsMode.ENFORCE,
            architects=[_keep_plan, _repair_reproducing, _repair_reproducing],
        )
        before = _stamped_plan_with_done_step(f.artifacts)

        assert await f.wf._plan() is WorkflowOutcome.BLOCKED

        refusals = [
            row['data'] for row in f.events.fetch_events_by_type(EventType.done_step_integrity_refused)
        ]
        assert len(refusals) == 1
        assert refusals[0]['undisposed_drops'] == [{'step_id': 'step-1', 'commit': _DONE_COMMIT}]
        assert f.artifacts.read_plan() == before
        assert not f.artifacts.is_plan_locked()
        assert f.invoke.await_count == 3
        assert f.artifacts.get_defect_plan_repairs_total() == 1
        assert [record['action'] for record in f.plan_checks()] == ['repair']

    @pytest.mark.defect('review:7052:0de7bc3790d6')
    async def test_a_beta_remedy_keeping_the_reproduction_is_checked_again_and_proceeds(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(
            tmp_path, monkeypatch, DefectTestsMode.ENFORCE,
            architects=[_keep_plan, _repair_reproducing, _remedy_restoring_done_step],
        )
        _stamped_plan_with_done_step(f.artifacts)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        step_1 = f.artifacts.read_plan()['steps'][0]
        assert (step_1['id'], step_1['status'], step_1['commit']) == ('step-1', 'done', _DONE_COMMIT)
        assert f.invoke.await_count == 3
        assert [record['action'] for record in f.plan_checks()] == ['repair', 'proceed']

    async def test_a_gate_block_restores_the_pre_revision_plan(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(
            tmp_path, monkeypatch, DefectTestsMode.ENFORCE,
            architects=[_rewrite_keeping_done_step, _rewrite_keeping_done_step],
        )
        before = _stamped_plan_with_done_step(f.artifacts)

        assert await f.wf._plan() is WorkflowOutcome.BLOCKED

        f.mark_blocked.assert_awaited_once()
        checks = f.plan_checks()
        assert [(record['site'], record['action']) for record in checks] == [('plan', 'repair'), ('plan', 'block')]
        assert json.loads(f.mark_blocked.await_args.kwargs['detail']) == checks[-1]
        assert f.artifacts.read_plan() == before
        assert not f.artifacts.is_plan_locked()
        assert f.invoke.await_count == 2


_SIMPLE = {'complexity': 'simple'}


def _pending_defect(ref: str) -> dict[str, Any]:
    open_defect = DefectDeclaration.model_validate(_defect(ref))
    closure = Exemption(reason=ExemptionReason.NEEDS_EXTERNAL_SYSTEM, owner=Debt(TicketRef(TICKET_OWNER['id'])))
    return apply_event(open_defect, DeclareClosure(ref=ref, closure=closure)).model_dump(mode='json')


class TestSimplePathVeto:
    @pytest.mark.parametrize(('mode', 'expected'), [
        (DefectTestsMode.ENFORCE, False), (DefectTestsMode.SHADOW, True), (DefectTestsMode.OFF, True),
    ])
    def test_an_open_defect_keeps_enforce_off_the_simple_path(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: DefectTestsMode, expected: bool,
    ):
        f = _make(tmp_path, monkeypatch, mode, extra_metadata=_SIMPLE)
        f.wf.config.simple_task_enabled = True

        assert (f.wf._select_execution_path().path is ExecutionPath.SIMPLE_TASK) is expected

    def test_a_pending_defect_does_not_veto(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(
            tmp_path, monkeypatch, DefectTestsMode.ENFORCE,
            extra_metadata={**_SIMPLE, DEFECTS_METADATA_KEY: [_pending_defect(REF)]},
        )
        f.wf.config.simple_task_enabled = True

        assert f.wf._select_execution_path().path is ExecutionPath.SIMPLE_TASK


def _simple_task_plan(artifacts: TaskArtifacts) -> None:
    """What a SIMPLE_TASK leaves: one done impl step reproducing nothing, and SECOND_REF withdrawn."""
    _write_plan(artifacts)
    plan = artifacts.read_plan()
    plan['steps'] = [{**plan['steps'][1], 'status': 'done', 'commit': 'abc123'}]
    artifacts.write_plan(plan)
    plan_tools._declare_withdrawn(artifacts, SECOND_REF, WithdrawalCode.TEST_WAS_WRONG.value)


@pytest.mark.asyncio
class TestSimpleTaskSite:
    async def test_shadow_records_the_simple_plan_and_copies_its_declarations(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(
            tmp_path, monkeypatch, DefectTestsMode.SHADOW, defects=(REF, SECOND_REF), architects=[_simple_task_plan],
            extra_metadata=_SIMPLE,
        )
        f.wf.briefing.build_simple_task_prompt = AsyncMock(return_value='SIMPLE PROMPT')

        assert await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK) is WorkflowOutcome.PLANNED

        assert f.plan_checks() == [_check_record(
            site='simple_task', mode='shadow', outcome='missing', refs=[REF], action='proceed', repairs=0,
        )]
        defects = {
            entry.ref: entry
            for entry in map(DefectDeclaration.model_validate, f.metadata()[DEFECTS_METADATA_KEY])
        }
        assert defects[SECOND_REF].status is DefectStatus.PENDING
        assert defects[REF].status is DefectStatus.OPEN


@pytest.mark.asyncio
class TestLeafOwnerSite:
    async def test_shadow_records_the_leaf_owner_plan_at_its_own_site(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(
            tmp_path, monkeypatch, DefectTestsMode.SHADOW, defects=(REF, SECOND_REF), architects=[_simple_task_plan],
            extra_metadata={'execution_path': 'leaf_owner'},
        )
        f.wf.briefing.build_leaf_owner_prompt = AsyncMock(return_value='LEAF OWNER PROMPT')
        f.wf._detect_committed_branch_work = AsyncMock(return_value=[])

        assert await f.wf._run_single_session(ExecutionPath.LEAF_OWNER) is WorkflowOutcome.PLANNED

        assert f.plan_checks() == [_check_record(
            site='leaf_owner', mode='shadow', outcome='missing', refs=[REF], action='proceed', repairs=0,
        )]
