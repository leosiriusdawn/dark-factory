"""Every orchestrator agent call site hands its spawn a placement and records the reading (PRD C5, orchestrator side).

plans/per-consumer-resource-recording-prd.md D9/C5; contract
docs/cgroup-slice-topology.md §Agent cgroups. The placement source is a real
``AgentCgroups`` prepared over the fake cgroupfs of
orchestrator/tests/_agent_cgroup_tree.py. Each call site is checked with the
switch on and off: off, its spawn carries no ``placement`` at all.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _agent_cgroup_tree import remove_tree, split_service_tree
from _gated_call_sites import make_review_checkpoint, watcher_rotation_harness
from _named_project_root import named_project_root
from _orch_helpers import pydantic_spec
from _recording_event_store import _RecordingEventStore
from _review_checkpoint_root import review_scratch_root
from _run_slot_driver import build_slot_harness, run_slot_with
from _steward_helpers import _make_escalation, _make_result
from _workflow_helpers import fixed_prompt
from escalation.queue import EscalationQueue
from shared.billing_mode import BillingMode
from shared.cgroup_placement import AttemptResources, CgroupPlacement
from shared.cli_invoke import SubprocessResult
from shared.cli_result import AgentResult
from shared.usage_gate import UsageGate

from orchestrator.agent_cgroups import AgentCgroups, SplitService
from orchestrator.agent_cgroups_config import AgentCgroupsConfig
from orchestrator.agents.invoke import invoke_agent
from orchestrator.agents.roles import IMPLEMENTER
from orchestrator.build_canon_config import BuildCanonConfig
from orchestrator.config import OrchestratorConfig
from orchestrator.harness import Harness
from orchestrator.review_checkpoint import ReviewCheckpoint
from orchestrator.routing import RoutingDecision
from orchestrator.verify import VerifyResult
from orchestrator.workflow import TaskWorkflow, build_workflow
from orchestrator.workflow_types import TerminalReport, WorkflowOutcome, WorkflowState

_READING = AttemptResources.unavailable('the reading a test runner returned')


@dataclass(frozen=True)
class PlacementSource:
    """A prepared AgentCgroups and the fake service whose children it makes."""

    cgroups: AgentCgroups
    service_dir: Path

    def placed_child(self, placement: object) -> Path:
        """Spawn once through *placement* and return the child it made under the service."""
        assert placement is not None, 'expected a placement'
        assert isinstance(placement, CgroupPlacement)
        child = placement.before_spawn().cgroup_dir
        assert child.parent == self.service_dir
        assert child.is_dir()
        return child


def placement_source(tmp_path: Path, *, enabled: bool = True) -> PlacementSource:
    root = tmp_path / 'cgroupfs'
    service_dir, own = split_service_tree(root)
    config = OrchestratorConfig(project_root=tmp_path, agent_cgroups=AgentCgroupsConfig(enabled=enabled))
    cgroups = AgentCgroups(config, cgroup_root=root, remove_child=remove_tree)
    assert isinstance(cgroups.prepare('test', own), SplitService)
    return PlacementSource(cgroups, service_dir)


def _named(child: Path, stem: str) -> bool:
    return re.fullmatch(rf'{re.escape(stem)}-1-[0-9a-f]{{8}}', child.name) is not None


class _RecordingRunner:
    """A CliRunner recording each call's keyword arguments; answers *result*."""

    def __init__(self, result: SubprocessResult) -> None:
        self.result = result
        self.calls: list[dict[str, Any]] = []

    async def __call__(self, cmd: list[str], cwd: Path, env: dict[str, str], **kwargs: Any) -> SubprocessResult:
        self.calls.append(kwargs)
        return self.result


def _empty_run(**overrides: Any) -> SubprocessResult:
    return SubprocessResult(stdout='', stderr='', returncode=0, duration_ms=1, **overrides)


async def _invoke_claude(tmp_path: Path, runner: _RecordingRunner, **kwargs: Any) -> AgentResult:
    return await invoke_agent(
        prompt='p', system_prompt='s', cwd=tmp_path, model='opus', runner=runner, **kwargs,
    )


def _sandbox_active():
    return (
        patch('orchestrator.agents.sandbox_dispatch.resolve_active_backend', return_value='bwrap'),
        patch(
            'orchestrator.agents.sandbox_dispatch.wrap_command',
            side_effect=lambda cmd, cwd, mods, writable_extras=None, canon_root='': cmd,
        ),
    )


@pytest.mark.asyncio
class TestInvokeAgent:
    async def test_an_unsandboxed_claude_spawn_reaches_the_runner_with_the_placement(self, tmp_path):
        placement = placement_source(tmp_path).cgroups.placement_for(task_id='42', role='implementer')
        runner = _RecordingRunner(_empty_run())

        await _invoke_claude(tmp_path, runner, placement=placement)

        [call] = runner.calls
        assert call['placement'] is placement

    async def test_an_unsandboxed_claude_spawn_without_a_placement_passes_none_on(self, tmp_path):
        recorder = AsyncMock(return_value=AgentResult(success=True, output='ok'))
        with patch('orchestrator.agents.invoke.invoke_claude_agent', new=recorder):
            await invoke_agent(prompt='p', system_prompt='s', cwd=tmp_path)

        assert 'placement' not in recorder.call_args.kwargs

    async def test_a_sandboxed_claude_spawn_reaches_the_runner_with_the_placement(self, tmp_path):
        placement = placement_source(tmp_path).cgroups.placement_for(task_id='42', role='implementer')
        runner = _RecordingRunner(_empty_run(cgroup_resources=_READING))
        resolve, wrap = _sandbox_active()

        with resolve, wrap:
            result = await _invoke_claude(tmp_path, runner, sandbox_modules=['m'], placement=placement)

        [call] = runner.calls
        assert call['placement'] is placement
        assert result.cgroup_resources == _READING

    async def test_a_sandboxed_claude_spawn_without_a_placement_carries_no_placement_key(self, tmp_path):
        runner = _RecordingRunner(_empty_run())
        resolve, wrap = _sandbox_active()

        with resolve, wrap:
            await _invoke_claude(tmp_path, runner, sandbox_modules=['m'])

        [call] = runner.calls
        assert 'placement' not in call

    async def test_a_codex_spawn_ignores_the_placement(self, tmp_path):
        source = placement_source(tmp_path)
        placement = source.cgroups.placement_for(task_id='42', role='implementer')
        runner = _RecordingRunner(_empty_run())

        result = await _invoke_claude(
            tmp_path, runner, backend='codex', sandbox_modules=None, placement=placement,
        )

        [call] = runner.calls
        assert 'placement' not in call
        assert result.cgroup_resources is None
        assert list(source.service_dir.glob('agent-*')) == []


_DECISION = RoutingDecision(
    model='opus', effort='high', budget_usd=5.0, max_turns=50, source_layer='config', rule_id=None,
)


def _workflow_config() -> MagicMock:
    """The spec'd config double test_workflow_invocation_end_truthful.py drives ``_invoke`` with."""
    cfg = MagicMock(spec_set=pydantic_spec(OrchestratorConfig))
    cfg.fused_memory.project_id = 'dark_factory'
    cfg.fused_memory.url = 'http://localhost:8002'
    cfg.max_review_cycles = 2
    cfg.max_amendment_rounds = 1
    cfg.lock_depth = 2
    cfg.steward_completion_timeout = 300.0
    cfg.timeouts.working_idle_secs = 999.0
    cfg.invocation_timeout = 8888.0
    cfg.absolute_cap_secs.side_effect = {IMPLEMENTER.name: 8888.0}.__getitem__
    cfg.budgets.implementer = 5.0
    cfg.max_turns.implementer = 50
    cfg.backends.implementer = 'claude'
    cfg.sandbox.enabled = False
    cfg.billing_mode = BillingMode.POOL
    cfg.env_overrides = {}
    cfg.role_env_overrides = {}
    cfg.jobserver.agent_env.return_value = {}
    cfg.cpu_priority.agent_env.return_value = {}
    cfg.cpu_governance.agent_env.return_value = {}
    cfg.build_canon = BuildCanonConfig()
    return cfg


def _workflow(cost_store: MagicMock, agent_cgroups: AgentCgroups | None) -> TaskWorkflow:
    assignment = MagicMock()
    assignment.task_id = '2360'
    assignment.task = {'id': '2360', 'title': 'Test Task', 'description': 'd'}
    assignment.modules = []
    return build_workflow(
        assignment=assignment,
        config=_workflow_config(),
        git_ops=MagicMock(),
        scheduler=MagicMock(),
        briefing=MagicMock(),
        mcp=MagicMock(),
        event_store=_RecordingEventStore(),  # type: ignore[arg-type]
        cost_store=cost_store,  # type: ignore[arg-type]
        agent_cgroups=agent_cgroups,
    )


def _recording_cost_store() -> MagicMock:
    return MagicMock(save_invocation=AsyncMock(), model_cost_in_window=AsyncMock(return_value=0.0))


@pytest.mark.asyncio
class TestTaskWorkflowInvoke:
    async def _invoke(
        self, tmp_path: Path, agent_cgroups: AgentCgroups | None, result: AgentResult,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        cost_store = _recording_cost_store()
        workflow = _workflow(cost_store, agent_cgroups)
        dispatch = AsyncMock(return_value=result)
        with (
            patch('orchestrator.workflow.resolve_route', return_value=_DECISION),
            patch('orchestrator.workflow.invoke_with_cap_retry', new=dispatch),
        ):
            await workflow._invoke(IMPLEMENTER, build_prompt=fixed_prompt('p'), cwd=tmp_path)
        cost_store.save_invocation.assert_awaited_once()
        return dispatch.call_args.kwargs, cost_store.save_invocation.call_args.kwargs

    async def test_the_spawn_gets_a_placement_and_the_row_gets_its_reading(self, tmp_path):
        source = placement_source(tmp_path)
        result = AgentResult(success=True, output='ok', subtype='success', cgroup_resources=_READING)

        dispatched, saved = await self._invoke(tmp_path, source.cgroups, result)

        assert _named(source.placed_child(dispatched['placement']), 'agent-2360-implementer')
        assert saved['resources'] == _READING

    @pytest.mark.parametrize('switched', ['off', 'absent'])
    async def test_without_a_placement_the_spawn_carries_none_and_the_row_reads_none(self, tmp_path, switched):
        cgroups = placement_source(tmp_path, enabled=False).cgroups if switched == 'off' else None
        result = AgentResult(success=True, output='ok', subtype='success')

        dispatched, saved = await self._invoke(tmp_path, cgroups, result)

        assert 'placement' not in dispatched
        assert saved['resources'] is None


def _patch_review_dispatch(monkeypatch: pytest.MonkeyPatch, result: AgentResult) -> AsyncMock:
    dispatch = AsyncMock(return_value=result)
    monkeypatch.setattr('orchestrator.review_checkpoint.invoke_with_cap_retry', dispatch)
    monkeypatch.setattr(
        'orchestrator.review_checkpoint.run_full_verification',
        AsyncMock(return_value=VerifyResult(
            passed=True, summary='OK', test_output='', lint_output='', type_output='',
        )),
    )
    return dispatch


async def _run_review(agent_cgroups: AgentCgroups, cost_store: MagicMock) -> None:
    rig = make_review_checkpoint()
    with review_scratch_root('review-placement-') as project_root:
        rig.config.project_root = project_root
        rig.config.review.reports_dir = Path('reports')
        checkpoint = ReviewCheckpoint(rig.config, rig.mcp, None, agent_cgroups=agent_cgroups)
        checkpoint.event_store = _RecordingEventStore()  # type: ignore[assignment]
        checkpoint.cost_store = cost_store  # type: ignore[assignment]
        await checkpoint.run_focused()


@pytest.mark.asyncio
class TestReviewCheckpoint:
    _RESULT = AgentResult(
        success=True, output='', subtype='success', cgroup_resources=_READING,
        structured_output={'findings': [], 'summary': 'all good'},
    )

    async def test_the_deep_reviewer_spawn_gets_a_placement_and_its_row_the_reading(self, tmp_path, monkeypatch):
        source = placement_source(tmp_path)
        dispatch = _patch_review_dispatch(monkeypatch, self._RESULT)
        cost_store = _recording_cost_store()

        await _run_review(source.cgroups, cost_store)

        assert _named(source.placed_child(dispatch.call_args.kwargs['placement']), 'agent-deep-reviewer')
        assert cost_store.save_invocation.call_args.kwargs['resources'] == _READING

    async def test_switched_off_the_deep_reviewer_spawn_carries_no_placement(self, tmp_path, monkeypatch):
        dispatch = _patch_review_dispatch(monkeypatch, self._RESULT)

        await _run_review(placement_source(tmp_path, enabled=False).cgroups, _recording_cost_store())

        assert 'placement' not in dispatch.call_args.kwargs


@pytest.mark.asyncio
class TestSteward:
    async def _dispatch(self, make_steward, agent_cgroups: AgentCgroups) -> dict[str, Any]:
        steward = make_steward(agent_cgroups=agent_cgroups)
        with patch(
            'orchestrator.steward.invoke_with_cap_retry', new_callable=AsyncMock,
            return_value=_make_result(session_id='sess-x'),
        ) as dispatch:
            await steward._invoke_with_session(
                prompt='p', cwd=steward.worktree, mcp_config={'mcpServers': {}},
                per_invocation_budget=3.0, escalation=_make_escalation(),
            )
        return dispatch.call_args.kwargs

    async def test_the_steward_spawn_gets_a_placement(self, make_steward, tmp_path):
        source = placement_source(tmp_path)

        dispatched = await self._dispatch(make_steward, source.cgroups)

        assert _named(source.placed_child(dispatched['placement']), 'agent-42-steward')

    async def test_switched_off_the_steward_spawn_carries_no_placement(self, make_steward, tmp_path):
        dispatched = await self._dispatch(make_steward, placement_source(tmp_path, enabled=False).cgroups)

        assert 'placement' not in dispatched


@pytest.mark.asyncio
class TestWatcherRotation:
    async def _dispatch(self, tmp_path: Path, agent_cgroups: AgentCgroups) -> dict[str, Any]:
        harness = watcher_rotation_harness(tmp_path, MagicMock(spec=UsageGate))
        harness.agent_cgroups = agent_cgroups
        with patch(
            'orchestrator.harness.invoke_with_cap_retry', new_callable=AsyncMock,
            return_value=_make_result(session_id='sess-w'),
        ) as dispatch:
            await harness._run_watcher_rotation()
        return dispatch.call_args.kwargs

    async def test_the_rotation_spawn_gets_a_placement(self, tmp_path):
        source = placement_source(tmp_path)

        dispatched = await self._dispatch(tmp_path, source.cgroups)

        assert _named(source.placed_child(dispatched['placement']), 'agent-escalation-watcher-auto')

    async def test_switched_off_the_rotation_spawn_carries_no_placement(self, tmp_path):
        dispatched = await self._dispatch(tmp_path, placement_source(tmp_path, enabled=False).cgroups)

        assert 'placement' not in dispatched


_TASK = '10462'


def _done() -> TerminalReport:
    return TerminalReport(
        outcome=WorkflowOutcome.DONE, reason='', phase=WorkflowState.DONE, detail='', category=None,
    )


class TestHarnessPlumbing:
    """The harness hands its one placement source to every agent call site it builds."""

    def test_the_review_checkpoint_gets_the_harness_source(self, mock_orch_config):
        mock_orch_config.review.enabled = True
        with (
            patch('orchestrator.harness.McpLifecycle'),
            patch('orchestrator.harness.Scheduler'),
            patch('orchestrator.harness.BriefingAssembler'),
        ):
            harness = Harness(mock_orch_config)

        assert harness.review_checkpoint is not None
        assert harness.review_checkpoint.agent_cgroups is harness.agent_cgroups

    @pytest.mark.asyncio
    async def test_a_dispatched_workflow_and_its_steward_get_the_harness_source(self, tmp_path):
        harness = build_slot_harness(
            OrchestratorConfig(project_root=named_project_root(tmp_path, 'dark_factory')), task_id=_TASK,
        )
        harness._escalation_queue = EscalationQueue(tmp_path / 'escalations')

        slot = await run_slot_with(harness, AsyncMock(return_value=_done()), task_id=_TASK)

        assert slot.workflow_kwargs['agent_cgroups'] is harness.agent_cgroups
        steward = slot.workflow_kwargs['steward_factory'](tmp_path / 'worktree')
        try:
            assert steward.agent_cgroups is harness.agent_cgroups
        finally:
            await steward.stop()
