"""The task workflow records every contagion-guard call and call-site skip as one main_probe row (task 12045).

``TaskWorkflow._verify_debugfix_loop`` runs one red verify, then a green one.
The guard is either patched (to check it is skipped or handed a sink) or real,
over ``MainProbeHarness`` doubles. ``workflow.event_store`` is a real store.
"""

from __future__ import annotations

import asyncio
import logging
from contextlib import ExitStack
from dataclasses import replace
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _main_probe_doubles import PROBE_MODULES, MainProbeHarness

from orchestrator import verify
from orchestrator.agents.invoke import AgentResult
from orchestrator.artifacts import TaskArtifacts
from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.scheduler import TaskAssignment
from orchestrator.verify import VerifyResult
from orchestrator.verify_evidence import module_leg_unit
from orchestrator.workflow import TaskWorkflow, WorkflowOutcome

pytestmark = pytest.mark.medium

MAIN_SHA = 'feedbeef' * 5
TASK_ID = '42'

COMPILE_ERROR = VerifyResult(
    passed=False, test_output='', lint_output='', type_output='error TS2769: foo.tsx:12',
    summary='TS2769 compile_error', cause_hint='error TS2769: foo.tsx:12', category='compile_error',
)
PASSED = VerifyResult(passed=True, test_output='', lint_output='', type_output='', summary='all checks passed')


class _Scene:
    def __init__(self, tmp_path: Path, *, escalate: bool = True, task_id: str = TASK_ID) -> None:
        self.config = OrchestratorConfig(
            project_root=tmp_path,
            max_concurrent_tasks=1,
            max_verify_attempts=3,
            escalate_preexisting_main_break=escalate,
            verify_admission_enabled=False,
            git=GitConfig(main_branch='main', branch_prefix='task/', remote='origin', worktree_dir='.worktrees'),
        )
        self.harness = MainProbeHarness(self.config, MAIN_SHA, tmp_path / 'probe')
        self.harness.git_ops.rebase_onto_main = AsyncMock(return_value=None)
        worktree = tmp_path / 'task-wt'
        worktree.mkdir()
        scheduler = MagicMock()
        scheduler.set_task_status = AsyncMock()
        self.workflow = TaskWorkflow(
            assignment=TaskAssignment(
                task_id=task_id,
                task={
                    'id': task_id, 'title': 'X', 'description': '', 'status': 'pending',
                    'metadata': {'files': ['lib']}, 'dependencies': [],
                },
                modules=['lib'],
            ),
            config=self.config, git_ops=self.harness.git_ops, scheduler=scheduler,
            briefing=MagicMock(), mcp=MagicMock(),
        )
        workflow = self.workflow
        workflow.worktree = worktree
        artifacts = TaskArtifacts(worktree)
        artifacts.init(task_id, 'X', 'desc', base_commit='base-sha-old')
        workflow.artifacts = artifacts
        workflow.plan = {'task_id': task_id, 'steps': []}
        workflow._check_escalations = MagicMock(return_value=[])
        workflow.briefing.build_debugger_prompt = AsyncMock(return_value='debug')
        self.invoke = AsyncMock(return_value=AgentResult(success=True, output=''))
        workflow._invoke = self.invoke
        workflow._get_head_commit = AsyncMock(return_value='head-sha')
        workflow._inter_iteration_rebase = AsyncMock(return_value=None)
        self.store = EventStore(tmp_path / 'runs.db', 'run-a')
        workflow.event_store = self.store

    def run(self, red: VerifyResult, *, guard: AsyncMock | None = None) -> WorkflowOutcome:
        verifies = iter([red, PASSED])

        async def _verify(*args, **kwargs) -> VerifyResult:
            return next(verifies)

        async def _drive() -> WorkflowOutcome:
            with ExitStack() as stack:
                stack.enter_context(patch('orchestrator.workflow.run_scoped_verification', side_effect=_verify))
                stack.enter_context(self.harness.patched())
                if guard is not None:
                    stack.enter_context(patch('orchestrator.workflow.verify_failure_is_preexisting_on_main', new=guard))
                return await self.workflow._verify_debugfix_loop()

        return asyncio.run(_drive())

    def rows(self, event_type: EventType = EventType.main_probe) -> list[dict]:
        return self.store.fetch_events_by_type(event_type)


def _lines(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage() for r in caplog.records
        if r.name == 'orchestrator.main_probe_events' and r.getMessage().startswith('contagion_guard ')
    ]


@pytest.fixture
def info(caplog: pytest.LogCaptureFixture) -> pytest.LogCaptureFixture:
    caplog.set_level(logging.INFO, logger='orchestrator.main_probe_events')
    return caplog


class TestCallSiteSkips:
    def test_the_guard_switched_off_records_skipped_disabled(self, tmp_path: Path, info) -> None:
        scene = _Scene(tmp_path, escalate=False)
        guard = AsyncMock(return_value=(False, ''))

        scene.run(COMPILE_ERROR, guard=guard)

        guard.assert_not_awaited()
        [row] = scene.rows()
        assert (row['task_id'], row['role'], row['phase']) == (TASK_ID, 'task', 'verify')
        data = row['data']
        assert (data['path'], data['verdict'], data['attempt'], data['origin_host']) == (
            'skipped_disabled', 'failsafe', 1, 'local',
        )
        [line] = _lines(info)
        assert 'path=skipped_disabled' in line

    def test_a_timed_out_red_records_skipped_timed_out(self, tmp_path: Path) -> None:
        scene = _Scene(tmp_path)
        guard = AsyncMock(return_value=(False, ''))

        scene.run(VerifyResult(
            passed=False, test_output='', lint_output='', type_output='', summary='timed out',
            timed_out=True, category='compile_error',
        ), guard=guard)

        guard.assert_not_awaited()
        assert [row['data']['path'] for row in scene.rows()] == ['skipped_timed_out']

    def test_a_skip_category_records_skipped_category(self, tmp_path: Path) -> None:
        scene = _Scene(tmp_path)
        guard = AsyncMock(return_value=(False, ''))

        scene.run(VerifyResult(
            passed=False, test_output='', lint_output='', type_output='', summary='infra',
            category='infra_timeout',
        ), guard=guard)

        guard.assert_not_awaited()
        assert [row['data']['path'] for row in scene.rows()] == ['skipped_category']


class TestTheRealGuard:
    def test_main_passing_records_a_task_own_legacy_probe(self, tmp_path: Path, info) -> None:
        scene = _Scene(tmp_path)
        scene.harness.scoped_result = PASSED

        outcome = scene.run(COMPILE_ERROR)

        assert outcome is WorkflowOutcome.DONE
        scene.invoke.assert_called()
        [row] = scene.rows()
        data = row['data']
        assert (data['path'], data['verdict'], data['reason'], data['main_sha'], data['probe_host']) == (
            'legacy_probe', 'task_own', 'probe_passed', MAIN_SHA, 'local',
        )
        [line] = _lines(info)
        assert line.startswith(f'contagion_guard task={TASK_ID} role=task attempt=1 path=legacy_probe ')

    def test_main_failing_alike_blocks_as_before_and_records_inherited(self, tmp_path: Path) -> None:
        scene = _Scene(tmp_path)
        scene.harness.scoped_result = COMPILE_ERROR

        outcome = scene.run(COMPILE_ERROR)

        assert outcome is WorkflowOutcome.BLOCKED
        info = scene.workflow._inherited_break_info
        assert info is not None and info['category'] == 'preexisting_main_break'
        scene.invoke.assert_not_called()
        [row] = scene.rows()
        assert (row['data']['path'], row['data']['verdict'], row['data']['reason']) == (
            'legacy_probe', 'inherited', 'signature_match',
        )


class TestTheGatePassAtMainsTip:
    """Main's gate proved the failing test green: 9 calls in 10 skip the probe, the tenth audits it (task 15697)."""

    TEST_RED = VerifyResult(
        passed=False, test_output='FAILED A/tests/test_a.py::test_x - boom\n', lint_output='', type_output='',
        summary='1 failed', cause_hint='FAILED A/tests/test_a.py::test_x', category='test_failure',
        units=(module_leg_unit('A', 'test', 1),),
    )
    MAIN_ALIKE = replace(TEST_RED, test_output='')
    NOT_AUDITED, AUDITED = '42', '20'

    def _scene(self, tmp_path: Path, task_id: str) -> _Scene:
        scene = _Scene(tmp_path, task_id=task_id)
        scene.config._module_configs = {'A': PROBE_MODULES['A']}
        assert scene.workflow.worktree is not None
        test_file = scene.workflow.worktree / 'A' / 'tests' / 'test_a.py'
        test_file.parent.mkdir(parents=True)
        test_file.write_text('')
        verify.seed_gate_pass_baseline(MAIN_SHA, replace(
            PASSED, failing_test_ids=[], failing_test_ids_by_module={'A': []}, skipped_test_ids=[],
        ))
        return scene

    def test_an_unaudited_attempt_goes_to_the_debugger_without_a_probe(self, tmp_path: Path) -> None:
        scene = self._scene(tmp_path, self.NOT_AUDITED)
        scene.harness.scoped_result = self.MAIN_ALIKE

        outcome = scene.run(self.TEST_RED)

        assert outcome is WorkflowOutcome.DONE
        scene.invoke.assert_called()
        assert scene.harness.worktrees == []
        [row] = scene.rows()
        assert [row['data'][key] for key in ('path', 'verdict', 'reason', 'audit')] == [
            'baseline_hit', 'task_own', 'baseline_attributed', None,
        ]

    def test_an_audit_main_passes_agrees(self, tmp_path: Path) -> None:
        scene = self._scene(tmp_path, self.AUDITED)
        scene.harness.scoped_result = PASSED

        outcome = scene.run(self.TEST_RED)

        assert outcome is WorkflowOutcome.DONE
        [row] = scene.rows()
        assert (row['data']['path'], row['data']['audit']) == ('legacy_probe', 'agreed')
        assert scene.rows(EventType.main_probe_audit_disagreement) == []

    def test_an_audit_that_finds_main_red_blocks_on_it(self, tmp_path: Path) -> None:
        scene = self._scene(tmp_path, self.AUDITED)
        scene.harness.scoped_result = self.MAIN_ALIKE

        outcome = scene.run(self.TEST_RED)

        assert outcome is WorkflowOutcome.BLOCKED
        info = scene.workflow._inherited_break_info
        assert info is not None and info['category'] == 'preexisting_main_break'
        [row] = scene.rows()
        assert (row['data']['path'], row['data']['audit']) == ('legacy_probe', 'disagreed')
        [disagreement] = scene.rows(EventType.main_probe_audit_disagreement)
        assert disagreement['task_id'] == self.AUDITED
        assert disagreement['data']['main_sha'] == MAIN_SHA


def test_a_patched_guard_is_handed_a_sink_and_writes_nothing(tmp_path: Path) -> None:
    scene = _Scene(tmp_path)
    guard = AsyncMock(return_value=(False, ''))

    scene.run(COMPILE_ERROR, guard=guard)

    guard.assert_awaited_once()
    call = guard.await_args
    assert call is not None
    assert callable(call.kwargs['record_sink'])
    assert call.kwargs['role'] == 'task'
    assert scene.rows() == []
