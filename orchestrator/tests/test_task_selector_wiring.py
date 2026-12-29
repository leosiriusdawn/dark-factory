"""The task selector's wiring (task 8396): one source per harness, read by every task-role verify site.

The harness builds one TaskSelectorSource and hands that same object to its
TaskVerifyDispatcher and to every workflow it builds. The workflow's
post-rebase re-verify, which does not go through the dispatcher, plans with
that source's input for its plan's files.
"""

from __future__ import annotations

import asyncio
import contextlib
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _gate_fixtures import TEST_DEPLOYED_SHA
from _git_fixtures import seed_repo
from _host_health_helpers import until
from _task_workflow_scene import forked_task_workflow, task_scene_config

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.event_store import EventStore
from orchestrator.git_ops import GitOps
from orchestrator.harness import Harness
from orchestrator.scheduler import TaskAssignment
from orchestrator.slot_lease import SlotLease
from orchestrator.task_selector import TaskSelectorInput
from orchestrator.task_selector_source import TaskSelectorSource
from orchestrator.task_verify_dispatch import TaskVerifyDispatcher
from orchestrator.verify import VerifyResult
from orchestrator.verify_selection import SelectorMode

pytestmark = [pytest.mark.usefixtures('code_default_config'), pytest.mark.medium]

_SELECTOR_INPUT = TaskSelectorInput(
    mode=SelectorMode.LOG, graph_sha='g' * 40, registry_sha='r' * 64, wf_days=28, new_files=frozenset(),
    hot=frozenset(), fresh_modules=frozenset({'lib'}), reachable=frozenset(), blanket={},
)
_PASSED = VerifyResult(passed=True, test_output='', lint_output='', type_output='', summary='verified')


class _Source:
    """A TaskSelectorSource stand-in answering one input; each ``input_for`` call is kept in *asked*."""

    def __init__(self) -> None:
        self.asked: list[tuple[OrchestratorConfig, list[str]]] = []

    async def input_for(self, config: OrchestratorConfig, task_files: list[str]) -> TaskSelectorInput | None:
        self.asked.append((config, list(task_files)))
        return _SELECTOR_INPUT


async def _post_rebase_reverify(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, source: _Source | None, files: list[str] | None,
) -> tuple[OrchestratorConfig, dict[str, Any]]:
    """Rebase a forked task with the pre-merge re-verify on; return its config and the re-verify's keywords."""
    config = task_scene_config(tmp_path)
    config.pre_merge_reverify = True
    store = EventStore(tmp_path / 'events.db', run_id='r')
    workflow = await forked_task_workflow(
        config, GitOps(config.git, config.project_root), store, monkeypatch, task_selector=source,
    )
    if files is not None:
        workflow.plan = {**workflow.plan, 'files': files}
    verify = AsyncMock(return_value=_PASSED)
    monkeypatch.setattr('orchestrator.workflow.run_scoped_verification', verify)

    assert await workflow._rebase_before_enqueue() is True

    assert verify.await_args is not None
    return config, dict(verify.await_args.kwargs)


@pytest.mark.asyncio
class TestThePostRebaseReverifyPlansWithTheSelector:
    async def test_it_plans_with_its_sources_input_for_the_plans_files(self, tmp_path, monkeypatch):
        source = _Source()

        config, kwargs = await _post_rebase_reverify(tmp_path, monkeypatch, source=source, files=['lib'])

        assert source.asked == [(config, ['lib'])]
        assert kwargs['task_selector'] is _SELECTOR_INPUT

    async def test_a_workflow_with_no_source_plans_with_none(self, tmp_path, monkeypatch):
        _config, kwargs = await _post_rebase_reverify(tmp_path, monkeypatch, source=None, files=['lib'])

        assert kwargs['task_selector'] is None

    async def test_a_plan_with_no_files_asks_no_source(self, tmp_path, monkeypatch):
        source = _Source()

        _config, kwargs = await _post_rebase_reverify(tmp_path, monkeypatch, source=source, files=None)

        assert source.asked == []
        assert kwargs['task_selector'] is None


def _harness(tmp_path: Path) -> Harness:
    config = OrchestratorConfig(
        project_root=seed_repo(tmp_path / 'repo'),
        git=GitConfig(
            main_branch='main', branch_prefix='task/', remote='origin',
            worktree_dir='.worktrees', push_after_advance=False,
        ),
    )
    with patch('orchestrator.harness.McpLifecycle'), \
         patch('orchestrator.harness.Scheduler'), \
         patch('orchestrator.harness.BriefingAssembler'):
        return Harness(config, deployed_sha=TEST_DEPLOYED_SHA)


async def _built_workflow_kwargs(harness: Harness) -> dict[str, Any]:
    """The keywords the harness's slot hands build_workflow for one task."""
    harness.scheduler.is_deterministic = MagicMock(return_value=False)
    assignment = TaskAssignment(task_id='42', task={'title': 't'}, modules=[])
    with patch('orchestrator.harness.build_workflow') as build:
        async def wedge() -> None:
            await asyncio.sleep(3600)

        build.return_value.run = wedge
        slot = asyncio.create_task(harness._run_slot(
            assignment, SlotLease(assignment.task_id, harness.scheduler, asyncio.Semaphore(0)),
        ))
        try:
            await until(lambda: build.called, what='the slot to build its workflow')
            return dict(build.call_args.kwargs)
        finally:
            harness.hard_cancel_workflow('42')
            slot.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await slot


@pytest.mark.asyncio
class TestTheHarnessHandsOneSourceToEveryVerifySite:
    async def test_its_dispatcher_and_its_workflows_share_one_source_over_the_project_root(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv('ORCH_FLEET_DIR', str(tmp_path / 'fleet'))
        with patch('orchestrator.harness.TaskSelectorSource', wraps=TaskSelectorSource) as source_ctor, \
             patch('orchestrator.harness.TaskVerifyDispatcher', wraps=TaskVerifyDispatcher) as dispatcher_ctor:
            harness = _harness(tmp_path)

        assert [built.args for built in source_ctor.call_args_list] == [(harness.config.project_root,)]
        source = dispatcher_ctor.call_args.kwargs['task_selector']
        assert isinstance(source, TaskSelectorSource)
        assert (await _built_workflow_kwargs(harness))['task_selector'] is source
