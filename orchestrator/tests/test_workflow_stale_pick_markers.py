"""A sandboxed dispatch never starts on, nor leaves behind, a stale CHERRY_PICK_HEAD (task 6852).

The stub plants the residue a sandboxed git leaves (a CHERRY_PICK_HEAD behind
a concluded commit) right after one role's invocation, and every invocation
records at entry whether the marker resolves in its cwd.
"""

from __future__ import annotations

import logging
import subprocess
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from _workflow_helpers import AgentStub, _build_workflow, _config, _init_repo, _make_git_ops

from orchestrator.agents import sandbox_dispatch
from orchestrator.config import OrchestratorConfig, SandboxConfig
from orchestrator.git_ops import GitOps
from orchestrator.scheduler import TaskAssignment
from orchestrator.verify import VerifyResult

pytestmark = pytest.mark.medium


class _PlantingStub(AgentStub):
    def __init__(self, plant_after: str):
        super().__init__()
        self.plant_after = plant_after
        self.marker_at_entry: list[tuple[str, bool]] = []

    async def invoke_agent(self, prompt: str, system_prompt: str, cwd: Path, **kwargs):
        self.marker_at_entry.append(
            (self._detect_role(system_prompt), _marker_resolves(cwd)),
        )
        result = await super().invoke_agent(prompt, system_prompt, cwd, **kwargs)
        if self.calls[-1] == self.plant_after:
            subprocess.run(
                ['git', 'update-ref', '--no-deref', 'CHERRY_PICK_HEAD', 'HEAD'],
                cwd=str(cwd), check=True, capture_output=True,
            )
        return result


def _marker_resolves(cwd: Path) -> bool:
    return subprocess.run(
        ['git', 'rev-parse', '-q', '--verify', 'CHERRY_PICK_HEAD'],
        cwd=str(cwd), capture_output=True,
    ).returncode == 0


@pytest.fixture
def config(tmp_path: Path) -> OrchestratorConfig:
    repo = tmp_path / 'repo'
    repo.mkdir()
    _init_repo(repo)
    return _config(
        repo,
        max_execute_iterations=5,
        max_verify_attempts=3,
        max_review_cycles=2,
        sandbox=SandboxConfig(enabled=True),
    )


@pytest.fixture
def git_ops(config: OrchestratorConfig) -> GitOps:
    return _make_git_ops(config.project_root)


@pytest.fixture
def task_assignment() -> TaskAssignment:
    return TaskAssignment(
        task_id='42',
        task={
            'id': '42',
            'title': 'Add farewell function',
            'description': 'Add a farewell(name) function to lib.py with tests',
            'status': 'pending',
            'metadata': {'files': ['lib']},
            'dependencies': [],
        },
        modules=['lib'],
    )


@pytest.fixture
def passing_verify(monkeypatch) -> None:
    monkeypatch.setattr(
        'orchestrator.workflow.run_scoped_verification',
        AsyncMock(return_value=VerifyResult(
            passed=True, test_output='', lint_output='', type_output='',
            summary='All checks passed',
        )),
    )


async def _run_with(stub: _PlantingStub, config, git_ops, task_assignment, monkeypatch) -> None:
    monkeypatch.setattr('orchestrator.workflow.invoke_agent', stub.invoke_agent)
    sandbox_dispatch.set_backend('none')
    workflow, _ = _build_workflow(config, git_ops, task_assignment, stub)
    await workflow.run()


def _assert_the_clear_removed_the_planted_marker(caplog) -> None:
    cleared = [
        r.markers for r in caplog.records
        if getattr(r, 'event', None) == 'stale_pick_markers_cleared'
    ]
    assert ['CHERRY_PICK_HEAD'] in cleared, cleared


@pytest.mark.asyncio
async def test_sandboxed_dispatch_clears_a_stale_pick_marker_before_it_starts(
    config, git_ops, task_assignment, passing_verify, monkeypatch, caplog,
):
    stub = _PlantingStub(plant_after='architect')

    with caplog.at_level(logging.INFO, logger='orchestrator.stale_pick_markers'):
        await _run_with(stub, config, git_ops, task_assignment, monkeypatch)

    implementer_entries = [seen for role, seen in stub.marker_at_entry if role == 'implementer']
    assert implementer_entries, stub.marker_at_entry
    assert implementer_entries[0] is False, stub.marker_at_entry
    _assert_the_clear_removed_the_planted_marker(caplog)


@pytest.mark.asyncio
async def test_sandboxed_invocation_clears_its_stale_pick_marker_before_the_next_invocation(
    config, git_ops, task_assignment, passing_verify, monkeypatch, caplog,
):
    stub = _PlantingStub(plant_after='implementer')

    with caplog.at_level(logging.INFO, logger='orchestrator.stale_pick_markers'):
        await _run_with(stub, config, git_ops, task_assignment, monkeypatch)

    roles = [role for role, _ in stub.marker_at_entry]
    after_implementer = stub.marker_at_entry[roles.index('implementer') + 1:]
    assert after_implementer, stub.marker_at_entry
    assert not any(seen for _, seen in after_implementer), stub.marker_at_entry
    _assert_the_clear_removed_the_planted_marker(caplog)
