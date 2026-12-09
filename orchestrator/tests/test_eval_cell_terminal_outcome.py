"""An eval cell names spent cap patience and a provider limit apart from a model failure (task 5388).

Both are facts about the account or the provider, not the candidate, so a
scorer must never read them as ``blocked``. The workflow states them on its
``TerminalReport`` as structured fields, and ``_await_outcome`` maps those
fields, and only those, onto the cell's outcome.
"""

from __future__ import annotations

import asyncio
import json
import subprocess
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _briefing_helpers import MEMORY_TRANSPORT
from _git_fixtures import seed_repo
from _workflow_helpers import PLAN, AgentStub
from shared.cli_invoke import AgentResult, AllAccountsCappedException

from orchestrator.config import load_config
from orchestrator.evals import runner
from orchestrator.evals.configs import EvalConfig
from orchestrator.evals.live_fixture import build_live_fixture
from orchestrator.evals.metrics import EndpointKind
from orchestrator.evals.results import ResultStore
from orchestrator.workflow import TaskWorkflow
from orchestrator.workflow_types import TerminalReport

pytestmark = pytest.mark.medium

_NATIVE = EvalConfig('probe', 'claude', 'sonnet', 'high')
_ENDPOINT = EvalConfig(
    'endpoint-probe', 'claude', 'vendor-model', 'high',
    env_overrides={
        'ANTHROPIC_BASE_URL': 'https://provider.invalid/anthropic',
        'ANTHROPIC_AUTH_TOKEN': 'provider-key',
    },
    endpoint_kind=EndpointKind.VENDOR_CLOUD,
)


class _ImplementerFails(AgentStub):
    """Every role answers as AgentStub does, except the implementer, which *fail* answers."""

    def __init__(self, fail: Any) -> None:
        super().__init__()
        self._fail = fail

    async def _implementer(self, cwd: Path) -> AgentResult:
        if isinstance(self._fail, BaseException):
            raise self._fail
        return self._fail


class _HangingImplementer(AgentStub):
    async def _implementer(self, cwd: Path) -> AgentResult:
        await asyncio.Event().wait()
        raise AssertionError('the event is never set')


def _git_head(repo: Path) -> str:
    return subprocess.run(
        ['git', 'rev-parse', 'HEAD'], cwd=repo, check=True, capture_output=True, text=True,
    ).stdout.strip()


class _Cell:
    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        repo = seed_repo(tmp_path / 'repo')
        fixture = build_live_fixture(
            {'id': '4242', 'title': PLAN['title'], 'description': PLAN['analysis'], 'metadata': {}},
            base_sha=_git_head(repo),
            project_root=repo,
            plan=PLAN,
            verify_commands={'test': 'true', 'lint': 'true', 'typecheck': 'true'},
            shape='implementer',
            cell_id='0123456789abcdef0123456789abcdef',
        )
        fixture['plan']['task_id'] = fixture['id']
        self._fixture = fixture
        self.task_path = tmp_path / 'fixture.json'
        self.task_path.write_text(json.dumps(fixture))
        config_path = tmp_path / 'orch.yaml'
        config_path.write_text(f'project_root: {repo}\n')
        monkeypatch.setenv('ORCH_CONFIG_PATH', str(config_path))
        monkeypatch.setenv('ORCH_PROJECT_ROOT', str(repo))
        self.base = load_config(config_path)
        self.store = ResultStore(tmp_path / 'results')
        self.reports: list[TerminalReport] = []
        self._monkeypatch = monkeypatch
        self._record_terminal_reports()
        monkeypatch.setattr(
            MEMORY_TRANSPORT,
            AsyncMock(side_effect=ConnectionRefusedError(111, 'Connection refused')),
        )

    def _record_terminal_reports(self) -> None:
        run = TaskWorkflow.run
        reports = self.reports

        async def recording_run(workflow: TaskWorkflow) -> TerminalReport:
            report = await run(workflow)
            reports.append(report)
            return report

        self._monkeypatch.setattr(TaskWorkflow, 'run', recording_run)

    def ceiling(self, minutes: float) -> None:
        self.task_path.write_text(json.dumps({**self._fixture, 'timeout_minutes': minutes}))

    def agents(self, stub: AgentStub) -> None:
        self._monkeypatch.setattr('orchestrator.workflow.invoke_agent', stub.invoke_agent)

    async def run(self, candidate: EvalConfig) -> str:
        result = await runner.run_eval(
            self.task_path, candidate, self.base, usage_gate=None, store=self.store,
        )
        return result.outcome

    @property
    def report(self) -> TerminalReport:
        [report] = self.reports
        return report


@pytest.fixture
def cell(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Cell:
    return _Cell(tmp_path, monkeypatch)


@pytest.mark.asyncio
async def test_spent_cap_patience_is_its_own_outcome(cell: _Cell) -> None:
    cell.agents(_ImplementerFails(AllAccountsCappedException(3, 1209600.0, 'Task 4242 [impl]')))

    outcome = await cell.run(_NATIVE)

    assert outcome == runner.CAP_PATIENCE_SPENT_OUTCOME
    assert cell.report.cap_patience_spent is True


@pytest.mark.asyncio
@pytest.mark.parametrize('status', [429, 402])
async def test_an_endpoint_refusing_on_its_limit_is_a_provider_limit(
    cell: _Cell, status: int,
) -> None:
    cell.agents(_ImplementerFails(AgentResult(
        success=False, output='', api_error_status=status,
    )))

    outcome = await cell.run(_ENDPOINT)

    assert outcome == runner.PROVIDER_LIMIT_OUTCOME
    assert cell.report.cap_patience_spent is False


@pytest.mark.asyncio
async def test_a_plain_implementer_failure_stays_blocked(cell: _Cell) -> None:
    cell.agents(_ImplementerFails(AgentResult(success=False, output='')))

    outcome = await cell.run(_NATIVE)

    assert outcome == 'blocked'
    assert cell.report.cap_patience_spent is False


@pytest.mark.asyncio
async def test_a_clean_run_is_done(cell: _Cell) -> None:
    cell.agents(AgentStub())

    outcome = await cell.run(_NATIVE)

    assert outcome == 'done'
    assert cell.report.cap_patience_spent is False


@pytest.mark.asyncio
async def test_a_fired_ceiling_is_a_timeout(cell: _Cell) -> None:
    cell.agents(_HangingImplementer())
    cell.ceiling(0.05)

    outcome = await cell.run(_NATIVE)

    assert outcome == 'timeout'
    assert all(report.cap_patience_spent is False for report in cell.reports)
