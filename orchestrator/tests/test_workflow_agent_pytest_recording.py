"""TaskWorkflow._invoke records each invocation's agent pytest runs and ingests them (task 12334).

Runs on the _invoke-probe fixtures of ``_invoke_probe_fixtures.py``: a
TaskWorkflow over a real worktree, with ``invoke_with_cap_retry`` patched to
act as the agent would. Here the agent runs real pytest in its worktree under
the recording env its record dir gives it.
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from _invoke_probe_fixtures import git_ops as git_ops
from _invoke_probe_fixtures import git_repo as git_repo
from _invoke_probe_fixtures import task_assignment as task_assignment
from _session_trigger_doubles import DIRECT_INVOKE_TRIGGER
from _workflow_helpers import _config, _make_transcript_workflow, fixed_prompt
from shared.agent_pytest_recording import with_agent_pytest_recording
from shared.project_layout import verify_outcomes_db
from shared.testing_own_time import run_on_own_time

from orchestrator.agent_pytest_runs import ingest_record_dir
from orchestrator.agents.invoke import AgentResult
from orchestrator.agents.roles import IMPLEMENTER
from orchestrator.verify_outcome_store import WorktreeSessionRecord, non_passing, worktree_sessions

pytestmark = pytest.mark.medium

_SINCE = datetime(2000, 1, 1, tzinfo=UTC)
#: Own time the agent's one pytest session over two tiny files may spend; the wall clock is only a backstop.
_PYTEST_OWN_TIME_BUDGET_SECS = 180.0
_PASSING = 'tests/test_agent_pass.py'
_FAILING = 'tests/test_agent_fail.py'


class _AgentFailed(RuntimeError):
    pass


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(['git', '-C', str(cwd), *args], check=True, capture_output=True, text=True).stdout.strip()


def _commit_agent_tests(cwd: Path) -> None:
    (cwd / 'tests').mkdir(exist_ok=True)
    (cwd / _PASSING).write_text('def test_passes():\n    assert True\n')
    (cwd / _FAILING).write_text('def test_fails():\n    assert 1 == 2\n')
    _git(cwd, 'add', _PASSING, _FAILING)
    _git(cwd, '-c', 'user.email=a@example.invalid', '-c', 'user.name=a', 'commit', '-q', '-m', 'agent tests')


def _agent_env(record_dir: Path) -> dict[str, str]:
    outer_free = {name: value for name, value in os.environ.items() if not name.startswith('PYTEST_')}
    return with_agent_pytest_recording(outer_free, record_dir)


def _agent(cwd: Path, seen: dict[str, Any], then: Callable[[], AgentResult], *, runs_pytest: bool):
    async def _side_effect(**kwargs: Any) -> AgentResult:
        seen.update(kwargs)
        record_dir = kwargs['pytest_record_dir']
        if runs_pytest and record_dir is not None:
            run_on_own_time(
                [sys.executable, '-m', 'pytest', '-q', '-p', 'no:cacheprovider', _PASSING, _FAILING],
                budget=_PYTEST_OWN_TIME_BUDGET_SECS, cwd=cwd, env=_agent_env(record_dir),
            )
        return then()
    return _side_effect


def _sessions(project_root: Path) -> list[WorktreeSessionRecord]:
    sessions = worktree_sessions(
        verify_outcomes_db(project_root), since=_SINCE, until=datetime.now(UTC) + timedelta(days=1), task_id='42',
    )
    assert sessions is not None
    return sessions


def _succeeds() -> AgentResult:
    return AgentResult(success=True, output='')


def _raises() -> AgentResult:
    raise _AgentFailed('agent blew up')


async def _invoke(
    git_repo: Path, git_ops, task_assignment, then: Callable[[], AgentResult], *, runs_pytest: bool = True,
    **overrides: Any,
):
    config = _config(git_repo, **overrides)
    workflow, cwd = await _make_transcript_workflow(config, git_ops, task_assignment)
    _commit_agent_tests(cwd)
    seen: dict[str, Any] = {}
    with patch(
        'orchestrator.workflow.invoke_with_cap_retry', new_callable=AsyncMock, side_effect=_agent(cwd, seen, then, runs_pytest=runs_pytest),
    ):
        await workflow._invoke(IMPLEMENTER, fixed_prompt('p'), cwd, trigger=DIRECT_INVOKE_TRIGGER)
    return config, cwd, seen


@pytest.mark.large
@pytest.mark.asyncio
@pytest.mark.usefixtures('code_default_config')
class TestTheInvocationRecordsItsAgentsPytestRuns:
    async def test_a_session_is_ingested_with_the_invocations_identity(self, git_repo, git_ops, task_assignment):
        config, cwd, seen = await _invoke(git_repo, git_ops, task_assignment, _succeeds)

        record_dir = seen['pytest_record_dir']
        assert record_dir.parent == cwd / '.task' / 'agent-pytest'
        [record] = _sessions(config.project_root)
        assert record.session.agent_role == 'implementer'
        assert record.session.agent_session_id == seen['session_id']
        assert record.sha == _git(cwd, 'rev-parse', 'HEAD')
        rows = non_passing(
            verify_outcomes_db(config.project_root), since=_SINCE, until=datetime.now(UTC) + timedelta(days=1),
        )
        assert rows is not None
        assert [r.node_id for r in rows] == [f'{_FAILING}::test_fails']
        assert not record_dir.exists()

    async def test_a_failed_invocation_is_still_ingested_and_its_error_propagates(
        self, git_repo, git_ops, task_assignment,
    ):
        with pytest.raises(_AgentFailed):
            await _invoke(git_repo, git_ops, task_assignment, _raises)

        assert len(_sessions(_config(git_repo).project_root)) == 1

    async def test_the_kill_switch_records_nothing(self, git_repo, git_ops, task_assignment):
        config, _, seen = await _invoke(
            git_repo, git_ops, task_assignment, _succeeds, record_agent_pytest_runs=False,
        )

        assert seen['pytest_record_dir'] is None
        assert _sessions(config.project_root) == []


@pytest.mark.asyncio
@pytest.mark.usefixtures('code_default_config')
async def test_an_invocation_whose_agent_ran_no_pytest_removes_its_record_dir_without_a_thread_hop(
    git_repo, git_ops, task_assignment, monkeypatch: pytest.MonkeyPatch,
):
    offloaded: list[Callable[..., Any]] = []
    real_to_thread = asyncio.to_thread

    async def _spy(fn: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        offloaded.append(fn)
        return await real_to_thread(fn, *args, **kwargs)

    monkeypatch.setattr(asyncio, 'to_thread', _spy)

    _, _, seen = await _invoke(git_repo, git_ops, task_assignment, _succeeds, runs_pytest=False)

    assert seen['pytest_record_dir'] is not None
    assert not seen['pytest_record_dir'].exists()
    assert ingest_record_dir not in offloaded
