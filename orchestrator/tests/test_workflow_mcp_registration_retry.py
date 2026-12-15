"""TaskWorkflow._invoke re-dispatches once when a session's transcript shows a
required per-invocation MCP server never registered, then fails loudly
(task 4175).

Drives the real ``_invoke`` over a real worktree and config dir; only
``invoke_with_cap_retry`` is patched, to lay down a scripted transcript per
dispatch. Fixtures are module-local, as in
test_transcript_archive_producer_hook.py.
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest
from _recording_event_store import _RecordingEventStore
from _transcript_records import (
    USER,
    WITH_PLAN_TOOLS,
    WITHOUT_PLAN_TOOLS,
    deferred_tools_delta,
    to_jsonl,
)
from _workflow_helpers import (
    ENC,
    _config,
    _config_dir,
    _init_transcript_repo,
    _make_git_ops,
    _make_transcript_workflow,
    fixed_prompt,
)
from shared.cli_invoke import AgentFailureKind, classify_agent_failure

from orchestrator.agents.invoke import AgentResult
from orchestrator.agents.roles import SIMPLE_TASK
from orchestrator.event_store import EventType
from orchestrator.git_ops import GitOps
from orchestrator.scheduler import TaskAssignment

pytestmark = pytest.mark.medium


@pytest.fixture
def git_repo(tmp_path: Path) -> Path:
    repo = tmp_path / 'repo'
    repo.mkdir()
    _init_transcript_repo(repo)
    return repo


@pytest.fixture
def git_ops(git_repo: Path) -> GitOps:
    return _make_git_ops(git_repo)


@pytest.fixture
def task_assignment() -> TaskAssignment:
    return TaskAssignment(
        task_id='42',
        task={
            'id': '42',
            'title': 'X',
            'description': 'Y',
            'status': 'pending',
            'metadata': {'files': ['lib']},
            'dependencies': [],
        },
        modules=['lib'],
    )


class _ScriptedDispatch:
    """An ``invoke_with_cap_retry`` double: each call writes the next scripted
    transcript under the session's config dir and returns a successful result.

    With *reports_session_id* False the result carries ``session_id=''``, the
    shape a hard-SIGKILLed CLI run returns.
    """

    def __init__(
        self, config_dir: Path, transcripts: list[list[dict]], *, reports_session_id: bool = True,
    ) -> None:
        self._config_dir = config_dir
        self._transcripts = list(transcripts)
        self._reports_session_id = reports_session_id
        self.session_ids: list[str] = []
        self.results: list[AgentResult] = []

    def __call__(self, **kwargs) -> AgentResult:
        sid = kwargs['session_id']
        self.session_ids.append(sid)
        path = self._config_dir / 'projects' / ENC / f'{sid}.jsonl'
        path.parent.mkdir(parents=True, exist_ok=True)
        records = self._transcripts.pop(0)
        path.write_text(to_jsonl(records))
        result = AgentResult(
            success=True, output='ok', session_id=sid if self._reports_session_id else '',
        )
        self.results.append(result)
        return result


def _prompts(*answers: str | None):
    remaining = list(answers)

    async def build_prompt() -> str | None:
        return remaining.pop(0)

    return build_prompt


def _unregistered_events(store: _RecordingEventStore) -> list[dict]:
    return [
        payload for name, payload in store.events
        if name == EventType.mcp_server_unregistered
    ]


@pytest.mark.asyncio
@pytest.mark.usefixtures('code_default_config')
class TestMcpRegistrationRetry:

    async def _run(
        self, git_repo, git_ops, task_assignment, transcripts, build_prompt,
        *, reports_session_id: bool = True,
    ):
        store = _RecordingEventStore()
        workflow, cwd = await _make_transcript_workflow(
            _config(git_repo), git_ops, task_assignment, event_store=store,
        )
        dispatch = _ScriptedDispatch(
            _config_dir(cwd, task_assignment.task_id), transcripts,
            reports_session_id=reports_session_id,
        )
        with patch(
            'orchestrator.workflow.invoke_with_cap_retry',
            new_callable=AsyncMock,
            side_effect=dispatch,
        ) as mock_invoke:
            result = await workflow._invoke(SIMPLE_TASK, build_prompt, cwd)
        return result, mock_invoke, dispatch, store

    async def test_missing_server_is_retried_once_and_recovers(
        self, git_repo, git_ops, task_assignment,
    ):
        result, mock_invoke, dispatch, store = await self._run(
            git_repo, git_ops, task_assignment,
            [
                [USER, deferred_tools_delta(WITHOUT_PLAN_TOOLS)],
                [USER, deferred_tools_delta(WITH_PLAN_TOOLS)],
            ],
            fixed_prompt('p'),
        )

        assert mock_invoke.await_count == 2
        assert result.success is True
        assert result.unregistered_mcp_servers == frozenset()
        events = _unregistered_events(store)
        assert len(events) == 1
        assert events[0]['task_id'] == '42'
        assert events[0]['data'] == {
            'role': 'simple_task',
            'servers': ['plan-tools'],
            'session_id': dispatch.session_ids[0],
            'attempt': 1,
        }

    async def test_missing_twice_fails_loudly_after_one_retry(
        self, git_repo, git_ops, task_assignment,
    ):
        result, mock_invoke, dispatch, store = await self._run(
            git_repo, git_ops, task_assignment,
            [[deferred_tools_delta(WITHOUT_PLAN_TOOLS)], [deferred_tools_delta(WITHOUT_PLAN_TOOLS)]],
            fixed_prompt('p'),
        )

        assert mock_invoke.await_count == 2
        assert result.success is False
        assert result.unregistered_mcp_servers == frozenset({'plan-tools'})
        assert classify_agent_failure(result).kind is AgentFailureKind.MCP_SERVER_UNREGISTERED
        events = _unregistered_events(store)
        assert [e['data']['attempt'] for e in events] == [1, 2]
        assert [e['data']['session_id'] for e in events] == dispatch.session_ids

    async def test_a_session_reporting_no_id_is_checked_under_its_preallocated_id(
        self, git_repo, git_ops, task_assignment,
    ):
        result, mock_invoke, dispatch, store = await self._run(
            git_repo, git_ops, task_assignment,
            [[deferred_tools_delta(WITHOUT_PLAN_TOOLS)], [deferred_tools_delta(WITH_PLAN_TOOLS)]],
            fixed_prompt('p'),
            reports_session_id=False,
        )

        assert mock_invoke.await_count == 2
        assert result.success is True
        events = _unregistered_events(store)
        assert [e['data']['session_id'] for e in events] == [dispatch.session_ids[0]]

    async def test_transcript_without_evidence_is_not_retried(
        self, git_repo, git_ops, task_assignment,
    ):
        result, mock_invoke, dispatch, store = await self._run(
            git_repo, git_ops, task_assignment,
            [[USER]],
            fixed_prompt('p'),
        )

        assert mock_invoke.await_count == 1
        assert result is dispatch.results[0]
        assert _unregistered_events(store) == []

    async def test_declined_retry_still_fails_loudly(
        self, git_repo, git_ops, task_assignment,
    ):
        result, mock_invoke, _dispatch, store = await self._run(
            git_repo, git_ops, task_assignment,
            [[deferred_tools_delta(WITHOUT_PLAN_TOOLS)], [deferred_tools_delta(WITH_PLAN_TOOLS)]],
            _prompts('p', None),
        )

        assert mock_invoke.await_count == 1
        assert result.success is False
        assert result.unregistered_mcp_servers == frozenset({'plan-tools'})
        assert len(_unregistered_events(store)) == 1

    async def test_first_dispatch_declined_still_raises(
        self, git_repo, git_ops, task_assignment,
    ):
        with pytest.raises(ValueError, match='declined the first dispatch'):
            await self._run(
                git_repo, git_ops, task_assignment,
                [[deferred_tools_delta(WITH_PLAN_TOOLS)]],
                _prompts(None),
            )
