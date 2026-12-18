"""TaskWorkflow._invoke recovers a session that lost a required per-invocation
MCP server by resuming that SAME session, up to MCP_RECOVERY_MAX_ATTEMPTS
sessions, then fails loudly (tasks 4175, 14083).

A loss is caught during the session (the watchdog's MCP watch ends it with
``failed_mcp_servers``: the startup path) or after it (the transcript shows the
server never registered: the post-session path).

Drives the real ``_invoke`` over a real worktree and config dir; only
``invoke_with_cap_retry`` is patched, to lay down a scripted transcript per
dispatch. A resumed dispatch appends to its session's transcript, as the CLI
does. Fixtures are module-local, as in test_transcript_archive_producer_hook.py.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest
from _recording_event_store import _RecordingEventStore
from _transcript_records import (
    USER,
    WITH_PLAN_TOOLS,
    WITHOUT_PLAN_TOOLS,
    deferred_tools_delta,
    failed_entry,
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
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.agent_failure import AgentFailureKind, classify_agent_failure
from shared.cli_result import AgentResult
from shared.mcp_connect_status import FailedMcpServer

from orchestrator.agents.roles import IMPLEMENTER, SIMPLE_TASK
from orchestrator.config import BackendsConfig
from orchestrator.event_store import EventType
from orchestrator.git_ops import GitOps
from orchestrator.invocation_sidecar import InvocationSidecar
from orchestrator.scheduler import TaskAssignment
from orchestrator.session_mcp_registration import (
    MCP_RECOVERY_MAX_ATTEMPTS,
    mcp_reconnect_resume_prompt,
)
from orchestrator.workflow import SessionResume

pytestmark = pytest.mark.medium

_PLAN_TOOLS = frozenset({'plan-tools'})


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


@dataclass
class _Step:
    """One scripted dispatch: the records it writes, and how it ends."""

    records: list[dict]
    #: Ended by the watchdog's MCP watch (plan-tools CONNECT_TIMEOUT), not a success.
    killed: bool = False
    #: Run while the session is live, e.g. to file the agent's own escalation.
    during: Callable[[], None] | None = None


@dataclass
class _ScriptedDispatch:
    """An ``invoke_with_cap_retry`` double.

    A fresh dispatch writes its records as a new transcript under its
    ``session_id``; a resumed one APPENDS them to the ``resume_session_id``
    transcript, which must already exist. With *reports_session_id* False the
    result carries ``session_id=''``, the shape a hard-SIGKILLed CLI run returns.
    """

    config_dir: Path
    steps: list[_Step]
    reports_session_id: bool = True
    calls: list[dict] = field(default_factory=list)
    session_ids: list[str] = field(default_factory=list)
    results: list[AgentResult] = field(default_factory=list)

    def transcript(self, sid: str) -> Path:
        return self.config_dir / 'projects' / ENC / f'{sid}.jsonl'

    def __call__(self, **kwargs) -> AgentResult:
        self.calls.append(kwargs)
        step = self.steps.pop(0)
        resumed = kwargs.get('resume_session_id')
        sid = resumed or kwargs['session_id']
        self.session_ids.append(sid)
        path = self.transcript(sid)
        if resumed:
            assert path.exists(), f'resumed session {sid} has no transcript to append to'
            with path.open('a') as handle:
                handle.write(to_jsonl(step.records))
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(to_jsonl(step.records))
        if step.during is not None:
            step.during()
        reported = sid if self.reports_session_id else ''
        result = (
            AgentResult(
                success=False,
                output='',
                session_id=reported,
                failed_mcp_servers=(FailedMcpServer('plan-tools', 'CONNECT_TIMEOUT'),),
            )
            if step.killed
            else AgentResult(success=True, output='ok', session_id=reported)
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


_FAILING_DELTA = deferred_tools_delta(failed=[failed_entry('plan-tools', 'CONNECT_TIMEOUT')])
_LOST = _Step([USER, deferred_tools_delta(WITHOUT_PLAN_TOOLS)])
_KILLED = _Step([USER, _FAILING_DELTA], killed=True)
_REGISTERED = _Step([USER, deferred_tools_delta(WITH_PLAN_TOOLS)])


@pytest.mark.asyncio
@pytest.mark.usefixtures('code_default_config')
class TestMcpLossResumeRecovery:

    async def _run(
        self, git_repo, git_ops, task_assignment, steps, build_prompt,
        *, reports_session_id: bool = True, escalation_queue: EscalationQueue | None = None,
        **config_overrides,
    ):
        store = _RecordingEventStore()
        workflow, cwd = await _make_transcript_workflow(
            _config(git_repo, **config_overrides), git_ops, task_assignment,
            event_store=store, escalation_queue=escalation_queue,
        )
        dispatch = _ScriptedDispatch(
            _config_dir(cwd, task_assignment.task_id), steps,
            reports_session_id=reports_session_id,
        )
        with patch(
            'orchestrator.workflow.invoke_with_cap_retry',
            new_callable=AsyncMock,
            side_effect=dispatch,
        ) as mock_invoke:
            result = await workflow._invoke(SIMPLE_TASK, build_prompt, cwd)
        return result, mock_invoke, dispatch, store

    async def test_a_startup_loss_is_recovered_by_resuming_the_same_session(
        self, git_repo, git_ops, task_assignment,
    ):
        result, mock_invoke, dispatch, store = await self._run(
            git_repo, git_ops, task_assignment,
            [
                _Step([USER, _FAILING_DELTA], killed=True),
                _Step([deferred_tools_delta(['mcp__plan-tools__create_plan'])]),
            ],
            fixed_prompt('p'),
        )

        assert mock_invoke.await_count == 2
        first, second = dispatch.calls
        assert first['required_mcp_servers'] == _PLAN_TOOLS
        assert first.get('resume_session_id') is None
        assert second['resume_session_id'] == dispatch.session_ids[0]
        assert 'plan-tools' in second['resume_prompt']
        assert second['required_mcp_servers'] == _PLAN_TOOLS
        assert result is dispatch.results[1]
        events = _unregistered_events(store)
        assert len(events) == 1
        assert events[0]['task_id'] == '42'
        assert events[0]['data'] == {
            'role': 'simple_task',
            'servers': ['plan-tools'],
            'session_id': dispatch.session_ids[0],
            'attempt': 1,
            'path': 'startup_poll',
            'error_codes': {'plan-tools': 'CONNECT_TIMEOUT'},
            'resumed': True,
        }

    async def test_a_post_session_loss_is_recovered_by_resuming_the_same_session(
        self, git_repo, git_ops, task_assignment,
    ):
        result, mock_invoke, dispatch, store = await self._run(
            git_repo, git_ops, task_assignment, [_LOST, _REGISTERED], fixed_prompt('p'),
        )

        assert mock_invoke.await_count == 2
        sid = dispatch.session_ids[0]
        second = dispatch.calls[1]
        assert second['resume_session_id'] == sid
        assert second['resume_prompt'] == mcp_reconnect_resume_prompt(_PLAN_TOOLS)
        assert dispatch.transcript(sid).read_text() == to_jsonl(_LOST.records + _REGISTERED.records)
        assert result is dispatch.results[1]
        assert result.success is True
        assert result.unregistered_mcp_servers == frozenset()
        [event] = _unregistered_events(store)
        assert event['data']['path'] == 'post_session'
        assert event['data']['error_codes'] == {'plan-tools': None}
        assert event['data']['resumed'] is True

    async def test_a_loss_every_session_fails_loudly_after_the_last_attempt(
        self, git_repo, git_ops, task_assignment,
    ):
        result, mock_invoke, dispatch, store = await self._run(
            git_repo, git_ops, task_assignment,
            [_LOST] * MCP_RECOVERY_MAX_ATTEMPTS, fixed_prompt('p'),
        )

        assert mock_invoke.await_count == MCP_RECOVERY_MAX_ATTEMPTS
        first_sid = dispatch.session_ids[0]
        assert [call.get('resume_session_id') for call in dispatch.calls[1:]] == (
            [first_sid] * (MCP_RECOVERY_MAX_ATTEMPTS - 1)
        )
        assert result.success is False
        assert result.unregistered_mcp_servers == _PLAN_TOOLS
        assert classify_agent_failure(result).kind is AgentFailureKind.MCP_SERVER_UNREGISTERED
        events = _unregistered_events(store)
        assert [e['data']['attempt'] for e in events] == [1, 2, 3]
        assert [e['data']['resumed'] for e in events] == [True, True, False]
        assert {e['data']['session_id'] for e in events} == {first_sid}

    async def test_a_declined_resume_fails_loudly(
        self, git_repo, git_ops, task_assignment,
    ):
        result, mock_invoke, _dispatch, store = await self._run(
            git_repo, git_ops, task_assignment, [_LOST, _REGISTERED], _prompts('p', None),
        )

        assert mock_invoke.await_count == 1
        assert result.success is False
        assert result.unregistered_mcp_servers == _PLAN_TOOLS
        [event] = _unregistered_events(store)
        assert event['data']['resumed'] is False

    @pytest.mark.parametrize('recovers', [True, False], ids=['recovered', 'exhausted'])
    async def test_recovery_dismisses_only_the_agents_escalation_about_the_lost_server(
        self, git_repo, git_ops, task_assignment, tmp_path, recovers,
    ):
        queue = EscalationQueue(tmp_path / 'escalations')
        filed: list[str] = []

        def file_escalations() -> None:
            for summary in (
                'plan-tools MCP server unreachable: mark_step_done is missing',
                'cargo registry mirror is timing out',
            ):
                escalation_id = queue.make_id('42')
                queue.submit(Escalation(
                    id=escalation_id,
                    task_id='42',
                    agent_role='simple_task',
                    severity='blocking',
                    category='infra_issue',
                    summary=summary,
                ))
                filed.append(escalation_id)

        first = _Step(_LOST.records, during=file_escalations)
        later = [_REGISTERED] if recovers else [_LOST] * (MCP_RECOVERY_MAX_ATTEMPTS - 1)
        await self._run(
            git_repo, git_ops, task_assignment, [first, *later], fixed_prompt('p'),
            escalation_queue=queue,
        )

        about_plan_tools, unrelated = (
            next(e for e in queue.get_by_task('42') if e.id == escalation_id)
            for escalation_id in filed
        )
        assert unrelated.status == 'pending'
        if recovers:
            assert about_plan_tools.status == 'dismissed'
            assert about_plan_tools.resolved_by == 'auto-dismissed'
            assert 'plan-tools' in (about_plan_tools.resolution or '')
        else:
            assert about_plan_tools.status == 'pending'

    async def test_transcript_without_evidence_is_not_resumed(
        self, git_repo, git_ops, task_assignment,
    ):
        result, mock_invoke, dispatch, store = await self._run(
            git_repo, git_ops, task_assignment, [_Step([USER])], fixed_prompt('p'),
        )

        assert mock_invoke.await_count == 1
        assert result is dispatch.results[0]
        assert _unregistered_events(store) == []

    async def test_a_session_reporting_no_id_is_resumed_under_its_dispatched_id(
        self, git_repo, git_ops, task_assignment,
    ):
        result, mock_invoke, dispatch, store = await self._run(
            git_repo, git_ops, task_assignment, [_LOST, _REGISTERED], fixed_prompt('p'),
            reports_session_id=False,
        )

        assert mock_invoke.await_count == 2
        assert dispatch.calls[1]['resume_session_id'] == dispatch.session_ids[0]
        assert result.success is True
        assert [e['data']['session_id'] for e in _unregistered_events(store)] == [
            dispatch.session_ids[0]
        ]

    async def test_first_dispatch_declined_still_raises(
        self, git_repo, git_ops, task_assignment,
    ):
        with pytest.raises(ValueError, match='declined the first dispatch'):
            await self._run(
                git_repo, git_ops, task_assignment, [_REGISTERED], _prompts(None),
            )

    async def test_a_loss_on_a_backend_that_cannot_resume_fails_at_once(
        self, git_repo, git_ops, task_assignment,
    ):
        result, mock_invoke, dispatch, store = await self._run(
            git_repo, git_ops, task_assignment, [_KILLED, _REGISTERED], fixed_prompt('p'),
            backends=BackendsConfig(simple_task='codex'),
        )

        assert mock_invoke.await_count == 1
        assert result.success is False
        assert result.unregistered_mcp_servers == _PLAN_TOOLS
        [event] = _unregistered_events(store)
        assert event['data']['resumed'] is False
        assert event['data']['session_id'] == dispatch.session_ids[0]

    async def test_startup_kills_every_session_fail_loudly_after_the_last_attempt(
        self, git_repo, git_ops, task_assignment,
    ):
        result, mock_invoke, dispatch, store = await self._run(
            git_repo, git_ops, task_assignment,
            [_KILLED] * MCP_RECOVERY_MAX_ATTEMPTS, fixed_prompt('p'),
        )

        assert mock_invoke.await_count == MCP_RECOVERY_MAX_ATTEMPTS
        assert result.success is False
        assert result.failed_mcp_servers == (FailedMcpServer('plan-tools', 'CONNECT_TIMEOUT'),)
        assert result.unregistered_mcp_servers == _PLAN_TOOLS
        assert classify_agent_failure(result).kind is AgentFailureKind.MCP_SERVER_UNREGISTERED
        events = _unregistered_events(store)
        assert [e['data']['path'] for e in events] == ['startup_poll'] * MCP_RECOVERY_MAX_ATTEMPTS
        assert [e['data']['resumed'] for e in events] == [True, True, False]

    async def test_the_resume_counts_its_own_session_not_an_interleaved_one(
        self, git_repo, git_ops, task_assignment,
    ):
        """A concurrent role's session that runs between the loss check and the
        resume overwrites the shared _last_invoke_resume_count; the resumed
        session's sidecar count is still its own prior count plus one."""
        workflow, cwd = await _make_transcript_workflow(
            _config(git_repo), git_ops, task_assignment, event_store=_RecordingEventStore(),
        )
        dispatch = _ScriptedDispatch(
            _config_dir(cwd, task_assignment.task_id), [_LOST, _REGISTERED, _REGISTERED],
        )
        other_sid = 'other-role-session'
        other = dispatch.transcript(other_sid)
        other.parent.mkdir(parents=True, exist_ok=True)
        other.write_text(to_jsonl([USER]))
        prompts = ['p']

        async def build_prompt() -> str | None:
            if prompts:
                return prompts.pop(0)
            # The retry prompt is built between the loss check and the resume:
            # another role's resumed session runs there, as a concurrent
            # reviewer's would.
            await workflow._invoke_session(
                IMPLEMENTER, 'q', fixed_prompt('q'), cwd,
                resume=SessionResume(session_id=other_sid, prompt='go on', prior_resume_count=4),
            )
            assert workflow._last_invoke_resume_count == 5
            return 'p'

        with (
            patch(
                'orchestrator.workflow.invoke_with_cap_retry',
                new_callable=AsyncMock,
                side_effect=dispatch,
            ),
            patch.object(
                InvocationSidecar, 'open', wraps=InvocationSidecar.open,
            ) as opened,
        ):
            result = await workflow._invoke(SIMPLE_TASK, build_prompt, cwd)

        assert result.success is True
        first_sid = dispatch.session_ids[0]
        assert dispatch.session_ids == [first_sid, other_sid, first_sid]
        planned = [
            (call.kwargs['role'], call.kwargs['planned_session_id'], call.kwargs['planned_resume_count'])
            for call in opened.call_args_list
        ]
        assert planned == [
            ('simple_task', first_sid, 0),
            ('implementer', other_sid, 5),
            ('simple_task', first_sid, 1),
        ]

    async def test_a_failing_escalation_queue_does_not_fail_a_recovered_run(
        self, git_repo, git_ops, task_assignment, tmp_path, caplog,
    ):
        queue = EscalationQueue(tmp_path / 'escalations')
        with patch.object(queue, 'get_by_task', side_effect=OSError('queue lock fault')):
            result, mock_invoke, _dispatch, _store = await self._run(
                git_repo, git_ops, task_assignment, [_LOST, _REGISTERED], fixed_prompt('p'),
                escalation_queue=queue,
            )

        assert mock_invoke.await_count == 2
        assert result.success is True
        assert 'could not read pending escalations' in caplog.text

    async def test_a_failing_dismissal_does_not_fail_a_recovered_run(
        self, git_repo, git_ops, task_assignment, tmp_path, caplog,
    ):
        queue = EscalationQueue(tmp_path / 'escalations')

        def file_escalation() -> None:
            queue.submit(Escalation(
                id=queue.make_id('42'),
                task_id='42',
                agent_role='simple_task',
                severity='blocking',
                category='infra_issue',
                summary='plan-tools MCP server unreachable: mark_step_done is missing',
            ))

        with patch.object(queue, 'resolve', side_effect=OSError('queue lock fault')):
            result, mock_invoke, _dispatch, _store = await self._run(
                git_repo, git_ops, task_assignment,
                [_Step(_LOST.records, during=file_escalation), _REGISTERED], fixed_prompt('p'),
                escalation_queue=queue,
            )

        assert mock_invoke.await_count == 2
        assert result.success is True
        assert 'could not dismiss escalation' in caplog.text
