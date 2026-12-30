"""The attempt contract and the local executor (plans/remote-agent-workers-prd.md §3, task α)."""

from __future__ import annotations

import json
import os
import sys
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from _session_trigger_doubles import DIRECT_INVOKE_TRIGGER
from _workflow_helpers import (
    ENC,
    _archived,
    _config,
    _init_transcript_repo,
    _make_git_ops,
    _make_transcript_workflow,
    fixed_prompt,
)
from pydantic import ValidationError
from shared.backends import Backend
from shared.billing_mode import BillingMode
from shared.cli_invoke import invoke_with_cap_retry
from shared.cli_result import AgentResult
from shared.testing_resume_rejection import measured_resume_rejection

from orchestrator.agent_execution import (
    AgentAttemptSpec,
    AttemptContext,
    AttemptLauncher,
    AttemptRefused,
    AttemptUnresolved,
    LocalExecutor,
    RemotePins,
)
from orchestrator.agent_protocol import (
    FrameDecoder,
    Prepare,
    RequestRef,
    TransportPolicy,
    encode_frame,
    protocol_identity,
)
from orchestrator.agents.codex_login import CodexAuth
from orchestrator.agents.roles import IMPLEMENTER, REVIEWER_COMPREHENSIVE, AgentRole
from orchestrator.artifacts import TaskArtifacts
from orchestrator.config import BackendsConfig, SandboxConfig
from orchestrator.scheduler import TaskAssignment
from orchestrator.workflow import TaskWorkflow

_CREDENTIAL = 'sk-ant-oat01-the-selected-credential'
_ENDPOINT_TOKEN = 'an-endpoint-token'
_SESSION = '7f5d6f0e-6f4f-4f0f-9f39-0f7a3a0e1b11'


def _arguments(tmp_path: Path, **overrides: Any) -> dict[str, Any]:
    """What ``TaskWorkflow._invoke_session`` gives the retry loop for one launch."""
    return {
        'system_prompt': 'You review.',
        'cwd': tmp_path / 'lane',
        'model': 'opus',
        'max_turns': 30,
        'max_budget_usd': 2.0,
        'allowed_tools': ['Read', 'mcp__verdict-tools__*'],
        'disallowed_tools': None,
        'mcp_config': {'mcpServers': {'verdict-tools': {'command': str(tmp_path / 'python')}}},
        'strict_mcp_config': True,
        'claude_md_in_system_prompt': False,
        'codex_auth': CodexAuth.ANY,
        'output_schema': None,
        'sandbox_modules': [],
        'sandbox_extras': [str(tmp_path / 'lane')],
        'canon_root': '',
        'effort': 'high',
        'prices': {'gpt-5.5': {'input_per_1m': 1.0}},
        'timeout_seconds': 600.0,
        'startup_grace_secs': 120.0,
        'server_error_startup_grace_secs': 600.0,
        'working_idle_secs': 900.0,
        'absolute_cap_secs': 3600.0,
        'required_mcp_servers': frozenset({'verdict-tools'}),
        'session_id': _SESSION,
        'resume_session_id': None,
        'env_overrides': {'CARGO_HOME': str(tmp_path / 'cargo'), 'ANTHROPIC_AUTH_TOKEN': _ENDPOINT_TOKEN},
        'spawn_env': {'CLAUDE_SPAWN_ROLE': 'reviewer_comprehensive', 'CLAUDE_SPAWN_PARENT_ID': 'architect-1'},
        'pytest_record_dir': None,
        **overrides,
    }


def _attempt_arguments(tmp_path: Path, **overrides: Any) -> dict[str, Any]:
    """The same launch as one attempt of the loop makes it: prompted, credentialed, on a config dir."""
    return _arguments(tmp_path, **{
        'prompt': 'Review this diff.',
        'backend': 'claude',
        'oauth_token': _CREDENTIAL,
        'config_dir': tmp_path / 'claude-config',
        **overrides,
    })


class _RecordingExecutor:
    """An ``AttemptExecutor`` that keeps what it was asked to run and answers *results* in turn."""

    def __init__(self, *results: AgentResult | Exception) -> None:
        self._results = list(results)
        self.attempts: list[tuple[AgentAttemptSpec, AttemptContext]] = []

    async def execute(self, spec: AgentAttemptSpec, context: AttemptContext) -> AgentResult:
        self.attempts.append((spec, context))
        answer = self._results.pop(0) if self._results else AgentResult(success=True, output='done')
        if isinstance(answer, Exception):
            raise answer
        return answer


def _launcher(executor: Any) -> AttemptLauncher:
    return AttemptLauncher(
        executor=executor, project_id='dark_factory', task_id='15636',
        claimant='run-1/15636-abcd1234/pid=7', role='reviewer_comprehensive',
        billing=BillingMode.POOL,
    )


async def _launched(tmp_path: Path, **overrides: Any) -> tuple[AgentAttemptSpec, AttemptContext]:
    executor = _RecordingExecutor()
    await _launcher(executor)(**_attempt_arguments(tmp_path, **overrides))
    [attempt] = executor.attempts
    return attempt


@pytest.mark.asyncio
class TestTheSpecIsPortable:
    async def test_it_names_the_attempt_and_its_launch(self, tmp_path: Path) -> None:
        spec, _ = await _launched(tmp_path)

        assert spec.identity.project_id == 'dark_factory'
        assert spec.identity.task_id == '15636'
        assert spec.identity.claimant == 'run-1/15636-abcd1234/pid=7'
        assert spec.identity.role == 'reviewer_comprehensive'
        assert spec.launch.backend is Backend.CLAUDE
        assert spec.launch.prompt == 'Review this diff.'
        assert spec.launch.session_id == _SESSION
        assert spec.sandboxed is True
        assert spec.billing is BillingMode.POOL
        assert spec.pins is None

    async def test_nothing_that_names_this_machine_or_its_secrets_is_in_it(self, tmp_path: Path) -> None:
        spec, context = await _launched(tmp_path, pytest_record_dir=tmp_path / 'records')

        written = spec.model_dump_json()
        assert str(tmp_path) not in written
        assert _CREDENTIAL not in written
        assert _ENDPOINT_TOKEN not in written
        assert context.cwd == tmp_path / 'lane'
        assert context.oauth_token == _CREDENTIAL

    async def test_neither_half_shows_a_prompt_or_a_secret_in_its_repr(self, tmp_path: Path) -> None:
        spec, context = await _launched(tmp_path)

        shown = f'{spec!r} {spec} {context!r}'
        assert 'reviewer_comprehensive' in shown
        for hidden in (_CREDENTIAL, _ENDPOINT_TOKEN, 'Review this diff.', 'You review.'):
            assert hidden not in shown

    async def test_an_environment_variable_that_is_not_portable_is_refused(self, tmp_path: Path) -> None:
        with pytest.raises(ValidationError, match='CARGO_HOME') as refused:
            await _launched(tmp_path, spawn_env={'CLAUDE_SPAWN_ROLE': 'r', 'CARGO_HOME': '/home/me/.cargo'})

        assert '/home/me' not in str(refused.value)

    async def test_an_argument_that_is_in_neither_half_is_refused(self, tmp_path: Path) -> None:
        with pytest.raises(ValidationError, match='a_new_launch_argument'):
            await _launched(tmp_path, a_new_launch_argument=1)

    @pytest.mark.parametrize('overrides', [
        {'max_turns': '30'}, {'max_budget_usd': float('nan')}, {'timeout_seconds': float('inf')},
        {'model': None}, {'backend': 'telepathy'}, {'allowed_tools': 'Read'},
    ], ids=lambda o: next(iter(o)))
    async def test_a_mistyped_launch_is_refused(self, tmp_path: Path, overrides: dict[str, Any]) -> None:
        with pytest.raises(ValidationError):
            await _launched(tmp_path, **overrides)

    async def test_it_cannot_be_changed_directly_or_through_what_it_was_built_from(self, tmp_path: Path) -> None:
        schema: dict[str, Any] = {'type': 'object', 'required': ['verdict']}
        spec, _ = await _launched(tmp_path, output_schema=schema)

        schema['required'].append('smuggled')
        with pytest.raises(ValidationError):
            spec.launch.model = 'haiku'  # type: ignore[misc]

        assert spec.launch.output_schema == {'type': 'object', 'required': ['verdict']}
        assert spec.launch.model == 'opus'

    async def test_equal_specs_have_equal_digests_and_any_change_shows(self, tmp_path: Path) -> None:
        spec, _ = await _launched(tmp_path, required_mcp_servers=frozenset({'a', 'b', 'c'}))
        again = AgentAttemptSpec.model_validate_json(spec.model_dump_json())
        changed = spec.model_copy(update={'sandboxed': False})

        assert again == spec
        assert again.content_digest() == spec.content_digest()
        assert changed.content_digest() != spec.content_digest()


@pytest.mark.asyncio
class TestTheLocalExecutor:
    @pytest.mark.parametrize('backend', ['claude', 'codex', 'gemini', 'pi', 'zcode', 'mimo'])
    async def test_the_backend_gets_exactly_what_the_retry_loop_gave(self, tmp_path: Path, backend: str) -> None:
        received: list[dict[str, Any]] = []
        answer = AgentResult(success=True, output='done')

        async def invoke_agent(**arguments: Any) -> AgentResult:
            received.append(arguments)
            return answer

        given = _attempt_arguments(tmp_path, backend=backend)
        result = await _launcher(LocalExecutor(invoke_agent))(**given)

        assert received == [given]
        assert result is answer

    async def test_a_resumed_attempt_keeps_its_session_and_prior_cost(self, tmp_path: Path) -> None:
        received: list[dict[str, Any]] = []

        async def invoke_agent(**arguments: Any) -> AgentResult:
            received.append(arguments)
            return AgentResult(success=True, output='done')

        await _launcher(LocalExecutor(invoke_agent))(**_attempt_arguments(
            tmp_path, resume_session_id=_SESSION, resume_prior_total_cost_usd=2.25,
        ))

        assert received[0]['resume_session_id'] == _SESSION
        assert received[0]['resume_prior_total_cost_usd'] == 2.25

    async def test_a_sandboxed_spec_is_refused_where_no_sandbox_was_prepared(self, tmp_path: Path) -> None:
        spec, _ = await _launched(tmp_path)
        _, unsandboxed = await _launched(tmp_path, sandbox_modules=None, sandbox_extras=None)

        async def invoke_agent(**_: Any) -> AgentResult:
            raise AssertionError('a refused attempt must not launch')

        with pytest.raises(AttemptRefused, match='sandbox'):
            await LocalExecutor(invoke_agent).execute(spec, unsandboxed)


@pytest.mark.asyncio
class TestTheRetryLoopStaysTheOnlyRetryOwner:
    async def _run(self, tmp_path: Path, executor: _RecordingExecutor, **overrides: Any) -> AgentResult:
        return await invoke_with_cap_retry(
            None, 'task 15636', invoke_fn=_launcher(executor), backend='claude',
            **_arguments(tmp_path, prompt='Review this diff.', **overrides),
        )

    async def test_every_attempt_is_its_own_request(self, tmp_path: Path) -> None:
        executor = _RecordingExecutor(
            measured_resume_rejection(_SESSION), AgentResult(success=True, output='done'),
        )

        result = await self._run(tmp_path, executor, resume_session_id=_SESSION)

        first, second = (spec for spec, _ in executor.attempts)
        assert first.identity.request_id != second.identity.request_id
        assert first.identity.model_copy(update={'request_id': second.identity.request_id}) == second.identity
        assert first.launch.resume_session_id == _SESSION
        assert second.launch.resume_session_id is None
        assert second.launch.session_id != _SESSION
        assert result.success and result.resume_fallbacks == 1

    async def test_an_attempt_nobody_can_account_for_is_not_retried(self, tmp_path: Path) -> None:
        request_id = uuid.uuid4()
        executor = _RecordingExecutor(AttemptUnresolved(request_id, 'no reply after start'))

        with pytest.raises(AttemptUnresolved, match='no reply after start') as unresolved:
            await self._run(tmp_path, executor)

        assert unresolved.value.request_id == request_id
        assert len(executor.attempts) == 1


def test_the_spec_accepts_no_unknown_field() -> None:
    with pytest.raises(ValidationError) as refused:
        AgentAttemptSpec.model_validate_json(json.dumps({'cwd': '/home/me/lane'}))

    assert 'cwd' in str(refused.value)
    assert '/home/me' not in str(refused.value)


# A stdlib-only stand-in for the claude CLI: it records how it was run, writes
# the transcript the CLI would and, when told to, submits a review through
# whatever verdict-tools server its --mcp-config names, over real MCP stdio.
_FAKE_CLAUDE = '''#!{python}
import json, os, pathlib, subprocess, sys

state = pathlib.Path({state!r})
argv, prompt = sys.argv[1:], sys.stdin.read()
runs = state / 'runs.jsonl'
earlier = len(runs.read_text().splitlines()) if runs.exists() else 0
with runs.open('a') as log:
    log.write(json.dumps({{'argv': argv, 'prompt': prompt}}) + chr(10))
if earlier < {rejections}:
    sys.exit('Error: Input must be provided either through stdin or as a prompt argument when using --print')

def flag(name):
    return argv[argv.index(name) + 1]

session = flag('--session-id')
transcript = pathlib.Path(os.environ['CLAUDE_CONFIG_DIR'], 'projects', {enc!r}, session + '.jsonl')
transcript.parent.mkdir(parents=True, exist_ok=True)
transcript.write_text(json.dumps({{
    'type': 'assistant', 'sessionId': session, 'message': {{
        'id': 'm1', 'role': 'assistant', 'model': 'claude-opus-5', 'content': [{{'type': 'text', 'text': 'ok'}}]}},
}}) + chr(10))

def submit_review():
    server = json.loads(pathlib.Path(flag('--mcp-config')).read_text())['mcpServers']['verdict-tools']
    child = subprocess.Popen(
        [server['command'], *server['args']], env={{**os.environ, **server.get('env', {{}})}},
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)

    def ask(request, method, params):
        child.stdin.write(json.dumps({{'jsonrpc': '2.0', 'id': request, 'method': method, 'params': params}}) + chr(10))
        child.stdin.flush()
        if not any(json.loads(line).get('id') == request for line in child.stdout):
            sys.exit('the verdict server closed before answering ' + method)

    ask(1, 'initialize', {{
        'protocolVersion': '2025-03-26', 'capabilities': {{}}, 'clientInfo': {{'name': 'fake', 'version': '1'}}}})
    child.stdin.write(json.dumps({{'jsonrpc': '2.0', 'method': 'notifications/initialized'}}) + chr(10))
    ask(2, 'tools/call', {{'name': 'submit_review_verdict', 'arguments': {{
        'reviewer': 'reviewer_comprehensive', 'verdict': 'PASS', 'issues': [], 'summary': 'reviewed by the fake'}}}})
    child.stdin.close()
    child.wait()

if {submits}:
    submit_review()
print(json.dumps({{
    'type': 'result', 'subtype': 'success', 'is_error': False, 'result': 'submitted', 'session_id': session,
    'num_turns': 1, 'total_cost_usd': 0.25, 'duration_ms': 5}}))
'''

_FAKE_CODEX = '''#!/bin/sh
cat >/dev/null
echo '{"type":"thread.started","thread_id":"codex-thread"}'
echo '{"type":"item.completed","item":{"type":"agent_message","text":"implemented"}}'
echo '{"type":"turn.completed","usage":{"input_tokens":10,"cached_input_tokens":0,"output_tokens":5}}'
'''


def _sent_and_received(spec: AgentAttemptSpec) -> AgentAttemptSpec:
    """*spec* as a worker would hold it: pinned, written to the wire and read back."""
    pins = RemotePins(
        protocol=protocol_identity(), profile='reviewer', generation=1, factory_sha='a' * 40,
        base_sha='b' * 40, tip_sha='c' * 40, input_digest='d' * 64,
    )
    pinned = AgentAttemptSpec(**{**dict(spec), 'pins': pins})
    policy = TransportPolicy()
    [received] = FrameDecoder(policy).feed(
        encode_frame(Prepare(request=RequestRef.of(pinned), sequence=1, spec=pinned), policy))
    assert isinstance(received.frame, Prepare)
    assert received.frame.spec == pinned
    return received.frame.spec


def _executable(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    path.chmod(0o755)
    return path


@dataclass(frozen=True)
class _Session:
    """A real workflow on a real lane, and every attempt its call site handed to the local executor."""

    workflow: TaskWorkflow
    lane: Path
    project: Path
    attempts: list[tuple[AgentAttemptSpec, AttemptContext]]
    state: Path

    async def invoke(self, role: AgentRole) -> AgentResult:
        return await self.workflow._invoke(role, fixed_prompt('do it'), self.lane, trigger=DIRECT_INVOKE_TRIGGER)

    @property
    def cli_runs(self) -> list[dict[str, Any]]:
        return [json.loads(line) for line in (self.state / 'runs.jsonl').read_text().splitlines()]


@pytest.fixture
def start(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, code_default_config: None):
    """Build a session whose claude is the fake above.

    Its first *rejections* runs refuse their input, and it submits a review only when it *submits*.
    """
    attempts: list[tuple[AgentAttemptSpec, AttemptContext]] = []

    class _WatchedExecutor(LocalExecutor):
        async def execute(self, spec: AgentAttemptSpec, context: AttemptContext) -> AgentResult:
            attempts.append((spec, context))
            return await super().execute(spec, context)

    async def build(*, rejections: int = 0, submits: bool = False, **config: Any) -> _Session:
        state = tmp_path / 'cli-state'
        state.mkdir()
        claude = _executable(tmp_path / 'bin' / 'claude', _FAKE_CLAUDE.format(
            python=sys.executable, state=str(state), rejections=rejections, submits=submits, enc=ENC,
        ))
        monkeypatch.setenv('CLAUDE_BINARY', str(claude))
        monkeypatch.setenv('HOME', str(tmp_path / 'home'))
        monkeypatch.setattr('orchestrator.workflow.LocalExecutor', _WatchedExecutor)
        project = tmp_path / 'project'
        project.mkdir()
        _init_transcript_repo(project)
        assignment = TaskAssignment(
            task_id='42', modules=['lib'],
            task={'id': '42', 'title': 'X', 'description': 'Y', 'status': 'pending',
                  'metadata': {'files': ['lib.py']}, 'dependencies': []},
        )
        workflow, lane = await _make_transcript_workflow(
            _config(project, sandbox=SandboxConfig(enabled=False), **config), _make_git_ops(project), assignment,
        )
        workflow.worktree = lane
        workflow.artifacts = TaskArtifacts.for_task(lane, '42')
        workflow.artifacts.init('42', 'X', 'Y')
        return _Session(workflow, lane, project, attempts, state)

    (tmp_path / 'home').mkdir()
    return build


@pytest.mark.medium
@pytest.mark.asyncio
@pytest.mark.spawns_agent_cli
class TestTheWorkflowRunsItsAttemptsLocally:
    async def test_a_reviewers_verdict_reaches_the_workflow(self, tmp_path: Path, start: Any) -> None:
        session: _Session = await start(submits=True)
        workflow = session.workflow

        review = await workflow._run_reviewer(REVIEWER_COMPREHENSIVE, 'the diff')

        assert (review['verdict'], review['summary']) == ('PASS', 'reviewed by the fake')
        [(spec, context)] = session.attempts
        assert spec.identity.project_id == workflow.config.fused_memory.project_id
        assert spec.identity.task_id == '42'
        assert spec.identity.claimant == workflow.claimant_run_id
        assert spec.identity.role == 'reviewer_comprehensive'
        assert spec.launch.required_mcp_servers == {'verdict-tools'}
        assert context.cwd == session.lane
        assert str(tmp_path) not in spec.model_dump_json()
        assert _sent_and_received(spec).launch.arguments() == {
            'resume_prior_total_cost_usd': None, **spec.launch.arguments(),
        }
        [run] = session.cli_runs
        assert run['prompt'] == spec.launch.prompt
        assert run['argv'][run['argv'].index('--session-id') + 1] == spec.launch.session_id
        assert _archived(session.project, '42', str(spec.launch.session_id)).exists()
        assert workflow.artifacts is not None
        assert workflow.artifacts.read_agent_session() is None

    async def test_the_existing_loop_still_retries_a_rejected_launch(self, start: Any) -> None:
        session: _Session = await start(rejections=1)

        result = await session.invoke(REVIEWER_COMPREHENSIVE)

        assert (result.success, result.cost_usd) == (True, 0.25)
        first, second = (spec for spec, _ in session.attempts)
        assert first.identity.request_id != second.identity.request_id
        assert first.launch.session_id != second.launch.session_id
        assert len(session.cli_runs) == 2

    async def test_another_backend_still_runs_here(
        self, tmp_path: Path, start: Any, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        _executable(tmp_path / 'path' / 'codex', _FAKE_CODEX)
        monkeypatch.setenv('PATH', f'{tmp_path / "path"}{os.pathsep}{os.environ["PATH"]}')
        session: _Session = await start(backends=BackendsConfig(implementer='codex'))

        result = await session.invoke(IMPLEMENTER)

        assert (result.success, result.output) == (True, 'implemented')
        [(spec, _)] = session.attempts
        assert spec.launch.backend is Backend.CODEX
        assert spec.billing is None

    async def test_with_dispatch_disabled_no_other_host_is_asked_for_anything(
        self, tmp_path: Path, start: Any, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """An agent-host roster that would fail validation if it were read, and
        recording ssh tools: the launch neither reads the one nor runs the others."""
        roster = tmp_path / 'agent-hosts.yaml'
        roster.write_text('hosts: [duplicate: 1, duplicate: 2')
        monkeypatch.setenv('ORCH_AGENT_HOSTS_FILE', str(roster))
        contacted = tmp_path / 'contacted'
        for tool in ('ssh', 'scp', 'sftp', 'rsync'):
            _executable(tmp_path / 'path' / tool, f'#!/bin/sh\necho {tool} >>{contacted}\nexit 255\n')
        monkeypatch.setenv('PATH', f'{tmp_path / "path"}{os.pathsep}{os.environ["PATH"]}')
        session: _Session = await start()

        result = await session.invoke(REVIEWER_COMPREHENSIVE)

        assert result.success
        assert session.attempts[0][0].pins is None
        assert not contacted.exists()
