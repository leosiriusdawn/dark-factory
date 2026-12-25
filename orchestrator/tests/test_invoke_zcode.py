"""invoke_agent(backend='zcode') driven end to end against a fake ``zcode`` executable on PATH.

The fake records what a real ZCode process would see (argv, environ and the
run-home files) and prints the result shape measured in
plans/zcode-harness-probe-2026-11.md. It is also a minimal MCP client: it
lists the tools of every stdio server in the run home's cli config, records
which servers were already serving when it launched, and writes ZCode's own
JSONL MCP log: it copies the lines the test built with _zcode_fixture's
builders (:meth:`FakeZCode.mcp_log`), so it holds no event vocabulary of its
own and only names the servers its probe connected. Its environ includes the ``.env`` file
upstream would load: zai-org/ZCode a9fe401eed
packages/cli/src/env.ts::findDotenv and ::loadCliDotenv walk lexically up
from ``--cwd`` to the first regular ``.env`` and merge it without override.
"""

from __future__ import annotations

import json
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from _fake_stdio_mcp_server import fake_server_entry
from _operator_home_fixture import (
    OPERATOR_EMAIL,
    OPERATOR_ENV_VARS,
    OPERATOR_IGNORED_FILE,
    write_operator_home,
)
from _zcode_fixture import BASE_URL, measured_output, on_time_log_events, race_log_events
from shared.agent_failure import AgentFailureKind, classify_agent_failure
from shared.claude_runner import run_cli_subprocess
from shared.cli_result import SubprocessResult
from shared.process_cost import ProcessCostBasis

from orchestrator.agents import sandbox_dispatch
from orchestrator.agents.invoke import invoke_agent
from orchestrator.agents.roles import IMPLEMENTER
from orchestrator.agents.zcode_backend import ZCodeEndpointMissing
from orchestrator.evals.architect_eval import architect_eval_mcp_scope
from orchestrator.mcp_lifecycle import plan_tools_mcp_server

pytestmark = pytest.mark.medium

SECRET = 'k-secret'
ENDPOINT_OVERRIDES = {'ANTHROPIC_BASE_URL': BASE_URL, 'ANTHROPIC_AUTH_TOKEN': SECRET}
PRICES = {'glm-5.3': {'input_per_1m': 1.0, 'output_per_1m': 2.0}}
#: The server name in a FakeZCode.mcp_log event that the fake repeats once per server it connected.
CONNECTED_SERVER = '<connected-server>'

FAKE_ZCODE = '''#!/usr/bin/env python3
import datetime
import json
import os
import stat
import subprocess
import sys
import time
from pathlib import Path

PROTOCOL_VERSION = '2025-06-18'


def snapshot(path):
    path = Path(path)
    if not path.is_file():
        return None
    return {'text': path.read_text(), 'mode': stat.S_IMODE(path.stat().st_mode)}


def git(repo, *args):
    return subprocess.run(['git', *args], cwd=repo, capture_output=True, text=True)


def git_probe():
    repo = Path(os.environ['TMPDIR'], 'probe-repo')
    repo.mkdir()
    (repo / 'kept.txt').write_text('kept\\n')
    (repo / OPERATOR_IGNORED_FILE).write_text('dropped\\n')
    git(repo, 'init', '-q')
    git(repo, 'add', '-A')
    commit = git(repo, 'commit', '-q', '-m', 'probe')
    return {
        'commit_rc': commit.returncode,
        'commit_stderr': commit.stderr,
        'author_email': git(repo, 'log', '-1', '--format=%ae').stdout.strip(),
        'tracked': git(repo, 'ls-files').stdout.splitlines(),
    }


def find_dotenv(start):
    current = os.path.abspath(start)
    while True:
        candidate = os.path.join(current, '.env')
        if os.path.isfile(candidate):
            return candidate
        parent = os.path.dirname(current)
        if parent == current:
            return None
        current = parent


def dotenv_loaded_environ(dotenv_path):
    environ = dict(os.environ)
    if dotenv_path is not None:
        for line in Path(dotenv_path).read_text().splitlines():
            key, sep, value = line.partition('=')
            if sep and key.strip():
                environ.setdefault(key.strip(), value.strip())
    return environ


def ready_markers():
    ready_dir = os.environ.get('ZCODE_FAKE_READY_DIR')
    if not ready_dir or not os.path.isdir(ready_dir):
        return []
    return sorted(os.listdir(ready_dir))


def mcp_call(proc, request_id, method, params):
    proc.stdin.write(json.dumps(
        {'jsonrpc': '2.0', 'id': request_id, 'method': method, 'params': params},
    ) + '\\n')
    proc.stdin.flush()
    while True:
        line = proc.stdout.readline()
        if not line:
            return None
        try:
            message = json.loads(line)
        except ValueError:
            continue
        if isinstance(message, dict) and message.get('id') == request_id:
            return message


def list_server_tools(server, cwd):
    """initialize, notifications/initialized and tools/list over one stdio server; None if it never answered."""
    env = dict(os.environ)
    env.update(server.get('env') or {})
    proc = subprocess.Popen(
        [server['command'], *server.get('args', [])], cwd=cwd, env=env,
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
    )
    try:
        initialized = mcp_call(proc, 1, 'initialize', {
            'protocolVersion': PROTOCOL_VERSION, 'capabilities': {},
            'clientInfo': {'name': 'fake-zcode', 'version': '0'},
        })
        if initialized is None or 'result' not in initialized:
            return None
        proc.stdin.write(json.dumps(
            {'jsonrpc': '2.0', 'method': 'notifications/initialized'},
        ) + '\\n')
        proc.stdin.flush()
        listed = mcp_call(proc, 2, 'tools/list', {})
        if listed is None or 'result' not in listed:
            return None
        return sorted(tool['name'] for tool in listed['result']['tools'])
    finally:
        proc.stdin.close()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def write_mcp_log(home, connected):
    """Copy ZCODE_FAKE_MCP_LOG_LINES into ZCode's log, repeating each placeholder-server line per connected server."""
    lines = []
    for line in Path(os.environ['ZCODE_FAKE_MCP_LOG_LINES']).read_text().splitlines():
        event = json.loads(line)
        if event.get('context', {}).get('mcpServerName') != CONNECTED_SERVER:
            lines.append(line)
            continue
        for name in connected:
            event['context']['mcpServerName'] = name
            lines.append(json.dumps(event))
    if not lines:
        return
    log_dir = Path(os.environ.get('ZCODE_LOG_DIR') or Path(home, '.zcode', 'cli', 'log'))
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f'zcode-{datetime.date.today().isoformat()}.jsonl'
    with log_file.open('a') as handle:
        handle.write(''.join(line + '\\n' for line in lines))


ready_at_launch = ready_markers()
home = os.environ.get('HOME', '')
cwd_argument = sys.argv[sys.argv.index('--cwd') + 1]
cli_config_path = Path(home, '.zcode', 'cli', 'config.json')
mcp_tools = {}
if cli_config_path.is_file():
    for name, server in json.loads(cli_config_path.read_text())['mcp']['servers'].items():
        if server.get('type') == 'stdio':
            mcp_tools[name] = list_server_tools(server, cwd_argument)
connected = [name for name, tools in mcp_tools.items() if tools is not None]
write_mcp_log(home, connected)
dotenv_path = find_dotenv(cwd_argument)
capture = {
    'argv': sys.argv[1:],
    'environ': dotenv_loaded_environ(dotenv_path),
    'dotenv_path': dotenv_path,
    'cwd_realpath': os.path.realpath(cwd_argument),
    'process_cwd': os.getcwd(),
    'home': home,
    'provider_config': snapshot(os.environ.get('ZCODE_PERSONAL_PROVIDER_CONFIG_FILE', '')),
    'cli_config': snapshot(Path(home, '.zcode', 'cli', 'config.json')),
    'agents_md': snapshot(Path(home, '.zcode', 'AGENTS.md')),
    'ready_at_launch': ready_at_launch,
    'mcp_tools': mcp_tools,
}
if os.environ.get('ZCODE_FAKE_GIT_PROBE'):
    capture['git_probe'] = git_probe()
Path(os.environ['ZCODE_FAKE_CAPTURE']).write_text(json.dumps(capture))
time.sleep(float(os.environ.get('ZCODE_FAKE_SLEEP') or 0))
sys.stdout.write(MEASURED_JSON)
'''


@dataclass(frozen=True)
class FakeZCode:
    capture_path: Path
    ready_dir: Path
    mcp_log_lines: Path

    def capture(self) -> dict[str, Any]:
        return json.loads(self.capture_path.read_text())

    def plan_tools(self, tools: tuple[str, ...] = ('mark_step_done',)) -> dict[str, Any]:
        """A Claude-format mcp_config whose 'plan-tools' is the fake stdio server."""
        return {'mcpServers': {'plan-tools': fake_server_entry('plan-tools', self.ready_dir, tools)}}

    def mcp_log(self, events: list[dict[str, Any]]) -> None:
        """The ZCode log events the fake writes; a :data:`CONNECTED_SERVER` event repeats per connected server."""
        self.mcp_log_lines.write_text(''.join(json.dumps(event) + '\n' for event in events))


@pytest.fixture
def fake_zcode(tmp_path, monkeypatch) -> FakeZCode:
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir()
    script = bin_dir / 'zcode'
    script.write_text(
        FAKE_ZCODE
        .replace('MEASURED_JSON', repr(json.dumps(measured_output())))
        .replace('OPERATOR_IGNORED_FILE', repr(OPERATOR_IGNORED_FILE))
        .replace('CONNECTED_SERVER', repr(CONNECTED_SERVER)),
    )
    script.chmod(0o755)
    monkeypatch.setenv('PATH', f'{bin_dir}{os.pathsep}{os.environ.get("PATH", "")}')
    capture_path = tmp_path / 'capture.json'
    monkeypatch.setenv('ZCODE_FAKE_CAPTURE', str(capture_path))
    ready_dir = tmp_path / 'mcp-ready'
    ready_dir.mkdir()
    monkeypatch.setenv('ZCODE_FAKE_READY_DIR', str(ready_dir))
    mcp_log_lines = tmp_path / 'mcp-log-lines.jsonl'
    monkeypatch.setenv('ZCODE_FAKE_MCP_LOG_LINES', str(mcp_log_lines))
    fake = FakeZCode(capture_path=capture_path, ready_dir=ready_dir, mcp_log_lines=mcp_log_lines)
    fake.mcp_log(on_time_log_events(CONNECTED_SERVER))
    return fake


@pytest.fixture
def operator_home(tmp_path, monkeypatch) -> Path:
    op = write_operator_home(tmp_path / 'operator')
    monkeypatch.setenv('HOME', str(op))
    monkeypatch.setenv('GIT_CONFIG_NOSYSTEM', '1')
    for name in OPERATOR_ENV_VARS:
        monkeypatch.delenv(name, raising=False)
    return op


@pytest.fixture
def worktree(tmp_path) -> Path:
    wt = tmp_path / 'wt'
    wt.mkdir()
    (wt / 'README.md').write_text('fixture\n')
    return wt


def _listing(directory: Path) -> list[Path]:
    return sorted(path.relative_to(directory) for path in directory.rglob('*'))


async def _invoke(fake: FakeZCode, worktree: Path, **overrides: Any):
    kwargs: dict[str, Any] = {
        'prompt': 'do step-1',
        'system_prompt': 'SYS',
        'cwd': worktree,
        'model': 'glm-5.3',
        'backend': 'zcode',
        'env_overrides': dict(ENDPOINT_OVERRIDES),
        'mcp_config': fake.plan_tools(),
        'disallowed_tools': ['Bash(git push:*)', 'Write'],
        'timeout_seconds': 30,
        'prices': PRICES,
    }
    kwargs.update(overrides)
    return await invoke_agent(**kwargs)


def _flag_value(argv: list[str], flag: str) -> str:
    return argv[argv.index(flag) + 1]


def _inline_value(argv: list[str], flag: str) -> str:
    [value] = [arg.removeprefix(f'{flag}=') for arg in argv if arg.startswith(f'{flag}=')]
    return value


@pytest.mark.asyncio
@pytest.mark.spawns_agent_cli
class TestInvokeZCode:

    async def test_the_result_is_parsed_from_the_json_zcode_prints(self, fake_zcode, worktree):
        result = await _invoke(fake_zcode, worktree)
        assert result.success is True
        assert result.output == 'probe complete'
        assert result.session_id == 'sess-123'
        assert result.turns == 2
        assert result.input_tokens == 600
        assert result.cache_read_tokens == 300
        assert result.cache_create_tokens == 100
        assert result.output_tokens == 50
        assert result.cost_usd == pytest.approx((600 * 1.0 + 400 * 1.0 + 50 * 2.0) / 1_000_000)
        assert result.cost_basis is ProcessCostBasis.USAGE_ESTIMATE

    async def test_the_argv_runs_one_headless_prompt_in_the_worktree(self, fake_zcode, worktree):
        await _invoke(fake_zcode, worktree)
        capture = fake_zcode.capture()
        argv = capture['argv']
        assert _inline_value(argv, '--prompt') == 'do step-1'
        assert Path(_flag_value(argv, '--cwd')).parent == Path(capture['home'])
        assert Path(capture['cwd_realpath']) == worktree.resolve()
        assert Path(capture['process_cwd']) == worktree.resolve()
        assert _flag_value(argv, '--mode') == 'yolo'
        assert _flag_value(argv, '--output-format') == 'json'
        disallowed = _flag_value(argv, '--disallowed-tools').split()
        assert 'Write' in disallowed
        assert 'Bash' not in disallowed

    async def test_the_uncalled_builtins_zcode_offers_are_denied(self, fake_zcode, worktree):
        """invoke_agent denies the uncalled built-ins before backend dispatch,
        so a zcode spawn carries them too: ZCode offers Agent and Skill
        (plans/zcode-harness-probe-2026-11.md, 'Observed')."""
        await _invoke(fake_zcode, worktree, disallowed_tools=['Bash(git push:*)', 'Write'])
        disallowed = _flag_value(fake_zcode.capture()['argv'], '--disallowed-tools').split()
        for name in ('Agent', 'Skill', 'Workflow'):
            assert name in disallowed, (name, disallowed)

    async def test_a_wildcard_deny_still_denies_the_uncalled_builtins(self, fake_zcode, worktree):
        """zcode drops '*' as inexpressible, so the '*' passthrough that holds
        on claude must not apply here: the named built-ins are still denied."""
        await _invoke(fake_zcode, worktree, disallowed_tools=['*'])
        disallowed = _flag_value(fake_zcode.capture()['argv'], '--disallowed-tools').split()
        for name in ('Agent', 'Skill', 'Workflow'):
            assert name in disallowed, (name, disallowed)

    async def test_an_env_file_above_the_worktree_never_reaches_zcode(self, fake_zcode, tmp_path):
        checkout = tmp_path / 'checkout'
        checkout.mkdir()
        (checkout / '.env').write_text('ZCODE_DOTENV_CANARY=from-the-checkout\n')
        wt = checkout / '.worktrees' / 'wt'
        wt.mkdir(parents=True)
        (wt / 'README.md').write_text('fixture\n')
        await _invoke(fake_zcode, wt)
        capture = fake_zcode.capture()
        assert 'ZCODE_DOTENV_CANARY' not in capture['environ']
        assert Path(capture['dotenv_path']) == Path(capture['home']) / '.env'

    async def test_the_run_home_carries_the_endpoint_mcp_and_system_prompt(
        self, fake_zcode, worktree,
    ):
        await _invoke(fake_zcode, worktree)
        capture = fake_zcode.capture()
        provider = capture['provider_config']
        assert provider['mode'] == 0o600
        [rule] = json.loads(provider['text'])['config']['providerConfigRules']['providerRules']
        assert rule['config']['api']['baseUrl'] == BASE_URL
        assert rule['config']['access']['apiKey'] == SECRET
        assert rule['config']['personalModelIds'] == ['glm-5.3']
        assert capture['agents_md']['text'] == 'SYS'
        servers = json.loads(capture['cli_config']['text'])['mcp']['servers']
        assert 'plan-tools' in servers

    async def test_the_key_reaches_zcode_only_through_its_provider_file(
        self, fake_zcode, worktree,
    ):
        await _invoke(fake_zcode, worktree)
        environ = fake_zcode.capture()['environ']
        assert not [name for name, value in environ.items() if SECRET in value]

    async def test_the_run_home_is_gone_and_the_worktree_untouched_afterwards(
        self, fake_zcode, worktree,
    ):
        before = _listing(worktree)
        await _invoke(fake_zcode, worktree)
        assert not Path(fake_zcode.capture()['home']).exists()
        assert _listing(worktree) == before

    @pytest.mark.timing(reason='the wall-clock watchdog kill is the behaviour under test')
    async def test_the_wall_clock_kills_a_run_that_overstays(
        self, fake_zcode, worktree, monkeypatch,
    ):
        monkeypatch.setenv('ZCODE_FAKE_SLEEP', '5')
        spawns: list[tuple[Path, bool]] = []

        async def recording_runner(
            cmd: list[str], cwd: Path, env: dict[str, str], **kwargs: Any,
        ) -> SubprocessResult:
            home = Path(env['HOME'])
            spawns.append((home, home.is_dir()))
            return await run_cli_subprocess(cmd, cwd, env, **kwargs)

        result = await _invoke(
            fake_zcode, worktree, mcp_config=None, timeout_seconds=1, runner=recording_runner,
        )
        assert result.timed_out is True
        assert result.success is False
        [(home, existed_at_spawn)] = spawns
        assert existed_at_spawn
        assert not home.exists()

    async def test_an_unbounded_invocation_is_refused_before_any_spawn(
        self, fake_zcode, worktree,
    ):
        with pytest.raises(ValueError, match='wall-clock') as excinfo:
            await _invoke(fake_zcode, worktree, timeout_seconds=None)
        assert not isinstance(excinfo.value, ZCodeEndpointMissing)
        assert not fake_zcode.capture_path.exists()

    async def test_a_missing_endpoint_key_is_refused_before_any_spawn(
        self, fake_zcode, worktree,
    ):
        with pytest.raises(ZCodeEndpointMissing):
            await _invoke(fake_zcode, worktree, env_overrides={'ANTHROPIC_BASE_URL': BASE_URL})
        assert not fake_zcode.capture_path.exists()

    async def test_a_missing_home_is_refused_naming_zcode_before_any_spawn(
        self, fake_zcode, worktree, monkeypatch,
    ):
        monkeypatch.delenv('HOME')
        with pytest.raises(ValueError, match='HOME.*zcode|zcode.*HOME'):
            await _invoke(fake_zcode, worktree)
        assert not fake_zcode.capture_path.exists()

    async def test_the_sandbox_is_anchored_on_the_worktree_and_admits_the_run_home(
        self, fake_zcode, worktree, monkeypatch,
    ):
        wrapped: list[dict[str, Any]] = []

        def record_wrap(inner_cmd, cwd, writable_modules, writable_extras=None, canon_root=''):
            wrapped.append({
                'inner_cmd': list(inner_cmd), 'cwd': cwd, 'modules': writable_modules,
                'extras': list(writable_extras or []),
            })
            return inner_cmd

        monkeypatch.setattr(sandbox_dispatch, 'wrap_command', record_wrap)
        mcp_config = fake_zcode.plan_tools()
        await _invoke(
            fake_zcode, worktree, mcp_config=mcp_config, sandbox_modules=['orchestrator'],
            sandbox_extras=['/x'],
        )
        entry = mcp_config['mcpServers']['plan-tools']
        [server_call] = [call for call in wrapped if call['inner_cmd'][0] != 'zcode']
        [zcode_call] = [call for call in wrapped if call['inner_cmd'][0] == 'zcode']
        assert server_call['inner_cmd'] == [entry['command'], *entry['args']]
        for call in (server_call, zcode_call):
            assert call['cwd'] == worktree
            assert call['modules'] == ['orchestrator']
            assert '/x' in call['extras']
            assert fake_zcode.capture()['home'] in call['extras']

    async def test_the_agent_commands_commit_with_the_operator_git_and_tool_homes(
        self, fake_zcode, worktree, operator_home, monkeypatch,
    ):
        monkeypatch.setenv('ZCODE_FAKE_GIT_PROBE', '1')
        await _invoke(fake_zcode, worktree)
        capture = fake_zcode.capture()
        probe = capture['git_probe']
        assert probe['commit_rc'] == 0, probe['commit_stderr']
        assert probe['author_email'] == OPERATOR_EMAIL
        assert probe['tracked'] == ['kept.txt']
        environ = capture['environ']
        assert environ['CARGO_HOME'] == str(operator_home / '.cargo')
        assert environ['RUSTUP_HOME'] == str(operator_home / '.rustup')
        assert environ['XDG_CACHE_HOME'] == str(operator_home / '.cache')
        assert environ['HOME'] == capture['home']

    @pytest.mark.defect('followup:14743:6f5c5be12bf39b6c')
    async def test_the_implementer_reaches_a_plan_tools_server_already_serving_at_launch(
        self, fake_zcode, worktree,
    ):
        result = await _invoke(fake_zcode, worktree, mcp_config=fake_zcode.plan_tools())
        capture = fake_zcode.capture()
        assert 'plan-tools' in capture['ready_at_launch']
        assert capture['mcp_tools']['plan-tools'] == ['mark_step_done']
        assert result.success is True


@pytest.mark.asyncio
@pytest.mark.spawns_agent_cli
class TestZCodeMcpFailsLoudly:
    """A run whose per-invocation server never reached the model is a failure that names it."""

    @pytest.mark.parametrize('mcp_log', [
        pytest.param(race_log_events(CONNECTED_SERVER), id='late'),
        pytest.param([], id='none'),
    ])
    async def test_a_server_missing_from_the_startup_snapshot_fails_the_run(
        self, fake_zcode, worktree, mcp_log,
    ):
        fake_zcode.mcp_log(mcp_log)
        result = await _invoke(fake_zcode, worktree)
        assert result.success is False
        assert result.unregistered_mcp_servers == frozenset({'plan-tools'})
        assert classify_agent_failure(result).kind is AgentFailureKind.MCP_SERVER_UNREGISTERED
        assert result.cost_usd > 0
        assert result.turns == 2

    async def test_a_server_that_dies_at_start_fails_before_zcode_is_spawned(
        self, fake_zcode, worktree,
    ):
        mcp_config = {'mcpServers': {'plan-tools': {
            'command': sys.executable,
            'args': ['-c', 'import sys; sys.stderr.write("boom\\n"); sys.exit(3)'],
        }}}
        result = await _invoke(fake_zcode, worktree, mcp_config=mcp_config)
        assert result.success is False
        assert result.unregistered_mcp_servers == frozenset({'plan-tools'})
        assert result.cost_usd == 0.0
        assert 'boom' in result.output
        assert not fake_zcode.capture_path.exists()

    async def test_no_server_process_outlives_a_successful_dispatch(self, fake_zcode, worktree):
        result = await _invoke(fake_zcode, worktree)
        assert result.success is True
        pid = int((fake_zcode.ready_dir / 'plan-tools').read_text())
        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)


def _architect_mcp_config(worktree: Path) -> dict[str, Any]:
    return architect_eval_mcp_scope(worktree)['mcp_config']


def _implementer_mcp_config(worktree: Path) -> dict[str, Any]:
    meta_root = worktree.parent / '.task-meta' / worktree.name
    task_root = worktree.parent / '.task-meta' / 'task-1'
    task_root.mkdir(parents=True)
    return {'mcpServers': {'plan-tools': plan_tools_mcp_server(
        Path(__file__).resolve().parents[1], worktree, python_executable=sys.executable,
        meta_root=meta_root, task_root=task_root,
        granted_tools=IMPLEMENTER.plan_tools_grants, caller_role='implementer',
    )}}


@pytest.mark.slow
@pytest.mark.asyncio
@pytest.mark.spawns_agent_cli
@pytest.mark.parametrize(('mcp_config_of', 'expected_tools'), [
    pytest.param(_architect_mcp_config, {'create_plan', 'confirm_plan'}, id='architect'),
    pytest.param(_implementer_mcp_config, {'mark_step_done'}, id='implementer'),
])
async def test_each_role_lists_its_tools_through_the_real_plan_tools_relay(
    fake_zcode, worktree, mcp_config_of, expected_tools,
):
    (worktree.parent / '.task-meta' / worktree.name).mkdir(parents=True)
    result = await _invoke(
        fake_zcode, worktree, mcp_config=mcp_config_of(worktree), timeout_seconds=120,
    )
    capture = fake_zcode.capture()
    assert expected_tools <= set(capture['mcp_tools']['plan-tools'] or ()), capture['mcp_tools']
    entry = json.loads(capture['cli_config']['text'])['mcp']['servers']['plan-tools']
    assert 'orchestrator.mcp.plan_tools' not in entry['args']
    [socket_arg] = [arg for arg in entry['args'] if arg.endswith('.sock')]
    assert Path(socket_arg).is_relative_to(capture['home'])
    assert result.success is True
