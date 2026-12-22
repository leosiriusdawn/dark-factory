"""Tests for orchestrator.agents.agy_backend, the Antigravity CLI (agy) harness arm's translation layer.

Fixtures follow the shapes measured in plans/antigravity-harness-probe-2026-12.md.
"""

from __future__ import annotations

import dataclasses
import json
import stat
from datetime import UTC, datetime
from pathlib import Path

import pytest
from _plan_tools_mcp_fixture import plan_tools_mcp
from shared.cli_result import (
    CliSubtype,
    SubprocessResult,
    is_timed_out_with_progress,
    is_zero_output_timeout,
)
from shared.invocation_outcome import CapHit, classify_invocation
from shared.process_cost import ProcessCostBasis

from orchestrator.agents.agy_backend import (
    AgyBucket,
    AgyQuota,
    AgyRunHome,
    AgySignin,
    AgySigninMissing,
    agy_agent_result,
    agy_argv,
    agy_run_home,
    agy_signin,
    agy_signin_present,
    agy_spawn_env,
    agy_stdin,
    agy_usage_argv,
    parse_agy_usage,
    read_agy_run,
    refuse_workspace_mcp,
)

# agy 1.6.1's read rule, measured in plans/antigravity-harness-probe-2026-12.md (a2).
LEGACY_TOKEN_RELPATH = Path('.gemini/antigravity-cli/antigravity-oauth-token')
UNIFIED_TOKEN_RELPATH = Path('.gemini/antigravity-cli/antigravity-oauth-token-unified')
MARKER_RELPATH = Path('.gemini/antigravity-unified-session')
TOKEN_BYTES = b'{"token": {"access_token": "ya29.secret", "refresh_token": "1//refresh"}}'
OPERATOR_HOME = Path('/home/operator')


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


def _lay_out(home: Path, *relpaths: Path) -> None:
    """Write each relpath under *home*: the marker empty, a token file holding TOKEN_BYTES."""
    for relpath in relpaths:
        path = home / relpath
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b'' if relpath == MARKER_RELPATH else TOKEN_BYTES)
        path.chmod(0o600)


def _provision(home: Path, *, unified: bool) -> AgySignin:
    """Lay out the sign-in agy reads in *home*: marker and unified token, or the legacy token alone."""
    if unified:
        _lay_out(home, MARKER_RELPATH, UNIFIED_TOKEN_RELPATH)
    else:
        _lay_out(home, LEGACY_TOKEN_RELPATH)
    return AgySignin(home=home, unified=unified)


@pytest.fixture(params=['legacy', 'unified'])
def signin(request, tmp_path: Path) -> AgySignin:
    """Each sign-in layout in turn, for the tests whose subject is the layout."""
    return _provision(tmp_path / 'provisioned', unified=request.param == 'unified')


@pytest.fixture
def unified_signin(tmp_path: Path) -> AgySignin:
    """One sign-in layout, for the tests whose subject does not depend on which one it is."""
    return _provision(tmp_path / 'provisioned', unified=True)


def _run_home(signin: AgySignin | None, *, system_prompt: str = 'SYS PROMPT', mcp_config=None):
    return agy_run_home(
        system_prompt=system_prompt,
        mcp_config=plan_tools_mcp() if mcp_config is None else mcp_config,
        signin=signin,
        operator_home=OPERATOR_HOME,
    )


def _files_under(root: Path) -> set[Path]:
    return {path.relative_to(root) for path in root.rglob('*') if path.is_file()}


def _signin(env: dict[str, str]) -> AgySignin:
    signin = agy_signin(env)
    assert signin is not None
    return signin


class TestAgySignin:

    def test_the_override_names_the_home(self):
        env = {'ORCH_ANTIGRAVITY_HOME': '/srv/agy', 'HOME': '/home/operator'}
        assert _signin(env).home == Path('/srv/agy')

    def test_without_the_override_the_operator_config_dir_holds_it(self):
        env = {'XDG_CONFIG_HOME': '/home/operator/.xdg', 'HOME': '/home/operator'}
        assert _signin(env).home == Path('/home/operator/.xdg/orchestrator/antigravity')

    def test_the_operator_config_dir_falls_back_to_home(self):
        assert _signin({'HOME': '/home/operator'}).home == (
            Path('/home/operator/.config/orchestrator/antigravity')
        )

    @pytest.mark.parametrize('override', ['', '   '])
    def test_a_blank_override_is_unset(self, override):
        env = {'ORCH_ANTIGRAVITY_HOME': override, 'HOME': '/home/operator'}
        assert _signin(env).home == Path('/home/operator/.config/orchestrator/antigravity')

    def test_a_home_that_does_not_exist_reads_the_legacy_token(self):
        signin = _signin({'ORCH_ANTIGRAVITY_HOME': '/srv/agy'})
        assert signin.unified is False
        assert signin.token == Path('/srv/agy') / LEGACY_TOKEN_RELPATH

    def test_none_when_nothing_names_a_home(self):
        assert agy_signin({}) is None

    def test_a_home_holding_the_marker_reads_the_unified_token(self, tmp_path):
        _lay_out(tmp_path, MARKER_RELPATH)
        signin = _signin({'ORCH_ANTIGRAVITY_HOME': str(tmp_path)})
        assert signin.unified is True
        assert signin.token == tmp_path / UNIFIED_TOKEN_RELPATH

    def test_a_home_without_the_marker_reads_the_legacy_token(self, tmp_path):
        _lay_out(tmp_path, UNIFIED_TOKEN_RELPATH)
        signin = _signin({'ORCH_ANTIGRAVITY_HOME': str(tmp_path)})
        assert signin.unified is False
        assert signin.token == tmp_path / LEGACY_TOKEN_RELPATH

    def test_the_signin_value_is_frozen(self, tmp_path):
        signin = _signin({'ORCH_ANTIGRAVITY_HOME': str(tmp_path)})
        for field in dataclasses.fields(AgySignin):
            with pytest.raises(dataclasses.FrozenInstanceError):
                setattr(signin, field.name, None)


class TestAgySigninPresent:

    @pytest.mark.parametrize(('relpaths', 'present'), [
        pytest.param((MARKER_RELPATH, UNIFIED_TOKEN_RELPATH), True, id='marker-and-unified'),
        pytest.param((LEGACY_TOKEN_RELPATH,), True, id='legacy-without-marker'),
        pytest.param((MARKER_RELPATH, LEGACY_TOKEN_RELPATH), False, id='marker-and-legacy-only'),
        pytest.param((UNIFIED_TOKEN_RELPATH,), False, id='unified-without-marker'),
        pytest.param((MARKER_RELPATH,), False, id='marker-alone'),
        pytest.param((), False, id='empty-home'),
    ])
    def test_present_only_where_agy_would_read_a_token(self, tmp_path, relpaths, present):
        _lay_out(tmp_path, *relpaths)
        assert agy_signin_present({'ORCH_ANTIGRAVITY_HOME': str(tmp_path)}) is present

    @pytest.mark.parametrize(('relpaths', 'token'), [
        pytest.param((MARKER_RELPATH,), UNIFIED_TOKEN_RELPATH, id='unified'),
        pytest.param((), LEGACY_TOKEN_RELPATH, id='legacy'),
    ])
    def test_a_directory_at_the_token_path_is_absent(self, tmp_path, relpaths, token):
        _lay_out(tmp_path, *relpaths)
        (tmp_path / token).mkdir(parents=True)
        assert agy_signin_present({'ORCH_ANTIGRAVITY_HOME': str(tmp_path)}) is False

    def test_no_home_at_all_is_absent(self):
        assert agy_signin_present({}) is False


class TestAgyRunHome:

    def test_the_home_holds_a_private_copy_of_the_signin(self, signin):
        with _run_home(signin) as home:
            copy = home.root / signin.token.relative_to(signin.home)
            assert copy.read_bytes() == TOKEN_BYTES
            assert _mode(copy) == 0o600
            assert copy != signin.token
        assert signin.token.read_bytes() == TOKEN_BYTES

    def test_a_unified_signin_yields_the_marker_and_the_unified_copy_only(self, tmp_path):
        _lay_out(tmp_path, MARKER_RELPATH, UNIFIED_TOKEN_RELPATH)
        with _run_home(AgySignin(home=tmp_path, unified=True)) as home:
            files = _files_under(home.root)
            assert (home.root / MARKER_RELPATH).read_bytes() == b''
            assert _mode(home.root / MARKER_RELPATH) == 0o600
            assert (home.root / UNIFIED_TOKEN_RELPATH).read_bytes() == TOKEN_BYTES
        assert {MARKER_RELPATH, UNIFIED_TOKEN_RELPATH} <= files
        assert LEGACY_TOKEN_RELPATH not in files

    def test_a_legacy_signin_yields_the_legacy_copy_and_no_marker(self, tmp_path):
        _lay_out(tmp_path, LEGACY_TOKEN_RELPATH)
        with _run_home(AgySignin(home=tmp_path, unified=False)) as home:
            files = _files_under(home.root)
            assert (home.root / LEGACY_TOKEN_RELPATH).read_bytes() == TOKEN_BYTES
        assert LEGACY_TOKEN_RELPATH in files
        assert not {MARKER_RELPATH, UNIFIED_TOKEN_RELPATH} & files

    def test_the_home_root_is_private_and_carries_tmp(self, unified_signin):
        with _run_home(unified_signin) as home:
            assert home.root.name.startswith('agy-home-')
            assert _mode(home.root) == 0o700
            assert (home.root / 'tmp').is_dir()
            assert home.operator_home == OPERATOR_HOME

    def test_a_stdio_server_is_carried_with_its_command_args_and_env(self, unified_signin):
        mcp = {'mcpServers': {'plan-tools': {
            'command': '/venv/bin/python', 'args': ['-m', 'plan_tools'], 'env': {'A': 'b'},
        }}}
        with _run_home(unified_signin, mcp_config=mcp) as home:
            document = json.loads((home.root / '.gemini/config/mcp_config.json').read_text())
        assert document == {'mcpServers': {'plan-tools': {
            'command': '/venv/bin/python', 'args': ['-m', 'plan_tools'], 'env': {'A': 'b'},
        }}}

    def test_a_stdio_server_without_env_or_args_gets_empty_ones(self, unified_signin):
        mcp = {'mcpServers': {'bare': {'command': 'serve'}}}
        with _run_home(unified_signin, mcp_config=mcp) as home:
            document = json.loads((home.root / '.gemini/config/mcp_config.json').read_text())
        assert document == {'mcpServers': {'bare': {'command': 'serve', 'args': [], 'env': {}}}}

    def test_an_http_server_is_carried_with_its_url_and_headers(self, unified_signin):
        mcp = {'mcpServers': {
            'remote': {'type': 'http', 'url': 'http://127.0.0.1:9/mcp', 'headers': {'X': 'y'}},
            'plain': {'url': 'http://127.0.0.1:8/mcp'},
        }}
        with _run_home(unified_signin, mcp_config=mcp) as home:
            document = json.loads((home.root / '.gemini/config/mcp_config.json').read_text())
        assert document == {'mcpServers': {
            'remote': {'url': 'http://127.0.0.1:9/mcp', 'headers': {'X': 'y'}},
            'plain': {'url': 'http://127.0.0.1:8/mcp'},
        }}

    def test_the_mcp_config_is_owner_only(self, unified_signin):
        with _run_home(unified_signin) as home:
            assert _mode(home.root / '.gemini/config/mcp_config.json') == 0o600

    def test_no_mcp_config_configures_no_servers(self, unified_signin):
        with agy_run_home(
            system_prompt='S', mcp_config=None, signin=unified_signin,
            operator_home=OPERATOR_HOME,
        ) as home:
            document = json.loads((home.root / '.gemini/config/mcp_config.json').read_text())
        assert document == {'mcpServers': {}}

    def test_a_server_with_neither_shape_is_refused_by_name(self, unified_signin):
        mcp = {'mcpServers': {'odd-one': {'transport': 'pigeon'}}}
        with pytest.raises(ValueError, match='odd-one'), _run_home(unified_signin, mcp_config=mcp):
            pass

    def test_the_system_prompt_is_the_home_gemini_md(self, unified_signin):
        with _run_home(unified_signin, system_prompt='ROLE PROMPT') as home:
            assert (home.root / '.gemini/GEMINI.md').read_text() == 'ROLE PROMPT'

    def test_the_home_value_is_frozen(self, unified_signin):
        with _run_home(unified_signin) as home:
            for field in dataclasses.fields(AgyRunHome):
                with pytest.raises(dataclasses.FrozenInstanceError):
                    setattr(home, field.name, Path('/elsewhere'))

    def test_the_home_is_removed_after_the_block(self, unified_signin):
        with _run_home(unified_signin) as home:
            root = home.root
        assert not root.exists()

    def test_the_home_is_removed_when_the_block_raises(self, unified_signin):
        with pytest.raises(RuntimeError, match='body failed'), _run_home(unified_signin) as home:
            root = home.root
            raise RuntimeError('body failed')
        assert not root.exists()

    def test_a_missing_signin_is_refused_naming_its_path(self, signin):
        signin.token.unlink()
        with pytest.raises(AgySigninMissing) as excinfo, _run_home(signin):
            pass
        assert str(signin.token) in str(excinfo.value)
        assert isinstance(excinfo.value, ValueError)

    def test_no_signin_path_at_all_is_refused(self):
        with pytest.raises(AgySigninMissing), _run_home(None):
            pass


class TestAgySpawnEnv:

    def test_home_and_tmp_point_into_the_run_home(self, unified_signin):
        with _run_home(unified_signin) as home:
            env = agy_spawn_env({'HOME': '/home/operator', 'PATH': '/usr/bin'}, home)
            assert env['HOME'] == str(home.root)
            assert env['USERPROFILE'] == str(home.root)
            assert env['TMPDIR'] == str(home.root / 'tmp')
        assert env['PATH'] == '/usr/bin'

    def test_every_gemini_google_and_agy_variable_is_dropped(self, unified_signin):
        base_env = {
            'HOME': '/home/operator',
            'GEMINI_API_KEY': 'gem-secret',
            'GEMINI_HOME': '/home/operator/.t3/agy',
            'GEMINI_MODEL': 'gemini-4-neon',
            'GOOGLE_API_KEY': 'goog-secret',
            'GOOGLE_CLOUD_PROJECT': 'proj',
            'GOOGLE_APPLICATION_CREDENTIALS': '/home/operator/sa.json',
            'AGY_ACP_FORCE_FILE_STORAGE': '1',
        }
        with _run_home(unified_signin) as home:
            env = agy_spawn_env(base_env, home)
        for name in base_env:
            if name != 'HOME':
                assert name not in env, name

    @pytest.mark.parametrize('parent', ['operator-address', 'runtime-dir-bus', 'neither'])
    def test_the_session_bus_is_unreachable(self, unified_signin, tmp_path, parent):
        """An absent address is reachable: agy 1.6.1 then dials /run/user/<uid>/bus (probe note (a2))."""
        base_env = {'HOME': '/home/operator'}
        if parent == 'operator-address':
            operator_bus = tmp_path / 'operator-bus'
            operator_bus.touch()
            base_env['DBUS_SESSION_BUS_ADDRESS'] = f'unix:path={operator_bus}'
        elif parent == 'runtime-dir-bus':
            runtime_dir = tmp_path / 'run'
            runtime_dir.mkdir()
            (runtime_dir / 'bus').touch()
            base_env['XDG_RUNTIME_DIR'] = str(runtime_dir)
        with _run_home(unified_signin) as home:
            env = agy_spawn_env(base_env, home)
        address = env['DBUS_SESSION_BUS_ADDRESS']
        assert address.startswith('unix:path=')
        assert not Path(address.removeprefix('unix:path=')).exists()
        assert address != base_env.get('DBUS_SESSION_BUS_ADDRESS')

    def test_the_session_bus_address_is_the_same_whatever_the_parent_had(self, unified_signin):
        with _run_home(unified_signin) as home:
            bare = agy_spawn_env({'HOME': '/home/operator'}, home)
            with_bus = agy_spawn_env({
                'HOME': '/home/operator',
                'DBUS_SESSION_BUS_ADDRESS': 'unix:path=/run/user/1000/bus',
                'XDG_RUNTIME_DIR': '/run/user/1000',
            }, home)
        assert bare['DBUS_SESSION_BUS_ADDRESS'] == with_bus['DBUS_SESSION_BUS_ADDRESS']

    def test_every_secret_named_variable_is_dropped(self, unified_signin):
        base_env = {
            'HOME': '/home/operator',
            'SOME_TOKEN': 'some-secret',
            'OPENAI_API_KEY': 'oa-secret',
            'CLAUDE_CODE_OAUTH_TOKEN': 'claude-secret',
        }
        with _run_home(unified_signin) as home:
            env = agy_spawn_env(base_env, home)
        for name in ('SOME_TOKEN', 'OPENAI_API_KEY', 'CLAUDE_CODE_OAUTH_TOKEN'):
            assert name not in env
        assert not {'some-secret', 'oa-secret', 'claude-secret'} & set(env.values())

    def test_the_operator_tool_homes_are_kept(self, unified_signin):
        with _run_home(unified_signin) as home:
            env = agy_spawn_env(
                {'HOME': '/home/operator', 'XDG_CONFIG_HOME': '/home/operator/.xdg'}, home,
            )
        assert env['XDG_CONFIG_HOME'] == '/home/operator/.xdg'
        assert env['XDG_CACHE_HOME'] == str(OPERATOR_HOME / '.cache')
        assert env['CARGO_HOME'] == str(OPERATOR_HOME / '.cargo')


class TestAgyArgvAndStdin:

    def test_the_argv_with_an_effort(self):
        assert agy_argv('gemini-4-neon', 'high', 1800) == [
            'agy', '--input-format', 'stream-json', '--output-format', 'stream-json',
            '--model', 'gemini-4-neon', '--dangerously-skip-permissions', '--no-server',
            '--print-timeout', '1800s', '--effort', 'high',
        ]

    @pytest.mark.parametrize('effort', [None, ''])
    def test_the_argv_without_an_effort(self, effort):
        assert agy_argv('gemini-4-neon', effort, 90.7) == [
            'agy', '--input-format', 'stream-json', '--output-format', 'stream-json',
            '--model', 'gemini-4-neon', '--dangerously-skip-permissions', '--no-server',
            '--print-timeout', '90s',
        ]

    @pytest.mark.parametrize('effort', ['none', 'low', 'medium', 'high', 'xhigh', 'max'])
    def test_every_agy_effort_passes_through(self, effort):
        assert agy_argv('m', effort, 60)[-2:] == ['--effort', effort]

    @pytest.mark.parametrize('effort', ['ultra', 'HIGH', 'minimal'])
    def test_an_unknown_effort_is_refused_by_name(self, effort):
        with pytest.raises(ValueError, match=effort):
            agy_argv('m', effort, 60)

    def test_the_stdin_is_one_user_event_line(self):
        prompt = 'line one\nline "two"\n'
        stdin = agy_stdin(prompt)
        assert stdin.endswith('\n')
        assert stdin.count('\n') == 1
        assert json.loads(stdin) == {
            'event': 'user', 'message': {'role': 'user', 'content': prompt},
        }


class TestRefuseWorkspaceMcp:

    def test_a_worktree_with_a_workspace_mcp_config_is_refused_naming_it(self, tmp_path):
        config = tmp_path / '.agents' / 'mcp_config.json'
        config.parent.mkdir()
        config.write_text('{"mcpServers": {}}')
        with pytest.raises(ValueError) as excinfo:
            refuse_workspace_mcp(tmp_path)
        assert str(config) in str(excinfo.value)

    def test_a_worktree_without_one_passes(self, tmp_path):
        (tmp_path / '.agents' / 'skills').mkdir(parents=True)
        assert refuse_workspace_mcp(tmp_path) is None


# --- stream parsing and the quota read (shapes: probe note (c) and (g)) ---------------------

CONVERSATION = 'conv-7f3a'
SERVED_MODEL = 'gemini-4-neon'
# Measured probe usage: a run whose second response hit the cache (probe note (c)).
RESULT_USAGE = {
    'input_tokens': 2331, 'output_tokens': 56, 'thinking_tokens': 54,
    'cache_read_tokens': 7059, 'total_tokens': 2387,
}
RESET = '2026-12-18T21:41:08Z'
RESET_AT = datetime(2026, 12, 18, 21, 41, 8, tzinfo=UTC)
WEEKLY_RESET = '2026-12-22T00:00:00Z'
WEEKLY_RESET_AT = datetime(2026, 12, 22, tzinfo=UTC)


def _cost_of(uncached_input: int, output: int, cached_input: int) -> float:
    return 0.001 * uncached_input + 0.01 * output + 0.0001 * cached_input


def _init_event(model: str = SERVED_MODEL) -> dict:
    return {'event': 'init', 'conversation_id': CONVERSATION, 'init': {
        'model': model, 'cwd': '/w', 'tools': ['call_mcp_tool', 'run_command'],
        'permission_mode': 'always-proceed',
    }}


def _step_event(index: int, *, state: str = 'DONE', step_type: str = 'agent_response',
                usage: dict | None = None) -> dict:
    payload: dict = {'step_index': index, 'state': state, 'step_type': step_type}
    if usage is not None:
        payload['usage'] = usage
    return {'event': 'step_update', 'conversation_id': CONVERSATION, 'step_update': payload}


def _result_event(*, status: str = 'SUCCESS', response: str = 'all done',
                  usage: dict | None = None, error: str | None = None,
                  finished_reason: str | None = None) -> dict:
    payload: dict = {
        'conversation_id': CONVERSATION, 'status': status, 'response': response,
        'duration_seconds': 12.5, 'num_turns': 2,
        'usage': RESULT_USAGE if usage is None else usage,
    }
    if error is not None:
        payload['error'] = error
    if finished_reason is not None:
        payload['finished_reason'] = finished_reason
    return {'event': 'result', 'result': payload}


STEP_ONE_USAGE = {'input_tokens': 2000, 'output_tokens': 30, 'thinking_tokens': 20,
                  'cache_read_tokens': 0, 'total_tokens': 2030}
STEP_TWO_USAGE = {'input_tokens': 331, 'output_tokens': 26, 'thinking_tokens': 24,
                  'cache_read_tokens': 7059, 'total_tokens': 357}


def _steps() -> list[dict]:
    """Two answered responses (each seen ACTIVE, then DONE), a tool step and the user input."""
    return [
        _step_event(0, step_type='user_input'),
        _step_event(1, state='ACTIVE'),
        _step_event(1, usage=STEP_ONE_USAGE),
        _step_event(2, step_type='tool', state='DONE'),
        _step_event(3, state='ACTIVE'),
        _step_event(3, usage=STEP_TWO_USAGE),
    ]


def _stream(*events: dict, noise: bool = True) -> str:
    lines = [json.dumps(event) for event in events]
    if noise:
        lines.insert(1, 'not json at all')
    return '\n'.join(lines) + '\n'


def _run(stdout: str, *, returncode: int = 0, stderr: str = '', timed_out: bool = False):
    return SubprocessResult(
        stdout=stdout, stderr=stderr, returncode=returncode, duration_ms=4321,
        timed_out=timed_out,
    )


def _quota(*, gemini_5h: float | None = 0.66, gemini_weekly: float | None = 0.66,
           third_party_5h: float | None = 1.0) -> AgyQuota:
    return _parsed_usage(_usage_document(
        gemini_5h=gemini_5h, gemini_weekly=gemini_weekly, third_party_5h=third_party_5h,
    ))


def _parsed_usage(document: dict) -> AgyQuota:
    quota = parse_agy_usage(json.dumps(document))
    assert quota is not None
    return quota


def _bucket(bucket_id: str, window: str, remaining: float | None, reset: str | None = RESET) -> dict:
    """One usage bucket; *reset* None leaves its reset_time out."""
    bucket: dict[str, object] = {'id': bucket_id, 'name': bucket_id, 'description': '', 'window': window}
    if reset is not None:
        bucket['reset_time'] = reset
    if remaining is not None:
        bucket['remaining_fraction'] = remaining
    return bucket


def _usage_document(*, gemini_5h: float | None = 0.66, gemini_weekly: float | None = 0.66,
                    third_party_5h: float | None = 1.0, gemini_5h_reset: str | None = RESET,
                    gemini_weekly_reset: str | None = RESET) -> dict:
    return {'command': {'data': {'groups': [
        {'name': 'Gemini Models',
         'description': 'Quota is consumed proportionally to the cost of the tokens.',
         'buckets': [_bucket('gemini-weekly', 'weekly', gemini_weekly, gemini_weekly_reset),
                     _bucket('gemini-5h', '5h', gemini_5h, gemini_5h_reset)]},
        {'name': 'Claude and GPT models', 'description': '',
         'buckets': [_bucket('3p-weekly', 'weekly', 1.0),
                     _bucket('3p-5h', '5h', third_party_5h)]},
    ]}}}


def _parse(run, *, quota=None):
    return agy_agent_result(read_agy_run(run), cost_of=_cost_of, quota=quota)


class TestReadAgyRun:

    def test_a_success_needs_no_quota_read(self):
        run = read_agy_run(_run(_stream(_init_event(), *_steps(), _result_event())))
        assert run.succeeded is True
        assert run.needs_quota_read is False

    def test_a_failure_needs_a_quota_read(self):
        stdout = _stream(_init_event(), _result_event(status='ERROR', response='', error='boom'))
        run = read_agy_run(_run(stdout, returncode=3))
        assert run.succeeded is False
        assert run.needs_quota_read is True

    def test_an_empty_failure_needs_a_quota_read(self):
        assert read_agy_run(_run('', returncode=3)).needs_quota_read is True

    @pytest.mark.parametrize('timeout', ['print_timeout', 'watchdog'])
    def test_a_timeout_needs_no_quota_read(self, timeout):
        if timeout == 'print_timeout':
            stdout = _stream(_init_event(), _result_event(status='ERROR', finished_reason='print_timeout'))
            process = _run(stdout, returncode=3)
        else:
            process = _run(_stream(_init_event(), *_steps(), noise=False), returncode=-9, timed_out=True)
        run = read_agy_run(process)
        assert run.timed_out is True
        assert run.needs_quota_read is False

    def test_the_run_value_is_frozen(self):
        run = read_agy_run(_run(_stream(_init_event(), _result_event())))
        pytest.raises(dataclasses.FrozenInstanceError, setattr, run, 'model', 'other')


class TestParseAgyStreamSuccess:

    def test_a_successful_run_reports_its_response_usage_and_cost(self):
        result = _parse(_run(_stream(_init_event(), *_steps(), _result_event())))
        assert result.success is True
        assert result.subtype is CliSubtype.SUCCESS
        assert result.output == 'all done'
        assert result.input_tokens == 2331
        assert result.cache_read_tokens == 7059
        assert result.output_tokens == 56
        assert result.cache_create_tokens == 0
        assert result.cost_usd == pytest.approx(_cost_of(2331, 56, 7059))
        assert result.cost_basis is ProcessCostBasis.USAGE_ESTIMATE
        assert result.session_id == CONVERSATION
        assert result.model_id == SERVED_MODEL
        assert result.duration_ms == 4321
        assert result.api_error_status is None
        assert result.timed_out is False

    def test_turns_count_the_answered_agent_responses(self):
        result = _parse(_run(_stream(_init_event(), *_steps(), _result_event())))
        assert result.turns == 2
        assert result.transcript_turns == 2

    def test_the_last_result_event_wins(self):
        stdout = _stream(
            _init_event(), _result_event(response='first'), _result_event(response='second'),
        )
        assert _parse(_run(stdout)).output == 'second'

    def test_a_success_ignores_an_exhausted_quota(self):
        result = _parse(_run(_stream(_init_event(), _result_event())), quota=_quota(gemini_5h=0))
        assert result.success is True
        assert result.api_error_status is None

    def test_a_flat_result_event_parses_the_same(self):
        nested = _result_event()
        flat = {'event': 'result', **nested['result']}
        result = _parse(_run(_stream(_init_event(), flat)))
        assert result.success is True
        assert result.output == 'all done'
        assert result.input_tokens == 2331


class TestParseAgyStreamFailure:

    def test_an_error_status_fails_naming_the_error_and_keeps_the_usage(self):
        stdout = _stream(_init_event(), _result_event(
            status='ERROR', response='', error='invalid model selection: conflicts with --effort=low',
            finished_reason='error',
        ))
        result = _parse(_run(stdout, returncode=1))
        assert result.success is False
        assert result.subtype is CliSubtype.ERROR
        assert 'invalid model selection' in result.output
        assert result.input_tokens == 2331
        assert result.output_tokens == 56
        assert result.cost_usd == pytest.approx(_cost_of(2331, 56, 7059))
        assert result.api_error_status is None

    def test_a_nonzero_exit_with_a_success_status_still_fails(self):
        result = _parse(_run(_stream(_init_event(), _result_event()), returncode=3))
        assert result.success is False

    def test_a_print_timeout_is_a_timed_out_failure_keeping_its_partial_usage(self):
        stdout = _stream(_init_event(), *_steps(), _result_event(
            status='ERROR', response='half an answer', finished_reason='print_timeout',
        ))
        result = _parse(_run(stdout, returncode=3))
        assert result.success is False
        assert result.timed_out is True
        assert result.input_tokens == 2331
        assert result.transcript_turns == 2
        assert is_timed_out_with_progress(result)

    def test_a_watchdog_kill_sums_the_answered_steps(self):
        stdout = _stream(_init_event(), *_steps(), noise=False)
        result = _parse(_run(stdout, returncode=-9, timed_out=True))
        assert result.success is False
        assert result.timed_out is True
        assert result.input_tokens == 2331
        assert result.output_tokens == 56
        assert result.cache_read_tokens == 7059
        assert result.cost_usd == pytest.approx(_cost_of(2331, 56, 7059))
        assert result.transcript_turns == 2
        assert result.session_id == CONVERSATION
        assert result.model_id == SERVED_MODEL
        assert is_timed_out_with_progress(result)

    def test_a_watchdog_kill_before_any_answer_is_a_wedge(self):
        stdout = _stream(_init_event(), _step_event(0, step_type='user_input'), noise=False)
        result = _parse(_run(stdout, returncode=-9, timed_out=True))
        assert result.transcript_turns == 0
        assert is_zero_output_timeout(result)

    def test_empty_stdout_is_an_empty_output_failure(self):
        result = _parse(_run('', returncode=0, stderr='agy: boom'))
        assert result.success is False
        assert result.subtype is CliSubtype.ERROR_EMPTY_OUTPUT
        assert result.stderr == 'agy: boom'

    def test_a_stream_without_a_result_and_no_timeout_fails(self):
        result = _parse(_run(_stream(_init_event(), *_steps()), returncode=1))
        assert result.success is False
        assert result.input_tokens == 2331


class TestParseAgyStreamQuota:

    def _failed_run(self, error: str = 'model request failed', stderr: str = ''):
        stdout = _stream(_init_event(), _result_event(
            status='ERROR', response='', error=error, finished_reason='error',
        ))
        return _run(stdout, returncode=3, stderr=stderr)

    def test_an_exhausted_gemini_bucket_is_a_resource_exhausted_429(self):
        result = _parse(self._failed_run(), quota=_quota(gemini_5h=0))
        assert result.api_error_status == 429
        assert result.output.startswith('RESOURCE_EXHAUSTED: the Antigravity plan refused')
        assert 'gemini-5h' in result.output
        assert RESET in result.output
        assert 'model request failed' in result.output
        assert result.provider_retry_at == RESET_AT
        outcome = classify_invocation(result, strict_confirm=True, backend='gemini')
        assert isinstance(outcome, CapHit)
        assert outcome.resets_at == RESET_AT

    def test_a_marker_only_refusal_names_no_reset(self):
        result = _parse(self._failed_run(error='request failed: RESOURCE_EXHAUSTED'), quota=None)
        assert result.api_error_status == 429
        assert result.provider_retry_at is None
        outcome = classify_invocation(result, strict_confirm=True, backend='gemini')
        assert isinstance(outcome, CapHit)
        assert outcome.resets_at is None

    def test_a_failure_with_headroom_names_no_reset(self):
        assert _parse(self._failed_run(), quota=_quota()).provider_retry_at is None

    def test_a_success_names_no_reset(self):
        result = _parse(
            _run(_stream(_init_event(), *_steps(), _result_event())), quota=_quota(gemini_5h=0),
        )
        assert result.success is True
        assert result.provider_retry_at is None

    def test_an_exhausted_third_party_bucket_is_not_a_gemini_refusal(self):
        result = _parse(self._failed_run(), quota=_quota(third_party_5h=0))
        assert result.api_error_status is None

    @pytest.mark.parametrize('marker', [
        '5-hour usage limit reached',
        'You have exhausted your quota on this model.',
        'NON_RETRYABLE_QUOTA_EXCEEDED',
        'RESOURCE_EXHAUSTED',
    ])
    def test_a_quota_text_without_a_usage_read_is_a_429(self, marker):
        result = _parse(self._failed_run(error=f'request failed: {marker}'), quota=None)
        assert result.api_error_status == 429
        assert result.output.startswith('RESOURCE_EXHAUSTED: the Antigravity plan refused')
        assert isinstance(classify_invocation(result, strict_confirm=True, backend='gemini'), CapHit)

    def test_a_quota_text_on_stderr_is_a_429(self):
        result = _parse(self._failed_run(stderr='AGY_ERROR: 5-hour usage limit reached'))
        assert result.api_error_status == 429

    def test_a_usable_read_with_headroom_outranks_a_quota_text_on_stderr(self):
        result = _parse(
            self._failed_run(stderr='AGY_ERROR: RESOURCE_EXHAUSTED'), quota=_quota(),
        )
        assert result.api_error_status is None
        assert not result.output.startswith('RESOURCE_EXHAUSTED')

    def test_a_usable_read_with_headroom_outranks_a_quota_text_in_the_error(self):
        result = _parse(
            self._failed_run(error='request failed: 5-hour usage limit reached'), quota=_quota(),
        )
        assert result.api_error_status is None

    @pytest.mark.parametrize('quota', [None, 'headroom'])
    def test_a_marker_quoted_in_the_response_is_never_a_refusal(self, quota):
        stdout = _stream(_init_event(), _result_event(
            status='ERROR', response='the code raises RESOURCE_EXHAUSTED when the 5-hour usage limit reached',
            error='model request failed', finished_reason='error',
        ))
        result = _parse(_run(stdout, returncode=3), quota=_quota() if quota else None)
        assert result.api_error_status is None
        assert 'RESOURCE_EXHAUSTED' not in result.output

    def test_a_failure_with_no_quota_sign_keeps_no_status(self):
        result = _parse(self._failed_run(), quota=_quota())
        assert result.api_error_status is None
        assert not isinstance(
            classify_invocation(result, strict_confirm=True, backend='gemini'), CapHit,
        )

    def test_an_exhausted_quota_marks_an_empty_output_failure_too(self):
        result = _parse(_run('', returncode=3), quota=_quota(gemini_weekly=0))
        assert result.subtype is CliSubtype.ERROR_EMPTY_OUTPUT
        assert result.api_error_status == 429
        assert 'gemini-weekly' in result.output


class TestParseAgyUsage:

    def test_the_measured_document_lists_every_bucket(self):
        quota = _parsed_usage(_usage_document())
        assert {(bucket.group, bucket.id, bucket.window) for bucket in quota.buckets} == {
            ('Gemini Models', 'gemini-weekly', 'weekly'),
            ('Gemini Models', 'gemini-5h', '5h'),
            ('Claude and GPT models', '3p-weekly', 'weekly'),
            ('Claude and GPT models', '3p-5h', '5h'),
        }
        assert quota.exhausted_buckets() == ()

    def test_the_exhausted_buckets_are_the_gemini_ones_at_zero(self):
        quota = _parsed_usage(_usage_document(gemini_5h=0.0, third_party_5h=0.0))
        assert [(bucket.id, bucket.remaining_fraction, bucket.reset_time)
                for bucket in quota.exhausted_buckets()] == [('gemini-5h', 0.0, RESET)]

    def test_an_exhausted_bucket_s_reset_is_its_resets_at(self):
        quota = _parsed_usage(_usage_document(gemini_5h=0.0))
        assert quota.exhausted_buckets()[0].resets_at == RESET_AT

    @pytest.mark.parametrize('reset_time', ['2026-12-18T21:41:08', 'soon', None])
    def test_a_naive_unparseable_or_absent_reset_is_unknown(self, reset_time):
        bucket = AgyBucket(
            group='Gemini Models', id='gemini-5h', window='5h', remaining_fraction=0.0,
            reset_time=reset_time,
        )
        assert bucket.resets_at is None

    def test_an_absent_reset_in_the_document_is_unknown(self):
        quota = _parsed_usage(_usage_document(gemini_5h=0.0, gemini_5h_reset=None))
        assert quota.exhausted_buckets()[0].resets_at is None

    def test_every_exhausted_bucket_resets_by_the_latest_reset(self):
        quota = _parsed_usage(_usage_document(
            gemini_5h=0.0, gemini_weekly=0.0, gemini_weekly_reset=WEEKLY_RESET,
        ))
        assert quota.exhausted_until() == WEEKLY_RESET_AT

    def test_only_the_exhausted_buckets_count(self):
        quota = _parsed_usage(_usage_document(gemini_5h=0.0, gemini_weekly_reset=WEEKLY_RESET))
        assert quota.exhausted_until() == RESET_AT

    @pytest.mark.parametrize('unknown', [None, 'soon'])
    def test_an_unknown_reset_beside_a_known_one_yields_the_known_one(self, unknown):
        quota = _parsed_usage(_usage_document(
            gemini_5h=0.0, gemini_weekly=0.0, gemini_weekly_reset=unknown,
        ))
        assert quota.exhausted_until() == RESET_AT

    def test_no_exhausted_bucket_names_no_reset(self):
        assert _parsed_usage(_usage_document()).exhausted_until() is None

    def test_no_known_reset_names_none(self):
        quota = _parsed_usage(_usage_document(gemini_5h=0.0, gemini_5h_reset='soon'))
        assert quota.exhausted_until() is None

    def test_an_exhausted_third_party_bucket_is_ignored(self):
        quota = _parsed_usage(_usage_document(third_party_5h=0.0))
        assert quota.exhausted_until() is None

    def test_a_bucket_without_a_remaining_fraction_is_not_exhausted(self):
        quota = _parsed_usage(_usage_document(gemini_5h=None))
        assert quota.exhausted_buckets() == ()

    def test_a_document_without_the_command_wrapper_parses(self):
        quota = _parsed_usage(_usage_document(gemini_weekly=0)['command']['data'])
        assert [bucket.id for bucket in quota.exhausted_buckets()] == ['gemini-weekly']

    def test_the_quota_value_is_frozen(self):
        quota = _parsed_usage(_usage_document())
        for value in (quota, quota.buckets[0]):
            for field in dataclasses.fields(value):
                with pytest.raises(dataclasses.FrozenInstanceError):
                    setattr(value, field.name, None)

    @pytest.mark.parametrize('stdout', ['', 'not json', '[1, 2]', '{"command": {}}'])
    def test_an_unusable_document_is_none(self, stdout):
        assert parse_agy_usage(stdout) is None

    def test_the_usage_argv(self):
        assert agy_usage_argv() == ['agy', 'usage', '--output-format', 'json']
