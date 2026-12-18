"""Tests for orchestrator.agents.agy_backend, the Antigravity CLI (agy) harness arm's translation layer.

Fixtures follow the shapes measured in plans/antigravity-harness-probe-2026-12.md.
"""

from __future__ import annotations

import dataclasses
import json
import stat
from pathlib import Path

import pytest
from _plan_tools_mcp_fixture import plan_tools_mcp

from orchestrator.agents.agy_backend import (
    AgyRunHome,
    AgySigninMissing,
    agy_argv,
    agy_run_home,
    agy_signin_token_path,
    agy_spawn_env,
    agy_stdin,
    refuse_workspace_mcp,
)

TOKEN_RELPATH = Path('.gemini/antigravity-cli/antigravity-oauth-token')
TOKEN_BYTES = b'{"token": {"access_token": "ya29.secret", "refresh_token": "1//refresh"}}'
OPERATOR_HOME = Path('/home/operator')


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


@pytest.fixture
def signin_token(tmp_path: Path) -> Path:
    token = tmp_path / 'provisioned' / TOKEN_RELPATH
    token.parent.mkdir(parents=True)
    token.write_bytes(TOKEN_BYTES)
    token.chmod(0o600)
    return token


def _run_home(signin_token: Path | None, *, system_prompt: str = 'SYS PROMPT', mcp_config=None):
    return agy_run_home(
        system_prompt=system_prompt,
        mcp_config=plan_tools_mcp() if mcp_config is None else mcp_config,
        signin_token=signin_token,
        operator_home=OPERATOR_HOME,
    )


class TestAgySigninTokenPath:

    def test_the_override_home_holds_the_token(self):
        env = {'ORCH_ANTIGRAVITY_HOME': '/srv/agy', 'HOME': '/home/operator'}
        assert agy_signin_token_path(env) == Path('/srv/agy') / TOKEN_RELPATH

    def test_without_the_override_the_operator_config_dir_holds_it(self):
        env = {'XDG_CONFIG_HOME': '/home/operator/.xdg', 'HOME': '/home/operator'}
        assert agy_signin_token_path(env) == (
            Path('/home/operator/.xdg/orchestrator/antigravity') / TOKEN_RELPATH
        )

    def test_the_operator_config_dir_falls_back_to_home(self):
        assert agy_signin_token_path({'HOME': '/home/operator'}) == (
            Path('/home/operator/.config/orchestrator/antigravity') / TOKEN_RELPATH
        )

    @pytest.mark.parametrize('override', ['', '   '])
    def test_a_blank_override_is_unset(self, override):
        env = {'ORCH_ANTIGRAVITY_HOME': override, 'HOME': '/home/operator'}
        assert agy_signin_token_path(env) == (
            Path('/home/operator/.config/orchestrator/antigravity') / TOKEN_RELPATH
        )

    def test_none_when_nothing_names_a_home(self):
        assert agy_signin_token_path({}) is None


class TestAgyRunHome:

    def test_the_home_holds_a_private_copy_of_the_signin(self, signin_token):
        with _run_home(signin_token) as home:
            copy = home.root / TOKEN_RELPATH
            assert copy.read_bytes() == TOKEN_BYTES
            assert _mode(copy) == 0o600
            assert copy != signin_token
        assert signin_token.read_bytes() == TOKEN_BYTES

    def test_the_home_root_is_private_and_carries_tmp(self, signin_token):
        with _run_home(signin_token) as home:
            assert home.root.name.startswith('agy-home-')
            assert _mode(home.root) == 0o700
            assert (home.root / 'tmp').is_dir()
            assert home.operator_home == OPERATOR_HOME

    def test_a_stdio_server_is_carried_with_its_command_args_and_env(self, signin_token):
        mcp = {'mcpServers': {'plan-tools': {
            'command': '/venv/bin/python', 'args': ['-m', 'plan_tools'], 'env': {'A': 'b'},
        }}}
        with _run_home(signin_token, mcp_config=mcp) as home:
            document = json.loads((home.root / '.gemini/config/mcp_config.json').read_text())
        assert document == {'mcpServers': {'plan-tools': {
            'command': '/venv/bin/python', 'args': ['-m', 'plan_tools'], 'env': {'A': 'b'},
        }}}

    def test_a_stdio_server_without_env_or_args_gets_empty_ones(self, signin_token):
        mcp = {'mcpServers': {'bare': {'command': 'serve'}}}
        with _run_home(signin_token, mcp_config=mcp) as home:
            document = json.loads((home.root / '.gemini/config/mcp_config.json').read_text())
        assert document == {'mcpServers': {'bare': {'command': 'serve', 'args': [], 'env': {}}}}

    def test_an_http_server_is_carried_with_its_url_and_headers(self, signin_token):
        mcp = {'mcpServers': {
            'remote': {'type': 'http', 'url': 'http://127.0.0.1:9/mcp', 'headers': {'X': 'y'}},
            'plain': {'url': 'http://127.0.0.1:8/mcp'},
        }}
        with _run_home(signin_token, mcp_config=mcp) as home:
            document = json.loads((home.root / '.gemini/config/mcp_config.json').read_text())
        assert document == {'mcpServers': {
            'remote': {'url': 'http://127.0.0.1:9/mcp', 'headers': {'X': 'y'}},
            'plain': {'url': 'http://127.0.0.1:8/mcp'},
        }}

    def test_the_mcp_config_is_owner_only(self, signin_token):
        with _run_home(signin_token) as home:
            assert _mode(home.root / '.gemini/config/mcp_config.json') == 0o600

    def test_no_mcp_config_configures_no_servers(self, signin_token):
        with agy_run_home(
            system_prompt='S', mcp_config=None, signin_token=signin_token,
            operator_home=OPERATOR_HOME,
        ) as home:
            document = json.loads((home.root / '.gemini/config/mcp_config.json').read_text())
        assert document == {'mcpServers': {}}

    def test_a_server_with_neither_shape_is_refused_by_name(self, signin_token):
        mcp = {'mcpServers': {'odd-one': {'transport': 'pigeon'}}}
        with pytest.raises(ValueError, match='odd-one'), _run_home(signin_token, mcp_config=mcp):
            pass

    def test_the_system_prompt_is_the_home_gemini_md(self, signin_token):
        with _run_home(signin_token, system_prompt='ROLE PROMPT') as home:
            assert (home.root / '.gemini/GEMINI.md').read_text() == 'ROLE PROMPT'

    def test_the_home_value_is_frozen(self, signin_token):
        with _run_home(signin_token) as home:
            for field in dataclasses.fields(AgyRunHome):
                with pytest.raises(dataclasses.FrozenInstanceError):
                    setattr(home, field.name, Path('/elsewhere'))

    def test_the_home_is_removed_after_the_block(self, signin_token):
        with _run_home(signin_token) as home:
            root = home.root
        assert not root.exists()

    def test_the_home_is_removed_when_the_block_raises(self, signin_token):
        with pytest.raises(RuntimeError, match='body failed'), _run_home(signin_token) as home:
            root = home.root
            raise RuntimeError('body failed')
        assert not root.exists()

    def test_a_missing_signin_is_refused_naming_its_path(self, tmp_path):
        absent = tmp_path / 'nowhere' / TOKEN_RELPATH
        with pytest.raises(AgySigninMissing) as excinfo, _run_home(absent):
            pass
        assert str(absent) in str(excinfo.value)
        assert isinstance(excinfo.value, ValueError)

    def test_no_signin_path_at_all_is_refused(self):
        with pytest.raises(AgySigninMissing), _run_home(None):
            pass


class TestAgySpawnEnv:

    def test_home_and_tmp_point_into_the_run_home(self, signin_token):
        with _run_home(signin_token) as home:
            env = agy_spawn_env({'HOME': '/home/operator', 'PATH': '/usr/bin'}, home)
            assert env['HOME'] == str(home.root)
            assert env['USERPROFILE'] == str(home.root)
            assert env['TMPDIR'] == str(home.root / 'tmp')
        assert env['PATH'] == '/usr/bin'

    def test_dbus_and_every_google_variable_are_dropped(self, signin_token):
        base_env = {
            'HOME': '/home/operator',
            'DBUS_SESSION_BUS_ADDRESS': 'unix:path=/run/user/1000/bus',
            'GEMINI_API_KEY': 'gem-secret',
            'GEMINI_HOME': '/home/operator/.t3/agy',
            'GEMINI_MODEL': 'gemini-4-neon',
            'GOOGLE_API_KEY': 'goog-secret',
            'GOOGLE_CLOUD_PROJECT': 'proj',
            'GOOGLE_APPLICATION_CREDENTIALS': '/home/operator/sa.json',
            'AGY_ACP_FORCE_FILE_STORAGE': '1',
        }
        with _run_home(signin_token) as home:
            env = agy_spawn_env(base_env, home)
        for name in base_env:
            if name != 'HOME':
                assert name not in env, name

    def test_every_secret_named_variable_is_dropped(self, signin_token):
        base_env = {
            'HOME': '/home/operator',
            'SOME_TOKEN': 'some-secret',
            'OPENAI_API_KEY': 'oa-secret',
            'CLAUDE_CODE_OAUTH_TOKEN': 'claude-secret',
        }
        with _run_home(signin_token) as home:
            env = agy_spawn_env(base_env, home)
        for name in ('SOME_TOKEN', 'OPENAI_API_KEY', 'CLAUDE_CODE_OAUTH_TOKEN'):
            assert name not in env
        assert not {'some-secret', 'oa-secret', 'claude-secret'} & set(env.values())

    def test_the_operator_tool_homes_are_kept(self, signin_token):
        with _run_home(signin_token) as home:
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
