"""``shared.cli_proxy.proxy_endpoint`` reads the proxy's client file the way ``claude-proxy`` sources it.

``shared.cli_proxy.proxy_client_keys`` lists every client key the proxy's own files hold, naming none in an error.
``shared.claude_endpoint.ClaudeEndpoint`` refuses an endpoint that would silently fall back to a login.
"""

from __future__ import annotations

import traceback
from pathlib import Path

import pytest

from shared.claude_endpoint import ClaudeEndpoint
from shared.cli_proxy import (
    ProxyClientFileInvalid,
    ProxyServerConfigInvalid,
    proxy_client_keys,
    proxy_endpoint,
)

KEY = 'cpa-' + 'k' * 44
LAPTOP_KEY = 'cpa-' + 'Lp' * 22
PLAN_KEY = 'cpa-' + 'Pn' * 22


def _client_file(tmp_path: Path, text: str) -> Path:
    path = tmp_path / 'client.env'
    path.write_text(text, encoding='utf-8')
    return path


def _own_key_file(tmp_path: Path) -> Path:
    return _client_file(
        tmp_path, f'export ANTHROPIC_BASE_URL=http://127.0.0.1:8317\nexport ANTHROPIC_AUTH_TOKEN={KEY}\n',
    )


def _server_config(tmp_path: Path, text: str) -> Path:
    path = tmp_path / 'config.yaml'
    path.write_text(text, encoding='utf-8')
    return path


def _listing(*keys: str) -> str:
    items = ''.join(f'    - "{key}"\n' for key in keys)
    return f'server:\n  port: 8317\naccess:\n  api-keys:\n{items}'


def test_the_wrappers_export_lines_name_the_endpoint(tmp_path):
    path = _own_key_file(tmp_path)

    assert proxy_endpoint(path) == ClaudeEndpoint(base_url='http://127.0.0.1:8317', auth_token=KEY)


def test_no_client_file_is_no_proxy(tmp_path):
    assert proxy_endpoint(tmp_path / 'absent.env') is None


@pytest.mark.parametrize(
    ('text', 'missing'),
    [
        pytest.param(f'export ANTHROPIC_AUTH_TOKEN={KEY}\n', 'ANTHROPIC_BASE_URL', id='no-base-url'),
        pytest.param('export ANTHROPIC_BASE_URL=http://127.0.0.1:8317\n', 'ANTHROPIC_AUTH_TOKEN', id='no-key'),
        pytest.param('export ANTHROPIC_BASE_URL=\nexport ANTHROPIC_AUTH_TOKEN=\n', 'ANTHROPIC_BASE_URL', id='empty'),
    ],
)
def test_a_client_file_without_both_variables_is_refused_by_name(tmp_path, text, missing):
    with pytest.raises(ProxyClientFileInvalid, match=missing):
        proxy_endpoint(_client_file(tmp_path, text))


def test_the_key_stays_out_of_the_repr():
    endpoint = ClaudeEndpoint(base_url='http://127.0.0.1:8317', auth_token=KEY)

    assert KEY not in repr(endpoint)
    assert endpoint.env() == {'ANTHROPIC_BASE_URL': 'http://127.0.0.1:8317', 'ANTHROPIC_AUTH_TOKEN': KEY}


@pytest.mark.parametrize(
    ('base_url', 'auth_token'),
    [
        pytest.param('', KEY, id='empty-url'),
        pytest.param('127.0.0.1:8317', KEY, id='no-scheme'),
        pytest.param('http://127.0.0.1:8317', '', id='empty-key'),
    ],
)
def test_an_endpoint_that_would_fall_back_to_a_login_is_refused(base_url, auth_token):
    with pytest.raises(ValueError, match='endpoint'):
        ClaudeEndpoint(base_url=base_url, auth_token=auth_token)


def test_the_hosts_own_key_and_every_other_accepted_key_are_listed_once(tmp_path):
    _own_key_file(tmp_path)
    _server_config(tmp_path, _listing(KEY, PLAN_KEY, LAPTOP_KEY))

    assert proxy_client_keys(tmp_path) == {
        'CLI_PROXY_CLIENT_KEY': KEY,
        'CLI_PROXY_ACCESS_KEY_2': PLAN_KEY,
        'CLI_PROXY_ACCESS_KEY_3': LAPTOP_KEY,
    }


def test_a_host_with_only_the_client_file_has_its_own_key(tmp_path):
    _own_key_file(tmp_path)

    assert proxy_client_keys(tmp_path) == {'CLI_PROXY_CLIENT_KEY': KEY}


def test_a_host_with_only_the_server_config_has_every_accepted_key(tmp_path):
    _server_config(tmp_path, _listing(KEY, PLAN_KEY))

    assert proxy_client_keys(tmp_path) == {'CLI_PROXY_ACCESS_KEY_1': KEY, 'CLI_PROXY_ACCESS_KEY_2': PLAN_KEY}


@pytest.mark.parametrize('name', ['.', 'absent'])
def test_a_host_without_the_proxys_files_has_no_client_keys(tmp_path, name):
    assert proxy_client_keys(tmp_path / name) == {}


@pytest.mark.parametrize(
    'text',
    [
        pytest.param('server:\n  port: 8317\n', id='no-access'),
        pytest.param('access: open\n', id='scalar-access'),
        pytest.param('access:\n  mode: strict\n', id='no-api-keys'),
        pytest.param('access:\n  api-keys: []\n', id='empty-list'),
        pytest.param(f'access:\n  api-keys: "{PLAN_KEY}"\n', id='string-api-keys'),
        pytest.param(_listing(PLAN_KEY) + '    - 12\n', id='non-string-item'),
        pytest.param(_listing(PLAN_KEY, ''), id='empty-item'),
    ],
)
def test_a_server_config_that_lists_no_usable_keys_is_refused_without_naming_one(tmp_path, text):
    path = _server_config(tmp_path, text)

    with pytest.raises(ProxyServerConfigInvalid) as caught:
        proxy_client_keys(tmp_path)

    assert str(path) in str(caught.value)
    assert 'access.api-keys' in str(caught.value)
    assert PLAN_KEY not in str(caught.value)


def test_a_server_config_that_does_not_parse_is_refused_without_quoting_the_line(tmp_path):
    path = _server_config(tmp_path, f'access: {{api-keys: ["{LAPTOP_KEY}"\n')

    with pytest.raises(ProxyServerConfigInvalid) as caught:
        proxy_client_keys(tmp_path)

    assert str(path) in str(caught.value)
    assert LAPTOP_KEY not in ''.join(traceback.format_exception(caught.value))


@pytest.mark.parametrize(
    ('name', 'refusal'),
    [('client.env', ProxyClientFileInvalid), ('config.yaml', ProxyServerConfigInvalid)],
)
def test_a_proxy_file_that_is_not_text_is_refused_by_path(tmp_path, name, refusal):
    path = tmp_path / name
    path.write_bytes(b'\xff\xfe\x00')

    with pytest.raises(refusal) as caught:
        proxy_client_keys(tmp_path)

    assert str(path) in str(caught.value)


def test_a_client_file_without_a_key_is_refused_by_variable_name(tmp_path):
    _client_file(tmp_path, 'export ANTHROPIC_BASE_URL=http://127.0.0.1:8317\n')

    with pytest.raises(ProxyClientFileInvalid, match='ANTHROPIC_AUTH_TOKEN'):
        proxy_client_keys(tmp_path)
