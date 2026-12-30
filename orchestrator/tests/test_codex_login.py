"""Which credentials a codex child may use, and whether codex's ChatGPT login is present.

The login is read from codex's own file store, $CODEX_HOME/auth.json or else
$HOME/.codex/auth.json. Every case points the passed mapping at a tmp dir, so
the real ~/.codex is never read.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from pathlib import Path

import pytest
from _codex_login_fixture import (
    FAKE_REFRESH_TOKEN,
    write_api_key_login,
    write_auth_document,
    write_chatgpt_login,
)

from orchestrator.agents.codex_login import (
    CODEX_CREDENTIAL_VARS,
    CodexAuth,
    chatgpt_login_present,
    codex_child_credentials,
)

API_KEY_VALUE = 'sk-fake-' + 'k' * 40


def test_any_lets_the_child_keep_every_codex_credential_variable():
    assert {'OPENAI_API_KEY', 'CODEX_API_KEY', 'CODEX_ACCESS_TOKEN'} == CODEX_CREDENTIAL_VARS
    assert codex_child_credentials(CodexAuth.ANY) == CODEX_CREDENTIAL_VARS


def test_chatgpt_login_lets_the_child_keep_no_credential_variable():
    assert codex_child_credentials(CodexAuth.CHATGPT_LOGIN) == frozenset()


def _no_file(home: Path) -> None:
    home.mkdir()


def _api_key(home: Path) -> None:
    write_api_key_login(home, API_KEY_VALUE)


def _malformed(home: Path) -> None:
    home.mkdir()
    (home / 'auth.json').write_text('{"auth_mode": "chatgpt", ')


def _array(home: Path) -> None:
    write_auth_document(home, ['chatgpt', FAKE_REFRESH_TOKEN])


def _tokens_missing(home: Path) -> None:
    write_auth_document(home, {'auth_mode': 'chatgpt', 'OPENAI_API_KEY': None})


def _tokens_not_an_object(home: Path) -> None:
    write_auth_document(home, {'auth_mode': 'chatgpt', 'tokens': FAKE_REFRESH_TOKEN})


def _refresh_token_blank(home: Path) -> None:
    write_chatgpt_login(home, refresh_token='   ')


def _refresh_token_not_a_string(home: Path) -> None:
    write_chatgpt_login(home, refresh_token=12345)


def _auth_json_is_a_directory(home: Path) -> None:
    (home / 'auth.json').mkdir(parents=True)


def _not_utf8(home: Path) -> None:
    home.mkdir()
    (home / 'auth.json').write_bytes(b'\xff\xfe\x00not json')


_ABSENT_WRITERS = [
    pytest.param(_no_file, id='no-auth-json'),
    pytest.param(_api_key, id='api-key-mode'),
    pytest.param(_malformed, id='malformed-json'),
    pytest.param(_array, id='json-array'),
    pytest.param(_tokens_missing, id='tokens-missing'),
    pytest.param(_tokens_not_an_object, id='tokens-not-an-object'),
    pytest.param(_refresh_token_blank, id='refresh-token-blank'),
    pytest.param(_refresh_token_not_a_string, id='refresh-token-not-a-string'),
    pytest.param(_auth_json_is_a_directory, id='auth-json-is-a-directory'),
    pytest.param(_not_utf8, id='not-utf8'),
]


def test_a_chatgpt_login_in_codex_home_is_present(tmp_path):
    write_chatgpt_login(tmp_path / 'codex-home')

    present = chatgpt_login_present({'CODEX_HOME': str(tmp_path / 'codex-home'), 'HOME': str(tmp_path / 'h')})

    assert present is True


@pytest.mark.parametrize('write', _ABSENT_WRITERS)
def test_anything_but_a_chatgpt_login_is_absent(tmp_path, write: Callable[[Path], None]):
    write(tmp_path / 'codex-home')

    present = chatgpt_login_present({'CODEX_HOME': str(tmp_path / 'codex-home'), 'HOME': str(tmp_path / 'h')})

    assert present is False


def test_without_codex_home_the_login_is_read_from_home_dot_codex(tmp_path):
    write_chatgpt_login(tmp_path / 'h' / '.codex')

    assert chatgpt_login_present({'HOME': str(tmp_path / 'h')}) is True
    assert chatgpt_login_present({'HOME': str(tmp_path / 'elsewhere')}) is False


def test_an_empty_codex_home_is_treated_as_unset(tmp_path):
    write_chatgpt_login(tmp_path / 'h' / '.codex')

    assert chatgpt_login_present({'CODEX_HOME': '', 'HOME': str(tmp_path / 'h')}) is True


def test_codex_home_wins_over_home(tmp_path):
    write_chatgpt_login(tmp_path / 'h' / '.codex')
    (tmp_path / 'empty-codex-home').mkdir()

    environ = {'CODEX_HOME': str(tmp_path / 'empty-codex-home'), 'HOME': str(tmp_path / 'h')}

    assert chatgpt_login_present(environ) is False


@pytest.mark.parametrize(
    'write',
    [pytest.param(write_chatgpt_login, id='chatgpt-login'), *_ABSENT_WRITERS],
)
def test_the_probe_never_logs_a_credential_value(tmp_path, caplog, write: Callable[[Path], object]):
    write(tmp_path / 'codex-home')

    with caplog.at_level(logging.DEBUG):
        present = chatgpt_login_present({'CODEX_HOME': str(tmp_path / 'codex-home')})

    assert type(present) is bool
    assert FAKE_REFRESH_TOKEN not in caplog.text
    assert API_KEY_VALUE not in caplog.text
