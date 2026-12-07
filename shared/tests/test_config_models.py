"""shared.config_models.UsageCapConfig: where its accounts_file is read from.

A relative accounts_file names a file in the dark-factory checkout this package
was imported from, never one under the process CWD.
"""

from __future__ import annotations

import logging
from pathlib import Path

import pytest
import yaml

from shared.config_models import UsageCapConfig
from shared.project_layout import USAGE_ACCOUNTS_RELPATH, source_checkout, usage_accounts_file

_NOT_FOUND = 'accounts_file not found'


def _write_roster(path: Path, account: str, token_env: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump({'accounts': [{'name': account, 'oauth_token_env': token_env}]}))
    return path


@pytest.fixture
def elsewhere(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv('HOME', str(tmp_path))
    return tmp_path


def _not_found_messages(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [record.getMessage() for record in caplog.records if _NOT_FOUND in record.getMessage()]


def test_relative_path_resolves_against_the_checkout_not_the_cwd(
    elsewhere: Path, caplog: pytest.LogCaptureFixture
) -> None:
    _write_roster(elsewhere / USAGE_ACCOUNTS_RELPATH, 'decoy-account', 'CLAUDE_OAUTH_TOKEN_DECOY')

    with caplog.at_level(logging.WARNING):
        cfg = UsageCapConfig(accounts_file=USAGE_ACCOUNTS_RELPATH)

    assert cfg.accounts_file == str(usage_accounts_file(source_checkout()))
    assert cfg.accounts
    assert 'decoy-account' not in [account.name for account in cfg.accounts]
    assert _not_found_messages(caplog) == []


def test_relative_path_that_misses_names_the_anchored_path(
    elsewhere: Path, caplog: pytest.LogCaptureFixture
) -> None:
    anchored = str(source_checkout() / 'config' / 'no-such-roster.yaml')

    with caplog.at_level(logging.WARNING):
        cfg = UsageCapConfig(accounts_file='config/no-such-roster.yaml')

    assert cfg.accounts == []
    assert cfg.accounts_file == anchored
    messages = _not_found_messages(caplog)
    assert messages
    assert all(anchored in message for message in messages)


def test_absolute_path_is_read_as_given(elsewhere: Path) -> None:
    roster = _write_roster(elsewhere / 'rosters' / 'abs.yaml', 'abs-account', 'CLAUDE_OAUTH_TOKEN_ABS')

    cfg = UsageCapConfig(accounts_file=str(roster))

    assert [account.name for account in cfg.accounts] == ['abs-account']
    assert cfg.accounts_file == str(roster)
