"""The fused-memory accounts-file defaults: the curator's and reconciliation's usage_cap.

The curator ``usage_cap`` comes from schema.py's default factory; the
reconciliation one from the tracked fused-memory/config/config.yaml, which the
autouse ``_isolate_fm_config`` pins via CONFIG_PATH. Both read the roster from
the dark-factory checkout the code runs from, whatever the CWD and HOME, and
both honour USAGE_ACCOUNTS_FILE.
"""

from __future__ import annotations

import logging
from pathlib import Path

import pytest
import yaml
from shared.project_layout import USAGE_ACCOUNTS_FILE_ENV, source_checkout, usage_accounts_file

from fused_memory.config.schema import FusedMemoryConfig

_NOT_FOUND = 'accounts_file not found'


@pytest.fixture
def elsewhere(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.delenv(USAGE_ACCOUNTS_FILE_ENV, raising=False)
    monkeypatch.delenv('DARK_FACTORY_ROOT', raising=False)
    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.chdir(tmp_path)
    return tmp_path


def _usage_caps(config: FusedMemoryConfig):
    assert config.usage_cap is not None
    return {'curator': config.usage_cap, 'reconciliation': config.reconciliation.usage_cap}


def test_both_defaults_read_the_checkout_roster(elsewhere: Path, caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING):
        config = FusedMemoryConfig()

    roster = str(usage_accounts_file(source_checkout()))
    for which, usage_cap in _usage_caps(config).items():
        assert usage_cap.accounts_file == roster, which
        assert usage_cap.accounts, which
    assert [r.getMessage() for r in caplog.records if _NOT_FOUND in r.getMessage()] == []


def test_both_defaults_honour_usage_accounts_file(elsewhere: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    roster = elsewhere / 'override-roster.yaml'
    roster.write_text(
        yaml.safe_dump({'accounts': [{'name': 'override-account', 'oauth_token_env': 'CLAUDE_OAUTH_TOKEN_OVERRIDE'}]})
    )
    monkeypatch.setenv(USAGE_ACCOUNTS_FILE_ENV, str(roster))

    config = FusedMemoryConfig()

    for which, usage_cap in _usage_caps(config).items():
        assert usage_cap.accounts_file == str(roster), which
        assert [account.name for account in usage_cap.accounts] == ['override-account'], which
