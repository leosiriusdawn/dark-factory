"""The accounts-file default of the tracked orchestrator configs.

Both the project config (dark-factory-orchestrator.yaml, pinned by the autouse
``_isolate_orch_config``) and the package defaults alone (``code_default_config``)
read the roster from the dark-factory checkout the code runs from, whatever the
CWD and HOME, and both honour USAGE_ACCOUNTS_FILE.
"""

from __future__ import annotations

import logging
from pathlib import Path

import pytest
import yaml
from shared.project_layout import USAGE_ACCOUNTS_FILE_ENV, source_checkout, usage_accounts_file

from orchestrator.config import OrchestratorConfig

_NOT_FOUND = 'accounts_file not found'


@pytest.fixture(params=['project_config', 'package_defaults'])
def config_layer(request: pytest.FixtureRequest) -> str:
    if request.param == 'package_defaults':
        request.getfixturevalue('code_default_config')
    return request.param


@pytest.fixture
def elsewhere(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.delenv(USAGE_ACCOUNTS_FILE_ENV, raising=False)
    monkeypatch.delenv('DARK_FACTORY_ROOT', raising=False)
    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.chdir(tmp_path)
    return tmp_path


def test_default_reads_the_checkout_roster(
    config_layer: str, elsewhere: Path, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.WARNING):
        usage_cap = OrchestratorConfig().usage_cap

    assert usage_cap.accounts_file == str(usage_accounts_file(source_checkout()))
    assert usage_cap.accounts
    assert [r.getMessage() for r in caplog.records if _NOT_FOUND in r.getMessage()] == []


def test_default_honours_usage_accounts_file(
    config_layer: str, elsewhere: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    roster = elsewhere / 'override-roster.yaml'
    roster.write_text(
        yaml.safe_dump({'accounts': [{'name': 'override-account', 'oauth_token_env': 'CLAUDE_OAUTH_TOKEN_OVERRIDE'}]})
    )
    monkeypatch.setenv(USAGE_ACCOUNTS_FILE_ENV, str(roster))

    usage_cap = OrchestratorConfig().usage_cap

    assert usage_cap.accounts_file == str(roster)
    assert [account.name for account in usage_cap.accounts] == ['override-account']
