"""The accounts-file default of the tracked orchestrator configs.

Both the project config (dark-factory-orchestrator.yaml, pinned by the autouse
``_isolate_orch_config``) and the package defaults alone (``code_default_config``)
read the roster from the dark-factory checkout the code runs from, whatever the
CWD and HOME, and both honour USAGE_ACCOUNTS_FILE.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path

import pytest
from pydantic import ValidationError
from shared.project_layout import (
    USAGE_ACCOUNTS_FILE_ENV,
    USAGE_ACCOUNTS_RELPATH,
    source_checkout,
    usage_accounts_file,
)
from shared.testing_reserve import write_reserve_accounts_file
from shared.testing_roster import away_from_the_checkout

from orchestrator.config import OrchestratorConfig, YamlSettingsSource

_NOT_FOUND = 'accounts_file not found'


@pytest.fixture(params=['project_config', 'package_defaults'])
def config_layer(request: pytest.FixtureRequest) -> str:
    if request.param == 'package_defaults':
        request.getfixturevalue('code_default_config')
    return request.param


@pytest.fixture
def elsewhere(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    return away_from_the_checkout(monkeypatch, tmp_path)


def test_tracked_default_is_the_relative_roster_path(config_layer: str, elsewhere: Path) -> None:
    """Before UsageCapConfig anchors it, so this holds wherever the suite runs, the main checkout included."""
    raw = YamlSettingsSource(OrchestratorConfig, Path(os.environ['ORCH_CONFIG_PATH']))()

    assert raw['usage_cap']['accounts_file'] == USAGE_ACCOUNTS_RELPATH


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
    roster = write_reserve_accounts_file(elsewhere, ['override-account'], block=None)
    monkeypatch.setenv(USAGE_ACCOUNTS_FILE_ENV, str(roster))

    usage_cap = OrchestratorConfig().usage_cap

    assert usage_cap.accounts_file == str(roster)
    assert [account.name for account in usage_cap.accounts] == ['override-account']


def test_a_usage_accounts_file_naming_no_file_is_refused_at_load(
    config_layer: str, elsewhere: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    absent = str(elsewhere / 'absent.yaml')
    monkeypatch.setenv(USAGE_ACCOUNTS_FILE_ENV, absent)

    with pytest.raises(ValidationError) as refused:
        OrchestratorConfig()

    assert absent in str(refused.value)
