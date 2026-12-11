"""The fused-memory accounts-file defaults: the curator's and reconciliation's usage_cap.

The curator ``usage_cap`` comes from schema.py's default factory; the
reconciliation one from the tracked fused-memory/config/config.yaml, which the
autouse ``_isolate_fm_config`` pins via CONFIG_PATH. Both read the roster from
the dark-factory checkout the code runs from, whatever the CWD and HOME, and
both honour USAGE_ACCOUNTS_FILE.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError
from shared.project_layout import (
    USAGE_ACCOUNTS_FILE_ENV,
    USAGE_ACCOUNTS_RELPATH,
    source_checkout,
    usage_accounts_file,
)
from shared.testing_reserve import write_reserve_accounts_file
from shared.testing_roster import away_from_the_checkout

from fused_memory.config.schema import FusedMemoryConfig, YamlSettingsSource


@pytest.fixture
def elsewhere(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    return away_from_the_checkout(monkeypatch, tmp_path)


def _usage_caps(config: FusedMemoryConfig):
    assert config.usage_cap is not None
    return {'curator': config.usage_cap, 'reconciliation': config.reconciliation.usage_cap}


def test_tracked_reconciliation_default_is_the_relative_roster_path(elsewhere: Path) -> None:
    """Before UsageCapConfig anchors it, so this holds wherever the suite runs, the main checkout included."""
    raw = YamlSettingsSource(FusedMemoryConfig, Path(os.environ['CONFIG_PATH']))()

    assert raw['reconciliation']['usage_cap']['accounts_file'] == USAGE_ACCOUNTS_RELPATH


def test_both_defaults_read_the_checkout_roster(elsewhere: Path) -> None:
    config = FusedMemoryConfig()

    roster = str(usage_accounts_file(source_checkout()))
    for which, usage_cap in _usage_caps(config).items():
        assert usage_cap.accounts_file == roster, which
        assert usage_cap.accounts, which


def test_both_defaults_honour_usage_accounts_file(elsewhere: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    roster = write_reserve_accounts_file(elsewhere, ['override-account'], block=None)
    monkeypatch.setenv(USAGE_ACCOUNTS_FILE_ENV, str(roster))

    config = FusedMemoryConfig()

    for which, usage_cap in _usage_caps(config).items():
        assert usage_cap.accounts_file == str(roster), which
        assert [account.name for account in usage_cap.accounts] == ['override-account'], which


def test_a_usage_accounts_file_naming_no_file_is_refused_at_load(
    elsewhere: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    absent = str(elsewhere / 'absent.yaml')
    monkeypatch.setenv(USAGE_ACCOUNTS_FILE_ENV, absent)

    with pytest.raises(ValidationError) as refused:
        FusedMemoryConfig()

    assert absent in str(refused.value)


def test_a_reconciliation_accounts_file_naming_no_file_is_refused_at_load(
    elsewhere: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The curator default stays valid, so only reconciliation.usage_cap can be what refuses."""
    absent = str(elsewhere / 'absent.yaml')
    tracked = yaml.safe_load(Path(os.environ['CONFIG_PATH']).read_text())
    tracked['reconciliation']['usage_cap']['accounts_file'] = absent
    config_path = elsewhere / 'config.yaml'
    config_path.write_text(yaml.safe_dump(tracked))
    monkeypatch.setenv('CONFIG_PATH', str(config_path))

    with pytest.raises(ValidationError) as refused:
        FusedMemoryConfig()

    assert refused.value.title == FusedMemoryConfig.__name__
    assert absent in str(refused.value)
    assert any(error['loc'][:2] == ('reconciliation', 'usage_cap') for error in refused.value.errors())
