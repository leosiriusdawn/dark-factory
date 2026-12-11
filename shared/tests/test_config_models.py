"""shared.config_models.UsageCapConfig: where its accounts_file is read from.

A relative accounts_file names a file in the dark-factory checkout this package
was imported from, never one under the process CWD.
"""

from __future__ import annotations

import logging
from pathlib import Path

import pytest
from pydantic import ValidationError

from shared.config_models import AccountConfig, UsageCapConfig
from shared.project_layout import USAGE_ACCOUNTS_RELPATH, source_checkout, usage_accounts_file
from shared.testing_reserve import write_reserve_accounts_file
from shared.testing_roster import away_from_the_checkout

_NOT_FOUND = 'accounts_file not found'


@pytest.fixture
def elsewhere(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    return away_from_the_checkout(monkeypatch, tmp_path)


def _not_found_messages(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [record.getMessage() for record in caplog.records if _NOT_FOUND in record.getMessage()]


def test_relative_path_resolves_against_the_checkout_not_the_cwd(
    elsewhere: Path, caplog: pytest.LogCaptureFixture
) -> None:
    decoy = elsewhere / USAGE_ACCOUNTS_RELPATH
    decoy.parent.mkdir()
    write_reserve_accounts_file(decoy.parent, ['decoy-account'], block=None).rename(decoy)

    with caplog.at_level(logging.WARNING):
        cfg = UsageCapConfig(accounts_file=USAGE_ACCOUNTS_RELPATH)

    assert cfg.accounts_file == str(usage_accounts_file(source_checkout()))
    assert cfg.accounts
    assert 'decoy-account' not in [account.name for account in cfg.accounts]
    assert _not_found_messages(caplog) == []


def test_a_relative_path_that_misses_is_refused_naming_the_anchored_path(elsewhere: Path) -> None:
    anchored = str(source_checkout() / 'config' / 'no-such-roster.yaml')

    with pytest.raises(ValidationError) as refused:
        UsageCapConfig(accounts_file='config/no-such-roster.yaml')

    assert anchored in str(refused.value)
    assert 'config/no-such-roster.yaml' in str(refused.value)


def test_an_absolute_path_that_misses_is_refused(elsewhere: Path) -> None:
    absent = elsewhere / 'absent.yaml'

    with pytest.raises(ValidationError) as refused:
        UsageCapConfig(accounts_file=str(absent))

    assert str(absent) in str(refused.value)


def test_a_directory_is_refused(elsewhere: Path) -> None:
    with pytest.raises(ValidationError) as refused:
        UsageCapConfig(accounts_file=str(elsewhere))

    assert str(elsewhere) in str(refused.value)


def test_no_accounts_file_keeps_the_inline_accounts(elsewhere: Path) -> None:
    cfg = UsageCapConfig(accounts=[AccountConfig(name='inline', oauth_token_env='X')])

    assert cfg.accounts_file is None
    assert [account.name for account in cfg.accounts] == ['inline']


def test_absolute_path_is_read_as_given(elsewhere: Path) -> None:
    roster = write_reserve_accounts_file(elsewhere, ['abs-account'], block=None)

    cfg = UsageCapConfig(accounts_file=str(roster))

    assert [account.name for account in cfg.accounts] == ['abs-account']
    assert cfg.accounts_file == str(roster)
