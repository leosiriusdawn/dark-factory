"""shared.config_models.UsageCapConfig: where its accounts_file is read from.

A relative accounts_file names a file in the dark-factory checkout this package
was imported from, never one under the process CWD.
"""

from __future__ import annotations

import logging
from pathlib import Path

import pytest

from shared.config_models import UsageCapConfig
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
    roster = write_reserve_accounts_file(elsewhere, ['abs-account'], block=None)

    cfg = UsageCapConfig(accounts_file=str(roster))

    assert [account.name for account in cfg.accounts] == ['abs-account']
    assert cfg.accounts_file == str(roster)
