"""``TimeoutsConfig``'s liveness-watchdog bounds are rejected at load when invalid.

``shared/src/shared/cli_invoke.py::TranscriptWatch`` refuses a negative bound,
and a server-error startup extension below the startup grace, at spawn time;
the config refuses both at load and hot reload, so a bad edit never reaches a
spawn.
"""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from orchestrator.config import TimeoutsConfig

_WATCHDOG_BOUNDS = ['startup_grace_secs', 'working_idle_secs']


@pytest.mark.parametrize('field', _WATCHDOG_BOUNDS)
def test_a_negative_watchdog_bound_is_rejected(field):
    with pytest.raises(ValidationError, match=field):
        TimeoutsConfig(**{field: -450.0})


@pytest.mark.parametrize('field', _WATCHDOG_BOUNDS)
def test_a_zero_watchdog_bound_is_accepted(field):
    assert getattr(TimeoutsConfig(**{field: 0.0}), field) == 0.0


def test_a_negative_server_error_startup_grace_is_rejected():
    with pytest.raises(ValidationError, match='server_error_startup_grace_secs'):
        TimeoutsConfig(server_error_startup_grace_secs=-450.0)


def test_a_grace_above_the_default_extension_is_rejected_naming_both_fields_and_values():
    with pytest.raises(ValidationError) as excinfo:
        TimeoutsConfig(startup_grace_secs=1000.0)

    message = str(excinfo.value)
    for fragment in ('server_error_startup_grace_secs', 'startup_grace_secs', '900', '1000'):
        assert fragment in message


def test_an_extension_equal_to_the_grace_is_accepted():
    timeouts = TimeoutsConfig(startup_grace_secs=450.0, server_error_startup_grace_secs=450.0)

    assert timeouts.server_error_startup_grace_secs == 450.0
