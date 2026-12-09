"""cockpit/tests arms ``shared.pytest_timeout_delivery``: a pytest-timeout alarm here cannot be swallowed by asyncio.

The behaviour itself is pinned in shared/tests/test_pytest_timeout_delivery.py;
this file proves only that this root's conftest arms it.
"""

from __future__ import annotations

import pytest

from shared.pytest_timeout_delivery import PLUGIN_NAME


def test_the_cockpit_root_arms_the_loop_safe_timeout_delivery(request: pytest.FixtureRequest) -> None:
    assert request.config.pluginmanager.has_plugin(PLUGIN_NAME)
