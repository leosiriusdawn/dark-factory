"""The acquire-route log assertion the warm-lane GitOps suites share (task 14286).

``orchestrator/src/orchestrator/git_ops.py::GitOps._note_assigned_via_route``
logs ``acquire_warm_lane: route=<value> edge=<from>-><to> ...`` at INFO for
every acquire.  This module is the one place a test spells that needle.

The route is typed as a plain ``Enum`` rather than
``orchestrator.lane_lifecycle.AcquireRoute``, so this module imports no
merge-lane module and stays out of the merge-lane ratchet.
"""
from __future__ import annotations

from enum import Enum

import pytest


def route_log_needle(route: Enum) -> str:
    """The text of *route*'s acquire log line.

    It is anchored on the trailing `` edge=`` so that a REUSE needle cannot
    match a REUSE_REPAIR line: ``'reuse'`` is a prefix of ``'reuse_repair'``.
    """
    return f'route={route.value} edge='


def assert_route_logged(caplog: pytest.LogCaptureFixture, route: Enum) -> None:
    """Assert that the acquire logged *route*; capture ``orchestrator.git_ops`` at INFO."""
    needle = route_log_needle(route)
    assert needle in caplog.text, f'expected {needle!r} in caplog:\n{caplog.text}'
