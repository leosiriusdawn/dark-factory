"""Which collected tests of a module use a fixture, for pins on how that fixture's consumers are scheduled.

A plain module rather than a conftest fixture, the same convention as
``git_checkout_root``: conftest appends this directory to ``sys.path``, so
consumers import it by bare name.
"""
from __future__ import annotations

import pytest


def module_consumers_of(request: pytest.FixtureRequest, fixture_name: str) -> list[pytest.Item]:
    """The selected tests in *request*'s own test file that use *fixture_name*,
    directly or through another fixture. Empty when the session was narrowed
    past all of them."""
    return [
        item for item in request.session.items
        if item.path == request.node.path and fixture_name in getattr(item, "fixturenames", ())
    ]
