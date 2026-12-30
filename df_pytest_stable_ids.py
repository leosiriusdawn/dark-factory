"""A node ID must be identical in every process that collects it: a guard on address-bearing reprs.

pytest-xdist has each worker collect independently and compares the ordered
node-ID lists; any difference aborts the whole session before a test runs. A
parametrize id built from a default repr (``ids=repr`` or ``ids=str`` over an
``object()``, a lambda or a mock) carries a memory address or an ``id()``, so
it differs in every process, and a serial run has nothing to compare it with.
This plugin fails each such item at setup, in every run whatever the xdist
mode.

STDLIB + PYTEST ONLY, like ``df_pytest_cost_class.py``: every test-root
conftest imports this module, and escalation's conftest stubs ``shared``.
"""
from __future__ import annotations

import re

import pytest

#: The id fragments that differ between processes: CPython's default repr
#: (``<object object at 0x7f...>``, ``<function <lambda> at 0x...>``) and
#: ``unittest.mock``'s (``<MagicMock id='140...'>``). Not a bare hex number,
#: which also matches stable hex-literal ids such as ``0x04a00003``.
PROCESS_VARYING_ID_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r'\bat 0x[0-9a-fA-F]+'),
    re.compile(r"\bid='\d+'"),
)

_PLUGIN_NAME = 'df-stable-node-ids'
_OFFENDING_FRAGMENT = pytest.StashKey[str]()


def process_varying_fragment(nodeid: str) -> str | None:
    """The first fragment of *nodeid* that differs between processes, else None."""
    for pattern in PROCESS_VARYING_ID_PATTERNS:
        match = pattern.search(nodeid)
        if match is not None:
            return match.group(0)
    return None


def _failure_message(nodeid: str, fragment: str) -> str:
    return (
        f'process-varying node ID `{nodeid}`: `{fragment}` differs in every process '
        'that collects it. A node ID must be identical in every collecting process; '
        "pytest-xdist compares each worker's collection and aborts the whole session "
        "on any difference. Give the parameter an explicit id: pytest.param(value, id='...')."
    )


class _StableNodeIdPlugin:
    @pytest.hookimpl(trylast=True)
    def pytest_collection_modifyitems(self, items: list[pytest.Item]) -> None:
        for item in items:
            fragment = process_varying_fragment(item.nodeid)
            if fragment is not None:
                item.stash[_OFFENDING_FRAGMENT] = fragment

    @pytest.hookimpl(tryfirst=True)
    def pytest_runtest_setup(self, item: pytest.Item) -> None:
        fragment = item.stash.get(_OFFENDING_FRAGMENT, None)
        if fragment is not None:
            pytest.fail(_failure_message(item.nodeid, fragment), pytrace=False)


def arm_stable_node_id_guard(config: pytest.Config) -> None:
    """Fail every item of this session whose node ID varies by process, from ``pytest_configure``.

    Idempotent, because a session that collects several test roots runs each
    root's ``pytest_configure``.
    """
    if config.pluginmanager.has_plugin(_PLUGIN_NAME):
        return
    config.pluginmanager.register(_StableNodeIdPlugin(), _PLUGIN_NAME)
