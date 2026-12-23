"""The FalkorDB connect calls an opener makes, recorded over the one connection patch.

tests/_offline_graphiti.py::connect_offline stays the one place the tests patch
how a driver CONNECTS to FalkorDB; this only hands back the double it installs,
for tests that assert the address, password and socket timeout an opener asked
for.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock

import pytest
from _offline_graphiti import connect_offline

from fused_memory.backends import graphiti_client


def record_offline_connects(monkeypatch: pytest.MonkeyPatch, falkor: Any) -> MagicMock:
    """Connect every driver to *falkor* through connect_offline; return the double that records each connect call."""
    connect_offline(monkeypatch, falkor)
    connect = graphiti_client.FalkorDB
    assert isinstance(connect, MagicMock), 'connect_offline no longer patches graphiti_client.FalkorDB'
    return connect
