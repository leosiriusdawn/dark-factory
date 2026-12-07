"""A real Graphiti behind GraphitiBackend with no FalkorDB and no Responses-API preflight.

The one place the tests patch how GraphitiBackend CONNECTS to FalkorDB; task
10025's connection-factory seam replaces the patch.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any
from unittest.mock import MagicMock

import pytest
from _graph_access_fake import fake_falkordb
from graphiti_core import Graphiti

from fused_memory.backends import graphiti_client


def connect_offline(monkeypatch: pytest.MonkeyPatch, falkor: Any = None) -> Any:
    """Make every driver GraphitiBackend builds connect to *falkor*, else to an empty ``fake_falkordb()``; return it."""
    connection = fake_falkordb() if falkor is None else falkor
    monkeypatch.setattr(graphiti_client, 'FalkorDB', MagicMock(return_value=connection))
    return connection


def run_graphiti_offline(monkeypatch: pytest.MonkeyPatch, *, add_episode: Callable[..., Any]) -> None:
    """Connect every GraphitiBackend offline, skip its preflight, and stand *add_episode* in for Graphiti's."""
    connect_offline(monkeypatch)
    monkeypatch.setattr(graphiti_client, 'check_openai_responses_api', lambda: None)
    monkeypatch.setattr(Graphiti, 'add_episode', add_episode)
