"""Which config and which store endpoints one engine run opens, with a profile and without one."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from _graph_access_fake import HangingRawGraph, fake_falkordb, with_backend_budgets
from _reembed_fixtures import scripted_graph_access
from qdrant_client import AsyncQdrantClient

from fused_memory.backends import graphiti_client
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.maintenance.reembed.context import (
    EngineStores,
    open_engine_stores,
    open_run_context,
)
from fused_memory.maintenance.reembed.profiles import load_profile

pytestmark = pytest.mark.medium

_CONFIG_FALKORDB = 'redis://config-falkordb.invalid:7001'
_CONFIG_QDRANT = 'http://config-qdrant.invalid:7002'
_PROFILE_FALKORDB = 'redis://profile-falkordb.invalid:7003'
_PROFILE_QDRANT = 'http://profile-qdrant.invalid:7004'
_OUTER_GUARD_S = 5.0


class StoreOpener:
    """An injected store opener recording the endpoints and config each run asked it for."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, FusedMemoryConfig]] = []

    @contextlib.asynccontextmanager
    async def __call__(
        self, falkordb_uri: str, qdrant_url: str, *, config: FusedMemoryConfig,
    ) -> AsyncIterator[EngineStores]:
        self.calls.append((falkordb_uri, qdrant_url, config))
        qdrant = AsyncQdrantClient(location=':memory:')
        try:
            yield EngineStores(graph_access=scripted_graph_access({}), qdrant=qdrant)
        finally:
            await qdrant.close()


def _distinct_config(path: Path) -> Path:
    path.write_text(
        f'graphiti:\n  falkordb:\n    uri: {_CONFIG_FALKORDB}\n'
        f'mem0:\n  qdrant_url: {_CONFIG_QDRANT}\n'
    )
    return path


def _profile(tmp_path: Path) -> Path:
    _distinct_config(tmp_path / 'profile-config.yaml')
    path = tmp_path / 'scratch.yaml'
    path.write_text(
        'name: scratch\nconfig_path: profile-config.yaml\n'
        f'falkordb_uri: {_PROFILE_FALKORDB}\nqdrant_url: {_PROFILE_QDRANT}\n'
        'mcp_endpoint: http://127.0.0.1:9/mcp\n'
        f'registry:\n  source: inline\n  primary_root: {tmp_path}\n'
    )
    return path


@pytest.mark.asyncio
async def test_a_profile_supplies_the_config_file_and_the_store_endpoints(tmp_path):
    opener = StoreOpener()

    async with open_run_context(load_profile(str(_profile(tmp_path))), open_stores=opener) as context:
        pass

    assert [(uri, url) for uri, url, _ in opener.calls] == [(_PROFILE_FALKORDB, _PROFILE_QDRANT)]
    assert context.config.graphiti.falkordb.uri == _CONFIG_FALKORDB
    assert opener.calls[0][2] is context.config
    assert context.registry.source == 'profile scratch inline registry'


@pytest.mark.asyncio
async def test_without_a_profile_the_process_config_supplies_the_store_endpoints(tmp_path, monkeypatch):
    monkeypatch.setenv('CONFIG_PATH', str(_distinct_config(tmp_path / 'config.yaml')))
    opener = StoreOpener()

    async with open_run_context(None, open_stores=opener) as context:
        pass

    assert [(uri, url) for uri, url, _ in opener.calls] == [(_CONFIG_FALKORDB, _CONFIG_QDRANT)]
    assert 'no profile was given' in context.registry.source


@pytest.mark.asyncio
async def test_engine_stores_connect_to_the_given_falkordb_on_the_configured_budgets_and_close_it(
    mock_config, monkeypatch,
):
    connection = fake_falkordb({'g': HangingRawGraph()})
    connect = MagicMock(return_value=connection)
    monkeypatch.setattr(graphiti_client, 'FalkorDB', connect)
    configured = mock_config.model_copy(deep=True)
    configured.graphiti.falkordb.uri = 'redis://config-host:7001'
    configured.graphiti.falkordb.password = 'p'
    configured.graphiti.falkordb.socket_timeout_seconds = 12.5
    config = with_backend_budgets(configured, read_s=0.05, write_s=0.08)

    async with open_engine_stores(
        'redis://scratch-host:6380', 'http://127.0.0.1:9', config=config,
    ) as stores:
        connect.assert_called_once_with(
            host='scratch-host', port=6380, password='p', socket_timeout=12.5,
        )
        with pytest.raises(TimeoutError) as read:
            await asyncio.wait_for(
                stores.graph_access.graph('g').ro_query('MATCH (n) RETURN n', op='probe'),
                timeout=_OUTER_GUARD_S,
            )
        with pytest.raises(TimeoutError) as write:
            await asyncio.wait_for(
                stores.graph_access.graph('g').query('CREATE (n)', op='probe'),
                timeout=_OUTER_GUARD_S,
            )

    assert str(read.value) == 'Graphiti probe timed out after 0.05s'
    assert str(write.value) == 'Graphiti probe timed out after 0.08s'
    connection.aclose.assert_awaited_once()
