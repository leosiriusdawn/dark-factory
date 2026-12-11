"""The live get_status read a live_status profile resolves its registry from, over a real MCP endpoint."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable, Iterator
from typing import Any

import pytest
from _served_task_stack import serving
from mcp.server.fastmcp import FastMCP

from fused_memory.maintenance.reembed.profiles import RegistryUnavailable, fetch_live_status

pytestmark = pytest.mark.medium

_STATUS = {'embedder': {'scope': {'registry': {'primary_root': '/srv/p', 'extra_roots': []}}}}


@contextlib.contextmanager
def _served(register: Callable[[FastMCP], None]) -> Iterator[str]:
    server = FastMCP('live-status')
    register(server)
    loop = asyncio.new_event_loop()
    try:
        with serving(loop, server.streamable_http_app()) as url:
            yield f'{url}/mcp'
    finally:
        loop.close()


def _structured(server: FastMCP) -> None:
    @server.tool()
    def get_status() -> dict[str, Any]:
        return _STATUS


def _failing(server: FastMCP) -> None:
    @server.tool()
    def get_status() -> dict[str, Any]:
        raise RuntimeError('status unavailable')


def _unstructured(server: FastMCP) -> None:
    @server.tool(structured_output=False)
    def get_status() -> str:
        return 'ok'


@pytest.mark.asyncio
async def test_the_structured_result_is_returned():
    with _served(_structured) as endpoint:
        status = await fetch_live_status(endpoint)

    assert status == _STATUS


@pytest.mark.asyncio
@pytest.mark.parametrize('register', [_failing, _unstructured], ids=['tool-error', 'no-structured-content'])
async def test_a_result_with_no_structured_status_is_refused(register):
    with _served(register) as endpoint, pytest.raises(RegistryUnavailable) as raised:
        await fetch_live_status(endpoint)

    assert endpoint in str(raised.value)
