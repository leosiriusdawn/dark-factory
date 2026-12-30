"""Read what ``Harness._start_escalation_server`` builds, without ever serving it.

``create_server_kwargs`` reads the kwargs the harness hands ``create_server``;
``composed_escalation_server`` returns the server the harness composed, with
everything it registered on top of ``create_server``.

Lives outside conftest.py for the same reason as ``_orch_helpers.py``: a
root-level pytest run that loads several subprojects' conftests collides on
``sys.modules['conftest']``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock, patch

from escalation.server import create_server

if TYPE_CHECKING:
    from fastmcp import FastMCP

    from orchestrator.harness import Harness


async def _start_never_serving(h: Harness, create_server_double: Any) -> None:
    """Drive ``_start_escalation_server`` with *create_server_double* in place, never serving.

    The server task is made to look alive, or the method's did-it-crash check
    re-raises from a ``MagicMock`` exception. Patching ``asyncio.create_task``
    leaves the serve coroutine built but never scheduled, so it is captured and
    closed: a coroutine GC'd un-awaited raises an unraisable exception that
    pytest pins on whichever test the xdist worker is running when the GC
    fires, a spurious failure in an unrelated file.
    """
    serve_task = MagicMock()
    serve_task.done.return_value = False
    created_coros: list = []

    def _capture_task(coro, **kwargs):
        created_coros.append(coro)
        return serve_task

    with patch('orchestrator.harness.create_server', create_server_double), \
         patch('asyncio.create_task', side_effect=_capture_task), \
         patch('asyncio.sleep', new=AsyncMock()):
        await h._start_escalation_server()

    for coro in created_coros:
        coro.close()


async def create_server_kwargs(h: Harness) -> dict[str, Any]:
    """The kwargs ``_start_escalation_server`` hands ``create_server``, which is patched out."""
    mock_create = MagicMock()
    await _start_never_serving(h, mock_create)
    assert mock_create.called, '_start_escalation_server did not reach create_server'
    return dict(mock_create.call_args.kwargs)


async def composed_escalation_server(h: Harness) -> FastMCP:
    """The server ``_start_escalation_server`` composes, built by the real ``create_server``."""
    built: list[FastMCP] = []

    def _create(*args: Any, **kwargs: Any) -> FastMCP:
        server = create_server(*args, **kwargs)
        built.append(server)
        return server

    await _start_never_serving(h, _create)
    assert len(built) == 1, f'_start_escalation_server built {len(built)} servers, expected 1'
    return built[0]
