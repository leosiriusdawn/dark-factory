"""The client side scripts/ jobs use to find and call the fleet's MCP servers.

Where the escalation and fused-memory servers are, how to call one of their
tools, and how a store call's failure becomes one exception. It imports only
shared and dashboard, so every script can import it and none is imported back.
"""

from __future__ import annotations

import argparse
import contextlib
import functools
import os
from collections.abc import Callable, Iterator, Mapping
from pathlib import Path
from typing import Any, Final, Protocol, TypeVar

import _checkout as _checkout
from dashboard.config import DEFAULT_FUSED_MEMORY_URLS, DashboardConfig
from shared.mcp_post import mcp_server_base
from shared.mcp_session import SyncMcpSession

__all__ = [
    'FUSED_MEMORY_URL_ENV',
    'EscalationUnconfigured',
    'Post',
    'StoreUnreachable',
    'ToolCall',
    'add_fused_memory_url_argument',
    'call_tool',
    'call_tool_payload',
    'escalation_url',
    'fused_memory_url',
    'store_answer',
    'session_post',
    'store_reply',
    'tool_call',
]

FUSED_MEMORY_URL_ENV: Final = 'FUSED_MEMORY_MCP_URL'

_Parsed = TypeVar('_Parsed')


# ---------------------------------------------------------------------------
# Where the servers are.


def fused_memory_url(env: Mapping[str, str] = os.environ, *, override: str | None = None) -> str:
    """The fused-memory base URL: *override*, else ``$FUSED_MEMORY_MCP_URL``, else the dashboard default."""
    return override or env.get(FUSED_MEMORY_URL_ENV, DEFAULT_FUSED_MEMORY_URLS[0])


def add_fused_memory_url_argument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        '--fused-memory-url',
        default=None,
        help=f'fused-memory base URL (default: ${FUSED_MEMORY_URL_ENV} or {DEFAULT_FUSED_MEMORY_URLS[0]})',
    )


class EscalationUnconfigured(LookupError):
    """The project's orchestrator config names no escalation server."""


def escalation_url(project_root: Path) -> str:
    """The escalation server's MCP URL from *project_root*'s orchestrator config."""
    config = DashboardConfig(project_root=project_root)
    url = config.escalation_urls.get(config.project_root.name)
    if url is None:
        raise EscalationUnconfigured(f'{config.project_root} configures no escalation server (escalation.port)')
    return url


# ---------------------------------------------------------------------------
# Calling a tool.

ToolCall = Callable[[str, dict[str, object]], object]
"""One MCP tool call: tool name and arguments in, the tool's payload out, of any JSON type.

A list-annotated escalation tool (``get_pending_escalations``,
``get_task_escalations``) yields its list; each caller narrows the payload at
its own boundary.
"""


class Post(Protocol):
    """One MCP tool call to the server at *url*, returning the tool's raw reply."""

    def __call__(self, url: str, tool: str, arguments: dict[str, Any], /, *, timeout: float) -> Any: ...


def call_tool(base_url: str, tool: str, arguments: Mapping[str, Any], *, client_name: str, timeout: float) -> dict:
    """Call *tool* over a session of its own; *base_url* may be the server base or its ``/mcp`` endpoint."""
    with SyncMcpSession(mcp_server_base(base_url), client_name=client_name, timeout=timeout) as session:
        return session.call_tool(tool, arguments)


def call_tool_payload(
    base_url: str, tool: str, arguments: Mapping[str, Any], *, client_name: str, timeout: float,
) -> object:
    """:func:`call_tool`, answering the tool's payload of any JSON type rather than refusing a non-dict."""
    with SyncMcpSession(mcp_server_base(base_url), client_name=client_name, timeout=timeout) as session:
        return session.call_tool_payload(tool, arguments)


def tool_call(base_url: str, *, client_name: str, timeout: float) -> ToolCall:
    """A :data:`ToolCall` bound to the server at *base_url*, opening one session per call."""
    return functools.partial(call_tool_payload, base_url, client_name=client_name, timeout=timeout)


class _SessionPost:
    """A :class:`Post` that carries its calls over one session, opened by the first call.

    The session's timeout is the one its opening call passed. A failed call
    closes the session, so the next call handshakes afresh.
    """

    def __init__(self, *, client_name: str) -> None:
        self._client_name = client_name
        self._open: tuple[str, SyncMcpSession, contextlib.ExitStack] | None = None

    def __call__(self, url: str, tool: str, arguments: Mapping[str, Any], *, timeout: float) -> dict:
        session = self._session_for(url, timeout)
        try:
            return session.call_tool(tool, arguments)
        except Exception:
            self.close()
            raise

    def _session_for(self, url: str, timeout: float) -> SyncMcpSession:
        if self._open is None:
            stack = contextlib.ExitStack()
            session = stack.enter_context(
                SyncMcpSession(mcp_server_base(url), client_name=self._client_name, timeout=timeout)
            )
            self._open = (url, session, stack)
            return session
        open_url, session, _ = self._open
        if mcp_server_base(url) != mcp_server_base(open_url):
            raise ValueError(f'a call to {url} cannot ride the session open to {open_url}')
        return session

    def close(self) -> None:
        """Release the open session, if any."""
        if self._open is not None:
            _, _, stack = self._open
            self._open = None
            stack.close()


@contextlib.contextmanager
def session_post(*, client_name: str) -> Iterator[Post]:
    """A :class:`Post` for the with-block that carries every call over one session, released on exit."""
    post = _SessionPost(client_name=client_name)
    try:
        yield post
    finally:
        post.close()


# ---------------------------------------------------------------------------
# The store error boundary.


class StoreUnreachable(Exception):
    """A store call that answered nothing usable: the transport raised, the tool
    answered an error payload, or the reply was malformed."""


def _where(tool: str, arguments: Mapping[str, Any]) -> str:
    return f'{tool} for {arguments.get("project_root")}'


def store_reply(
    post: Post,
    url: str,
    tool: str,
    arguments: dict[str, Any],
    parse: Callable[[Any], _Parsed],
    *,
    timeout: float,
) -> _Parsed:
    """*parse* of the reply ``post(url, tool, arguments, timeout=timeout)`` returns.

    A raise from *post*, or a ValueError from *parse*, is :class:`StoreUnreachable`
    naming the tool and ``arguments['project_root']`` (None when absent); it never reads as "none".
    """
    try:
        reply = post(url, tool, arguments, timeout=timeout)
    except Exception as exc:
        raise StoreUnreachable(f'{_where(tool, arguments)}: the call raised {type(exc).__name__}: {exc}') from exc
    try:
        return parse(reply)
    except ValueError as exc:
        raise StoreUnreachable(f'{_where(tool, arguments)}: malformed reply: {exc}') from exc


def store_answer(
    post: Post,
    url: str,
    tool: str,
    arguments: dict[str, Any],
    parse: Callable[[Mapping[str, Any]], _Parsed],
    *,
    timeout: float,
) -> _Parsed:
    """:func:`store_reply` that also refuses a non-object reply, an ``error`` reply and a ``success: false`` reply."""

    def answered(reply: object) -> _Parsed:
        if not isinstance(reply, Mapping):
            raise ValueError(f'a {type(reply).__name__} is not an object')
        if 'error' in reply or reply.get('success') is False:
            raise StoreUnreachable(f'{_where(tool, arguments)}: {reply.get("error_type", "error")}: {reply.get("error")}')
        return parse(reply)

    return store_reply(post, url, tool, arguments, answered, timeout=timeout)
