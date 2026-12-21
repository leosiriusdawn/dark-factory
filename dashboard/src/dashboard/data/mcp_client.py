"""The dashboard's only MCP egress.

Every fused-memory MCP post the dashboard makes goes through this module: the
per-url session cache over ``shared.mcp_session.McpSession``, which runs the
handshake and decodes JSON and SSE bodies; ``_post``, which runs each exchange
in a task the caller cannot cancel; :func:`mcp_tool_call`, which evicts a
session that hangs; and :func:`cancel_inflight_exchanges`, the lifespan's
reap of exchanges still running. It imports neither ``mcp_fanout`` nor
``memory``: both build on it.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from functools import partial
from typing import Any

import anyio
import httpx
from shared.mcp_session import McpCallError, McpFailureKind, McpSession, read_tool_payload

from dashboard.data.shutdown_reap import cancel_and_await

_exchanges: set[asyncio.Task[httpx.Response]] = set()


async def _post(
    client: httpx.AsyncClient, url: str, payload: dict, headers: dict, timeout: float,
) -> httpx.Response:
    """POST *payload* and read the response, in a task the caller cannot cancel.

    The dashboard's only HTTP egress. A native cancel landing inside httpcore's
    release path strands the connection (``dashboard/http_pool.py`` states how),
    so a caller that gives up stops waiting while the exchange runs on to
    completion under an anyio bound, which httpcore's shields do honour.
    """
    exchange = asyncio.create_task(
        _bounded_post(client, url, payload, headers, timeout), name=f'MCP exchange {url}',
    )
    _exchanges.add(exchange)
    exchange.add_done_callback(_settle)
    return await asyncio.shield(exchange)


def _settle(exchange: asyncio.Task[httpx.Response]) -> None:
    """Forget *exchange*, consuming an error an abandoning caller never will.

    Not logged: a caller still waiting reports the error itself, and one that
    gave up has already reported its own deadline.
    """
    _exchanges.discard(exchange)
    if not exchange.cancelled():
        exchange.exception()


async def _bounded_post(
    client: httpx.AsyncClient, url: str, payload: dict, headers: dict, timeout: float,
) -> httpx.Response:
    # A whole-exchange ceiling: the sum of httpx's per-phase budgets. Those
    # budgets are per socket operation, so a trickled or many-chunk response can
    # outlive every one of them; this deliberately ends it.
    phases = httpx.Timeout(timeout).as_dict().values()
    with anyio.fail_after(sum(budget for budget in phases if budget is not None)):
        return await client.post(url, json=payload, headers=headers, timeout=timeout)


async def cancel_inflight_exchanges() -> None:
    """Cancel and await every exchange still running on this loop.

    For ``dashboard.app.lifespan`` teardown, so no exchange outlives the client
    it runs on. Only this loop's tasks can be cancelled safely; one whose loop
    has closed can never finish, so it is dropped.
    """
    loop = asyncio.get_running_loop()
    running_here: dict[asyncio.Task[Any], str] = {}
    for exchange in list(_exchanges):
        if exchange.get_loop().is_closed():
            _exchanges.discard(exchange)
        elif exchange.get_loop() is loop:
            running_here[exchange] = exchange.get_name()
    await cancel_and_await(running_here, 'MCP exchange(s)')


class McpReplyError(ValueError):
    """A ``tools/call`` reply that carries no tool value; ``kind`` says why.

    ``kind`` is the shared ``McpFailureKind``: ``TOOL_ERROR`` for an
    ``isError`` reply, ``JSON_RPC_ERROR``, ``UNDECODABLE`` for a body that is
    not JSON, or ``REPLY_SHAPE`` for one with no decodable value. A
    ``ValueError``, so the fan-out takes it as the soft failure it is
    (``mcp_fanout.py::FANOUT_FAILURE_EXCEPTIONS``) and reports an outage
    instead of serving an empty value.
    """

    def __init__(self, kind: McpFailureKind, message: str) -> None:
        super().__init__(message)
        self.kind = kind


@dataclass(frozen=True)
class _BoundSession:
    """A cached session and the client its posts go through."""

    client: httpx.AsyncClient
    session: McpSession


# Session cache: one per base URL, reused across poll cycles. A session has no
# retry schedule, so a call is never re-posted after a failure that may have
# reached the server; that is what keeps the dashboard's own writes
# (api/write_proxy.py::_mcp_write_proxy, which carry no client_op_id) from double-applying,
# with mcp_fanout.py::first_success's ambiguous_result.
_sessions: dict[str, _BoundSession] = {}


def _get_session(client: httpx.AsyncClient, base_url: str) -> McpSession:
    """The cached session for *base_url*, posting through *client*.

    A session posts through the client it was opened with, so a call made with
    another client (a restarted lifespan's) rebinds the URL to a fresh session
    rather than post through a client that may since have closed.
    """
    url = base_url.rstrip('/')
    bound = _sessions.get(url)
    if bound is None or bound.client is not client:
        session = McpSession(url, client_name='dashboard', post=partial(_post, client))
        bound = _BoundSession(client, session)
        _sessions[url] = bound
    return bound.session


def reset_sessions() -> None:
    """Clear every cached session (useful in tests)."""
    _sessions.clear()


def invalidate_session(url: str) -> None:
    """Remove a single cached MCP session, forcing re-initialisation on next call.

    Symmetric with reset_sessions(). Uses the same URL-normalisation rule
    (.rstrip('/')) as _get_session so callers need not strip manually.
    """
    _sessions.pop(url.rstrip('/'), None)


# A failure of these kinds carries the transport's own exception as its cause.
_TRANSPORT_KINDS = frozenset({McpFailureKind.TRANSPORT, McpFailureKind.HTTP_STATUS})


def _raised_for(failure: McpCallError) -> Exception:
    """What :func:`mcp_tool_call` raises for *failure*: its transport cause, else a :class:`McpReplyError`."""
    cause = failure.__cause__
    if failure.kind in _TRANSPORT_KINDS and isinstance(cause, Exception):
        return cause
    reply_error = McpReplyError(failure.kind, str(failure))
    reply_error.__cause__ = failure
    return reply_error


async def mcp_tool_call(
    client: httpx.AsyncClient,
    base_url: str,
    tool_name: str,
    arguments: dict,
    timeout: float = 10,
) -> Any:
    """Make a JSON-RPC tools/call request via a cached MCP session; return the tool's value.

    The value is whatever JSON the tool answered, a list included
    (``shared.mcp_session.read_tool_payload``). Raises on HTTP or connection
    errors with the transport's own exception (``httpx`` errors, ``OSError``,
    ``TimeoutError``), and with :class:`McpReplyError` (a ``ValueError``) for a
    reply that carries no value: ``isError``, a JSON-RPC error, an undecodable
    body or no content. The caller is expected to catch both.

    *timeout* is a **per-HTTP-request** budget, not a whole-operation one. It
    is handed to ``client.post``, so it bounds connect/read/write **and pool
    acquisition** — the last of which is why threading it matters: a caller
    working to a 2.0s budget would otherwise still block up to httpx's 10s
    default waiting for a free connection slot.

    Because it is per-request, it does **not** bound this call as a whole: a
    *cold* session performs three posts (``initialize``,
    ``notifications/initialized``, then ``tools/call``), so the worst case is
    roughly ``3 * timeout`` plus the server's own think time. Callers needing
    a hard whole-operation bound must still wrap this in ``asyncio.wait_for``
    at ``enclosing_deadline(timeout)``, never at *timeout* itself — the two
    layers are complementary rather than redundant.

    **A session that hangs is self-evicting** (task 4958). When that enclosing
    ``wait_for`` fires — or the caller is cancelled for any other reason — the
    cached ``McpSession`` is invalidated before the exception propagates, so
    the next call re-initialises instead of reusing a wedged one. This is the
    cache-aware layer: ``shared.mcp_session.McpSession.call_tool`` is an
    instance method with no knowledge of ``_sessions``, so it cannot evict
    itself, while every MCP
    caller passes through here — which means callers in other modules are
    covered too, notably
    ``dashboard/src/dashboard/data/escalation_probe.py::probe_escalation_urls``,
    whose own enclosing deadline cancels this call.

    The guard catches ONLY the three hang-shaped exits and always re-raises:
    ``asyncio.CancelledError``, the builtin ``TimeoutError``, and
    ``httpx.TimeoutException`` — a per-request budget expiring. An equal outer
    ``wait_for`` used to convert that expiry into a cancellation; one sized by
    ``enclosing_deadline`` lets it arrive as itself, and evicting on it keeps
    the task-4958 guarantee for
    ``dashboard/src/dashboard/data/escalation_probe.py::probe_escalation_urls``. It deliberately does
    not catch ``httpx.HTTPStatusError`` / ``ValueError``: teardown policy for
    those already belongs to the callers (``mcp_fanout.first_success``
    invalidates a failed path), and a blanket handler would force a cold three-post handshake on every 500 while
    silently changing a policy those callers implement.
    """
    session = _get_session(client, base_url)
    try:
        try:
            body = await session.call_tool(tool_name, arguments, timeout=timeout)
            return read_tool_payload(tool_name, body)
        except McpCallError as failure:
            raised = _raised_for(failure)
        # Raised outside the except block, so a re-raised transport cause keeps
        # its own exception chain rather than gaining the wrapper as context.
        raise raised
    except (asyncio.CancelledError, TimeoutError, httpx.TimeoutException):
        invalidate_session(base_url)
        raise


_ENCLOSING_DEADLINE_HEADROOM_SECONDS = 1.0


def enclosing_deadline(per_request_timeout: float) -> float:
    """The ``asyncio.wait_for`` bound to pair with :func:`mcp_tool_call`'s *timeout*.

    Strictly greater, because an equal bound is armed first and fires at the
    same deadline, pre-empting the transport's own exception —
    ``httpx.PoolTimeout`` above all. With the exchange shielded by ``_post``,
    that exception is then absorbed unseen by ``_settle`` and the caller sees
    only a bare ``TimeoutError``. A saturated pool fails the FIRST post's
    acquisition, so one budget plus headroom is enough for that failure to
    reach the caller's OWN except clause (``mcp_fanout.py::first_success``, or
    ``escalation_probe.py::probe_escalation_urls``) so ``mcp_fanout.py::describe_exc`` can name it.
    """
    return per_request_timeout + _ENCLOSING_DEADLINE_HEADROOM_SECONDS
