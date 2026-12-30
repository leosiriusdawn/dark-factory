"""The MCP client the orchestrator, the dashboard and scripts use, async and sync.

:class:`McpSession` serves long-lived async processes: a Streamable-HTTP
session with the ``initialize`` handshake, transport retries on a schedule the
caller injects, and one ``client_op_id`` per logical call to a mutating task
tool. Each post goes through an injectable :data:`McpPost`, so a process that
owns its egress brings it: the dashboard passes its pooled, cancel-shielded
client (``dashboard/src/dashboard/data/memory.py::mcp_tool_call``), and the
default opens a fresh client per post on the process-wide TLS context.
:class:`SyncMcpSession` serves scripts: one handshake per ``with`` block, no
retries; its ``call_tool`` answers the tool's reply dict and its
``call_tool_payload`` any JSON value. :class:`McpToolSession`
is its async counterpart, an ``async with`` over :class:`McpSession` whose
``call_tool`` answers the tool's reply dict. All three send the one
handshake :func:`_initialize_params` spells, with an injected
``clientInfo.name`` — the identity fused-memory records for the caller — and
all fail with one type, :class:`McpCallError`, whose :class:`McpFailureKind`
says what failed. :func:`read_tool_payload` reads a ``tools/call`` body's
value, or refuses it with that type. Endpoint, headers and body decoding come
from :mod:`shared.mcp_post`.

Not re-exported from ``shared/__init__.py``; import ``shared.mcp_session``.
"""

from __future__ import annotations

import asyncio
import enum
import json
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from types import MappingProxyType, TracebackType
from typing import Any, Protocol, TypeVar

import httpx

from shared.mcp_envelope import EnvelopeShape, tool_payload
from shared.mcp_idempotency import maybe_inject_client_op_id
from shared.mcp_post import (
    MCP_POST_HEADERS,
    decode_mcp_response_body,
    mcp_endpoint_url,
    open_mcp_client,
)

__all__ = [
    'MCP_PROTOCOL_VERSION',
    'McpCallError',
    'McpFailureKind',
    'McpPost',
    'McpSession',
    'McpToolCaller',
    'McpToolSession',
    'SyncMcpSession',
    'is_timeout_failure',
    'read_tool_payload',
    'tool_records',
]

logger = logging.getLogger(__name__)

_T = TypeVar('_T')

MCP_PROTOCOL_VERSION = '2025-03-26'

McpPost = Callable[[str, dict[str, Any], dict[str, str], float], Awaitable[httpx.Response]]
"""``post(endpoint, message, headers, timeout)``: POST *message* as JSON once and return the response.

:class:`McpSession` sends every exchange through one. It raises the transport's
own exception, which the session classifies; it must not follow the session's
retry schedule itself.
"""

# A handshake post's ceiling; a call with a shorter budget bounds it instead.
_INITIALIZE_TIMEOUT_SECONDS = 30.0
_NOTIFY_TIMEOUT_SECONDS = 10.0

# Decoding costs about 8 ms per MB, so an inline decode stays near 2 ms.
_OFF_LOOP_DECODE_BYTES = 256 * 1024


class McpFailureKind(enum.StrEnum):
    TRANSPORT = 'TRANSPORT'
    """No usable HTTP answer: connection or timeout after retries, or a redirect loop."""

    HTTP_STATUS = 'HTTP_STATUS'
    """A non-2xx answer, ``status`` naming it: a 502/503/504 only once retries run out."""

    UNDECODABLE = 'UNDECODABLE'
    """The body is neither JSON nor SSE-framed JSON, an empty answer included."""

    JSON_RPC_ERROR = 'JSON_RPC_ERROR'
    """The JSON-RPC body carries an ``error`` member."""

    TOOL_ERROR = 'TOOL_ERROR'
    """``result.isError`` is set."""

    REPLY_SHAPE = 'REPLY_SHAPE'
    """The result is not a usable tool payload."""


class McpCallError(RuntimeError):
    """The one failure type of the MCP client; ``kind`` says what failed.

    The transport exception, when there is one, is chained as ``__cause__``.
    """

    def __init__(self, kind: McpFailureKind, message: str, *, status: int | None = None) -> None:
        super().__init__(message)
        self.kind = kind
        self.status = status


def _initialize_params(client_name: str) -> dict[str, Any]:
    return {
        'protocolVersion': MCP_PROTOCOL_VERSION,
        'capabilities': {},
        'clientInfo': {'name': client_name, 'version': '0.1.0'},
    }


_PROTOCOL_HEADER_NAMES = frozenset(name.lower() for name in (*MCP_POST_HEADERS, 'Mcp-Session-Id'))


def _caller_headers(headers: Mapping[str, str]) -> Mapping[str, str]:
    clashing = sorted(name for name in headers if name.lower() in _PROTOCOL_HEADER_NAMES)
    if clashing:
        raise ValueError(f'caller headers may not override the MCP protocol headers: {clashing}')
    return MappingProxyType(dict(headers))


def _request_headers(session_id: str | None) -> dict[str, str]:
    headers = dict(MCP_POST_HEADERS)
    if session_id:
        headers['Mcp-Session-Id'] = session_id
    return headers


# A gateway answer means the server is restarting or overloaded, so the same
# request is worth sending again.
_RETRYABLE_STATUS = frozenset({502, 503, 504})

# Exceptions treated as transient for retry purposes.
#
# httpx.NetworkError is the parent of ConnectError, ReadError, WriteError and
# CloseError — cover them all so mid-transfer drops on a 6MB response also
# retry instead of blowing up the caller.  We also include bare OSError
# because httpx's map_httpcore_exceptions() only re-wraps exceptions it
# recognises from httpcore; low-level asyncio/anyio socket failures can
# occasionally surface as raw OSError (including FileNotFoundError, which
# stringifies to the unhelpful "[Errno 2] No such file or directory" with
# no filename).  Retrying these lets the client recover transparently and,
# if it keeps failing, the wrapping McpCallError preserves the type name
# so the top-level catch-all logs something diagnostic.
_RETRYABLE_EXCEPTIONS: tuple[type[Exception], ...] = (
    httpx.ConnectError,
    httpx.RemoteProtocolError,
    httpx.TimeoutException,
    httpx.NetworkError,
    OSError,
)

_TIMEOUT_EXCEPTIONS: tuple[type[BaseException], ...] = (TimeoutError, httpx.TimeoutException)
_CAUSE_CHAIN_LIMIT = 20


def is_timeout_failure(exc: BaseException) -> bool:
    """Was *exc* caused, at any depth, by something timing out?

    Inverts the wrap performed below: ``McpSession`` retries
    ``httpx.TimeoutException`` along with the rest of
    ``_RETRYABLE_EXCEPTIONS`` and, on exhaustion, raises a plain
    ``McpCallError`` from the last failure's cause. That erases the timeout
    from the exception's TYPE while preserving it as ``__cause__`` — so a caller
    holding the raised error cannot tell a service that is alive and slow
    from one that is unreachable by an ``isinstance`` check, only by
    unwrapping. This is that unwrap, and it lives here, beside the wrap it
    inverts, so the pairing has one home (SPOT) and callers such as
    ``agents/briefing.py`` need know nothing of httpx's exception taxonomy.

    ``asyncio.TimeoutError`` is an alias of the builtin from 3.11 on, so
    naming ``TimeoutError`` covers both. The walk is bounded and
    cycle-guarded: ``__cause__`` is writable, so a chain can be circular,
    and a diagnostic predicate must never be the thing that hangs a caller.
    """
    seen: set[int] = set()
    current: BaseException | None = exc
    for _ in range(_CAUSE_CHAIN_LIMIT):
        if current is None or id(current) in seen:
            return False
        if isinstance(current, _TIMEOUT_EXCEPTIONS):
            return True
        seen.add(id(current))
        current = current.__cause__
    return False


def _detached(params: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """A copy the session may annotate (``client_op_id``) without writing to the caller's dict."""
    if params is None:
        return None
    copied = dict(params)
    arguments = copied.get('arguments')
    if isinstance(arguments, Mapping):
        copied['arguments'] = dict(arguments)
    return copied


def _decoded(
    method: str,
    resp: httpx.Response,
    *,
    object_hook: Callable[[dict[str, Any]], Any] | None = None,
) -> Any:
    try:
        resp.raise_for_status()
    except httpx.HTTPStatusError as exc:
        raise McpCallError(
            McpFailureKind.HTTP_STATUS,
            f'MCP {method} answered HTTP {resp.status_code}: {resp.text[:200]}',
            status=resp.status_code,
        ) from exc
    try:
        return decode_mcp_response_body(resp, object_hook=object_hook)
    except ValueError as exc:
        raise McpCallError(
            McpFailureKind.UNDECODABLE, f'MCP {method} answer could not be decoded: {exc}',
        ) from exc


def _release_gil(obj: dict[str, Any]) -> dict[str, Any]:
    """An identity ``object_hook`` that lets other threads run between JSON objects.

    json's C scanner holds the GIL for a whole parse; only a Python-level call
    per object lets the loop thread in. Never drop it from a worker-thread
    decode or replace it with a C callable: the loop would stall as if it
    decoded inline.
    """
    return obj


async def _decoded_without_holding_loop(method: str, resp: httpx.Response) -> Any:
    if len(resp.content) < _OFF_LOOP_DECODE_BYTES:
        return _decoded(method, resp)
    return await asyncio.to_thread(_decoded, method, resp, object_hook=_release_gil)


async def _fresh_client_post(
    endpoint: str, message: dict[str, Any], headers: dict[str, str], timeout: float,
) -> httpx.Response:
    """The default :data:`McpPost`: a fresh client per post on the process-wide TLS context.

    Not pooled, because a native asyncio cancel strands a pooled connection
    for the life of the process (``dashboard/src/dashboard/http_pool.py``).
    """
    async with open_mcp_client() as client:
        return await client.post(endpoint, json=message, headers=headers, timeout=timeout)


class _Transient(Exception):
    """One attempt's retryable failure; ``status`` is set when it was a gateway answer."""

    def __init__(self, cause: Exception, *, status: int | None = None) -> None:
        super().__init__(f'{type(cause).__name__}: {cause}')
        self.cause = cause
        self.status = status

    def exhausted(self, label: str, attempts: int) -> McpCallError:
        kind = McpFailureKind.TRANSPORT if self.status is None else McpFailureKind.HTTP_STATUS
        return McpCallError(
            kind, f'MCP {label} failed after {attempts} attempts: {self}', status=self.status,
        )


class McpSession:
    """An MCP Streamable-HTTP session for a long-lived async process.

    *retry_backoffs* is the sleep before each retry of a transient failure, so
    ``len(retry_backoffs) + 1`` attempts are made; the default ``()`` makes one.
    One schedule covers a whole logical call, its handshake included. A
    transient failure drops the session, since a restarted server has
    forgotten it, so the next attempt runs the handshake again before it
    re-posts the same request, ``client_op_id`` and all. The key is minted
    into a copy, never the caller's dict, so a caller that retries ABOVE the
    session must supply its own ``client_op_id``, as
    ``orchestrator/src/orchestrator/scheduler.py::Scheduler.set_task_status``
    does.

    A transient failure logs a WARNING only when another attempt follows; the
    last one is reported by the raised :class:`McpCallError` alone, so a
    single-attempt session polling a stopped server does not warn per poll.

    *post* carries every exchange (see :data:`McpPost`); the default opens a
    fresh ``httpx.AsyncClient`` per post on the process-wide TLS context
    (:func:`shared.mcp_post.open_mcp_client`). Each post is bounded by the call's
    *timeout*, the handshake's too: ``initialize`` at ``min(timeout, 30)`` and
    its notification at ``min(timeout, 10)``.

    ``call_tool`` returns the JSON-RPC body as the server sent it, a JSON-RPC
    error or ``result.isError`` reply included: reading the tool's verdict is
    :func:`read_tool_payload`'s job, or ``shared.mcp_envelope.parse_tool_result``'s.
    A large reply is decoded off the event loop (INV-8,
    ``docs/legibility/design-invariants.md``).
    """

    def __init__(
        self,
        base_url: str,
        *,
        client_name: str,
        retry_backoffs: Sequence[float] = (),
        post: McpPost | None = None,
    ) -> None:
        self.base_url = base_url.rstrip('/')
        self.mcp_endpoint = mcp_endpoint_url(self.base_url)
        self._client_name = client_name
        self._retry_backoffs = tuple(retry_backoffs)
        self._post_message: McpPost = post or _fresh_client_post
        self._session_id: str | None = None
        self._initialized = False
        self._request_id = 0

    @property
    def session_id(self) -> str | None:
        """The ``mcp-session-id`` the server minted, or ``None``: a stateless server mints none."""
        return self._session_id

    async def initialize(self) -> None:
        """Run the ``initialize`` + ``notifications/initialized`` handshake, once."""

        async def attempt() -> None:
            await self._ensure_handshake(_INITIALIZE_TIMEOUT_SECONDS)

        await self._with_retries('initialize', attempt)

    async def call(
        self,
        method: str,
        params: Mapping[str, Any] | None = None,
        *,
        timeout: float = 30,
    ) -> dict:
        """Send one JSON-RPC request, running the handshake first if needed."""
        detached = _detached(params)
        # Once per logical call, before any attempt, so every retry posts the
        # same key.
        maybe_inject_client_op_id(method, detached)
        payload = self._message(method, detached)

        async def attempt() -> dict:
            await self._ensure_handshake(timeout)
            return await self._exchange(payload, timeout)

        return await self._with_retries(method, attempt)

    async def call_tool(
        self,
        name: str,
        arguments: Mapping[str, Any],
        *,
        timeout: float = 30,
    ) -> dict:
        """Call the MCP tool *name* and return the JSON-RPC body."""
        return await self.call('tools/call', {'name': name, 'arguments': arguments}, timeout=timeout)

    def _message(self, method: str, params: dict[str, Any] | None) -> dict[str, Any]:
        self._request_id += 1
        message: dict[str, Any] = {'jsonrpc': '2.0', 'id': self._request_id, 'method': method}
        if params is not None:
            message['params'] = params
        return message

    async def _with_retries(self, label: str, attempt: Callable[[], Awaitable[_T]]) -> _T:
        attempts = len(self._retry_backoffs) + 1
        made = 0
        while True:
            made += 1
            try:
                return await attempt()
            except _Transient as failure:
                self._drop_session(label, made, attempts, failure)
                if made == attempts:
                    raise failure.exhausted(label, attempts) from failure.cause
            await asyncio.sleep(self._retry_backoffs[made - 1])

    async def _ensure_handshake(self, timeout: float) -> None:
        """Handshake once, each post bounded by *timeout* capped at its ceiling."""
        if self._initialized:
            return
        initialize = self._message('initialize', _initialize_params(self._client_name))
        result = await self._exchange(initialize, min(timeout, _INITIALIZE_TIMEOUT_SECONDS))
        logger.debug('MCP initialize response: %s', json.dumps(result)[:200])
        await self._notify('notifications/initialized', min(timeout, _NOTIFY_TIMEOUT_SECONDS))
        self._initialized = True
        logger.info('MCP session initialized (session_id=%s)', self._session_id)

    async def _exchange(self, message: dict[str, Any], timeout: float) -> Any:
        """POST *message* once and decode the answer, capturing a minted session id.

        The id is captured only while the session is the one *message* was
        sent on: a concurrent call may have replaced it during either await.
        """
        method = message['method']
        sent_session_id = self._session_id
        resp = await self._post(method, message, timeout, transient_statuses=_RETRYABLE_STATUS)
        result = await _decoded_without_holding_loop(method, resp)
        session_id = resp.headers.get('mcp-session-id')
        if session_id and self._session_id == sent_session_id:
            self._session_id = session_id
        return result

    async def _notify(self, method: str, timeout: float) -> None:
        label = f'notify {method}'
        message = {'jsonrpc': '2.0', 'method': method}
        resp = await self._post(label, message, timeout, transient_statuses=frozenset())
        if resp.status_code not in (200, 202, 204):
            logger.warning(
                'Notification %s returned %d: %s', method, resp.status_code, resp.text[:200],
            )

    async def _post(
        self,
        label: str,
        message: dict[str, Any],
        timeout: float,
        *,
        transient_statuses: frozenset[int],
    ) -> httpx.Response:
        """POST *message* once; a retryable failure raises :class:`_Transient`."""
        try:
            resp = await self._post_message(
                self.mcp_endpoint, message, _request_headers(self._session_id), timeout,
            )
        except _RETRYABLE_EXCEPTIONS as exc:
            raise _Transient(exc) from exc
        except httpx.HTTPError as exc:
            raise McpCallError(
                McpFailureKind.TRANSPORT, f'MCP {label} failed: {type(exc).__name__}: {exc}',
            ) from exc
        if resp.status_code in transient_statuses:
            cause = httpx.HTTPStatusError(
                f'HTTP {resp.status_code}', request=resp.request, response=resp,
            )
            raise _Transient(cause, status=resp.status_code)
        return resp

    def _drop_session(self, label: str, made: int, attempts: int, failure: _Transient) -> None:
        if made < attempts:
            logger.warning(
                'MCP %s transient failure (attempt %d/%d): %s', label, made, attempts, failure,
            )
        self._session_id = None
        self._initialized = False


def _rpc_result(method: str, resp: httpx.Response) -> Any:
    body = _decoded(method, resp)
    if isinstance(body, dict) and body.get('error') is not None:
        raise McpCallError(
            McpFailureKind.JSON_RPC_ERROR, f'MCP {method} returned a JSON-RPC error: {body["error"]}',
        )
    return body


# Every other shape tool_payload refuses is a REPLY_SHAPE failure.
_REFUSAL_KINDS: Mapping[EnvelopeShape, McpFailureKind] = MappingProxyType({
    EnvelopeShape.JSON_RPC_ERROR: McpFailureKind.JSON_RPC_ERROR,
    EnvelopeShape.IS_ERROR: McpFailureKind.TOOL_ERROR,
})


def read_tool_payload(name: str, body: Any) -> Any:
    """The value the tool *name* replied in the ``tools/call`` JSON-RPC *body*, of any JSON type.

    ``shared.mcp_envelope.tool_payload`` locates it. A reply that carries no
    value raises :class:`McpCallError`, chained from the
    ``EnvelopeParseError``: ``TOOL_ERROR`` for ``result.isError``,
    ``JSON_RPC_ERROR`` for an ``error`` member, ``REPLY_SHAPE`` otherwise.
    A JSON ``null`` value is returned as ``None``.
    """
    payload, err = tool_payload(body)
    if err is not None:
        kind = _REFUSAL_KINDS.get(err.shape, McpFailureKind.REPLY_SHAPE)
        raise McpCallError(
            kind, f'MCP tool {name} reply refused ({err.shape}): {err.payload_prefix}',
        ) from err
    return payload


def tool_records(name: str, payload: Any) -> list[Any]:
    """The record list a list-annotated tool *name* answered; any other *payload* is ``REPLY_SHAPE``.

    The list contract's one refusal, for a payload from :func:`read_tool_payload`
    or :meth:`SyncMcpSession.call_tool_payload`. A mapping is refused too: an
    error refusal, or the pre-``wrap_result`` ``{'result': [...]}`` wrapper,
    must never read as an empty list.
    """
    if not isinstance(payload, list):
        raise McpCallError(
            McpFailureKind.REPLY_SHAPE, f'MCP tool {name} reply is not a list: {payload!r:.200}',
        )
    return payload


def _tool_reply(name: str, body: Any) -> dict:
    return _reply_dict(name, read_tool_payload(name, body))


def _reply_dict(name: str, reply: Any) -> dict:
    """The dict contract's one refusal: a tool payload that is not a dict is ``REPLY_SHAPE``."""
    if not isinstance(reply, dict):
        raise McpCallError(
            McpFailureKind.REPLY_SHAPE, f'MCP tool {name} reply is not a dict: {reply!r:.200}',
        )
    return reply


_OUTSIDE_BLOCK = 'McpToolSession is used only inside its async with-block'


class McpToolCaller(Protocol):
    """What a script calls on :class:`McpToolSession`: annotate the client, and its test doubles, with this.

    ``call_tool`` returns the tool's reply dict and raises :class:`McpCallError`
    for every failure. *timeout* bounds the call; ``None`` keeps the session's
    default.
    """

    async def call_tool(self, name: str, arguments: dict[str, Any], *, timeout: float | None = None) -> dict: ...


class McpToolSession:
    """An async MCP session for a script: entering handshakes, ``call_tool`` answers the reply dict.

    The async counterpart of :class:`SyncMcpSession`'s reply contract, sharing
    its one reply rule: every failure raises :class:`McpCallError`,
    ``result.isError`` included, so no failure answer reads as a reply. It
    composes :class:`McpSession` for transport and handshake, built with no
    retry schedule, so it never retries; a caller that retries above it
    supplies its own ``client_op_id`` (see :class:`McpSession`). Each call is
    bounded by its own *timeout*, or the session's default when that is
    ``None``.

    Its lifetime is :class:`SyncMcpSession`'s too: ``call_tool`` works only
    inside the ``async with`` block, and each entry runs a fresh handshake.
    Every post of the block rides one pooled ``httpx.AsyncClient``, so a
    script making thousands of calls opens one client, not one per call. Exit
    DELETEs a server-minted ``mcp-session-id``, best-effort, so a stateful
    server is not left holding the session until it expires it; a failed
    release never raises. Then the client closes.
    """

    def __init__(self, base_url: str, *, client_name: str, timeout: float = 30.0) -> None:
        self._base_url = base_url
        self._client_name = client_name
        self._timeout = timeout
        self._client: httpx.AsyncClient | None = None
        self._session: McpSession | None = None

    async def __aenter__(self) -> McpToolSession:
        self._client = open_mcp_client(timeout=self._timeout)
        self._session = McpSession(self._base_url, client_name=self._client_name, post=self._pooled_post)
        try:
            await self._session.initialize()
        except BaseException:
            await self._release()
            raise
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self._release()

    async def call_tool(
        self,
        name: str,
        arguments: Mapping[str, Any],
        *,
        timeout: float | None = None,
    ) -> dict:
        """Call the MCP tool *name* and return its reply dict."""
        if self._session is None:
            raise RuntimeError(_OUTSIDE_BLOCK)
        budget = self._timeout if timeout is None else timeout
        return _tool_reply(name, await self._session.call_tool(name, arguments, timeout=budget))

    async def _pooled_post(
        self, endpoint: str, message: dict[str, Any], headers: dict[str, str], timeout: float,
    ) -> httpx.Response:
        if self._client is None:
            raise RuntimeError(_OUTSIDE_BLOCK)
        return await self._client.post(endpoint, json=message, headers=headers, timeout=timeout)

    async def _release(self) -> None:
        client, self._client = self._client, None
        session, self._session = self._session, None
        if client is None:
            return
        session_id = None if session is None else session.session_id
        try:
            if session is not None and session_id is not None:
                await client.delete(session.mcp_endpoint, headers=_request_headers(session_id))
        except Exception as exc:  # a release must never mask the call's outcome
            logger.debug('MCP session %s release to %s failed: %s', session_id, self._base_url, exc)
        finally:
            await client.aclose()


def _listed_names(result: Any) -> list[str]:
    tools = result.get('tools') if isinstance(result, dict) else None
    if not isinstance(tools, list):
        raise McpCallError(
            McpFailureKind.REPLY_SHAPE, f'MCP tools/list result carries no tools list: {result!r:.200}',
        )
    names = [tool.get('name') for tool in tools if isinstance(tool, dict)]
    named = [name for name in names if isinstance(name, str)]
    if len(named) != len(tools):
        raise McpCallError(
            McpFailureKind.REPLY_SHAPE, f'MCP tools/list names a tool without a str name: {tools!r:.200}',
        )
    return named


class SyncMcpSession:
    """An MCP session for a script: entering handshakes, exiting releases.

    The handshake captures a server-minted ``mcp-session-id`` and echoes it on
    every later request; the client never mints one, so a stateless server
    sees none. Exit DELETEs a captured id, best-effort: a failed release must
    never turn a delivered call into a failure. No transport retry, and so no
    ``client_op_id``. ``call_tool`` returns the tool's reply dict, refusing
    any other payload as ``REPLY_SHAPE``; ``call_tool_payload`` returns the
    tool's payload of any JSON type, a list-valued tool's list included. Both
    raise :class:`McpCallError` for every failure, ``result.isError`` included.
    Caller *headers* ride every request (the escalation server reads
    ``X-Escalation-Identity`` from them) and may not name a protocol header.
    An injected *http_client* carries every request and stays the caller's to
    close; without one, the session builds its own and closes it on exit.
    ``list_tools`` names the tools the server lists, every page followed.
    """

    def __init__(
        self,
        base_url: str,
        *,
        client_name: str,
        timeout: float = 30.0,
        headers: Mapping[str, str] | None = None,
        http_client: httpx.Client | None = None,
    ) -> None:
        self._endpoint = mcp_endpoint_url(base_url)
        self._client_name = client_name
        self._timeout = timeout
        self._caller_headers = _caller_headers(headers or {})
        self._injected_client = http_client
        self._client: httpx.Client | None = None
        self._session_id: str | None = None
        self._request_id = 0

    def __enter__(self) -> SyncMcpSession:
        self._client = self._injected_client or httpx.Client(
            follow_redirects=True, timeout=self._timeout
        )
        try:
            self._handshake()
        except BaseException:
            self._release()
            raise
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self._release()

    def call_tool(self, name: str, arguments: Mapping[str, Any]) -> dict:
        """Call the MCP tool *name* and return its reply dict; any other payload is ``REPLY_SHAPE``."""
        return _reply_dict(name, self.call_tool_payload(name, arguments))

    def call_tool_payload(self, name: str, arguments: Mapping[str, Any]) -> object:
        """Call the MCP tool *name* and return its payload, of any JSON type.

        A tool whose return annotation is not a plain object, such as the
        escalation server's ``list[dict] | dict`` list reads, yields its value
        unwrapped: a list comes back as the list.
        """
        payload = self._request('tools/call', {'name': name, 'arguments': dict(arguments)})
        return read_tool_payload(name, _decoded('tools/call', self._post('tools/call', payload)))

    def list_tools(self) -> tuple[str, ...]:
        """The name of every tool the server lists, in its order, following ``nextCursor`` to the last page."""
        names: list[str] = []
        cursor: object = None
        while True:
            params = {} if cursor is None else {'cursor': cursor}
            resp = self._post('tools/list', self._request('tools/list', params))
            body = _rpc_result('tools/list', resp)
            result = body.get('result') if isinstance(body, dict) else None
            names.extend(_listed_names(result))
            cursor = result.get('nextCursor') if isinstance(result, dict) else None
            if cursor is None:
                return tuple(names)

    def _handshake(self) -> None:
        payload = self._request('initialize', _initialize_params(self._client_name))
        resp = self._post('initialize', payload)
        self._session_id = resp.headers.get('mcp-session-id')
        _rpc_result('initialize', resp)
        notified = self._post(
            'notify notifications/initialized',
            {'jsonrpc': '2.0', 'method': 'notifications/initialized'},
        )
        if notified.status_code not in (200, 202, 204):
            raise McpCallError(
                McpFailureKind.HTTP_STATUS,
                f'MCP notify notifications/initialized answered HTTP {notified.status_code}',
                status=notified.status_code,
            )

    def _request(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        self._request_id += 1
        return {'jsonrpc': '2.0', 'id': self._request_id, 'method': method, 'params': params}

    def _post(self, label: str, payload: dict[str, Any]) -> httpx.Response:
        if self._client is None:
            raise RuntimeError('SyncMcpSession is used only inside its with-block')
        try:
            return self._client.post(self._endpoint, json=payload, headers=self._headers(self._session_id))
        except httpx.HTTPError as exc:
            raise McpCallError(
                McpFailureKind.TRANSPORT, f'MCP {label} failed: {type(exc).__name__}: {exc}',
            ) from exc

    def _headers(self, session_id: str | None) -> dict[str, str]:
        return {**self._caller_headers, **_request_headers(session_id)}

    def _release(self) -> None:
        client, self._client = self._client, None
        session_id, self._session_id = self._session_id, None
        if client is None:
            return
        try:
            if session_id is not None:
                client.delete(self._endpoint, headers=self._headers(session_id))
        except Exception as exc:  # a release must never mask the call's outcome
            logger.debug('MCP session %s release to %s failed: %s', session_id, self._endpoint, exc)
        finally:
            if client is not self._injected_client:
                client.close()
