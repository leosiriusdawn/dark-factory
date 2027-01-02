"""A central MCP server that records what reaches it, for the tests of the worker tool bridge.

It answers real sockets like fused-memory does: Streamable HTTP, no session,
JSON bodies. A test sets per tool what becomes of a call (``Conduct``) and
reads back every request, and every call that took effect. A test that calls it
through the real client carries the ``real_mcp_session`` marker.
"""

from __future__ import annotations

import asyncio
import json
import threading
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import TracebackType
from typing import Any, Final, Self

__all__ = ['CentralServerFake', 'Conduct', 'Request', 'listed_tool', 'tool_result']

_HANG_SECS: Final = 60.0
"""How long a held reply or an awaited call may take before the test is broken."""


def tool_result(payload: Mapping[str, Any], *, is_error: bool = False, **extras: Any) -> dict[str, Any]:
    """The ``CallToolResult`` of a tool that answered *payload*."""
    return {
        'content': [{'type': 'text', 'text': json.dumps(payload)}], 'structuredContent': dict(payload),
        'isError': is_error, **extras}


def listed_tool(name: str, *arguments: str, required: tuple[str, ...] = ()) -> dict[str, Any]:
    """One entry of ``tools/list``."""
    return {
        'name': name, 'description': f'What {name} does.',
        'inputSchema': {
            'type': 'object', 'properties': {argument: {'type': 'string'} for argument in arguments},
            'required': list(required)},
    }


@dataclass
class Conduct:
    """What becomes of the calls to one tool."""

    answer: Callable[[Mapping[str, Any]], dict[str, Any]] = lambda arguments: tool_result({'success': True})
    """Makes the ``CallToolResult`` from the arguments."""
    rpc_error: str | None = None
    http_status: int | None = None
    """Answer without having done anything."""
    unavailable: int = 0
    """How many calls are answered 503 first."""
    cuts: int = 0
    """After how many more calls the connection is closed without a reply, although the call took effect."""
    dies: bool = False
    """Whether the server is gone for good once it has cut a reply."""
    garbles: bool = False
    """Whether the reply is no JSON."""
    held: threading.Event | None = None
    """Keeps every reply, of a call that took effect, until it is set."""

    def hold(self) -> threading.Event:
        self.held = threading.Event()
        return self.held


@dataclass(frozen=True)
class Request:
    headers: Mapping[str, str]
    """By lower-case name."""
    body: Mapping[str, Any]

    @property
    def method(self) -> str:
        return self.body['method']


@dataclass
class CentralServerFake:
    """Use as a context manager. ``url`` keeps naming its port once it is down."""

    listed: list[dict[str, Any]] = field(default_factory=list)
    conduct: dict[str, Conduct] = field(default_factory=dict)
    handshake_status: int = 200
    requests: list[Request] = field(default_factory=list)
    applied: list[tuple[str, dict[str, Any]]] = field(default_factory=list)
    """Each call that took effect: the tool and its arguments."""
    url: str = ''

    def __post_init__(self) -> None:
        self._changed = threading.Condition()
        self._first_replies: dict[str, dict[str, Any]] = {}
        self._httpd: ThreadingHTTPServer | None = None

    def __enter__(self) -> Self:
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                fake._answer(self)

            def log_message(self, format: str, *args: Any) -> None:
                pass

        self._httpd = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self._httpd.daemon_threads = True
        self.url = f'http://127.0.0.1:{self._httpd.server_address[1]}/mcp'
        threading.Thread(target=self._httpd.serve_forever, kwargs={'poll_interval': 0.01}, daemon=True).start()
        return self

    def __exit__(
        self, kind: type[BaseException] | None, failure: BaseException | None, trace: TracebackType | None,
    ) -> None:
        for conduct in self.conduct.values():
            if conduct.held is not None:
                conduct.held.set()
        self.go_down()

    def go_down(self) -> None:
        """Refuse every further connection."""
        httpd, self._httpd = self._httpd, None
        if httpd is not None:
            httpd.shutdown()
            httpd.server_close()

    # --- What a test sets and reads ---

    def tool(self, name: str) -> Conduct:
        return self.conduct.setdefault(name, Conduct())

    def entry(self, **headers: str) -> dict[str, Any]:
        """This server as ``McpLifecycle.mcp_config_json`` names one."""
        return {'type': 'http', 'url': self.url, **({'headers': headers} if headers else {})}

    def calls(self, tool: str | None = None) -> list[dict[str, Any]]:
        """The arguments of every ``tools/call`` that arrived, whatever became of it."""
        calls = [request.body['params'] for request in self.requests if request.method == 'tools/call']
        return [call['arguments'] for call in calls if tool in (None, call['name'])]

    def applied_to(self, tool: str) -> list[dict[str, Any]]:
        return [arguments for name, arguments in self.applied if name == tool]

    async def has_applied(self, tool: str, count: int = 1) -> None:
        """Return once *count* calls to *tool* have taken effect."""
        def wait() -> bool:
            with self._changed:
                return self._changed.wait_for(lambda: len(self.applied_to(tool)) >= count, _HANG_SECS)

        assert await asyncio.to_thread(wait), f'{tool} was applied {len(self.applied_to(tool))} times, not {count}'

    # --- The wire ---

    def _answer(self, http: BaseHTTPRequestHandler) -> None:
        body = json.loads(http.rfile.read(int(http.headers['Content-Length'])))
        self.requests.append(Request({name.lower(): value for name, value in http.headers.items()}, body))
        match body['method']:
            case 'initialize':
                _send(http, self.handshake_status, _rpc(body, result={
                    'protocolVersion': body['params']['protocolVersion'], 'capabilities': {'tools': {}},
                    'serverInfo': {'name': 'central', 'version': '1'}}))
            case 'tools/list':
                _send(http, 200, _rpc(body, result={'tools': self.listed}))
            case 'tools/call':
                self._answer_call(http, body)
            case _:
                _send(http, 202, None)

    def _answer_call(self, http: BaseHTTPRequestHandler, body: Mapping[str, Any]) -> None:
        conduct = self.tool(body['params']['name'])
        with self._changed:
            unavailable, conduct.unavailable = conduct.unavailable > 0, max(conduct.unavailable - 1, 0)
        if unavailable or conduct.http_status is not None:
            return _send(http, conduct.http_status or 503, {'echo': body})
        if conduct.rpc_error is not None:
            return _send(http, 200, _rpc(body, error={'code': -32602, 'message': conduct.rpc_error}))
        with self._changed:
            result = self._apply(body['params']['name'], body['params']['arguments'], conduct)
            cut, conduct.cuts = conduct.cuts > 0, max(conduct.cuts - 1, 0)
            self._changed.notify_all()
        if conduct.held is not None:
            conduct.held.wait(_HANG_SECS)
        if cut:
            if conduct.dies:
                self.go_down()
            return http.connection.close()
        _send(http, 200, 'no json' if conduct.garbles else _rpc(body, result=result))

    def _apply(self, tool: str, arguments: dict[str, Any], conduct: Conduct) -> dict[str, Any]:
        """The result of the call; a repeat of one ``client_op_id`` gets the first one's and changes nothing."""
        key = arguments.get('client_op_id')
        if key in self._first_replies:
            return self._first_replies[key]
        self.applied.append((tool, arguments))
        result = conduct.answer(arguments)
        if key is not None:
            self._first_replies[key] = result
        return result


def _rpc(request: Mapping[str, Any], **answer: Any) -> dict[str, Any]:
    return {'jsonrpc': '2.0', 'id': request.get('id'), **answer}


def _send(http: BaseHTTPRequestHandler, status: int, body: object) -> None:
    data = b'' if body is None else body.encode() if isinstance(body, str) else json.dumps(body).encode()
    try:
        http.send_response(status)
        http.send_header('Content-Type', 'application/json')
        http.send_header('Content-Length', str(len(data)))
        http.end_headers()
        http.wfile.write(data)
    except OSError:
        pass  # The client went away while its reply was held.
