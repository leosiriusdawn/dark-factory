"""The REAL openai SDK client over an ``httpx.MockTransport``, and the canned answers and transport failures to feed it."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any

import httpx
import openai
from _mock_openai_server import CannedResponse

_REAL_ASYNC_OPENAI = openai.AsyncOpenAI


def real_sdk_over(
    handler: Callable[[httpx.Request], httpx.Response],
) -> Callable[..., openai.AsyncOpenAI]:
    """A constructor of the real `openai.AsyncOpenAI` whose every request *handler* answers.

    It also serves as ``patch('openai.AsyncOpenAI', side_effect=...)``, since the class
    is captured before any patch. The real client raises the SDK's own exception chain;
    a hand-built `openai.APITimeoutError` carries no `__cause__`, so it cannot stand in.
    The hermetic key and base URL are defaults the caller's kwargs override, so neither
    OPENAI_API_KEY nor OPENAI_BASE_URL from the environment reaches the client.
    """

    def _construct(**kwargs: Any) -> openai.AsyncOpenAI:
        return _REAL_ASYNC_OPENAI(
            **{
                'api_key': 'sk-hermetic-not-a-real-key',
                'base_url': 'https://api.openai.com/v1',
                **kwargs,
            },
            http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        )

    return _construct


class CannedSequence:
    """A handler serving canned responses in order, recording every request it answers.

    Each entry is ``(status, body)`` or ``(status, body, extra_headers)``; the last one
    repeats once the others are used, as `MockOpenAIServer.set_response_sequence` does.
    """

    def __init__(self, responses: Sequence[CannedResponse]) -> None:
        if not responses:
            raise ValueError('a response sequence needs at least one (status, body) pair')
        self._pending = list(responses)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        entry = self._pending.pop(0) if len(self._pending) > 1 else self._pending[0]
        extra_headers = entry[2] if len(entry) == 3 else {}
        return httpx.Response(entry[0], json=entry[1], headers=extra_headers, request=request)

    def requests_to(self, suffix: str) -> list[httpx.Request]:
        """Recorded requests whose path ends with *suffix*."""
        return [r for r in self.requests if r.url.path.endswith(suffix)]


def connect_timeout(request: httpx.Request) -> httpx.Response:
    """The connect phase timed out: no byte reached the provider."""
    raise httpx.ConnectTimeout('timed out', request=request)


def connect_error(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError('[Errno -3] Temporary failure in name resolution', request=request)


def read_timeout(request: httpx.Request) -> httpx.Response:
    raise httpx.ReadTimeout('timed out', request=request)
