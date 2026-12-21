"""The one probe of every orchestrator's escalation MCP.

:func:`probe_escalation_urls` calls one tool on every escalation URL
concurrently and returns exactly one :class:`ProbeReading` per label. A
label's failure never raises: every ``Exception`` is contained in that label's
reading, and only a ``CancelledError`` (or another non-``Exception``) leaves the
probe. Each call is bounded per request by *per_call_timeout* and as a whole by
``mcp_client.py::enclosing_deadline`` of it.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Generic, TypeVar

import httpx
from shared.mcp_post import mcp_server_base

from dashboard.data import mcp_client, mcp_fanout
from dashboard.data.mcp_fanout import (
    FANOUT_FAILURE_EXCEPTIONS,
    FanoutFailureKind,
    classify_fanout_failure,
    describe_exc,
)

T = TypeVar('T')
U = TypeVar('U')


@dataclass(frozen=True)
class ProbeReading(Generic[T]):
    """One label's reading: its projected value, or the kind and detail of its failure.

    Exactly one of the two is present, so a projection never yields ``None``.
    """

    label: str
    value: T | None
    failure: FanoutFailureKind | None
    detail: str | None

    def __post_init__(self) -> None:
        healthy = self.value is not None
        if (self.failure is None) != healthy or (self.detail is None) != healthy:
            raise ValueError(
                f'inconsistent ProbeReading for {self.label!r}: failure={self.failure!r}, '
                f'detail={self.detail!r}, value={self.value!r}; a reading carries either '
                'a value, or a failure together with its detail',
            )

    def value_or(self, on_failure: Callable[[FanoutFailureKind, str], U]) -> T | U:
        """The value of a healthy reading, else ``on_failure(failure, detail)``."""
        if self.value is not None:
            return self.value
        assert self.failure is not None and self.detail is not None
        return on_failure(self.failure, self.detail)


@dataclass(frozen=True)
class _Failed:
    kind: FanoutFailureKind
    exc: Exception


async def _read_one(
    client: httpx.AsyncClient,
    base_url: str,
    tool: str,
    arguments: Mapping[str, object],
    project: Callable[[object], T],
    per_call_timeout: float,
) -> T | _Failed:
    try:
        reply = await mcp_fanout.call_with_deadline(
            base_url,
            lambda url: mcp_client.mcp_tool_call(
                client, url, tool, dict(arguments), timeout=per_call_timeout,
            ),
            mcp_client.enclosing_deadline(per_call_timeout),
        )
    except Exception as exc:
        mcp_client.invalidate_session(base_url)
        if isinstance(exc, FANOUT_FAILURE_EXCEPTIONS):
            return _Failed(classify_fanout_failure(exc), exc)
        return _Failed(FanoutFailureKind.UNREACHABLE, exc)
    try:
        value = project(reply)
    except Exception as exc:
        return _Failed(FanoutFailureKind.BAD_REPLY, exc)
    if value is None:
        return _Failed(FanoutFailureKind.BAD_REPLY, ValueError(f'{tool} projected no value'))
    return value


def _reading(label: str, outcome: object) -> ProbeReading:
    if isinstance(outcome, _Failed):
        return ProbeReading(label, None, outcome.kind, describe_exc(outcome.exc))
    return ProbeReading(label, outcome, None, None)


async def probe_escalation_urls(
    client: httpx.AsyncClient,
    urls: Mapping[str, str],
    tool: str,
    arguments: Mapping[str, object],
    project: Callable[[object], T],
    *,
    per_call_timeout: float,
) -> dict[str, ProbeReading[T]]:
    """Call *tool* on every URL in *urls* concurrently; return ``{label: reading}``.

    *project* turns a reply into the label's value; any exception it raises
    makes that label a ``BAD_REPLY``. A failure on the wire drops that URL's
    MCP session, so the next probe re-handshakes.
    """
    if not urls:
        return {}
    labels = list(urls)
    outcomes = await asyncio.gather(*(
        _read_one(client, mcp_server_base(urls[label]), tool, arguments, project, per_call_timeout)
        for label in labels
    ))
    return {
        label: _reading(label, outcome)
        for label, outcome in zip(labels, outcomes, strict=True)
    }
