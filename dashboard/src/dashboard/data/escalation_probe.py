"""The one probe of every orchestrator's escalation MCP.

:func:`probe_escalation_urls` calls one tool on every escalation URL
concurrently and returns exactly one :class:`ProbeReading` per label. A
label's failure never raises: every ``Exception`` is contained in that label's
reading, and only a ``CancelledError`` (or another non-``Exception``) leaves the
probe. Each call is bounded per request by *per_call_timeout* and as a whole by
``mcp_client.py::enclosing_deadline`` of it, which says why both layers are needed.

Failures are logged on a transition only, per ``(tool, label, kind)``: WARNING
when a label starts failing or changes kind, DEBUG while it stays put, one INFO
on recovery. When every label of two or more hits the deadline in one pass, one
aggregate WARNING says the dashboard's own event loop is the likelier fault.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Generic, TypeVar

import httpx
from shared.mcp_post import mcp_server_base
from shared.streak import KeyedStreaks

from dashboard.data import mcp_client, mcp_fanout
from dashboard.data.mcp_fanout import (
    FANOUT_FAILURE_EXCEPTIONS,
    FanoutFailureKind,
    classify_fanout_failure,
    describe_exc,
)

logger = logging.getLogger(__name__)

T = TypeVar('T')
U = TypeVar('U')

_label_streaks: KeyedStreaks[tuple[str, str, FanoutFailureKind]] = KeyedStreaks(threshold=1)
_aggregate_streaks: KeyedStreaks[tuple[str, frozenset[str]]] = KeyedStreaks(threshold=1)


def reset_probe_streaks() -> None:
    """Forget every open failure run (test/admin hook), as ``mcp_fanout.reset_failure_streaks``."""
    _label_streaks.forget(_label_streaks.tracked_keys)
    _aggregate_streaks.forget(_aggregate_streaks.tracked_keys)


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
    # An exception nobody anticipated is logged with its traceback, so a
    # client-stack defect does not hide behind a degraded reading.
    unanticipated: bool = False


async def _read_one(
    client: httpx.AsyncClient,
    base_url: str,
    tool: str,
    arguments: Mapping[str, object],
    projector: Callable[[object], T],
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
        return _Failed(FanoutFailureKind.UNREACHABLE, exc, unanticipated=True)
    try:
        value = projector(reply)
    except Exception as exc:
        return _Failed(
            FanoutFailureKind.BAD_REPLY, exc, unanticipated=not isinstance(exc, ValueError),
        )
    if value is None:
        return _Failed(FanoutFailureKind.BAD_REPLY, ValueError(f'{tool} projected no value'))
    return value


def _reading(label: str, outcome: object) -> ProbeReading:
    if isinstance(outcome, _Failed):
        return ProbeReading(label, None, outcome.kind, describe_exc(outcome.exc))
    return ProbeReading(label, outcome, None, None)


def _log_label(tool: str, label: str, base_url: str, outcome: object) -> None:
    def ours(key: tuple[str, str, FanoutFailureKind]) -> bool:
        return key[0] == tool and key[1] == label

    if not isinstance(outcome, _Failed):
        open_runs = [key for key in _label_streaks.tracked_keys if ours(key)]
        if open_runs:
            logger.info(
                '%s probe of %s at %s recovered (was %s)',
                tool, label, base_url, ', '.join(sorted(key[2].value for key in open_runs)),
            )
            _label_streaks.forget(open_runs)
        return
    key = (tool, label, outcome.kind)
    _label_streaks.retain(lambda other: not ours(other) or other == key)
    step = _label_streaks.failure(key)
    detail = describe_exc(outcome.exc)
    exc_info = outcome.exc if outcome.unanticipated else None
    if step.fired:
        logger.warning(
            '%s probe of %s at %s failed (%s): %s',
            tool, label, base_url, outcome.kind.value, detail, exc_info=exc_info,
        )
    else:
        logger.debug(
            '%s probe of %s at %s failed (%s, %d consecutive): %s',
            tool, label, base_url, outcome.kind.value, step.count, detail,
        )


def _log_aggregate(
    tool: str, readings: Mapping[str, ProbeReading], per_call_timeout: float,
) -> None:
    labels = frozenset(readings)
    firing = len(labels) >= 2 and all(
        r.failure is FanoutFailureKind.DEADLINE for r in readings.values()
    )
    if not firing:
        _aggregate_streaks.forget(k for k in _aggregate_streaks.tracked_keys if k[0] == tool)
        return
    key = (tool, labels)
    _aggregate_streaks.retain(lambda other: other[0] != tool or other == key)
    step = _aggregate_streaks.failure(key)
    emit = logger.warning if step.fired else logger.debug
    emit(
        '%s: all %d probed projects (%s) hit the %.2fs probe deadline in the same '
        "pass. A real orchestrator outage is per-project, so this points at the "
        "DASHBOARD's own event loop being starved rather than at the orchestrators, "
        'which may be healthy. Look at what is blocking the dashboard event loop '
        'before restarting any orchestrator.',
        tool, len(labels), ', '.join(sorted(labels)), per_call_timeout,
    )


async def probe_escalation_urls(
    client: httpx.AsyncClient,
    urls: Mapping[str, str],
    tool: str,
    arguments: Mapping[str, object],
    projector: Callable[[object], T],
    *,
    per_call_timeout: float,
) -> dict[str, ProbeReading[T]]:
    """Call *tool* on every URL in *urls* concurrently; return ``{label: reading}``.

    *projector* turns a reply into the label's value; any exception it raises
    makes that label a ``BAD_REPLY``. A failure on the wire drops that URL's
    MCP session, so the next probe re-handshakes.
    """
    if not urls:
        return {}
    labels = list(urls)
    base_urls = [mcp_server_base(urls[label]) for label in labels]
    outcomes = await asyncio.gather(*(
        _read_one(client, base_url, tool, arguments, projector, per_call_timeout)
        for base_url in base_urls
    ))
    readings: dict[str, ProbeReading[T]] = {}
    for label, base_url, outcome in zip(labels, base_urls, outcomes, strict=True):
        _log_label(tool, label, base_url, outcome)
        readings[label] = _reading(label, outcome)
    _log_aggregate(tool, readings, per_call_timeout)
    return readings
