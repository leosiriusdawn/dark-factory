"""The update_task write contract: the writer port, its failure, and the landed rule.

``TaskMetadataWriter`` is the ``update_task`` a module is handed to write task
metadata through. ``Scheduler.update_task`` raises ``MetadataWriteFailed`` when
the task store refused the write, answered with no readable tool result, or
could not be reached. ``metadata_write_failure`` is the single rule that reads
an ``update_task`` reply as landed or not (PRD review-all-s10, contract C2).
"""
from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType
from typing import Any, Protocol

from shared.mcp_envelope import EnvelopeParseError, parse_tool_result, write_failure_reason
from shared.task_metadata_wire import MetadataMode

__all__ = ['MetadataWriteFailed', 'TaskMetadataWriter', 'metadata_write_failure']


class TaskMetadataWriter(Protocol):
    """The injected ``update_task``: explicit merge mode; returns None iff the write landed, else raises ``MetadataWriteFailed``."""

    async def __call__(
        self, task_id: str, metadata: dict[str, Any], /, *, metadata_mode: MetadataMode,
    ) -> None: ...


class MetadataWriteFailed(Exception):
    """An ``update_task`` write that did not land, with exactly one cause.

    ``rejection`` is a server reply refusing the write, verbatim; ``envelope``
    is a body that carried no readable tool result (``isError``, a JSON-RPC
    error, an unparseable reply); ``transport`` is the exception the MCP call
    raised. ``reason`` and ``error_type`` derive from that cause.
    """

    def __init__(
        self,
        task_id: str,
        *,
        rejection: Mapping[str, Any] | None = None,
        transport: BaseException | None = None,
        envelope: EnvelopeParseError | None = None,
    ) -> None:
        causes = {'rejection': rejection, 'transport': transport, 'envelope': envelope}
        present = {name: value for name, value in causes.items() if value is not None}
        if len(present) != 1:
            raise ValueError(
                f'MetadataWriteFailed needs exactly one cause of rejection, transport '
                f'or envelope; task {task_id!r} got {present!r}',
            )
        if rejection is not None and write_failure_reason(dict(rejection)) is None:
            raise ValueError(
                f'MetadataWriteFailed: task {task_id!r} rejection {dict(rejection)!r} '
                f'reads as a landed write',
            )
        self._task_id = task_id
        self._rejection = None if rejection is None else MappingProxyType(dict(rejection))
        self._transport = transport
        self._envelope = envelope
        self._reason = self._derive_reason()
        self._error_type = self._derive_error_type()
        super().__init__(task_id, self._reason)

    def _derive_reason(self) -> str:
        if self._rejection is not None:
            reason = write_failure_reason(dict(self._rejection))
            assert reason is not None, '__init__ admits only a rejection that reads as refused'
            return reason
        if self._transport is not None:
            return f'{type(self._transport).__name__}: {self._transport}'
        assert self._envelope is not None
        return f'{self._envelope}: {self._envelope.payload_prefix}'

    def _derive_error_type(self) -> str | None:
        if self._rejection is None:
            return None
        error_type = self._rejection.get('error_type')
        return error_type if isinstance(error_type, str) and error_type else None

    @classmethod
    def refused(cls, task_id: str, reply: Mapping[str, Any]) -> MetadataWriteFailed:
        return cls(task_id, rejection=reply)

    @classmethod
    def unreadable(cls, task_id: str, envelope_error: EnvelopeParseError) -> MetadataWriteFailed:
        return cls(task_id, envelope=envelope_error)

    @classmethod
    def unreachable(cls, task_id: str, exc: BaseException) -> MetadataWriteFailed:
        return cls(task_id, transport=exc)

    @property
    def task_id(self) -> str:
        return self._task_id

    @property
    def reason(self) -> str:
        return self._reason

    @property
    def error_type(self) -> str | None:
        return self._error_type

    @property
    def rejection(self) -> Mapping[str, Any] | None:
        return self._rejection

    @property
    def transport(self) -> BaseException | None:
        return self._transport

    @property
    def envelope(self) -> EnvelopeParseError | None:
        return self._envelope

    def __str__(self) -> str:
        return f'update_task {self._task_id} failed: {self._reason}'

    def __reduce__(self) -> tuple[Any, tuple[Any, ...]]:
        rejection = None if self._rejection is None else dict(self._rejection)
        return (_rebuild, (self._task_id, rejection, self._transport, self._envelope))


def _rebuild(
    task_id: str,
    rejection: dict[str, Any] | None,
    transport: BaseException | None,
    envelope: EnvelopeParseError | None,
) -> MetadataWriteFailed:
    return MetadataWriteFailed(
        task_id, rejection=rejection, transport=transport, envelope=envelope,
    )


def metadata_write_failure(task_id: str, body: Any) -> MetadataWriteFailed | None:
    """The failure *body* reports for *task_id*'s write, or ``None`` iff the write landed.

    *body* is the JSON-RPC body ``Scheduler.dispatch_tool`` returns. It applies
    the same rule as ``shared/src/shared/mcp_envelope.py::tool_write_failure``,
    which answers with prose only; this one keeps the reply and the envelope
    error as structured causes, so a change to either rule belongs in both.
    """
    reply, envelope_error = parse_tool_result(body, None, dict)
    if envelope_error is not None:
        return MetadataWriteFailed.unreadable(task_id, envelope_error)
    assert isinstance(reply, dict), 'parse_tool_result returns a dict when it reports no error'
    if write_failure_reason(reply) is not None:
        return MetadataWriteFailed.refused(task_id, reply)
    return None
