"""Journaled operations: one ``write_ops`` row per operation, one ``backend_ops`` row per backend call, and the event sink they report to.

Every Layer-1 producer journals through :func:`journaled_op`. An exception or
cancellation escaping the body journals a failure naming the exception's class;
:meth:`JournaledOp.fail` records a value failure with its reason verbatim; a
clean exit journals success.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
import uuid
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

from fused_memory.backends.llm_token_usage import TokenMeasurement
from fused_memory.services.write_journal import WriteJournal

if TYPE_CHECKING:
    from fused_memory.models.reconciliation import ReconciliationEvent
    from fused_memory.recon_state.event_buffer import EventBuffer


class JournaledOp:
    """One Layer-1 operation in flight."""

    def __init__(self, write_op_id: str) -> None:
        self._write_op_id = write_op_id
        self._failure: str | None = None
        self.result_summary: dict | str | None = None

    @property
    def write_op_id(self) -> str:
        return self._write_op_id

    @property
    def failure(self) -> str | None:
        return self._failure

    def fail(self, reason: str) -> None:
        """Record that the operation ran and failed without raising."""
        self._failure = reason


@asynccontextmanager
async def journaled_op(
    journal: WriteJournal,
    operation: str,
    params: Mapping[str, Any],
    *,
    source: str,
    kind: str = 'write',
    provenance: str | None = None,
    project_id: str | None,
    agent_id: str | None = None,
    session_id: str | None = None,
    causation_id: str | None = None,
    write_op_id: str | None = None,
) -> AsyncIterator[JournaledOp]:
    op = JournaledOp(write_op_id or str(uuid.uuid4()))
    params_at_entry = dict(params)
    provenance_kwarg = {} if provenance is None else {'provenance': provenance}

    async def journal_exit(
        *, success: bool, error: str | None, result_summary: dict | str | None
    ) -> None:
        await journal.log_write_op(
            write_op_id=op.write_op_id,
            causation_id=causation_id,
            source=source,
            operation=operation,
            project_id=project_id,
            agent_id=agent_id,
            session_id=session_id,
            kind=kind,
            params=params_at_entry,
            result_summary=result_summary,
            success=success,
            error=error,
            **provenance_kwarg,
        )

    try:
        yield op
    except BaseException as exc:
        await journal_exit(
            success=False, error=f'{type(exc).__name__}: {exc}', result_summary=None
        )
        raise
    await journal_exit(
        success=op.failure is None, error=op.failure, result_summary=op.result_summary
    )


def _elapsed_ms_since(started: float) -> float:
    """Milliseconds since a ``time.perf_counter()`` reading, to 3 decimals."""
    return round((time.perf_counter() - started) * 1000, 3)


async def journaled_backend_call(
    journal: WriteJournal,
    *,
    write_op_id: str | None,
    causation_id: str | None,
    backend: str,
    operation: str,
    payload: dict[str, Any],
    coro: Any,
    token_probe: Callable[[], contextlib.AbstractAsyncContextManager[TokenMeasurement]]
    | None = None,
    on_landed: Callable[[], None] | None = None,
) -> Any:
    """Execute a backend call and log to write journal.

    Every backend inherits ``duration_ms`` (the awaited call's wall time,
    on success and failure alike) from this choke point, with no
    per-call-site opt-in. A ``token_probe`` window wraps only the awaited
    call, and the LLM tokens it measured are journaled with the row. A
    probe that fails to open is journaled as this call's failure, and
    ``coro`` is closed unawaited. Only a failed or cancelled BACKEND call
    is journaled as a failure: an interrupted success-row write journals
    nothing rather than a false failure. ``on_landed`` lets a queue
    executor declare the moment its write landed: it runs once the call
    returns, before its success row is journaled.
    """
    measurement = TokenMeasurement()
    started = time.perf_counter()
    try:
        async with (
            token_probe() if token_probe is not None else contextlib.nullcontext(measurement)
        ) as measurement:
            result = await coro
    except (Exception, asyncio.CancelledError) as e:
        if asyncio.iscoroutine(coro):
            coro.close()
        await journal.log_backend_op(
            write_op_id=write_op_id,
            causation_id=causation_id,
            backend=backend,
            operation=operation,
            payload=payload,
            success=False,
            error=f'{type(e).__name__}: {e}',
            duration_ms=_elapsed_ms_since(started),
            llm_tokens=measurement.usage,
            llm_tokens_by_model=measurement.by_model,
        )
        raise
    duration_ms = _elapsed_ms_since(started)
    if on_landed is not None:
        on_landed()
    await journal.log_backend_op(
        write_op_id=write_op_id,
        causation_id=causation_id,
        backend=backend,
        operation=operation,
        payload=payload,
        result_summary=str(result)[:500] if result else None,
        success=True,
        duration_ms=duration_ms,
        llm_tokens=measurement.usage,
        llm_tokens_by_model=measurement.by_model,
    )
    return result


class EventSink:
    """The one holder of the optional reconciliation event buffer; emitting before it is wired is a no-op."""

    def __init__(self) -> None:
        self._buffer: EventBuffer | None = None

    @property
    def buffer(self) -> EventBuffer | None:
        return self._buffer

    def wire(self, buffer: EventBuffer) -> None:
        self._buffer = buffer

    async def emit(self, event: ReconciliationEvent) -> None:
        if self._buffer:
            await self._buffer.push(event)
