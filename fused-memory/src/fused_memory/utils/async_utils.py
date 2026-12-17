"""Async utility helpers for asyncio patterns used across fused-memory.

It serves two purposes:

* The two-tier convention for ``asyncio.gather(return_exceptions=True)``
  callsites, described below.
* :func:`run_to_completion_in_thread`, which runs blocking work off the event
  loop and, unlike ``asyncio.to_thread``, holds a cancellation of its awaiter
  until that work has finished.

Convention: two-tier check for asyncio.gather(return_exceptions=True) callsites
=================================================================================
When a caller uses ``asyncio.gather(*coros, return_exceptions=True)``, both
ordinary Exceptions and bare BaseExceptions (CancelledError, KeyboardInterrupt,
SystemExit) are captured as result values rather than raised immediately.

The standard two-tier guard pattern separates these concerns:

  Pass 1 (delegated to :func:`propagate_cancellations`):
      Re-raise the first bare BaseException (cancellation signal) found in the
      results.  This must happen BEFORE any per-result logging or accumulation,
      so that structured-concurrency shutdown signals are never silently swallowed.

  Pass 2 (choose a named policy, or implement inline for a bespoke site):
      Handle regular Exception subclasses according to local semantics. Two
      shared, named Pass-2 policies cover the common cases:
        - :func:`gather_or_raise`: log every captured Exception at WARNING,
          then raise the positionally-first one (the ``MemoryService.get_entity``
          semantics).
        - :func:`gather_collect`: return the per-item value-or-Exception list
          for the caller to classify (the ``GraphitiBackend.rebuild_entity_summaries``
          / ``ContextAssembler.assemble`` / best-effort-sweep semantics).

  For a rare bespoke site that doesn't fit either named policy,
  :func:`propagate_cancellations` remains exported so Pass 1 can still be
  called directly ahead of hand-rolled Pass-2 logic.
"""
from __future__ import annotations

import asyncio
import contextvars
import functools
import logging
import threading
from collections.abc import Awaitable, Callable, Iterable, Sequence
from typing import Any, ParamSpec, TypeVar

logger = logging.getLogger(__name__)

_T = TypeVar('_T')
_P = ParamSpec('_P')


def propagate_cancellations(results: Sequence[Any]) -> None:  # Sequence, not list: callers may wrap/slice gather's return value
    """Re-raise the first bare BaseException found in *results*, if any.

    This is Pass 1 of the two-tier check convention for
    ``asyncio.gather(return_exceptions=True)`` callsites.  Call it immediately
    after gather returns, before any per-result logging or accumulation, to
    ensure that structured-concurrency signals (CancelledError, KeyboardInterrupt,
    SystemExit) are never silently converted into per-item errors.

    Args:
        results: The list (or other Sequence) returned by
            ``asyncio.gather(..., return_exceptions=True)``.  Non-exception
            values are ignored.

    Returns:
        None — always.  If a bare BaseException is found it is raised instead
        of returned.

    Raises:
        BaseException: The first element of *results* that is an instance of
            ``BaseException`` but NOT an instance of ``Exception``.  In CPython
            3.8+ this means: ``asyncio.CancelledError``, ``KeyboardInterrupt``,
            ``SystemExit``, and any other direct BaseException subclass that is
            not also an Exception subclass.

    Note on Python's exception hierarchy:
        In Python 3.8, ``asyncio.CancelledError`` was moved from being a
        subclass of ``Exception`` to a direct subclass of ``BaseException``.
        This makes the ``not isinstance(r, Exception)`` guard the correct way to
        distinguish cancellation signals from application-level errors — the same
        pattern used by asyncio internals (e.g. ``Task.__step``).
    """
    for r in results:
        if isinstance(r, BaseException) and not isinstance(r, Exception):
            raise r


async def gather_collect(coros: Iterable[Awaitable[Any]]) -> list:
    """Gather *coros*, then return per-item value-or-Exception for the caller.

    This is the "collect" Pass-2 policy: after Pass 1
    (:func:`propagate_cancellations`) confirms no bare BaseException (cancellation
    signal) was captured, the raw per-item results — values and captured
    Exceptions alike — are returned as-is for the caller to classify (e.g. via
    ``isinstance(r, Exception)`` accumulation). This matches the semantics used
    by ``GraphitiBackend.rebuild_entity_summaries``, ``ContextAssembler.assemble``,
    and best-effort sweep sites.

    Args:
        coros: An iterable of awaitables to gather.

    Returns:
        The list returned by ``asyncio.gather(*coros, return_exceptions=True)``,
        in input order — each element is either the coroutine's result value or
        the Exception it raised.

    Raises:
        BaseException: If any coroutine raises a bare BaseException (cancellation
            signal), it is re-raised via Pass 1 (:func:`propagate_cancellations`)
            before this function returns, i.e. before any Pass-2 accumulation.
    """
    results = await asyncio.gather(*coros, return_exceptions=True)
    propagate_cancellations(results)
    return results


async def gather_or_raise(
    coros: Iterable[Awaitable[Any]],
    *,
    label: str,
    logger: logging.Logger = logger,
) -> list:
    """Gather *coros*; log every captured Exception, then raise the first.

    This is the "log-all-then-raise-first" Pass-2 policy (the
    ``MemoryService.get_entity`` semantics): after Pass 1
    (:func:`propagate_cancellations`) confirms no bare BaseException
    (cancellation signal) was captured, every captured ordinary Exception is
    logged at WARNING — so no failure is silently dropped — and then the
    positionally-first Exception (input/gather order) is raised.

    Args:
        coros: An iterable of awaitables to gather.
        label: Required operation name, prefixed onto each WARNING log line
            (e.g. ``'get_entity'``), so call sites remain identifiable in logs.
        logger: Logger to use for the WARNING lines. Defaults to this module's
            logger; inject a different logger for deterministic test capture.

    Returns:
        The list returned by ``asyncio.gather(*coros, return_exceptions=True)``,
        in input order, if no Exception was captured.

    Raises:
        BaseException: If any coroutine raises a bare BaseException (cancellation
            signal), it is re-raised via Pass 1 (:func:`propagate_cancellations`)
            before this function returns, i.e. before any Pass-2 logging.
        Exception: The positionally-first captured Exception, once every
            captured Exception has been logged at WARNING.
    """
    results = await asyncio.gather(*coros, return_exceptions=True)
    propagate_cancellations(results)
    first_exc = next((r for r in results if isinstance(r, Exception)), None)
    if first_exc is not None:
        for r in results:
            if isinstance(r, Exception):
                logger.warning('%s: %s: %s', label, type(r).__name__, r)
        raise first_exc
    return results


class ThreadStartError(RuntimeError):
    """:func:`run_to_completion_in_thread` could not start a thread, so *fn* never ran."""


async def run_to_completion_in_thread(
    fn: Callable[_P, _T], /, *args: _P.args, **kwargs: _P.kwargs,
) -> _T:
    """Run blocking *fn* on its own thread, and wait for it even when cancelled.

    As with ``asyncio.to_thread``, *fn* runs in a copy of the awaiter's
    context. Unlike it, a cancellation of the awaiter is held until *fn*
    finishes, then re-raised; an exception *fn* raised meanwhile is logged.
    ``asyncio.to_thread``'s cancelled awaiter abandons the work, and drops it
    entirely if it has not started. ``asyncio.run``'s shutdown cancels and
    then gathers every task, so it too waits for *fn*. Only a hard process
    exit stops *fn*: ``os._exit`` (``server/main.py::main`` after
    ``asyncio.run``, and its force-exit watchdog) or SIGKILL.

    A held cancellation therefore delays, by as long as *fn* still runs, its
    awaiter, any ``asyncio.timeout`` enclosing it, and at shutdown the process
    until that watchdog fires. The recon cycle deadline is one such timeout:
    ``reconciliation/harness.py::ReconciliationHarness._run_bounded_full_cycle``
    wraps ``run_full_cycle``, whose failure filing and config-dir GC run here.
    *fn*'s own duration is the only bound, so a caller states what it is.

    Raises :class:`ThreadStartError`, without running *fn*, when no thread
    can be started.
    """
    loop = asyncio.get_running_loop()
    done: asyncio.Future[_T] = loop.create_future()
    name = getattr(fn, '__qualname__', repr(fn))
    context = contextvars.copy_context()

    def _run() -> None:
        error: BaseException | None = None
        settle: Callable[[], None]
        try:
            result = context.run(fn, *args, **kwargs)
        except BaseException as exc:
            error = exc
            settle = functools.partial(done.set_exception, exc)
        else:
            settle = functools.partial(done.set_result, result)
        try:
            loop.call_soon_threadsafe(settle)
        except RuntimeError:
            _log_unreturned_error(name, error, 'its event loop has closed')

    worker = threading.Thread(target=_run, name=f'run-to-completion:{name}', daemon=False)
    try:
        worker.start()
    except RuntimeError as exc:
        raise ThreadStartError(f'could not start a thread to run {name}') from exc
    held: asyncio.CancelledError | None = None
    while not done.done():
        try:
            await asyncio.wait((done,))
        except asyncio.CancelledError as cancellation:
            if held is None:
                held = cancellation
    if held is not None:
        _log_unreturned_error(name, done.exception(), 'a cancellation of its awaiter takes precedence')
        raise held
    return done.result()


def _log_unreturned_error(name: str, error: BaseException | None, why: str) -> None:
    if error is not None:
        logger.error('%s raised, but %s', name, why, exc_info=error)
