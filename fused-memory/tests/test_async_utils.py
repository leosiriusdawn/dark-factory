"""Tests for fused_memory.utils.async_utils."""
from __future__ import annotations

import asyncio
import contextvars
import logging
import threading

import pytest
from _fm_helpers import LoopFreedomProbe

from fused_memory.utils.async_utils import (
    ThreadStartError,
    gather_collect,
    gather_or_raise,
    propagate_cancellations,
    run_to_completion_in_thread,
)

_WAIT_SECONDS = 30.0
_HELD_CANCELLATION_WINDOW_SECONDS = 0.2


async def _ok(v):
    """Coroutine factory: resolves to *v*."""
    return v


async def _raise(exc):
    """Coroutine factory: raises *exc*."""
    raise exc


class TestPropagateCancellations:
    """Unit tests for propagate_cancellations().

    All tests are synchronous — propagate_cancellations is a sync guard helper
    that inspects already-settled gather() results.
    """

    def test_empty_sequence_returns_none(self) -> None:
        """Empty results list: no exception, returns None."""
        result = propagate_cancellations([])
        assert result is None

    def test_normal_values_return_none(self) -> None:
        """Sequence of plain values (int, str, None, dict): no raise, returns None."""
        result = propagate_cancellations([0, 'x', None, {'k': 1}])
        assert result is None

    def test_single_cancelled_error_raises(self) -> None:
        """Single CancelledError: must be re-raised."""
        exc = asyncio.CancelledError()
        with pytest.raises(asyncio.CancelledError) as exc_info:
            propagate_cancellations([exc])
        assert exc_info.value is exc

    def test_single_keyboard_interrupt_raises(self) -> None:
        """Single KeyboardInterrupt: must be re-raised."""
        exc = KeyboardInterrupt()
        with pytest.raises(KeyboardInterrupt) as exc_info:
            propagate_cancellations([exc])
        assert exc_info.value is exc

    def test_single_system_exit_raises(self) -> None:
        """Single SystemExit: must be re-raised."""
        exc = SystemExit(0)
        with pytest.raises(SystemExit) as exc_info:
            propagate_cancellations([exc])
        assert exc_info.value is exc

    def test_single_runtime_error_returns_none(self) -> None:
        """RuntimeError is an Exception subclass — helper must NOT raise it."""
        result = propagate_cancellations([RuntimeError('boom')])
        assert result is None

    def test_runtime_error_then_cancelled_error_raises_cancelled(self) -> None:
        """[RuntimeError, CancelledError]: cancellation takes precedence over position.

        The helper scans the full sequence for bare-BaseException; even though
        RuntimeError appears first, CancelledError (not an Exception) must win.
        """
        runtime_err = RuntimeError('boom')
        cancelled = asyncio.CancelledError()
        with pytest.raises(asyncio.CancelledError) as exc_info:
            propagate_cancellations([runtime_err, cancelled])
        assert exc_info.value is cancelled

    def test_cancelled_error_then_runtime_error_raises_cancelled(self) -> None:
        """[CancelledError, RuntimeError]: cancellation-before-exception case."""
        cancelled = asyncio.CancelledError()
        runtime_err = RuntimeError('boom')
        with pytest.raises(asyncio.CancelledError) as exc_info:
            propagate_cancellations([cancelled, runtime_err])
        assert exc_info.value is cancelled

    def test_two_cancelled_errors_raises_first(self) -> None:
        """Two CancelledErrors: the FIRST one (by position) is raised — identity check."""
        first = asyncio.CancelledError()
        second = asyncio.CancelledError()
        with pytest.raises(asyncio.CancelledError) as exc_info:
            propagate_cancellations([first, second])
        assert exc_info.value is first

    def test_value_error_and_keyboard_interrupt_raises_keyboard_interrupt(self) -> None:
        """[ValueError, KeyboardInterrupt]: KeyboardInterrupt wins (bare BaseException)."""
        value_err = ValueError('bad value')
        ki = KeyboardInterrupt()
        with pytest.raises(KeyboardInterrupt) as exc_info:
            propagate_cancellations([value_err, ki])
        assert exc_info.value is ki

    def test_tuple_input_accepted(self) -> None:
        """Helper accepts tuple input (Sequence, not just list)."""
        exc = asyncio.CancelledError()
        with pytest.raises(asyncio.CancelledError) as exc_info:
            propagate_cancellations((exc,))
        assert exc_info.value is exc

    def test_tuple_no_cancellation_returns_none(self) -> None:
        """Tuple with only normal values: returns None."""
        result = propagate_cancellations((0, 'x', RuntimeError('ok')))
        assert result is None

    def test_none_values_in_list_do_not_raise(self) -> None:
        """None is not a BaseException — must not trip the isinstance guard."""
        result = propagate_cancellations([None, None, None])
        assert result is None


class TestGatherCollect:
    """Unit tests for gather_collect().

    gather_collect awaits asyncio.gather(*coros, return_exceptions=True), runs
    Pass 1 (propagate_cancellations) on the results, and returns the per-item
    value-or-Exception list for the caller to classify (rebuild_entity_summaries
    / context_assembler / best-effort-sweep semantics).
    """

    @pytest.mark.asyncio
    async def test_happy_path_returns_values_in_order(self) -> None:
        """All coroutines succeed: results returned in input order."""
        result = await gather_collect([_ok(1), _ok(2), _ok(3)])
        assert result == [1, 2, 3]

    @pytest.mark.asyncio
    async def test_empty_iterable_returns_empty_list(self) -> None:
        """Empty input: gather_collect returns an empty list."""
        result = await gather_collect([])
        assert result == []

    @pytest.mark.asyncio
    async def test_per_item_exception_tolerated_and_returned(self) -> None:
        """A captured ordinary Exception is returned in place, not raised."""
        err = ValueError('boom')
        result = await gather_collect([_ok(1), _raise(err), _ok(3)])
        assert result[0] == 1
        assert result[1] is err
        assert result[2] == 3

    @pytest.mark.asyncio
    async def test_captured_cancellation_propagates(self) -> None:
        """A captured CancelledError re-raises (Pass 1) before the list returns."""
        with pytest.raises(asyncio.CancelledError):
            await gather_collect(
                [_ok(1), _raise(asyncio.CancelledError()), _raise(ValueError('boom'))]
            )


class TestGatherOrRaise:
    """Unit tests for gather_or_raise().

    gather_or_raise awaits asyncio.gather(*coros, return_exceptions=True), runs
    Pass 1 (propagate_cancellations), and then — if any ordinary Exception was
    captured — logs EVERY captured Exception at WARNING and raises the
    positionally-first one (the get_entity semantics). Otherwise it returns the
    plain results list.
    """

    @pytest.mark.asyncio
    async def test_happy_path_returns_values(self) -> None:
        """All coroutines succeed: results returned, nothing logged or raised."""
        result = await gather_or_raise([_ok(1), _ok(2)], label='op')
        assert result == [1, 2]

    @pytest.mark.asyncio
    async def test_logs_all_then_raises_first(self, caplog) -> None:
        """Every captured Exception is logged at WARNING; the first one raises."""
        first = ValueError('boom1')
        second = RuntimeError('boom2')
        with (
            caplog.at_level('WARNING', logger='fused_memory.utils.async_utils'),
            pytest.raises(ValueError) as exc_info,
        ):
            await gather_or_raise(
                [_ok(1), _raise(first), _raise(second)], label='op'
            )
        assert exc_info.value is first
        warning_records = [r for r in caplog.records if r.levelname == 'WARNING']
        assert len(warning_records) == 2, (
            f'Expected exactly 2 WARNINGs (one per captured Exception); '
            f'got {len(warning_records)}: {[r.message for r in warning_records]}'
        )
        messages = [r.message for r in warning_records]
        assert all('op' in m for m in messages)
        assert any(repr(first) in m or str(first) in m for m in messages)
        assert any(repr(second) in m or str(second) in m for m in messages)

    @pytest.mark.asyncio
    async def test_cancellation_short_circuits_pass_2(self, caplog) -> None:
        """A captured CancelledError re-raises before any Pass-2 logging."""
        with (
            caplog.at_level('WARNING', logger='fused_memory.utils.async_utils'),
            pytest.raises(asyncio.CancelledError),
        ):
            await gather_or_raise(
                [
                    _ok(1),
                    _raise(ValueError('boom')),
                    _raise(asyncio.CancelledError()),
                ],
                label='op',
            )
        warning_records = [r for r in caplog.records if r.levelname == 'WARNING']
        assert len(warning_records) == 0, (
            f'Pass 1 must short-circuit before any Pass-2 logging; '
            f'got {len(warning_records)}: {[r.message for r in warning_records]}'
        )


class TestRunToCompletionInThread:
    """run_to_completion_in_thread runs a blocking callable on its own thread.

    A cancellation of the awaiter is held until the call finishes, then
    re-raised, which is what separates it from asyncio.to_thread.
    """

    @pytest.mark.asyncio
    async def test_returns_the_callables_result(self) -> None:
        def _add(a, *, b):
            return a + b

        assert await run_to_completion_in_thread(_add, 1, b=2) == 3

    @pytest.mark.asyncio
    async def test_reraises_the_callables_exception_unchanged(self) -> None:
        err = ValueError('boom')

        def _raise():
            raise err

        with pytest.raises(ValueError) as exc_info:
            await run_to_completion_in_thread(_raise)
        assert exc_info.value is err

    @pytest.mark.asyncio
    async def test_the_callable_runs_in_a_copy_of_the_awaiters_context(self) -> None:
        seen = contextvars.ContextVar('seen', default='unset')
        seen.set('set by the awaiter')

        def _read_and_overwrite():
            observed = seen.get()
            seen.set('set by the callable')
            return observed

        assert await run_to_completion_in_thread(_read_and_overwrite) == 'set by the awaiter'
        assert seen.get() == 'set by the awaiter'

    @pytest.mark.asyncio
    async def test_a_thread_that_cannot_start_raises_thread_start_error(self, monkeypatch) -> None:
        refusal = RuntimeError("can't start new thread")
        called: list[bool] = []

        def _refuse(_thread):
            raise refusal

        monkeypatch.setattr(threading.Thread, 'start', _refuse)
        with pytest.raises(ThreadStartError) as exc_info:
            await run_to_completion_in_thread(called.append, True)
        assert exc_info.value.__cause__ is refusal
        assert called == []

    @pytest.mark.asyncio
    async def test_runs_on_a_non_daemon_thread_and_leaves_the_loop_free(self) -> None:
        probe = LoopFreedomProbe()
        loop_thread = threading.get_ident()

        def _work():
            probe.block()
            return threading.get_ident(), threading.current_thread().daemon

        ran_on, daemon = await run_to_completion_in_thread(_work)
        assert ran_on != loop_thread
        assert daemon is False
        probe.assert_loop_stayed_free()

    @pytest.mark.asyncio
    async def test_a_cancellation_waits_for_the_call_then_propagates(self) -> None:
        started, release, finished = threading.Event(), threading.Event(), threading.Event()

        def _work():
            started.set()
            release.wait(_WAIT_SECONDS)
            finished.set()

        task = asyncio.create_task(run_to_completion_in_thread(_work))
        try:
            assert await asyncio.to_thread(started.wait, _WAIT_SECONDS)
            task.cancel()
            await asyncio.wait({task}, timeout=_HELD_CANCELLATION_WINDOW_SECONDS)
            assert not task.done()
            assert not finished.is_set()
            task.cancel()
            await asyncio.wait({task}, timeout=_HELD_CANCELLATION_WINDOW_SECONDS)
            assert not task.done()
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert finished.is_set()

    @pytest.mark.asyncio
    async def test_a_cancellation_already_pending_does_not_prevent_the_call(self) -> None:
        finished = threading.Event()

        async def _cancelled_then_awaits():
            this_task = asyncio.current_task()
            assert this_task is not None
            this_task.cancel()
            await run_to_completion_in_thread(finished.set)

        with pytest.raises(asyncio.CancelledError):
            await asyncio.create_task(_cancelled_then_awaits())
        assert finished.is_set()

    @pytest.mark.asyncio
    async def test_an_exception_raised_while_a_cancellation_is_held_is_logged(self, caplog) -> None:
        started, release = threading.Event(), threading.Event()

        def _work():
            started.set()
            release.wait(_WAIT_SECONDS)
            raise ValueError('raised while a cancellation was held')

        with caplog.at_level(logging.ERROR, logger='fused_memory.utils.async_utils'):
            task = asyncio.create_task(run_to_completion_in_thread(_work))
            try:
                assert await asyncio.to_thread(started.wait, _WAIT_SECONDS)
                task.cancel()
            finally:
                release.set()
            with pytest.raises(asyncio.CancelledError):
                await task

        logged = [r for r in caplog.records if r.exc_info]
        assert len(logged) == 1
        assert logged[0].levelno == logging.ERROR
        assert isinstance(logged[0].exc_info[1], ValueError)

    def test_asyncio_run_returns_only_after_a_cancelled_call_has_finished(self) -> None:
        started, release, finished = threading.Event(), threading.Event(), threading.Event()
        in_flight: list[asyncio.Task] = []
        finished_when_run_returned: list[bool] = []

        def _work():
            started.set()
            release.wait(_WAIT_SECONDS)
            finished.set()

        async def _main():
            in_flight.append(asyncio.create_task(run_to_completion_in_thread(_work)))
            await asyncio.to_thread(started.wait, _WAIT_SECONDS)

        def _run():
            asyncio.run(_main())
            finished_when_run_returned.append(finished.is_set())

        runner = threading.Thread(target=_run, daemon=True)
        runner.start()
        try:
            assert started.wait(_WAIT_SECONDS)
            runner.join(0.5)
            assert runner.is_alive()
        finally:
            release.set()
        runner.join(_WAIT_SECONDS)
        assert finished_when_run_returned == [True]
