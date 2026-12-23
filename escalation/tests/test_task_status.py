"""The escalation package's read of a task's status from the task store (task 9765).

``escalation.task_status`` is the port the corroborated policy rows read through
(``escalation/src/escalation/authority.py::corroboration_refusal``): an async
lookup bounded by a deadline, bridged to the blocking call a sync tool makes
from FastMCP's worker thread, and refusing (raising) whenever it cannot answer.
"""

from __future__ import annotations

import asyncio

import anyio
import anyio.to_thread
import pytest
from shared.testing_virtual_clock import virtual_clock_test

from escalation.task_status import (
    TERMINAL_TASK_STATUSES,
    TaskStatusUnavailable,
    blocking_task_status,
    read_task_status,
)


def _answering(status: str | None, asked: list[str]):
    async def lookup(task_id: str) -> str | None:
        asked.append(task_id)
        return status

    return lookup


async def _never_answers(task_id: str) -> str | None:
    await asyncio.Event().wait()
    raise AssertionError('unreachable: the event is never set')


class TestReadTaskStatus:
    @virtual_clock_test
    async def test_returns_the_lookups_answer_for_the_task_id(self) -> None:
        asked: list[str] = []

        assert await read_task_status(_answering('done', asked), '7', timeout_s=5.0) == 'done'
        assert asked == ['7']

    @virtual_clock_test
    async def test_a_lookup_that_never_answers_times_out_at_the_deadline(self) -> None:
        loop = asyncio.get_running_loop()
        started = loop.time()

        with pytest.raises(TimeoutError):
            await read_task_status(_never_answers, '7', timeout_s=5.0)

        assert loop.time() - started == pytest.approx(5.0)


class TestBlockingTaskStatus:
    @pytest.mark.asyncio
    async def test_worker_thread_read_returns_the_lookups_answer(self) -> None:
        asked: list[str] = []
        read = blocking_task_status(_answering('pending', asked))

        assert await anyio.to_thread.run_sync(read, '7') == 'pending'
        assert asked == ['7']

    @pytest.mark.asyncio
    async def test_worker_thread_read_returns_none_for_no_such_task(self) -> None:
        read = blocking_task_status(_answering(None, []))

        assert await anyio.to_thread.run_sync(read, '7') is None

    def test_no_lookup_wired_raises_naming_the_task(self) -> None:
        read = blocking_task_status(None)

        with pytest.raises(TaskStatusUnavailable) as excinfo:
            read('604')

        message = str(excinfo.value)
        assert "'604'" in message
        assert 'no task-status lookup is wired' in message

    @pytest.mark.asyncio
    async def test_a_read_on_the_event_loop_thread_raises_instead_of_answering(self) -> None:
        asked: list[str] = []
        read = blocking_task_status(_answering('done', asked))

        # anyio refuses with NoEventLoopError, a RuntimeError, as TaskStatusUnavailable is.
        with pytest.raises(RuntimeError):
            read('7')
        assert asked == []


def test_terminal_task_statuses_are_done_and_cancelled() -> None:
    assert frozenset({'done', 'cancelled'}) == TERMINAL_TASK_STATUSES
