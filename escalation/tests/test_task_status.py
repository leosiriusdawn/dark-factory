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
    RecordedReads,
    TaskStatusUnavailable,
    blocking_task_status,
    read_task_status,
    within_budget,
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


class _Clock:
    """A clock that reads *now* until a test moves it."""

    def __init__(self) -> None:
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


class TestWithinBudget:
    """One deadline over a corroboration's reads, checked as each read would start."""

    @staticmethod
    def _recording(asked: list[str]):
        def read(task_id: str) -> str | None:
            asked.append(task_id)
            return 'done'

        return read

    def test_reads_before_the_deadline_reach_the_store(self) -> None:
        clock, asked = _Clock(), []
        read = within_budget(self._recording(asked), budget_s=20.0, clock=clock)
        clock.now += 19.9

        assert read('7') == 'done'
        assert asked == ['7']

    def test_a_read_that_would_start_at_the_deadline_raises_without_reading(self) -> None:
        clock, asked = _Clock(), []
        read = within_budget(self._recording(asked), budget_s=20.0, clock=clock)
        assert read('7') == 'done'
        clock.now += 20.0

        with pytest.raises(TimeoutError, match="20.0 s.*'8'"):
            read('8')
        assert asked == ['7']

    def test_the_deadline_is_set_when_the_budget_is_made(self) -> None:
        clock, asked = _Clock(), []
        clock.now += 1000.0
        read = within_budget(self._recording(asked), budget_s=20.0, clock=clock)

        assert read('7') == 'done'


class TestRecordedReads:
    """One call's task-store reads, replayable later without touching the store (task 8477)."""

    @staticmethod
    def _answers(answers: dict[str, str | None], asked: list[str]):
        def read(task_id: str) -> str | None:
            asked.append(task_id)
            return answers[task_id]

        return read

    def test_read_asks_the_lookup_once_per_id_and_returns_its_answer(self) -> None:
        asked: list[str] = []
        reads = RecordedReads(self._answers({'7': 'done', '8': None}, asked))

        assert reads.read('7') == 'done'
        assert reads.read('8') is None
        assert reads.read('7') == 'done'
        assert reads.read('8') is None
        assert asked == ['7', '8']

    def test_replay_answers_a_read_id_without_calling_the_lookup(self) -> None:
        asked: list[str] = []
        reads = RecordedReads(self._answers({'7': 'done', '8': None}, asked))
        reads.read('7')
        reads.read('8')

        assert reads.replay('7') == 'done'
        assert reads.replay('8') is None
        assert asked == ['7', '8']

    def test_replay_of_an_id_never_read_raises(self) -> None:
        asked: list[str] = []
        reads = RecordedReads(self._answers({'7': 'done'}, asked))

        with pytest.raises(TaskStatusUnavailable, match="'9'"):
            reads.replay('9')
        assert asked == []

    def test_a_failed_read_propagates_and_is_not_recorded(self) -> None:
        def broken(task_id: str) -> str | None:
            raise TimeoutError(f'store did not answer for {task_id!r}')

        reads = RecordedReads(broken)

        with pytest.raises(TimeoutError):
            reads.read('7')
        with pytest.raises(TaskStatusUnavailable, match="'7'"):
            reads.replay('7')


def test_terminal_task_statuses_are_done_and_cancelled() -> None:
    assert frozenset({'done', 'cancelled'}) == TERMINAL_TASK_STATUSES
