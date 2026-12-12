"""The deferred-suggestion recovery files the queue of done tasks no workflow flushed (task 12181)."""

from __future__ import annotations

import logging
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from orchestrator.artifacts import TaskArtifacts
from orchestrator.deferred_suggestion_recovery import run_recovery_pass
from orchestrator.review_suggestions.deferral import DeferredSuggestion

pytestmark = pytest.mark.medium

_DEFECT = 'explore:20261204T055413:1'
_LOGGER = 'orchestrator.deferred_suggestion_recovery'


def _task_root(base: Path, task_id: str) -> TaskArtifacts:
    TaskArtifacts.task_root_for(base, task_id).mkdir(parents=True)
    return TaskArtifacts.for_task(base / 'lane-1', task_id)


def _queued(base: Path, task_id: str) -> None:
    suggestion = {'description': f'suggestion for {task_id}', 'location': 'src/a.py:3'}
    record = DeferredSuggestion(suggestion, 'abc123').to_record()
    _task_root(base, task_id).append_deferred_suggestions([record])


def _statuses(statuses: dict[str, str], error: Exception | None = None) -> AsyncMock:
    return AsyncMock(return_value=(statuses, error))


def _nothing_live(task_id: str) -> bool:
    return False


async def _run(
    base: Path,
    read_statuses: AsyncMock,
    *,
    is_live=_nothing_live,
    flush: AsyncMock | None = None,
) -> AsyncMock:
    flush = flush or AsyncMock()
    await run_recovery_pass(base, read_statuses=read_statuses, is_live=is_live, flush=flush)
    return flush


def _flushed(flush: AsyncMock) -> list[str]:
    return [call.args[0] for call in flush.await_args_list]


def _recovery_log_args(caplog, level: int) -> list[tuple[object, ...]]:
    """The args of each *level* record the recovery's own logger emitted."""
    logged = []
    for record in caplog.records:
        if record.name == _LOGGER and record.levelno == level:
            assert isinstance(record.args, tuple)
            logged.append(record.args)
    return logged


@pytest.mark.asyncio
class TestRunRecoveryPass:
    @pytest.mark.defect(_DEFECT)
    async def test_a_done_task_with_a_queue_is_flushed_once(self, tmp_path):
        _queued(tmp_path, '7')

        flush = await _run(tmp_path, _statuses({'7': 'done'}))

        assert _flushed(flush) == ['7']

    @pytest.mark.defect(_DEFECT)
    @pytest.mark.parametrize('status', ['blocked', 'pending', 'in-progress', 'cancelled', None])
    async def test_a_task_that_is_not_done_is_not_flushed(self, tmp_path, status):
        _queued(tmp_path, '7')
        statuses = {} if status is None else {'7': status}

        flush = await _run(tmp_path, _statuses(statuses))

        flush.assert_not_awaited()

    @pytest.mark.defect(_DEFECT)
    async def test_a_done_task_a_live_workflow_holds_is_not_flushed(self, tmp_path):
        _queued(tmp_path, '7')

        flush = await _run(tmp_path, _statuses({'7': 'done'}), is_live=lambda tid: tid == '7')

        flush.assert_not_awaited()

    @pytest.mark.defect(_DEFECT)
    async def test_roots_without_a_queue_are_never_flushed_nor_read(self, tmp_path):
        _task_root(tmp_path, '7')
        _task_root(tmp_path, '8').append_deferred_suggestions([])
        read_statuses = _statuses({'7': 'done', '8': 'done'})

        flush = await _run(tmp_path, read_statuses)

        flush.assert_not_awaited()
        read_statuses.assert_not_awaited()

    @pytest.mark.defect(_DEFECT)
    async def test_only_queued_roots_are_read_and_flushed(self, tmp_path):
        _task_root(tmp_path, '7')
        _queued(tmp_path, '8')
        read_statuses = _statuses({'7': 'done', '8': 'done'})

        flush = await _run(tmp_path, read_statuses)

        assert _flushed(flush) == ['8']
        read_statuses.assert_awaited_once_with(['8'])

    @pytest.mark.defect(_DEFECT)
    async def test_a_failed_status_read_flushes_nothing_and_warns(self, tmp_path, caplog):
        _queued(tmp_path, '7')

        with caplog.at_level(logging.WARNING):
            flush = await _run(tmp_path, _statuses({}, RuntimeError('store down')))

        flush.assert_not_awaited()
        assert [args[0] for args in _recovery_log_args(caplog, logging.WARNING)] == [1]

    @pytest.mark.defect(_DEFECT)
    async def test_one_failing_flush_does_not_stop_the_next(self, tmp_path, caplog):
        _queued(tmp_path, '7')
        _queued(tmp_path, '8')

        async def flush_one(task_id: str) -> bool:
            if task_id == '7':
                raise RuntimeError('curator down')
            return True

        flush = AsyncMock(side_effect=flush_one)
        with caplog.at_level(logging.WARNING):
            await _run(tmp_path, _statuses({'7': 'done', '8': 'done'}), flush=flush)

        assert _flushed(flush) == ['7', '8']
        assert [args[0] for args in _recovery_log_args(caplog, logging.WARNING)] == ['7']

    @pytest.mark.defect(_DEFECT)
    async def test_only_drained_queues_are_counted_as_drained(self, tmp_path, caplog):
        _queued(tmp_path, '7')
        _queued(tmp_path, '8')
        flush = AsyncMock(side_effect=lambda task_id: task_id == '8')

        with caplog.at_level(logging.INFO, logger=_LOGGER):
            await _run(tmp_path, _statuses({'7': 'done', '8': 'done'}), flush=flush)

        assert _recovery_log_args(caplog, logging.INFO) == [(1,)]

    @pytest.mark.defect(_DEFECT)
    async def test_an_absent_task_meta_directory_is_a_no_op(self, tmp_path):
        read_statuses = _statuses({})

        flush = await _run(tmp_path / 'missing', read_statuses)

        flush.assert_not_awaited()
        read_statuses.assert_not_awaited()
