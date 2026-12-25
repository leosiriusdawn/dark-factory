"""Consecutive failed resume-row writes file one L1; the next write that lands resolves it (task 13855, INV-4)."""

from __future__ import annotations

from pathlib import Path

import pytest
from escalation.queue import EscalationQueue

from orchestrator.resume_row_faults import (
    RESUME_ROW_FAULT_SENTINEL,
    RESUME_ROW_FAULT_STREAK_LIMIT,
    ResumeRowFaults,
)
from orchestrator.sentinel_l1 import SentinelL1, file_sentinel_l1, resolve_sentinel_l1

_STORE = Path('/project/data/orchestrator/resume_record.db')


class _Recorder:
    def __init__(self) -> None:
        self.filed: list[SentinelL1] = []
        self.resolved: list[str] = []

    def escalate(self, l1: SentinelL1) -> None:
        self.filed.append(l1)

    def resolve(self, sentinel: str, resolution: str) -> None:
        self.resolved.append(sentinel)

    def faults(self) -> ResumeRowFaults:
        return ResumeRowFaults(escalate=self.escalate, resolve=self.resolve)


class _RaisingRecorder(_Recorder):
    def escalate(self, l1: SentinelL1) -> None:
        super().escalate(l1)
        raise RuntimeError('escalation queue is down')

    def resolve(self, sentinel: str, resolution: str) -> None:
        super().resolve(sentinel, resolution)
        raise RuntimeError('escalation queue is down')


def _fail(faults: ResumeRowFaults, times: int, task_id: str = '10') -> None:
    for _ in range(times):
        faults.note_failure(task_id, _STORE, OSError('disk full'))


def test_a_streak_short_of_the_limit_files_nothing() -> None:
    recorder = _Recorder()
    faults = recorder.faults()

    _fail(faults, RESUME_ROW_FAULT_STREAK_LIMIT - 1)

    assert recorder.filed == []


def test_the_limit_files_one_l1_naming_the_last_task_the_store_and_the_error() -> None:
    recorder = _Recorder()
    faults = recorder.faults()
    _fail(faults, RESUME_ROW_FAULT_STREAK_LIMIT - 1)

    faults.note_failure('42', _STORE, OSError('disk full'))

    [l1] = recorder.filed
    assert l1.sentinel == RESUME_ROW_FAULT_SENTINEL
    assert l1.category == 'infra_issue'
    assert str(RESUME_ROW_FAULT_STREAK_LIMIT) in l1.summary
    assert 'task 42' in l1.detail
    assert str(_STORE) in l1.detail
    assert 'disk full' in l1.detail


def test_a_write_that_lands_breaks_the_streak() -> None:
    recorder = _Recorder()
    faults = recorder.faults()

    _fail(faults, RESUME_ROW_FAULT_STREAK_LIMIT - 1)
    faults.note_success()
    _fail(faults, RESUME_ROW_FAULT_STREAK_LIMIT - 1)

    assert recorder.filed == []


def test_a_long_streak_files_again_only_at_each_multiple_of_the_limit() -> None:
    recorder = _Recorder()
    faults = recorder.faults()

    _fail(faults, 3 * RESUME_ROW_FAULT_STREAK_LIMIT - 1)

    assert len(recorder.filed) == 2


def test_the_first_landed_write_resolves_once_what_an_earlier_process_left_open() -> None:
    recorder = _Recorder()
    faults = recorder.faults()

    faults.note_success()
    faults.note_success()

    assert recorder.resolved == [RESUME_ROW_FAULT_SENTINEL]


def test_a_landed_write_after_a_filed_streak_resolves_it() -> None:
    recorder = _Recorder()
    faults = recorder.faults()
    faults.note_success()

    _fail(faults, RESUME_ROW_FAULT_STREAK_LIMIT)
    faults.note_success()

    assert len(recorder.filed) == 1
    assert recorder.resolved == [RESUME_ROW_FAULT_SENTINEL, RESUME_ROW_FAULT_SENTINEL]


def test_a_failing_escalation_queue_never_raises() -> None:
    recorder = _RaisingRecorder()
    faults = recorder.faults()

    _fail(faults, RESUME_ROW_FAULT_STREAK_LIMIT)
    faults.note_success()

    assert (len(recorder.filed), len(recorder.resolved)) == (1, 1)


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


def test_a_long_streak_leaves_one_pending_l1_and_a_landed_write_clears_it(
    queue: EscalationQueue,
) -> None:
    faults = ResumeRowFaults(
        escalate=lambda l1: file_sentinel_l1(queue, l1),
        resolve=lambda sentinel, resolution: resolve_sentinel_l1(queue, sentinel, resolution),
    )

    _fail(faults, 4 * RESUME_ROW_FAULT_STREAK_LIMIT)

    assert len(queue.get_by_task(RESUME_ROW_FAULT_SENTINEL, status='pending')) == 1

    faults.note_success()

    assert queue.get_by_task(RESUME_ROW_FAULT_SENTINEL, status='pending') == []
