"""RootFailureLog: which of a root's tick results reach the log, how often, and with what."""

from __future__ import annotations

import logging
from pathlib import Path

import pytest
from shared.tasks_db_readonly import SqliteStore, TaskDbProblem, TaskDbUnreadable

from dashboard.data.quality_root_tick import RootFailureLog

LOGGER_NAME = 'test_quality_root_tick'
ROOT = Path('/projects/a')
OTHER_ROOT = Path('/projects/b')


@pytest.fixture
def failures(caplog: pytest.LogCaptureFixture) -> RootFailureLog:
    caplog.set_level(logging.DEBUG, logger=LOGGER_NAME)
    return RootFailureLog(logging.getLogger(LOGGER_NAME), 'Sampling failed for %s')


def _store_of(root: Path) -> Path:
    return root / 'runs.db'


def _refusal(root: Path, reason: TaskDbProblem) -> TaskDbUnreadable:
    return TaskDbUnreadable(_store_of(root), reason, SqliteStore.RUNS)


def _records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [record for record in caplog.records if record.name == LOGGER_NAME]


def test_an_absent_store_is_one_line_per_root_without_a_traceback(
    failures: RootFailureLog, caplog: pytest.LogCaptureFixture,
) -> None:
    for _ in range(2):
        for root in (ROOT, OTHER_ROOT):
            failures.note(root, _refusal(root, TaskDbProblem.ABSENT))

    records = _records(caplog)
    assert len(records) == 2
    for root, record in zip((ROOT, OTHER_ROOT), records, strict=True):
        assert record.levelno == logging.WARNING
        assert record.exc_info is None
        assert f'Sampling failed for {root}: ' in record.getMessage()
        assert f'{_store_of(root)}: absent' in record.getMessage()


@pytest.mark.parametrize(
    'ending',
    [
        pytest.param(object(), id='success'),
        pytest.param(_refusal(ROOT, TaskDbProblem.EMPTY_STUB), id='another-refusal'),
    ],
)
def test_any_other_result_ends_the_absence(
    failures: RootFailureLog, caplog: pytest.LogCaptureFixture, ending: object,
) -> None:
    for result in (_refusal(ROOT, TaskDbProblem.ABSENT), ending,
                   _refusal(ROOT, TaskDbProblem.ABSENT)):
        failures.note(ROOT, result)

    absences = [r for r in _records(caplog) if f'{_store_of(ROOT)}: absent' in r.getMessage()]
    assert len(absences) == 2


@pytest.mark.parametrize(
    'failure',
    [
        pytest.param(_refusal(ROOT, TaskDbProblem.EMPTY_STUB), id='another-refusal'),
        pytest.param(TimeoutError(), id='timeout'),
    ],
)
def test_any_other_failure_is_logged_with_its_traceback_every_time(
    failures: RootFailureLog, caplog: pytest.LogCaptureFixture, failure: Exception,
) -> None:
    failures.note(ROOT, failure)
    failures.note(ROOT, failure)

    assert [r.exc_info[1] for r in _records(caplog) if r.exc_info] == [failure, failure]


def test_a_successful_result_logs_nothing(
    failures: RootFailureLog, caplog: pytest.LogCaptureFixture,
) -> None:
    failures.note(ROOT, object())

    assert _records(caplog) == []
