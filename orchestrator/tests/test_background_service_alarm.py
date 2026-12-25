"""Tests for orchestrator.background_service_alarm: the harness's one
FailureStreakPort, which files a per-service sentinel L1 when a
BackgroundService reports a failure streak and resolves it (and its watcher
wrappers) at the service's next healthy pass, over a real escalation queue.
"""

from __future__ import annotations

import logging
from pathlib import Path

import pytest
from escalation.categories import EscalationCategory
from escalation.filing import SentinelSubject, subject_for
from escalation.models import Escalation, Sentinel
from escalation.queue import EscalationQueue

from orchestrator.background_service_alarm import (
    BACKGROUND_SERVICE_ROLE,
    BackgroundServiceAlarm,
    failing_sentinel,
)

pytestmark = pytest.mark.medium

REAPER = 'orphan-l0-reaper'


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


def _alarm(queue: EscalationQueue | None) -> BackgroundServiceAlarm:
    return BackgroundServiceAlarm(queue_provider=lambda: queue)


def _filed(queue: EscalationQueue, name: str) -> list[Escalation]:
    return queue.get_by_task(failing_sentinel(name), status='pending')


def test_a_streak_files_one_l1_under_the_services_sentinel(queue: EscalationQueue) -> None:
    _alarm(queue).on_streak(REAPER, 5, RuntimeError('poison record 77'))

    [record] = _filed(queue, REAPER)
    assert record.level == 1
    assert record.category == EscalationCategory.BACKGROUND_SERVICE_FAILING
    assert record.agent_role == BACKGROUND_SERVICE_ROLE
    for fragment in (REAPER, '5', 'RuntimeError', 'poison record 77'):
        assert fragment in record.summary
    assert subject_for(record.task_id) == SentinelSubject(Sentinel.BACKGROUND_SERVICE_FAILING, REAPER)


def test_a_second_streak_while_the_first_is_open_files_nothing(queue: EscalationQueue) -> None:
    alarm = _alarm(queue)
    alarm.on_streak(REAPER, 5, RuntimeError('poison record 77'))

    alarm.on_streak(REAPER, 5, RuntimeError('poison record 77'))

    assert len(_filed(queue, REAPER)) == 1


def test_recovery_resolves_only_that_services_l1(queue: EscalationQueue) -> None:
    alarm = _alarm(queue)
    alarm.on_streak(REAPER, 5, RuntimeError('poison record 77'))
    alarm.on_streak('known-red-tick', 5, OSError('disk'))
    [l1] = _filed(queue, REAPER)

    alarm.on_recovered(REAPER)

    resolved = queue.get(l1.id)
    assert resolved is not None
    assert resolved.status == 'resolved'
    assert resolved.resolved_by == BACKGROUND_SERVICE_ROLE
    assert len(_filed(queue, 'known-red-tick')) == 1


def test_a_fresh_alarm_resolves_the_l1_a_predecessor_left_open(tmp_path: Path) -> None:
    _alarm(EscalationQueue(tmp_path / 'esc')).on_streak(REAPER, 5, RuntimeError('poison record 77'))
    restarted = EscalationQueue(tmp_path / 'esc')
    [l1] = _filed(restarted, REAPER)

    _alarm(restarted).on_recovered(REAPER)

    resolved = restarted.get(l1.id)
    assert resolved is not None
    assert resolved.status == 'resolved'


class _ScanFailsOnceQueue(EscalationQueue):
    """A queue whose first pending scan raises, as a transient OSError on its directory would."""

    def __init__(self, queue_dir: Path) -> None:
        super().__init__(queue_dir)
        self.scan_failures_left = 1

    def get_pending(self) -> list[Escalation]:
        if self.scan_failures_left:
            self.scan_failures_left -= 1
            raise OSError('queue directory unreadable')
        return super().get_pending()


def test_a_failed_first_scan_still_resolves_and_is_retried_at_the_next_recovery(tmp_path: Path) -> None:
    predecessor = _alarm(EscalationQueue(tmp_path / 'esc'))
    predecessor.on_streak(REAPER, 5, RuntimeError('poison record 77'))
    predecessor.on_streak('known-red-tick', 5, OSError('disk'))
    restarted = _ScanFailsOnceQueue(tmp_path / 'esc')
    alarm = _alarm(restarted)

    alarm.on_recovered(REAPER)
    alarm.on_recovered('known-red-tick')

    assert restarted.scan_failures_left == 0
    assert _filed(restarted, REAPER) == []
    assert _filed(restarted, 'known-red-tick') == []


def test_recovery_with_nothing_open_files_nothing(queue: EscalationQueue) -> None:
    _alarm(queue).on_recovered(REAPER)

    assert queue.get_pending() == []
    assert queue.get_by_task(failing_sentinel(REAPER)) == []


def test_a_streak_after_a_recovery_in_the_same_process_is_resolved_again(
    queue: EscalationQueue,
) -> None:
    alarm = _alarm(queue)
    alarm.on_recovered(REAPER)
    alarm.on_streak(REAPER, 5, RuntimeError('poison record 77'))

    alarm.on_recovered(REAPER)

    assert _filed(queue, REAPER) == []


def test_recovery_discharges_a_watcher_wrapper_of_the_l1(queue: EscalationQueue) -> None:
    alarm = _alarm(queue)
    alarm.on_streak(REAPER, 5, RuntimeError('poison record 77'))
    [l1] = _filed(queue, REAPER)
    wrapper = Escalation(
        id=queue.make_id('cluster'), task_id='cluster', agent_role='escalation-watcher-auto',
        severity='blocking', category=EscalationCategory.INFRA_ISSUE,
        summary='wraps the background-service alarm', level=2, members=[l1.id],
    )
    queue.submit(wrapper)

    alarm.on_recovered(REAPER)

    discharged = queue.get(wrapper.id)
    assert discharged is not None
    assert discharged.status == 'resolved'
    assert discharged.resolved_by == BACKGROUND_SERVICE_ROLE
    assert queue.get_pending() == []


def test_without_a_queue_a_streak_warns_and_recovery_is_a_no_op(
    caplog: pytest.LogCaptureFixture,
) -> None:
    alarm = _alarm(None)

    with caplog.at_level(logging.WARNING):
        alarm.on_streak(REAPER, 5, RuntimeError('poison record 77'))
        alarm.on_recovered(REAPER)

    warnings = [record for record in caplog.records if record.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert failing_sentinel(REAPER) in warnings[0].getMessage()
