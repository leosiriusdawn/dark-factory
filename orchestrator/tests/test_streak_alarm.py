"""Tests for orchestrator.streak_alarm: the per-key degraded-streak ladder of
plans/canonical-build-path-shared-cache-prd.md decision 18 (L1 at 2, refile
every 2, L2 at 10 superseding the L1, a healthy result clears), over a real
escalation queue.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import pytest
from escalation.categories import EscalationCategory
from escalation.models import Escalation
from escalation.queue import EscalationQueue

from orchestrator.streak_alarm import (
    L1_STREAK,
    L2_STREAK,
    REFILE_EVERY,
    Streak,
    StreakAlarm,
    StreakAlarmKind,
)

ROLE = 'orchestrator-test-monitor'
ALARM_LOGGER = 'orchestrator.streak_alarm'
PREFIX = '__test_streak__'
LAPTOP = f'{PREFIX}laptop'
WS = f'{PREFIX}ws'


def _detail(key: str, streak: Streak) -> str:
    return f'{key} degraded {streak.count} times:\n' + '\n'.join(streak.notes)


KIND = StreakAlarmKind(
    sentinel_prefix=PREFIX,
    role=ROLE,
    category=EscalationCategory.INFRA_ISSUE,
    created_reason='test-streak',
    summary=lambda key, streak: f'{key} degraded for {streak.count}',
    detail=_detail,
    suggested_action=lambda key, streak: f'look at {key}',
    resolution=lambda key, streak: f'{key} is healthy again',
)


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'escalations')


def bound(queue: EscalationQueue) -> StreakAlarm:
    alarm = StreakAlarm(KIND)
    alarm.bind_queue(queue, event_store=None, filing_claimant_run_id=None)
    return alarm


def pending(queue: EscalationQueue, sentinel: str = LAPTOP) -> list[Escalation]:
    return queue.get_by_task(sentinel, status='pending')


def degrade(alarm: StreakAlarm, times: int, key: str = 'laptop') -> None:
    for n in range(times):
        alarm.observe_degraded(key, f'note {n}')


def test_ladder_constants_are_decision_18s() -> None:
    assert (L1_STREAK, REFILE_EVERY, L2_STREAK) == (2, 2, 10)


def test_sentinel_is_the_prefix_and_the_key() -> None:
    assert StreakAlarm(KIND).sentinel('laptop') == LAPTOP


def test_kind_refuses_a_role_outside_the_harness_namespace() -> None:
    with pytest.raises(ValueError):
        StreakAlarmKind(
            sentinel_prefix=PREFIX, role='steward', category=EscalationCategory.INFRA_ISSUE,
            created_reason='x', summary=KIND.summary, detail=KIND.detail,
            suggested_action=KIND.suggested_action, resolution=KIND.resolution,
        )


class TestLadder:
    def test_one_degraded_files_nothing(self, queue: EscalationQueue) -> None:
        degrade(bound(queue), 1)

        assert pending(queue) == []

    def test_two_degraded_file_one_l1(self, queue: EscalationQueue) -> None:
        alarm = bound(queue)
        alarm.observe_degraded('laptop', 'first note')
        alarm.observe_degraded('laptop', 'second note')

        [l1] = pending(queue)
        assert l1.level == 1
        assert l1.agent_role == ROLE
        assert l1.category == EscalationCategory.INFRA_ISSUE
        assert l1.task_id == LAPTOP
        assert 'first note' in l1.detail
        assert 'second note' in l1.detail

    def test_a_third_degraded_adds_nothing(self, queue: EscalationQueue) -> None:
        alarm = bound(queue)
        degrade(alarm, 2)
        [l1] = pending(queue)

        degrade(alarm, 1)

        assert [r.id for r in pending(queue)] == [l1.id]

    def test_a_healthy_result_resolves_the_l1(self, queue: EscalationQueue) -> None:
        alarm = bound(queue)
        degrade(alarm, 3)
        [l1] = pending(queue)

        alarm.observe_healthy('laptop')

        assert pending(queue) == []
        resolved = queue.get(l1.id)
        assert resolved is not None
        assert resolved.status == 'resolved'
        assert resolved.resolved_by == ROLE

    def test_an_l1_closed_by_hand_mid_streak_is_refiled(self, queue: EscalationQueue) -> None:
        alarm = bound(queue)
        degrade(alarm, 2)
        [l1] = pending(queue)
        queue.resolve(l1.id, 'closed by hand', resolved_by='human')

        degrade(alarm, 1)
        assert pending(queue) == []
        degrade(alarm, 1)

        [refiled] = pending(queue)
        assert refiled.id != l1.id
        assert refiled.level == 1

    def test_ten_consecutive_file_one_l2_superseding_the_l1(self, queue: EscalationQueue) -> None:
        alarm = bound(queue)
        degrade(alarm, 2)
        [l1] = pending(queue)

        degrade(alarm, L2_STREAK - 2)

        [l2] = pending(queue)
        assert l2.level == 2
        assert l2.severity == 'urgent'
        assert l2.root_cause == LAPTOP
        assert l2.agent_role == ROLE
        superseded = queue.get(l1.id)
        assert superseded is not None
        assert superseded.status == 'resolved'
        assert superseded.resolution is not None
        assert l2.id in superseded.resolution

    def test_twelve_consecutive_still_hold_one_l2(self, queue: EscalationQueue) -> None:
        alarm = bound(queue)
        degrade(alarm, 12)

        [l2] = pending(queue)
        assert l2.level == 2

    def test_a_healthy_result_after_the_l2_clears_everything(self, queue: EscalationQueue) -> None:
        alarm = bound(queue)
        degrade(alarm, 11)
        assert len(pending(queue)) == 1

        alarm.observe_healthy('laptop')

        assert pending(queue) == []


def test_keys_are_independent(queue: EscalationQueue) -> None:
    alarm = bound(queue)

    alarm.observe_degraded('laptop', 'l1')
    alarm.observe_degraded('ws', 'w1')
    assert pending(queue, LAPTOP) == []
    assert pending(queue, WS) == []

    alarm.observe_degraded('laptop', 'l2')
    assert len(pending(queue, LAPTOP)) == 1
    assert pending(queue, WS) == []

    alarm.observe_degraded('ws', 'w2')
    assert len(pending(queue, LAPTOP)) == 1
    assert len(pending(queue, WS)) == 1


def test_an_unbound_alarm_only_counts(queue: EscalationQueue) -> None:
    alarm = StreakAlarm(KIND)
    degrade(alarm, 10)
    alarm.observe_healthy('ws')
    assert queue.get_pending() == []

    alarm.bind_queue(queue, event_store=None, filing_claimant_run_id=None)
    degrade(alarm, 2)

    [l2] = pending(queue)
    assert l2.level == 2


class _CountingQueue(EscalationQueue):
    """A real queue that counts its get_by_task reads."""

    def __init__(self, queue_dir: Path) -> None:
        super().__init__(queue_dir)
        self.get_by_task_calls = 0

    def get_by_task(
        self, task_id: str, status: str | None = None, level: int | None = None,
        agent_role: str | None = None,
    ) -> list[Escalation]:
        self.get_by_task_calls += 1
        return super().get_by_task(task_id, status=status, level=level, agent_role=agent_role)


def test_a_restarted_alarm_clears_what_it_left_pending_once(queue: EscalationQueue) -> None:
    degrade(bound(queue), 2)
    [l1] = pending(queue)
    counting = _CountingQueue(queue.queue_dir)
    restarted = bound(counting)

    restarted.observe_healthy('laptop')
    assert pending(queue) == []
    reads = counting.get_by_task_calls
    assert reads > 0

    restarted.observe_healthy('laptop')
    assert counting.get_by_task_calls == reads
    resolved = queue.get(l1.id)
    assert resolved is not None
    assert resolved.resolved_by == ROLE


class _SubmitRaises(_CountingQueue):
    def submit(self, escalation: Escalation) -> str:
        raise OSError('queue disk is gone')


class _ResolveRaisesOnce(_CountingQueue):
    def __init__(self, queue_dir: Path) -> None:
        super().__init__(queue_dir)
        self.raised = False

    def resolve(self, *args: Any, **kwargs: Any) -> Escalation | None:
        if not self.raised:
            self.raised = True
            raise OSError('resolve failed once')
        return super().resolve(*args, **kwargs)


def test_a_failing_submit_logs_and_never_raises(
    queue: EscalationQueue, caplog: pytest.LogCaptureFixture,
) -> None:
    alarm = bound(_SubmitRaises(queue.queue_dir))

    with caplog.at_level(logging.WARNING):
        degrade(alarm, L2_STREAK)

    assert queue.get_pending() == []
    assert any(r.levelno == logging.WARNING for r in caplog.records)


def test_a_failed_clear_is_retried_at_the_next_healthy_result(
    queue: EscalationQueue, caplog: pytest.LogCaptureFixture,
) -> None:
    flaky = _ResolveRaisesOnce(queue.queue_dir)
    alarm = bound(flaky)
    degrade(alarm, 2)
    [l1] = pending(queue)

    with caplog.at_level(logging.WARNING, logger=ALARM_LOGGER):
        alarm.observe_healthy('laptop')
    assert [r.id for r in pending(queue)] == [l1.id]
    assert any(
        r.name == ALARM_LOGGER and r.levelno == logging.WARNING and LAPTOP in r.getMessage()
        for r in caplog.records
    )

    alarm.observe_healthy('laptop')
    assert pending(queue) == []


def test_clearing_discharges_a_watcher_wrapper_of_the_alarm(queue: EscalationQueue) -> None:
    alarm = bound(queue)
    degrade(alarm, 2)
    [l1] = pending(queue)
    wrapper = Escalation(
        id=queue.make_id('cluster'), task_id='cluster', agent_role='escalation-watcher-auto',
        severity='blocking', category=EscalationCategory.INFRA_ISSUE,
        summary='wraps the build-cache alarm', level=2, members=[l1.id],
    )
    queue.submit(wrapper)

    alarm.observe_healthy('laptop')

    discharged = queue.get(wrapper.id)
    assert discharged is not None
    assert discharged.status == 'resolved'
    assert discharged.resolved_by == ROLE
    assert queue.get_pending() == []
