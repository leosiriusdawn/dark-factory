"""Tests for orchestrator.warm_base_pin_alarm: a pin that keeps failing is escalated as one L1."""

import subprocess
from pathlib import Path
from typing import cast

import pytest
from _git_fixtures import seed_repo
from _warm_base_fixtures import lock_built_at_ref
from escalation.categories import EscalationCategory
from escalation.filing import SentinelSubject, subject_for
from escalation.models import Sentinel
from escalation.queue import EscalationQueue

from orchestrator.warm_base_pin_alarm import WARM_BASE_PIN_FAILED_SENTINEL, WarmBasePinAlarm
from orchestrator.warm_base_promote import (
    MERGE_VERIFY_BUILT_AT_REF,
    PromoteDecision,
    PromotePolicy,
    PromoteReason,
    promote_if_due,
)

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_FAILED = PromoteDecision(PromoteReason.PIN_FAILED, None)
_PINNED = PromoteDecision(PromoteReason.WITHIN_LAG, None)
N = WarmBasePinAlarm.CONSECUTIVE_FAILURES_TO_ESCALATE


def _alarms(queue: EscalationQueue) -> list:
    return queue.get_by_task(WARM_BASE_PIN_FAILED_SENTINEL, status='pending', level=1)


def _queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


class _RecordingRefresh:
    def __init__(self) -> None:
        self.calls = 0

    async def __call__(self) -> bool:
        self.calls += 1
        return True


class _QueueThatCannotFile:
    """Every attribute access fails, so any queue use by the filer raises."""

    def __getattr__(self, name: str) -> object:
        raise RuntimeError(f'queue unavailable: {name}')


@pytest.mark.defect('explore:20261201T051006:2')
async def test_a_stale_ref_lock_escalates_after_consecutive_landings(tmp_path: Path) -> None:
    repo = seed_repo(tmp_path / 'repo')
    lock_built_at_ref(repo)
    head = subprocess.run(
        ['git', 'rev-parse', 'HEAD'], cwd=repo, capture_output=True, text=True, check=True,
    ).stdout.strip()
    queue = _queue(tmp_path)
    alarm = WarmBasePinAlarm(queue)
    refresh = _RecordingRefresh()
    decisions = []
    for _ in range(N):
        decision = await promote_if_due(
            repo, base_target=tmp_path / 'no-base' / 'target', built_commit=head, main_ref='HEAD',
            policy=PromotePolicy(max_landings_behind=50, on_change_paths=()), refresh=refresh,
        )
        decisions.append(decision)
        await alarm.observe(decision, head)
    assert [d.reason for d in decisions] == [PromoteReason.PIN_FAILED] * N
    assert refresh.calls == 0
    assert len(_alarms(queue)) == 1


async def test_a_single_failed_pin_files_nothing(tmp_path: Path) -> None:
    queue = _queue(tmp_path)
    alarm = WarmBasePinAlarm(queue)
    assert await alarm.observe(_FAILED, 'c1') is False
    assert _alarms(queue) == []


async def test_persistent_failed_pins_keep_one_current_l1(tmp_path: Path) -> None:
    queue = _queue(tmp_path)
    alarm = WarmBasePinAlarm(queue)
    filed = [await alarm.observe(_FAILED, f'c{i}') for i in range(1, N + 1)]
    assert filed == [False] * (N - 1) + [True]
    [alarm_record] = _alarms(queue)
    assert alarm_record.category == EscalationCategory.WARM_BASE_PIN_FAILED
    assert alarm_record.level == 1
    assert alarm_record.agent_role.startswith('orchestrator-')
    assert subject_for(alarm_record.task_id) == SentinelSubject(Sentinel.WARM_BASE_PIN_FAILED)
    assert MERGE_VERIFY_BUILT_AT_REF in alarm_record.detail
    assert f'c{N}' in alarm_record.detail

    assert await alarm.observe(_FAILED, 'fresh-1') is True
    assert await alarm.observe(_FAILED, 'fresh-2') is True
    [refreshed] = _alarms(queue)
    assert refreshed.id == alarm_record.id
    assert refreshed.dedupe_count == 2
    assert 'fresh-2' in refreshed.detail
    assert str(N + 2) in refreshed.summary


async def test_a_successful_pin_resets_the_streak(tmp_path: Path) -> None:
    assert N == 2
    queue = _queue(tmp_path)
    alarm = WarmBasePinAlarm(queue)
    assert await alarm.observe(_FAILED, 'c1') is False
    assert await alarm.observe(_PINNED, 'c2') is False
    assert await alarm.observe(_FAILED, 'c3') is False
    assert _alarms(queue) == []


async def test_nothing_offered_neither_counts_nor_resets(tmp_path: Path) -> None:
    queue = _queue(tmp_path)
    alarm = WarmBasePinAlarm(queue)
    await alarm.observe(_FAILED, 'c1')
    assert await alarm.observe(None, 'c2') is False
    await alarm.observe(_FAILED, 'c3')
    assert len(_alarms(queue)) == 1


async def test_a_resolved_alarm_is_refiled_while_pins_keep_failing(tmp_path: Path) -> None:
    queue = _queue(tmp_path)
    alarm = WarmBasePinAlarm(queue)
    for i in range(N):
        await alarm.observe(_FAILED, f'c{i}')
    [first] = _alarms(queue)
    queue.resolve(first.id, 'test')
    assert await alarm.observe(_FAILED, 'after-resolve') is True
    [refiled] = _alarms(queue)
    assert refiled.id != first.id


async def test_without_a_queue_persistent_failures_never_raise() -> None:
    alarm = WarmBasePinAlarm(None)
    assert [await alarm.observe(_FAILED, f'c{i}') for i in range(N + 1)] == [False] * (N + 1)


async def test_a_queue_that_cannot_file_never_raises() -> None:
    alarm = WarmBasePinAlarm(cast('EscalationQueue', _QueueThatCannotFile()))
    assert [await alarm.observe(_FAILED, f'c{i}') for i in range(N + 1)] == [False] * (N + 1)
