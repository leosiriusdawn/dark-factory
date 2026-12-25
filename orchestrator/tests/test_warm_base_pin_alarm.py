"""Tests for orchestrator.warm_base_pin_alarm: a pin that keeps failing is escalated as one L1."""

import asyncio
import threading
from pathlib import Path
from typing import Any, NoReturn

import pytest
from _git_fixtures import seed_repo
from _scene_git import git
from _warm_base_fixtures import RecordingRefresh, lock_built_at_ref
from escalation.categories import EscalationCategory
from escalation.filing import Filed, Refreshed, SentinelSubject, subject_for
from escalation.models import Escalation, Sentinel, is_harness_sentinel_role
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
_HOLD_TRIPWIRE_SECS = 30.0
_UNSERIALISED_SUCCESS_PROBE_SECS = 0.2


def _alarms(queue: EscalationQueue) -> list:
    return queue.get_by_task(WARM_BASE_PIN_FAILED_SENTINEL, status='pending', level=1)


def _queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


class _QueueThatCannotFile(EscalationQueue):
    """A real queue whose lookup and write both raise, so every filing into it fails."""

    def find_open(self, *_args: Any, **_kwargs: Any) -> NoReturn:
        raise RuntimeError('queue unavailable')

    def submit(self, *_args: Any, **_kwargs: Any) -> NoReturn:
        raise RuntimeError('queue unavailable')


class _QueueThatCountsReads(EscalationQueue):
    """A real queue that counts its whole-queue reads."""

    def __init__(self, queue_dir: Path) -> None:
        super().__init__(queue_dir)
        self.reads = 0

    def get_by_task(self, *args: Any, **kwargs: Any) -> list[Escalation]:
        self.reads += 1
        return super().get_by_task(*args, **kwargs)

    def get_pending(self) -> list[Escalation]:
        self.reads += 1
        return super().get_pending()


class _QueueThatFailsOneResolve(EscalationQueue):
    """A real queue whose first resolve raises."""

    def __init__(self, queue_dir: Path) -> None:
        super().__init__(queue_dir)
        self.resolves_to_fail = 1

    def resolve(self, *args: Any, **kwargs: Any) -> Any:
        if self.resolves_to_fail:
            self.resolves_to_fail -= 1
            raise RuntimeError('queue unavailable')
        return super().resolve(*args, **kwargs)


class _QueueThatHoldsWrites(EscalationQueue):
    """A real queue whose submit waits, on its worker thread, until the test releases it."""

    def __init__(self, queue_dir: Path) -> None:
        super().__init__(queue_dir)
        self.writing = threading.Event()
        self.release = threading.Event()

    def submit(self, *args: Any, **kwargs: Any) -> str:
        self.writing.set()
        self.release.wait(timeout=_HOLD_TRIPWIRE_SECS)
        return super().submit(*args, **kwargs)


@pytest.mark.defect('explore:20261201T051006:2')
async def test_a_stale_ref_lock_escalates_after_consecutive_landings(tmp_path: Path) -> None:
    repo = seed_repo(tmp_path / 'repo')
    lock_built_at_ref(repo)
    head = git(repo, 'rev-parse', 'HEAD')
    queue = _queue(tmp_path)
    alarm = WarmBasePinAlarm(queue)
    refresh = RecordingRefresh(repo)
    decisions = []
    for _ in range(N):
        decision = await promote_if_due(
            repo, base_target=tmp_path / 'no-base' / 'target', built_commit=head, main_ref='HEAD',
            policy=PromotePolicy(max_landings_behind=50, on_change_paths=()), refresh=refresh,
        )
        decisions.append(decision)
        await alarm.observe(decision, head)
    assert [d.reason for d in decisions] == [PromoteReason.PIN_FAILED] * N
    assert refresh.pins_seen == []
    assert len(_alarms(queue)) == 1


async def test_a_single_failed_pin_files_nothing(tmp_path: Path) -> None:
    queue = _queue(tmp_path)
    alarm = WarmBasePinAlarm(queue)
    assert await alarm.observe(_FAILED, 'c1') is None
    assert _alarms(queue) == []


async def test_persistent_failed_pins_keep_one_current_l1(tmp_path: Path) -> None:
    queue = _queue(tmp_path)
    alarm = WarmBasePinAlarm(queue)
    outcomes = [await alarm.observe(_FAILED, f'c{i}') for i in range(1, N + 1)]
    [alarm_record] = _alarms(queue)
    assert outcomes == [None] * (N - 1) + [Filed(id=alarm_record.id, level=1, status='pending')]
    assert alarm_record.category == EscalationCategory.WARM_BASE_PIN_FAILED
    assert alarm_record.level == 1
    assert is_harness_sentinel_role(alarm_record.agent_role)
    assert subject_for(alarm_record.task_id) == SentinelSubject(Sentinel.WARM_BASE_PIN_FAILED)
    assert MERGE_VERIFY_BUILT_AT_REF in alarm_record.detail
    assert f'c{N}' in alarm_record.detail

    assert await alarm.observe(_FAILED, 'fresh-1') == Refreshed(id=alarm_record.id, level=1)
    assert await alarm.observe(_FAILED, 'fresh-2') == Refreshed(id=alarm_record.id, level=1)
    [refreshed] = _alarms(queue)
    assert refreshed.id == alarm_record.id
    assert refreshed.dedupe_count == 2
    assert 'fresh-2' in refreshed.detail
    assert f'{N + 2} consecutive' in refreshed.summary


async def test_a_successful_pin_resets_the_streak(tmp_path: Path) -> None:
    assert N == 2
    queue = _queue(tmp_path)
    alarm = WarmBasePinAlarm(queue)
    assert await alarm.observe(_FAILED, 'c1') is None
    assert await alarm.observe(_PINNED, 'c2') is None
    assert await alarm.observe(_FAILED, 'c3') is None
    assert _alarms(queue) == []


async def test_nothing_offered_neither_counts_nor_resets(tmp_path: Path) -> None:
    queue = _queue(tmp_path)
    alarm = WarmBasePinAlarm(queue)
    await alarm.observe(_FAILED, 'c1')
    assert await alarm.observe(None, 'c2') is None
    await alarm.observe(_FAILED, 'c3')
    assert len(_alarms(queue)) == 1


async def test_a_resolved_alarm_is_refiled_while_pins_keep_failing(tmp_path: Path) -> None:
    queue = _queue(tmp_path)
    alarm = WarmBasePinAlarm(queue)
    for i in range(N):
        await alarm.observe(_FAILED, f'c{i}')
    [first] = _alarms(queue)
    queue.resolve(first.id, 'test')
    outcome = await alarm.observe(_FAILED, 'after-resolve')
    [refiled] = _alarms(queue)
    assert outcome == Filed(id=refiled.id, level=1, status='pending')
    assert refiled.id != first.id


async def test_without_a_queue_persistent_failures_never_raise() -> None:
    alarm = WarmBasePinAlarm(None)
    assert [await alarm.observe(_FAILED, f'c{i}') for i in range(N + 1)] == [None] * (N + 1)


async def test_a_queue_that_cannot_file_never_raises(tmp_path: Path) -> None:
    queue = _QueueThatCannotFile(tmp_path / 'esc')
    alarm = WarmBasePinAlarm(queue)
    assert [await alarm.observe(_FAILED, f'c{i}') for i in range(N + 1)] == [None] * (N + 1)
    assert _alarms(queue) == []


@pytest.mark.defect('explore:20261225T001923:1')
async def test_a_successful_pin_resolves_the_pending_l1(tmp_path: Path) -> None:
    queue = _queue(tmp_path)
    alarm = WarmBasePinAlarm(queue)
    for i in range(N):
        await alarm.observe(_FAILED, f'c{i}')
    [record] = _alarms(queue)
    assert await alarm.observe(_PINNED, 'c-ok') is None
    assert _alarms(queue) == []
    assert queue.get_by_task(WARM_BASE_PIN_FAILED_SENTINEL, status='resolved', level=1)[0].id == record.id


async def test_a_record_left_by_another_process_is_resolved_by_the_first_success(tmp_path: Path) -> None:
    queue = _queue(tmp_path)
    predecessor = WarmBasePinAlarm(queue)
    for i in range(N):
        await predecessor.observe(_FAILED, f'c{i}')
    assert len(_alarms(queue)) == 1
    successor = WarmBasePinAlarm(queue)
    await successor.observe(_PINNED, 'c-ok')
    assert _alarms(queue) == []


async def test_a_success_with_nothing_pending_files_nothing(tmp_path: Path) -> None:
    queue = _queue(tmp_path)
    alarm = WarmBasePinAlarm(queue)
    assert await alarm.observe(_PINNED, 'c1') is None
    assert queue.get_pending() == []
    assert await WarmBasePinAlarm(None).observe(_PINNED, 'c1') is None


async def test_a_queue_that_cannot_be_read_never_raises_at_a_success(tmp_path: Path) -> None:
    class _Unreadable(EscalationQueue):
        def get_by_task(self, *_args: Any, **_kwargs: Any) -> NoReturn:
            raise RuntimeError('queue unavailable')

        def get_pending(self, *_args: Any, **_kwargs: Any) -> NoReturn:
            raise RuntimeError('queue unavailable')

    alarm = WarmBasePinAlarm(_Unreadable(tmp_path / 'esc'))
    assert await alarm.observe(_PINNED, 'c1') is None


async def test_a_success_discharges_a_watcher_wrapper_of_the_l1(tmp_path: Path) -> None:
    queue = _queue(tmp_path)
    alarm = WarmBasePinAlarm(queue)
    for i in range(N):
        await alarm.observe(_FAILED, f'c{i}')
    [l1] = _alarms(queue)
    wrapper = Escalation(
        id=queue.make_id('cluster'), task_id='cluster', agent_role='escalation-watcher-auto',
        severity='blocking', category=EscalationCategory.INFRA_ISSUE,
        summary='wraps the warm-base pin alarm', level=2, members=[l1.id],
    )
    queue.submit(wrapper)

    await alarm.observe(_PINNED, 'c-ok')

    discharged = queue.get(wrapper.id)
    assert discharged is not None
    assert discharged.status == 'resolved'
    assert discharged.resolved_by == l1.agent_role
    assert queue.get_pending() == []


async def test_steady_state_successes_do_not_rescan_the_queue(tmp_path: Path) -> None:
    queue = _QueueThatCountsReads(tmp_path / 'esc')
    alarm = WarmBasePinAlarm(queue)
    await alarm.observe(_PINNED, 'c1')
    reads_at_first_success = queue.reads
    assert reads_at_first_success > 0
    await alarm.observe(_PINNED, 'c2')
    await alarm.observe(_PINNED, 'c3')
    assert queue.reads == reads_at_first_success


async def test_an_l1_filed_after_a_quiet_success_is_resolved_by_the_next(tmp_path: Path) -> None:
    queue = _queue(tmp_path)
    alarm = WarmBasePinAlarm(queue)
    await alarm.observe(_PINNED, 'c0')
    for i in range(N):
        await alarm.observe(_FAILED, f'c{i}')
    assert len(_alarms(queue)) == 1
    await alarm.observe(_PINNED, 'c-ok')
    assert _alarms(queue) == []


async def test_a_resolve_that_left_the_l1_pending_is_retried_at_the_next_success(tmp_path: Path) -> None:
    queue = _QueueThatFailsOneResolve(tmp_path / 'esc')
    alarm = WarmBasePinAlarm(queue)
    for i in range(N):
        await alarm.observe(_FAILED, f'c{i}')
    await alarm.observe(_PINNED, 'c-ok-1')
    assert len(_alarms(queue)) == 1
    await alarm.observe(_PINNED, 'c-ok-2')
    assert _alarms(queue) == []


async def test_a_success_observed_during_a_filing_resolves_what_that_filing_wrote(tmp_path: Path) -> None:
    queue = _QueueThatHoldsWrites(tmp_path / 'esc')
    alarm = WarmBasePinAlarm(queue)
    for i in range(N - 1):
        await alarm.observe(_FAILED, f'c{i}')
    filing = asyncio.create_task(alarm.observe(_FAILED, 'c-last'))
    try:
        assert await asyncio.to_thread(queue.writing.wait, _HOLD_TRIPWIRE_SECS)
        success = asyncio.create_task(alarm.observe(_PINNED, 'c-ok'))
        done, _ = await asyncio.wait({success}, timeout=_UNSERIALISED_SUCCESS_PROBE_SECS)
        assert done == set()
    finally:
        queue.release.set()
    assert isinstance(await filing, Filed)
    assert await success is None
    assert _alarms(queue) == []
