"""The shared merge-lane fakes' own contract (``_merge_lane_fakes``).

Dozens of merge-lane test files lean on these doubles, so what they record and
when is pinned here, through their public surface only.
"""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import time
from collections.abc import AsyncIterator, Callable, Coroutine, Iterator
from pathlib import Path
from typing import Any

import pytest
from _merge_gate_drives import gate_settler
from _merge_lane_fakes import (
    EquivalenceCheckCall,
    FakeClock,
    FakeVerifier,
    LaneRun,
    LaneStoppedBeforeBarrier,
    LaneStoppedBeforeResolving,
    PyrightCheckCall,
    RequestResolvedBeforeBarrier,
    ScopedVerifyCall,
    VerifyScript,
    delegates_to,
    fails,
    hangs_until,
    lane_scene_config,
    lane_scene_pins,
    passes,
    raises,
    real_paced_verify_clock,
)
from _orch_helpers import wait_responsive
from shared.testing_virtual_clock import virtual_clock_test

from orchestrator.config import GitConfig, ModuleConfig, OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane.gate_measurement import (
    GateMeasurement,
    Measured,
    ProbeId,
    Unmeasurable,
)
from orchestrator.merge_lane.types import PostMergePyrightResult
from orchestrator.merge_test_schedule.model import Mode
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig
from orchestrator.verify import VerifyResult


async def _verify(verifier: FakeVerifier, task_id: str) -> VerifyResult:
    return await verifier.run_scoped(Path(f'wt-{task_id}'), None, [], task_id=task_id)


class TestFakeVerifierRecordsEachScopedVerify:
    @pytest.mark.asyncio
    async def test_each_call_records_task_id_worktree_module_configs_and_task_files_in_order(self):
        verifier = FakeVerifier()
        m1, m2 = object(), object()

        await verifier.run_scoped(Path('wt-a'), None, [m1, m2], task_id='a')
        await verifier.run_scoped(Path('wt-b'), None, [], task_files=['x.py'], task_id='b')

        assert verifier.verify_calls == [
            ScopedVerifyCall(task_id='a', worktree=Path('wt-a'), module_configs=(m1, m2)),
            ScopedVerifyCall(
                task_id='b', worktree=Path('wt-b'), module_configs=(), task_files=('x.py',),
            ),
        ]
        assert verifier.verified == ['a', 'b']

    @pytest.mark.asyncio
    async def test_the_record_is_an_immutable_snapshot(self):
        verifier = FakeVerifier()
        m1, m2 = object(), object()
        handed = [m1]

        await verifier.run_scoped(Path('wt'), None, handed, task_id='a')
        handed.append(m2)

        record = verifier.verify_calls[0]
        assert isinstance(record.module_configs, tuple)
        assert record.module_configs == (m1,)
        with pytest.raises(dataclasses.FrozenInstanceError):
            record.module_configs = (m1, m2)  # type: ignore[misc]

    @pytest.mark.asyncio
    async def test_the_record_exists_once_await_entry_returns(self):
        release = asyncio.Event()
        verifier = FakeVerifier(scripts={'a': hangs_until(release)})
        parked = asyncio.create_task(
            verifier.run_scoped(Path('wt-parked'), None, [], task_id='a'),
        )
        try:
            await wait_responsive(
                verifier.await_entry(1), label='first scoped verify entered',
            )
            assert not parked.done()
            assert verifier.verify_calls[0].worktree == Path('wt-parked')

            release.set()
            result = await wait_responsive(parked, label='released scoped verify returned')
            assert result.passed
        finally:
            parked.cancel()
            await asyncio.gather(parked, return_exceptions=True)


def _config() -> OrchestratorConfig:
    return OrchestratorConfig(git=GitConfig())


def _git_ops() -> GitOps:
    return GitOps(GitConfig(), Path('repo'))


async def _check_equivalence(
    verifier: FakeVerifier, task_id: str, **options: Any,
) -> GateMeasurement[list[str]]:
    return await verifier.check_post_merge_equivalence(
        Path(f'wt-{task_id}'), f'advanced-{task_id}', _git_ops(), f'main-{task_id}',
        settler=gate_settler(), task_id=task_id, **options,
    )


async def _check_pyright(
    verifier: FakeVerifier, task_id: str, module_configs: list[ModuleConfig] | None = None,
) -> GateMeasurement[PostMergePyrightResult]:
    return await verifier.check_post_merge_pyright(
        f'advanced-{task_id}', _git_ops(), _config(), module_configs or [], task_id=task_id,
    )


class TestFakeVerifierPostAdvanceChecks:
    @pytest.mark.asyncio
    async def test_unscripted_both_checks_answer_clean(self):
        verifier = FakeVerifier()

        assert await _check_equivalence(verifier, 'a') == Measured([])
        assert await _check_pyright(verifier, 'a') == Measured(PostMergePyrightResult())

    @pytest.mark.parametrize('script', [
        Measured(['a.py']),
        Unmeasurable(ProbeId.equivalence_merge_base, 'merge-base failed', 128, 'fatal'),
    ])
    @pytest.mark.asyncio
    async def test_equivalence_answers_its_script(self, script: GateMeasurement[list[str]]):
        verifier = FakeVerifier(post_merge_equivalence=script)

        assert await _check_equivalence(verifier, 'a') == script
        assert await _check_pyright(verifier, 'a') == Measured(PostMergePyrightResult())

    @pytest.mark.parametrize('script', [
        Measured(PostMergePyrightResult(failing_subprojects=['pkg'])),
        Unmeasurable(ProbeId.pyright_infra, 'no worktree', None, 'boom'),
    ])
    @pytest.mark.asyncio
    async def test_pyright_answers_its_script(
        self, script: GateMeasurement[PostMergePyrightResult],
    ):
        verifier = FakeVerifier(post_merge_pyright=script)

        assert await _check_pyright(verifier, 'a') == script
        assert await _check_equivalence(verifier, 'a') == Measured([])

    @pytest.mark.asyncio
    async def test_each_equivalence_call_is_recorded_in_order_with_the_ports_defaults(self):
        verifier = FakeVerifier()

        await _check_equivalence(
            verifier, 'a', merged_tip='tip-a', allow_worktree_head_fallback=False,
        )
        await _check_equivalence(verifier, 'b')

        assert verifier.equivalence_calls == [
            EquivalenceCheckCall(
                task_id='a', task_worktree=Path('wt-a'), advanced_sha='advanced-a',
                main_sha='main-a', merged_tip='tip-a', allow_worktree_head_fallback=False,
            ),
            EquivalenceCheckCall(
                task_id='b', task_worktree=Path('wt-b'), advanced_sha='advanced-b',
                main_sha='main-b', merged_tip=None, allow_worktree_head_fallback=True,
            ),
        ]

    @pytest.mark.asyncio
    async def test_each_pyright_call_is_recorded_in_order_as_a_snapshot(self):
        verifier = FakeVerifier()
        m1, m2 = ModuleConfig(prefix='m1'), ModuleConfig(prefix='m2')
        handed = [m1]

        await _check_pyright(verifier, 'a', handed)
        handed.append(m2)
        await _check_pyright(verifier, 'b')

        assert verifier.pyright_calls == [
            PyrightCheckCall(task_id='a', advanced_sha='advanced-a', module_configs=(m1,)),
            PyrightCheckCall(task_id='b', advanced_sha='advanced-b', module_configs=()),
        ]

    @pytest.mark.asyncio
    async def test_the_records_are_frozen(self):
        verifier = FakeVerifier()
        await _check_equivalence(verifier, 'a')
        await _check_pyright(verifier, 'a')

        for record in (*verifier.equivalence_calls, *verifier.pyright_calls):
            for field in dataclasses.fields(record):
                with pytest.raises(dataclasses.FrozenInstanceError):
                    setattr(record, field.name, None)

    @pytest.mark.asyncio
    async def test_scoped_verifies_and_post_advance_checks_are_recorded_apart(self):
        scoped_only, post_advance_only = FakeVerifier(), FakeVerifier()

        await _verify(scoped_only, 'a')
        await _check_equivalence(post_advance_only, 'a')
        await _check_pyright(post_advance_only, 'a')

        assert scoped_only.verified == ['a']
        assert (scoped_only.equivalence_calls, scoped_only.pyright_calls) == ([], [])
        assert (post_advance_only.verify_calls, post_advance_only.verified) == ([], [])
        assert len(post_advance_only.equivalence_calls) == 1
        assert len(post_advance_only.pyright_calls) == 1


class TestFakeVerifierOrderedScripts:
    @pytest.mark.asyncio
    async def test_sequence_is_consumed_in_call_order_then_the_standing_verdict_applies(self):
        verifier = FakeVerifier(
            default=fails(category='x', summary='standing'),
            sequence=[passes('first'), fails(category='x', summary='second')],
        )

        summaries = [(await _verify(verifier, 't')).summary for _ in range(3)]

        assert summaries == ['first', 'second', 'standing']

    @pytest.mark.asyncio
    async def test_sequence_takes_precedence_over_task_scripts_until_exhausted(self):
        verifier = FakeVerifier(
            scripts={'t': fails(category='x', summary='keyed')},
            sequence=[passes('ordered')],
        )

        assert (await _verify(verifier, 't')).summary == 'ordered'
        assert (await _verify(verifier, 't')).summary == 'keyed'
        assert (await _verify(verifier, 'u')).summary == 'fake verify passed'

    @pytest.mark.asyncio
    async def test_the_sequence_is_copied_at_construction(self):
        ordered = [passes('ordered')]
        verifier = FakeVerifier(sequence=ordered)
        ordered[:] = [fails(category='x', summary='swapped'), fails(category='x', summary='added')]

        assert (await _verify(verifier, 't')).summary == 'ordered'
        assert (await _verify(verifier, 't')).summary == 'fake verify passed'

    @pytest.mark.asyncio
    async def test_an_ordered_script_can_raise(self):
        verifier = FakeVerifier(sequence=[raises(RuntimeError('boom'))])

        with pytest.raises(RuntimeError, match='boom'):
            await _verify(verifier, 't')
        assert (await _verify(verifier, 't')).passed


class TestVerifyScriptEntered:
    @pytest.mark.asyncio
    async def test_hangs_until_sets_entered_before_waiting_for_release(self):
        release, entered = asyncio.Event(), asyncio.Event()
        verifier = FakeVerifier(sequence=[hangs_until(release, entered=entered)])
        parked = asyncio.create_task(_verify(verifier, 't'))
        try:
            await wait_responsive(entered.wait(), label='hung verify arrived')
            assert not parked.done()

            release.set()
            result = await wait_responsive(parked, label='released verify returned')
            assert result.summary == 'fake verify passed'
        finally:
            parked.cancel()
            await asyncio.gather(parked, return_exceptions=True)

    @pytest.mark.asyncio
    async def test_entered_is_set_for_a_script_that_does_not_hang(self):
        entered = asyncio.Event()
        verifier = FakeVerifier(scripts={'t': dataclasses.replace(passes(), entered=entered)})

        await _verify(verifier, 't')

        assert entered.is_set()

    @pytest.mark.asyncio
    async def test_first_call_gate_as_a_constructor_call(self):
        release, entered = asyncio.Event(), asyncio.Event()
        verifier = FakeVerifier(sequence=[hangs_until(release, entered=entered)])
        first = asyncio.create_task(_verify(verifier, 'first'))
        try:
            await wait_responsive(entered.wait(), label='gated first verify arrived')

            assert (await _verify(verifier, 'second')).passed
            assert not first.done()

            release.set()
            assert (await wait_responsive(first, label='gated first verify returned')).passed
            assert verifier.verified == ['first', 'second']
        finally:
            first.cancel()
            await asyncio.gather(first, return_exceptions=True)


class TestVerifyScriptDelegate:
    @pytest.mark.asyncio
    async def test_a_delegated_call_gets_run_scoped_own_arguments_and_returns_the_delegate_result(
        self,
    ):
        cfg, m = object(), object()
        seen: list[tuple[tuple[object, ...], dict[str, object]]] = []
        delegated = VerifyResult(
            passed=True, test_output='', lint_output='', type_output='',
            summary='from delegate',
        )

        async def delegate(*args: object, **kwargs: object) -> VerifyResult:
            seen.append((args, kwargs))
            return delegated

        verifier = FakeVerifier(delegates_to(delegate))

        result = await verifier.run_scoped(
            Path('wt'), cfg, [m], ['f.py'], task_id='t', role='merge',
        )

        assert seen == [((Path('wt'), cfg, [m], ['f.py']), {'task_id': 't', 'role': 'merge'})]
        assert result is delegated

    @pytest.mark.asyncio
    async def test_a_delegated_call_is_recorded_while_the_delegate_is_still_running(self):
        release = asyncio.Event()

        async def delegate(*args: object, **kwargs: object) -> VerifyResult:
            await release.wait()
            return passes().result

        verifier = FakeVerifier(delegates_to(delegate))
        parked = asyncio.create_task(_verify(verifier, 't'))
        try:
            await wait_responsive(
                verifier.await_entry(1), label='delegated verify entered',
            )
            assert not parked.done()
            assert verifier.verify_calls == [
                ScopedVerifyCall(task_id='t', worktree=Path('wt-t'), module_configs=()),
            ]
            assert verifier.verified == ['t']

            release.set()
            result = await wait_responsive(parked, label='delegated verify returned')
            assert result.passed
        finally:
            parked.cancel()
            await asyncio.gather(parked, return_exceptions=True)

    @pytest.mark.asyncio
    async def test_a_delegate_in_the_sequence_governs_only_its_own_call(self):
        delegated_calls: list[object] = []

        async def delegate(*args: object, **kwargs: object) -> VerifyResult:
            delegated_calls.append(kwargs.get('task_id'))
            return passes('delegated').result

        verifier = FakeVerifier(sequence=[delegates_to(delegate)])

        summaries = [(await _verify(verifier, 't')).summary for _ in range(2)]

        assert summaries == ['delegated', 'fake verify passed']
        assert delegated_calls == ['t']

    @pytest.mark.asyncio
    async def test_entered_is_set_before_the_delegate_runs(self):
        entered = asyncio.Event()
        entered_when_delegated: list[bool] = []

        async def delegate(*args: object, **kwargs: object) -> VerifyResult:
            entered_when_delegated.append(entered.is_set())
            return passes().result

        verifier = FakeVerifier(dataclasses.replace(delegates_to(delegate), entered=entered))

        await _verify(verifier, 't')

        assert entered_when_delegated == [True]

    @pytest.mark.asyncio
    async def test_a_delegate_with_a_release_runs_only_once_released(self):
        release = asyncio.Event()
        delegated = passes('from delegate').result
        delegated_calls: list[object] = []

        async def delegate(*args: object, **kwargs: object) -> VerifyResult:
            delegated_calls.append(kwargs.get('task_id'))
            return delegated

        verifier = FakeVerifier(dataclasses.replace(delegates_to(delegate), release=release))
        parked = asyncio.create_task(_verify(verifier, 't'))
        try:
            await wait_responsive(
                verifier.await_entry(1), label='released-delegate verify entered',
            )
            assert not parked.done()
            assert delegated_calls == []

            release.set()
            result = await wait_responsive(parked, label='released delegate returned')
            assert delegated_calls == ['t']
            assert result is delegated
        finally:
            parked.cancel()
            await asyncio.gather(parked, return_exceptions=True)

    @pytest.mark.asyncio
    async def test_an_error_the_delegate_raises_propagates_after_the_call_is_recorded(self):
        async def delegate(*args: object, **kwargs: object) -> VerifyResult:
            raise RuntimeError('delegate boom')

        verifier = FakeVerifier(delegates_to(delegate))

        with pytest.raises(RuntimeError, match='delegate boom'):
            await _verify(verifier, 't')
        assert verifier.verify_calls == [
            ScopedVerifyCall(task_id='t', worktree=Path('wt-t'), module_configs=()),
        ]
        assert verifier.verified == ['t']

    def test_a_script_that_both_raises_and_delegates_is_rejected_at_construction(self):
        async def delegate(*args: object, **kwargs: object) -> VerifyResult:
            return passes().result

        error = RuntimeError('scripted boom')

        with pytest.raises(ValueError, match=r"raise RuntimeError\('scripted boom'\).*delegate"):
            dataclasses.replace(delegates_to(delegate), error=error)
        with pytest.raises(ValueError, match='delegate'):
            dataclasses.replace(raises(error), delegate=delegate)


class TestNextScriptSeam:
    @pytest.mark.asyncio
    async def test_a_subclass_overriding_next_script_keeps_the_base_recording(self):
        class _PickingVerifier(FakeVerifier):
            def next_script(self, task_id: str | None) -> VerifyScript:
                if task_id == 'p':
                    return fails(category='x', summary='picked')
                return super().next_script(task_id)

        verifier = _PickingVerifier()

        assert (await _verify(verifier, 'p')).summary == 'picked'
        assert (await _verify(verifier, 'q')).summary == 'fake verify passed'
        assert [call.task_id for call in verifier.verify_calls] == ['p', 'q']
        assert verifier.verified == ['p', 'q']


class TestFakeClockSleeps:
    """``sleep`` on the fake every merge-lane test injects.

    A started lane's ``_heartbeat_loop`` and ``_reprobe_loop`` sleep on this
    clock, so a bare-yield sleep would spin them at event-loop speed.
    """

    @pytest.mark.asyncio
    async def test_one_sleep_really_waits_so_a_periodic_loop_cannot_spin(self) -> None:
        clock = FakeClock()
        started = time.monotonic()
        await clock.sleep(30.0)
        # A floor well under the fake's own cap, not the cap itself: what is
        # being pinned is that a sleep costs REAL time at all. A bare yield
        # takes about 0.00002s.
        assert time.monotonic() - started >= 0.01

    @pytest.mark.asyncio
    async def test_a_sleep_waits_no_longer_than_the_cap_not_the_requested_period(self) -> None:
        await asyncio.wait_for(FakeClock().sleep(3600.0), timeout=5.0)

    @pytest.mark.asyncio
    async def test_a_sleep_shorter_than_the_cap_waits_only_the_requested_period(self) -> None:
        await asyncio.wait_for(FakeClock(sleep_cap=60.0).sleep(0.01), timeout=5.0)

    @pytest.mark.asyncio
    async def test_a_sleep_advances_both_readings_by_the_full_request_and_records_it(self) -> None:
        clock = FakeClock()
        before_now, before_mono = clock.now(), clock.monotonic()

        await clock.sleep(30.0)
        await clock.sleep(120.0)

        assert clock.now() - before_now == 150.0
        assert clock.monotonic() - before_mono == 150.0
        assert clock.sleeps == [30.0, 120.0]

    @pytest.mark.asyncio
    async def test_sleep_cap_zero_is_a_bare_yield_for_a_production_sized_poll_count(self) -> None:
        clock = FakeClock(sleep_cap=0.0)

        async def _poll_a_thousand_times() -> None:
            for _ in range(1000):
                await clock.sleep(0.05)

        # At the default cap each of these polls would be a real wait.
        await asyncio.wait_for(_poll_a_thousand_times(), timeout=10.0)
        assert len(clock.sleeps) == 1000

    @pytest.mark.asyncio
    async def test_sleep_cap_leaves_wait_for_any_on_wait_cap(self) -> None:
        clock = FakeClock(sleep_cap=0.0)
        forever = asyncio.create_task(asyncio.Event().wait())
        try:
            started = time.monotonic()
            assert await clock.wait_for_any({forever}, timeout=600.0) == set()
            assert time.monotonic() - started >= 0.01
        finally:
            forever.cancel()
            await asyncio.gather(forever, return_exceptions=True)



class TestFakeClockDeadline:
    """``deadline`` on the fake every merge-lane test injects.

    The fake's own semantics are the subject: a deadline it hands out is
    never scheduled, so it cannot race whatever real work runs under it,
    and ``expire_deadline`` lands it at the point a test chooses.
    """

    @pytest.mark.asyncio
    async def test_a_fake_deadline_is_never_scheduled_and_records_the_request(self) -> None:
        clock = FakeClock()
        async with clock.deadline(0.01) as entered:
            await asyncio.sleep(0)
            assert entered.when() is None
        assert clock.deadlines == [0.01]

    @pytest.mark.asyncio
    async def test_expire_deadline_lands_the_entered_deadline_as_timeout_error(self) -> None:
        clock = FakeClock()
        with pytest.raises(TimeoutError):
            async with clock.deadline(3600.0):
                clock.expire_deadline()
                await asyncio.get_running_loop().create_future()

    @pytest.mark.asyncio
    async def test_expire_deadline_lands_the_most_recent_deadline(self) -> None:
        clock = FakeClock()
        clock.deadline(10.0)
        with pytest.raises(TimeoutError):
            async with clock.deadline(20.0):
                clock.expire_deadline()
                await asyncio.get_running_loop().create_future()
        assert clock.deadlines == [10.0, 20.0]

    @pytest.mark.asyncio
    async def test_expire_deadline_without_a_requested_deadline_is_loud(self) -> None:
        with pytest.raises(RuntimeError):
            FakeClock().expire_deadline()

class TestRealPacedVerifyClock:
    """``real_paced_verify_clock``: a healthy-verify clock whose sleeps and
    polls take their full requested period, so a started lane's sleeping loops
    and its in-flight verify's abort poll run at production cadence instead of
    pumping the clock."""

    @pytest.mark.asyncio
    @pytest.mark.medium
    @pytest.mark.timing(reason='the real time a requested sleep takes is the behaviour under test')
    async def test_a_sleep_takes_its_full_requested_period_of_real_time(self) -> None:
        clock = real_paced_verify_clock()
        sleeping = asyncio.create_task(clock.sleep(3600.0))
        try:
            done, _ = await asyncio.wait({sleeping}, timeout=0.1)
            assert sleeping not in done
        finally:
            sleeping.cancel()
            await asyncio.gather(sleeping, return_exceptions=True)

    @pytest.mark.asyncio
    @pytest.mark.medium
    @pytest.mark.timing(reason='the real time a poll with nothing finished takes is the behaviour under test')
    async def test_a_poll_takes_its_full_requested_period_of_real_time(self) -> None:
        clock = real_paced_verify_clock()
        forever = asyncio.create_task(asyncio.Event().wait())
        polling = asyncio.create_task(clock.wait_for_any({forever}, timeout=3600.0))
        try:
            done, _ = await asyncio.wait({polling}, timeout=0.1)
            assert polling not in done
        finally:
            polling.cancel()
            forever.cancel()
            await asyncio.gather(polling, forever, return_exceptions=True)

    @pytest.mark.asyncio
    @pytest.mark.timing(reason='a poll ending when what it polls finishes, not at its period, is the behaviour under test')
    async def test_a_poll_returns_once_what_it_polls_finishes(self) -> None:
        clock = real_paced_verify_clock()
        release = asyncio.Event()
        polled = asyncio.create_task(release.wait())
        polling = asyncio.create_task(clock.wait_for_any({polled}, timeout=3600.0))
        release.set()
        assert await polling == {polled}

    @pytest.mark.asyncio
    async def test_a_short_sleep_is_not_stretched(self) -> None:
        await real_paced_verify_clock().sleep(0.01)

    @pytest.mark.asyncio
    async def test_it_keeps_an_in_flight_verify_healthy(self, tmp_path: Path) -> None:
        clock = real_paced_verify_clock()
        first = await clock.newest_content_mtime(tmp_path)
        second = await clock.newest_content_mtime(tmp_path)
        assert first is not None and second is not None
        assert second > first


@dataclasses.dataclass(frozen=True)
class _Request:
    """The two fields ``LaneRun.reaches`` reads off a request it watches."""

    task_id: str
    result: asyncio.Future[Any]


def _request(task_id: str) -> _Request:
    return _Request(task_id, asyncio.get_running_loop().create_future())


async def _runs_until_cancelled() -> None:
    await asyncio.Event().wait()


async def _returns() -> None:
    return None


async def _raises_boom() -> None:
    raise RuntimeError('boom')


async def _drive_returns_false() -> bool:
    return False


@contextlib.asynccontextmanager
async def _lane_run(
    run: Callable[[], Coroutine[Any, Any, object]] = _runs_until_cancelled,
) -> AsyncIterator[LaneRun]:
    """A ``LaneRun`` around a stand-in task driving the lane; by default one that never ends."""
    task = asyncio.create_task(run())
    try:
        yield LaneRun(task)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


def _with_a_value(future: asyncio.Future[Any]) -> Callable[[object], bool]:
    future.set_result('blocked')
    return lambda outcome: outcome == 'blocked'


def _with_an_exception(future: asyncio.Future[Any]) -> Callable[[object], bool]:
    error = RuntimeError('rejected')
    future.set_exception(error)
    return lambda outcome: outcome is error


def _by_cancelling(future: asyncio.Future[Any]) -> Callable[[object], bool]:
    future.cancel()
    return lambda outcome: isinstance(outcome, asyncio.CancelledError)


@contextlib.contextmanager
def _leaves_no_task_pending() -> Iterator[None]:
    before = asyncio.all_tasks()
    yield
    assert asyncio.all_tasks() <= before


def _between_two_rechecks(act: Callable[[], object]) -> list[float]:
    """Run *act* before ``until``'s first re-check; the list gets the loop time it ran at."""
    loop = asyncio.get_running_loop()
    ran_at: list[float] = []

    def run() -> None:
        ran_at.append(loop.time())
        act()

    loop.call_later(_BETWEEN_TWO_RECHECKS_LOOP_SECS, run)
    return ran_at


_PAST_ANY_DEADLINE_LOOP_SECS = 10_000_000  # under 2**24, where the virtual clock stops firing timers: tkt_0RXWH83CCRAQ589CQP69S9RCFF
_HELD_PAST_OUTCOMES_DEADLINE_LOOP_SECS = 600  # five times outcome's default 120 s; each until re-check costs one loop iteration, so not _PAST_ANY_DEADLINE_LOOP_SECS
_BETWEEN_TWO_RECHECKS_LOOP_SECS = 0.01  # short of until's first 0.05 s re-check, so a wait still at this loop time woke on the event itself

_OUTCOME_WAITS = pytest.mark.parametrize(
    'wait', [{}, {'timeout': None}], ids=['default-deadline', 'no-deadline'],
)


class TestLaneRunReachesABarrier:
    """``LaneRun.reaches``: wait, with no clock, for a barrier the lane must reach.

    It fails at once on the two states from which the barrier can no longer be
    reached in order: the task driving the lane ended, or a request that must
    still be pending was resolved.
    """

    @pytest.mark.asyncio
    async def test_it_waits_while_the_lane_runs_then_returns_once_the_barrier_is_set(self):
        barrier = asyncio.Event()
        request = _request('H')
        async with _lane_run() as run:
            with _leaves_no_task_pending():
                reached = asyncio.create_task(
                    run.reaches(barrier, label='H under way', unresolved=(request,)),
                )
                await asyncio.sleep(0)
                assert not reached.done()

                barrier.set()
                assert await reached is None

    @pytest.mark.asyncio
    async def test_a_set_barrier_wins_over_a_watched_request_already_resolved(self):
        barrier = asyncio.Event()
        barrier.set()
        request = _request('H')
        request.result.set_result('merged')
        async with _lane_run() as run:
            with _leaves_no_task_pending():
                assert await run.reaches(
                    barrier, label='H under way', unresolved=(request,),
                ) is None

    @pytest.mark.parametrize('resolve', [_with_a_value, _with_an_exception, _by_cancelling])
    @pytest.mark.asyncio
    async def test_a_watched_request_resolved_first_fails_naming_it_and_its_outcome(
        self, resolve: Callable[[asyncio.Future[Any]], Callable[[object], bool]],
    ):
        barrier = asyncio.Event()
        pending, resolved = _request('H'), _request('S')
        is_its_outcome = resolve(resolved.result)
        async with _lane_run() as run:
            with _leaves_no_task_pending():
                with pytest.raises(RequestResolvedBeforeBarrier) as raised:
                    await run.reaches(
                        barrier, label="S's tip verify under way",
                        unresolved=(pending, resolved),
                    )

        assert raised.value.label == "S's tip verify under way"
        assert raised.value.task_id == 'S'
        assert is_its_outcome(raised.value.outcome)
        assert isinstance(raised.value, AssertionError)

    @pytest.mark.parametrize(
        'driver', [_returns, _drive_returns_false], ids=['lane-run', 'harness-drive'],
    )
    @pytest.mark.asyncio
    async def test_a_lane_whose_driving_task_returns_first_fails_naming_the_barrier(
        self, driver: Callable[[], Coroutine[Any, Any, object]],
    ):
        barrier = asyncio.Event()
        async with _lane_run(driver) as run:
            with _leaves_no_task_pending():
                with pytest.raises(LaneStoppedBeforeBarrier) as raised:
                    await run.reaches(barrier, label='H under way', unresolved=(_request('H'),))

        assert raised.value.label == 'H under way'
        assert isinstance(raised.value, AssertionError)

    @pytest.mark.asyncio
    async def test_a_lane_whose_run_raises_first_propagates_that_exception(self):
        barrier = asyncio.Event()
        async with _lane_run(_raises_boom) as run:
            with _leaves_no_task_pending():
                with pytest.raises(RuntimeError, match='boom'):
                    await run.reaches(barrier, label='H under way')


class TestLaneRunUntil:
    """``LaneRun.until``: wait, with no deadline, until a condition on lane state holds.

    It fails at once on the same two states as ``reaches``: the task driving the
    lane ended, or a request that must still be pending was resolved.
    """

    @pytest.mark.asyncio
    async def test_it_waits_while_the_lane_runs_then_returns_once_the_condition_holds(self):
        state = {'holds': False}
        request = _request('N+1')
        async with _lane_run() as run:
            with _leaves_no_task_pending():
                reached = asyncio.create_task(
                    run.until(
                        lambda: state['holds'], label='N+1 awaiting verify',
                        unresolved=(request,),
                    ),
                )
                await asyncio.sleep(0)
                assert not reached.done()

                state['holds'] = True
                assert await reached is None

    @pytest.mark.asyncio
    async def test_a_condition_already_holding_wins_over_a_stopped_lane_and_a_resolved_request(
        self,
    ):
        request = _request('N+1')
        async with _lane_run(_returns) as run:
            await asyncio.wait({run.task})
            request.result.set_result('merged')
            with _leaves_no_task_pending():
                assert await run.until(
                    lambda: True, label='N+1 awaiting verify', unresolved=(request,),
                ) is None

    @pytest.mark.parametrize('resolve', [_with_a_value, _with_an_exception, _by_cancelling])
    @pytest.mark.asyncio
    async def test_a_watched_request_resolved_first_fails_naming_it_and_its_outcome(
        self, resolve: Callable[[asyncio.Future[Any]], Callable[[object], bool]],
    ):
        pending, resolved = _request('H'), _request('S')
        is_its_outcome = resolve(resolved.result)
        async with _lane_run() as run:
            with _leaves_no_task_pending():
                with pytest.raises(RequestResolvedBeforeBarrier) as raised:
                    await run.until(
                        lambda: False, label='S awaiting verify',
                        unresolved=(pending, resolved),
                    )

        assert raised.value.label == 'S awaiting verify'
        assert raised.value.task_id == 'S'
        assert is_its_outcome(raised.value.outcome)
        assert isinstance(raised.value, AssertionError)

    @pytest.mark.asyncio
    async def test_a_request_resolved_while_waiting_fails_naming_it(self):
        request = _request('N+1')
        async with _lane_run() as run:
            with _leaves_no_task_pending():
                waiting = asyncio.create_task(
                    run.until(
                        lambda: False, label='N+1 awaiting verify', unresolved=(request,),
                    ),
                )
                await asyncio.sleep(0)
                assert not waiting.done()

                request.result.set_result('merged')
                with pytest.raises(RequestResolvedBeforeBarrier) as raised:
                    await waiting

        assert raised.value.task_id == 'N+1'
        assert raised.value.outcome == 'merged'

    @pytest.mark.asyncio
    async def test_a_lane_whose_run_returns_first_fails_naming_the_condition(self):
        async with _lane_run(_returns) as run:
            with _leaves_no_task_pending():
                with pytest.raises(LaneStoppedBeforeBarrier) as raised:
                    await run.until(
                        lambda: False, label='N+1 awaiting verify',
                        unresolved=(_request('N+1'),),
                    )

        assert raised.value.label == 'N+1 awaiting verify'
        assert isinstance(raised.value, AssertionError)

    @pytest.mark.asyncio
    async def test_a_lane_whose_run_raises_first_propagates_that_exception(self):
        async with _lane_run(_raises_boom) as run:
            with _leaves_no_task_pending():
                with pytest.raises(RuntimeError, match='boom'):
                    await run.until(lambda: False, label='N+1 awaiting verify')

    @virtual_clock_test
    async def test_a_watched_request_resolving_wakes_the_wait_before_the_next_recheck(self):
        request = _request('N+1')
        resolved_at = _between_two_rechecks(lambda: request.result.set_result('merged'))
        async with _lane_run() as run:
            with _leaves_no_task_pending():
                with pytest.raises(RequestResolvedBeforeBarrier):
                    await run.until(
                        lambda: False, label='N+1 awaiting verify', unresolved=(request,),
                    )
                assert [asyncio.get_running_loop().time()] == resolved_at

    @virtual_clock_test
    async def test_the_lane_stopping_wakes_the_wait_before_the_next_recheck(self):
        stop = asyncio.Event()
        stopped_at = _between_two_rechecks(stop.set)

        async def runs_until_stopped() -> None:
            await stop.wait()

        async with _lane_run(runs_until_stopped) as run:
            with _leaves_no_task_pending():
                with pytest.raises(LaneStoppedBeforeBarrier):
                    await run.until(lambda: False, label='N+1 awaiting verify')
                assert [asyncio.get_running_loop().time()] == stopped_at

    @virtual_clock_test
    async def test_no_loop_clock_deadline_ends_the_wait(self):
        """No loop-clock deadline armed by ``until`` fires before the condition holds."""
        state = {'holds': False}
        request = _request('N+1')
        asyncio.get_running_loop().call_later(
            _HELD_PAST_OUTCOMES_DEADLINE_LOOP_SECS, state.__setitem__, 'holds', True,
        )
        async with _lane_run() as run:
            with _leaves_no_task_pending():
                assert await run.until(
                    lambda: state['holds'], label='N+1 awaiting verify',
                    unresolved=(request,),
                ) is None


class TestLaneRunOutcome:
    """``LaneRun.outcome`` watches the task driving the lane while it waits for a request."""

    @_OUTCOME_WAITS
    @pytest.mark.asyncio
    async def test_a_lane_whose_run_returns_first_fails_naming_the_request(
        self, wait: dict[str, float | None],
    ):
        async with _lane_run(_returns) as run:
            with pytest.raises(LaneStoppedBeforeResolving) as raised:
                await run.outcome(_request('H'), **wait)

        assert raised.value.task_id == 'H'
        assert isinstance(raised.value, AssertionError)

    @_OUTCOME_WAITS
    @pytest.mark.asyncio
    async def test_a_lane_whose_run_raises_first_propagates_that_exception(
        self, wait: dict[str, float | None],
    ):
        async with _lane_run(_raises_boom) as run:
            with pytest.raises(RuntimeError, match='boom'):
                await run.outcome(_request('H'), **wait)

    @_OUTCOME_WAITS
    @pytest.mark.asyncio
    async def test_a_resolved_request_wins_over_a_lane_that_has_returned(
        self, wait: dict[str, float | None],
    ):
        request = _request('H')
        request.result.set_result('merged')
        async with _lane_run(_returns) as run:
            await asyncio.wait({run.task})
            assert await run.outcome(request, **wait) == 'merged'

    @virtual_clock_test
    async def test_with_no_timeout_no_deadline_ends_the_wait(self):
        """The request resolves ten million idle loop-clock seconds in.

        A loop-clock deadline fires before that, whenever it was armed. A
        wall-clock deadline polled in loop-clock slices (``wait_responsive``)
        would need tens of millions of slices to get there, so its cap ends it
        first.
        """
        request = _request('H')
        asyncio.get_running_loop().call_later(
            _PAST_ANY_DEADLINE_LOOP_SECS, request.result.set_result, 'merged',
        )
        async with _lane_run() as run:
            with _leaves_no_task_pending():
                assert await run.outcome(request, timeout=None) == 'merged'


class TestLaneSceneConfigHoldsTheScheduleOff:
    """A lane scene runs the rotating merge test schedule off unless it names a mode.

    The suite reads the operational ``dark-factory-orchestrator.yaml``, which
    runs the schedule in mode log; each test here points ``ORCH_CONFIG_PATH``
    at its own log-mode yaml so the contract holds whatever that file says.
    """

    @staticmethod
    def _log_mode_project_yaml(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        project_yaml = tmp_path / 'project.yaml'
        project_yaml.write_text('merge_test_schedule:\n  mode: log\n')
        monkeypatch.setenv('ORCH_CONFIG_PATH', str(project_yaml))

    @pytest.mark.defect('review:12432:f1ceaacb9f44')
    def test_a_log_mode_project_yaml_leaves_the_scene_schedule_at_its_defaults(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ):
        self._log_mode_project_yaml(tmp_path, monkeypatch)

        config = lane_scene_config(tmp_path, GitConfig())

        assert config.merge_test_schedule == MergeTestScheduleConfig()

    def test_a_scene_that_names_the_schedule_keeps_its_own(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ):
        self._log_mode_project_yaml(tmp_path, monkeypatch)

        config = lane_scene_config(
            tmp_path, GitConfig(), merge_test_schedule=MergeTestScheduleConfig(mode=Mode.LOG),
        )

        assert config.merge_test_schedule.mode is Mode.LOG


class TestLaneScenePins:
    """``lane_scene_pins`` is the one home of the knobs a lane scene holds at their code defaults.

    Each test points ``ORCH_CONFIG_PATH`` at a yaml that switches every pinned
    knob on, the way the operational ``dark-factory-orchestrator.yaml`` does,
    so the contract holds whatever that file says.
    """

    @staticmethod
    def _switched_on_project_yaml(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        project_yaml = tmp_path / 'project.yaml'
        project_yaml.write_text('merge_evidence:\n  scan: auto\nmerge_test_schedule:\n  mode: log\n')
        monkeypatch.setenv('ORCH_CONFIG_PATH', str(project_yaml))

    def test_a_config_built_with_the_pins_holds_each_knob_at_its_default(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ):
        self._switched_on_project_yaml(tmp_path, monkeypatch)

        config = OrchestratorConfig(project_root=tmp_path, **lane_scene_pins())

        assert (config.merge_evidence, config.merge_test_schedule) == (
            MergeEvidenceConfig(), MergeTestScheduleConfig(),
        )

    def test_lane_scene_config_holds_every_pin(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ):
        self._switched_on_project_yaml(tmp_path, monkeypatch)
        pins = lane_scene_pins()

        config = lane_scene_config(tmp_path, GitConfig())

        assert {name: getattr(config, name) for name in pins} == pins
