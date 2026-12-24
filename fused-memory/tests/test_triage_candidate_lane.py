"""CandidateLane: one candidate budget and back-off shared by live and background decisions (PRD write-triage-shadow §6).

The transport is an event-gated double: each trial's calls block on that
trial's own event, so in-flight counts are read without sleeps. The lane's
clock is a SettableClock the test moves.
"""

from __future__ import annotations

import asyncio
import collections
import re
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from _triage_controller_fixtures import refused
from _triage_observer_fixtures import (
    CandidateTransport,
    SettableClock,
    live_request,
    throttled,
)

from fused_memory.config.triage_rollout import TriageRolloutConfig
from fused_memory.llm.openai_responses import ResponsesReply
from fused_memory.server.triage_candidate import (
    CallFault,
    CandidateAction,
    CandidateDecision,
    KeepReason,
)
from fused_memory.server.triage_candidate_lane import (
    CANDIDATE_REQUESTS_IN_FLIGHT,
    Admission,
    CandidateLane,
    ScoreMode,
    ScoreResult,
)

CONFIG = TriageRolloutConfig()
_MARKER = re.compile(r'lane-[a-z0-9]+')
BUDGET = 15.0


class GatedTransport:
    """Each trial's calls wait on that trial's own gate; answers pass unless *scripts* says otherwise."""

    def __init__(self, scripts: dict[str, BaseException] | None = None) -> None:
        self._answers = CandidateTransport(scripts, yields=0)
        self._gates: dict[str, asyncio.Event] = collections.defaultdict(asyncio.Event)
        self._arrivals: dict[str, asyncio.Event] = collections.defaultdict(asyncio.Event)
        self._active: collections.Counter[str] = collections.Counter()
        self.peak = 0
        self.arrived: list[str] = []
        self.cancelled: set[str] = set()

    def script(self, marker: str, answer: BaseException) -> None:
        self._answers.scripts[marker] = answer

    def release(self, *markers: str) -> None:
        for marker in markers:
            self._gates[marker].set()

    async def entered(self, marker: str) -> None:
        await self._arrivals[marker].wait()

    async def __call__(self, **request: Any) -> ResponsesReply:
        found = _MARKER.search(request['user_content'])
        assert found is not None, 'every lane test request carries a lane- marker'
        marker = found.group(0)
        self.arrived.append(marker)
        self._arrivals[marker].set()
        self._active[marker] += 1
        self.peak = max(self.peak, len(+self._active))
        try:
            await self._gates[marker].wait()
        except asyncio.CancelledError:
            self.cancelled.add(marker)
            raise
        finally:
            self._active[marker] -= 1
        return await self._answers(**request)


async def _settle() -> None:
    """Let every ready task run until it blocks; loop yields only, never a wall-clock wait."""
    for _ in range(50):
        await asyncio.sleep(0)


@pytest.fixture
def clock() -> SettableClock:
    return SettableClock(datetime(2026, 12, 24, 9, 0, tzinfo=UTC))


def _lane(transport: Any, clock: SettableClock) -> CandidateLane:
    return CandidateLane(transport, config=CONFIG, clock=clock)


async def _live(lane: CandidateLane, marker: str) -> CandidateDecision | Admission:
    return await lane.decide_live(live_request(marker), budget_seconds=BUDGET)


class TestSlots:
    @pytest.mark.asyncio
    async def test_never_more_than_two_decisions_in_flight(self, clock: SettableClock):
        transport = GatedTransport()
        lane = _lane(transport, clock)
        first = asyncio.create_task(lane.decide_background(live_request('lane-b1')))
        second = asyncio.create_task(lane.decide_background(live_request('lane-b2')))
        await transport.entered('lane-b1')
        await transport.entered('lane-b2')

        third = asyncio.create_task(lane.decide_background(live_request('lane-b3')))
        await _settle()
        assert 'lane-b3' not in transport.arrived

        transport.release('lane-b1')
        assert isinstance(await first, CandidateDecision)
        await transport.entered('lane-b3')
        transport.release('lane-b2', 'lane-b3')
        assert isinstance(await second, CandidateDecision)
        assert isinstance(await third, CandidateDecision)
        assert CANDIDATE_REQUESTS_IN_FLIGHT == 2
        assert transport.peak == 2

    @pytest.mark.asyncio
    async def test_a_live_decision_with_a_free_slot_runs_at_once(self, clock: SettableClock):
        transport = GatedTransport()
        transport.release('lane-l1')

        decision = await _live(_lane(transport, clock), 'lane-l1')

        assert isinstance(decision, CandidateDecision)
        assert decision.action is not CandidateAction.KEEP

    @pytest.mark.asyncio
    async def test_a_live_decision_preempts_background_when_both_slots_are_held(self, clock: SettableClock):
        transport = GatedTransport()
        lane = _lane(transport, clock)
        background = [
            asyncio.create_task(lane.decide_background(live_request(f'lane-b{n}'))) for n in (1, 2)
        ]
        await transport.entered('lane-b1')
        await transport.entered('lane-b2')
        transport.release('lane-l1')

        decision = await _live(lane, 'lane-l1')

        assert isinstance(decision, CandidateDecision)
        assert decision.action is not CandidateAction.KEEP
        done = [task for task in background if task.done()]
        assert len(done) == 1
        assert done[0].result() is Admission.PREEMPTED
        assert len(transport.cancelled) == 1
        assert transport.peak == 2
        transport.release('lane-b1', 'lane-b2')
        survivor = next(task for task in background if task is not done[0])
        assert isinstance(await survivor, CandidateDecision)

    @pytest.mark.asyncio
    async def test_a_live_decision_with_both_slots_held_by_live_work_is_at_capacity(
        self, clock: SettableClock,
    ):
        transport = GatedTransport()
        lane = _lane(transport, clock)
        held = [asyncio.create_task(_live(lane, f'lane-l{n}')) for n in (1, 2)]
        await transport.entered('lane-l1')
        await transport.entered('lane-l2')

        assert await _live(lane, 'lane-l3') is Admission.AT_CAPACITY

        assert 'lane-l3' not in transport.arrived
        transport.release('lane-l1', 'lane-l2')
        for task in held:
            assert isinstance(await task, CandidateDecision)


class TestBackoff:
    @pytest.mark.asyncio
    async def test_a_live_throttle_backs_the_lane_off_until_retry_after(self, clock: SettableClock):
        transport = GatedTransport({'lane-t1': throttled(90)})
        transport.release('lane-t1', 'lane-t2')
        lane = _lane(transport, clock)
        start = clock()

        throttled_decision = await _live(lane, 'lane-t1')

        assert isinstance(throttled_decision, CandidateDecision)
        assert throttled_decision.keep_reason is KeepReason.THROTTLED
        for offset in (0, 60, 89):
            clock.now = start + timedelta(seconds=offset)
            assert await _live(lane, 'lane-t2') is Admission.BACKING_OFF, offset
            async with lane.background_pass() as scoring:
                assert scoring.mode is ScoreMode.SHED, offset
        assert 'lane-t2' not in transport.arrived
        clock.now = start + timedelta(seconds=90)
        assert isinstance(await _live(lane, 'lane-t2'), CandidateDecision)

    @pytest.mark.asyncio
    async def test_a_short_retry_after_backs_off_for_the_floor(self, clock: SettableClock):
        transport = GatedTransport({'lane-t1': throttled(5)})
        transport.release('lane-t1', 'lane-t2')
        lane = _lane(transport, clock)
        start = clock()
        await _live(lane, 'lane-t1')

        clock.now = start + timedelta(seconds=CONFIG.throttle_floor_seconds - 1)
        assert await _live(lane, 'lane-t2') is Admission.BACKING_OFF
        clock.now = start + timedelta(seconds=CONFIG.throttle_floor_seconds)
        assert isinstance(await _live(lane, 'lane-t2'), CandidateDecision)

    async def _backed_off(self, lane: CandidateLane, transport: GatedTransport, clock: SettableClock) -> None:
        transport.script('lane-t0', throttled(5))
        transport.release('lane-t0')
        await _live(lane, 'lane-t0')
        clock.advance(timedelta(seconds=CONFIG.throttle_floor_seconds))

    @pytest.mark.asyncio
    async def test_exactly_one_probe_is_admitted_until_its_result_folds_in(self, clock: SettableClock):
        transport = GatedTransport()
        lane = _lane(transport, clock)
        await self._backed_off(lane, transport, clock)

        probe = asyncio.create_task(_live(lane, 'lane-p1'))
        await transport.entered('lane-p1')
        assert await _live(lane, 'lane-p2') is Admission.BACKING_OFF
        async with lane.background_pass() as scoring:
            assert scoring.mode is ScoreMode.SHED
        transport.release('lane-p1')
        assert isinstance(await probe, CandidateDecision)

        async with lane.background_pass() as scoring:
            assert scoring.mode is ScoreMode.SCORE
        transport.release('lane-p2')
        assert isinstance(await _live(lane, 'lane-p2'), CandidateDecision)

    @pytest.mark.asyncio
    async def test_a_background_probe_holds_the_probe_against_live_work(self, clock: SettableClock):
        transport = GatedTransport()
        lane = _lane(transport, clock)
        await self._backed_off(lane, transport, clock)

        async with lane.background_pass() as scoring:
            assert scoring.mode is ScoreMode.PROBE
            assert await _live(lane, 'lane-p2') is Admission.BACKING_OFF
        transport.release('lane-p2')
        assert isinstance(await _live(lane, 'lane-p2'), CandidateDecision)

    @pytest.mark.asyncio
    async def test_a_cancelled_probe_releases_it(self, clock: SettableClock):
        transport = GatedTransport()
        lane = _lane(transport, clock)
        await self._backed_off(lane, transport, clock)
        probe = asyncio.create_task(_live(lane, 'lane-p1'))
        await transport.entered('lane-p1')

        probe.cancel()
        with pytest.raises(asyncio.CancelledError):
            await probe

        transport.release('lane-p2')
        assert isinstance(await _live(lane, 'lane-p2'), CandidateDecision)

    async def _still_backing_off(
        self, lane: CandidateLane, transport: GatedTransport, clock: SettableClock,
    ) -> None:
        assert await _live(lane, 'lane-c') is Admission.BACKING_OFF
        async with lane.background_pass() as scoring:
            assert scoring.mode is ScoreMode.SHED
        assert 'lane-c' not in transport.arrived

    @pytest.mark.asyncio
    @pytest.mark.defect('review:15174:36f1e3eb8b4a')
    async def test_an_overlapping_shorter_throttle_keeps_the_longer_retry_after(self, clock: SettableClock):
        transport = GatedTransport({'lane-a': throttled(300), 'lane-b': throttled(5)})
        transport.release('lane-c')
        lane = _lane(transport, clock)
        start = clock()
        longer = asyncio.create_task(_live(lane, 'lane-a'))
        shorter = asyncio.create_task(_live(lane, 'lane-b'))
        await transport.entered('lane-a')
        await transport.entered('lane-b')

        transport.release('lane-a')
        assert isinstance(await longer, CandidateDecision)
        transport.release('lane-b')
        assert isinstance(await shorter, CandidateDecision)

        for offset in (61, 299):
            clock.now = start + timedelta(seconds=offset)
            await self._still_backing_off(lane, transport, clock)
        clock.now = start + timedelta(seconds=300)
        assert isinstance(await _live(lane, 'lane-c'), CandidateDecision)

    @pytest.mark.asyncio
    @pytest.mark.defect('review:15174:36f1e3eb8b4a')
    async def test_a_background_failure_folded_after_a_live_throttle_keeps_its_retry_after(
        self, clock: SettableClock,
    ):
        transport = GatedTransport({'lane-a': throttled(300)})
        transport.release('lane-a', 'lane-c')
        lane = _lane(transport, clock)
        start = clock()
        async with lane.background_pass() as scoring:
            assert scoring.mode is ScoreMode.SCORE
            clock.now = start + timedelta(seconds=10)
            assert isinstance(await _live(lane, 'lane-a'), CandidateDecision)

            scoring.fold(ScoreResult.FAILURE)

        for offset in (61, 309):
            clock.now = start + timedelta(seconds=offset)
            assert await _live(lane, 'lane-c') is Admission.BACKING_OFF, offset
        assert 'lane-c' not in transport.arrived
        clock.now = start + timedelta(seconds=310)
        assert isinstance(await _live(lane, 'lane-c'), CandidateDecision)

    @pytest.mark.asyncio
    @pytest.mark.defect('review:15174:0fa03c4f00bb')
    async def test_a_background_decision_parked_behind_a_throttled_live_one_makes_no_call(
        self, clock: SettableClock,
    ):
        transport = GatedTransport({'lane-l1': throttled(90)})
        lane = _lane(transport, clock)
        running = asyncio.create_task(lane.decide_background(live_request('lane-b1')))
        preempted = asyncio.create_task(lane.decide_background(live_request('lane-b2')))
        await transport.entered('lane-b1')
        await transport.entered('lane-b2')
        live = asyncio.create_task(_live(lane, 'lane-l1'))
        await transport.entered('lane-l1')
        parked = asyncio.create_task(lane.decide_background(live_request('lane-b3')))
        await _settle()
        assert 'lane-b3' not in transport.arrived

        transport.release('lane-l1')
        assert isinstance(await live, CandidateDecision)

        assert await parked is Admission.BACKING_OFF
        assert lane.shedding
        assert 'lane-b3' not in transport.arrived
        transport.release('lane-b1', 'lane-b2')
        assert {await running, await preempted} & {Admission.PREEMPTED}

    @pytest.mark.asyncio
    @pytest.mark.defect('review:15174:0fa03c4f00bb')
    async def test_a_parked_background_decision_needs_the_probe_once_the_lane_reopens(
        self, clock: SettableClock,
    ):
        transport = GatedTransport()
        lane = _lane(transport, clock)
        await self._backed_off(lane, transport, clock)
        probe = asyncio.create_task(_live(lane, 'lane-p1'))
        other = asyncio.create_task(_live(lane, 'lane-p2'))
        await transport.entered('lane-p1')
        assert await other is Admission.BACKING_OFF

        assert await lane.decide_background(live_request('lane-b1')) is Admission.BACKING_OFF

        assert 'lane-b1' not in transport.arrived
        transport.release('lane-p1')
        assert isinstance(await probe, CandidateDecision)

    @pytest.mark.asyncio
    async def test_a_background_probe_pass_decides_its_one_trial(self, clock: SettableClock):
        transport = GatedTransport()
        transport.release('lane-b1')
        lane = _lane(transport, clock)
        await self._backed_off(lane, transport, clock)

        async with lane.background_pass() as scoring:
            assert scoring.mode is ScoreMode.PROBE
            assert isinstance(await lane.decide_background(live_request('lane-b1')), CandidateDecision)

    @pytest.mark.asyncio
    async def test_five_consecutive_failed_live_decisions_latch(self, clock: SettableClock):
        transport = GatedTransport()
        lane = _lane(transport, clock)
        latched = []
        for attempt in range(5):
            marker = f'lane-f{attempt}'
            transport.script(marker, throttled(5))
            transport.release(marker)
            decision = await _live(lane, marker)
            assert isinstance(decision, CandidateDecision), attempt
            latched.append(lane.latched)
            clock.advance(timedelta(seconds=CONFIG.throttle_floor_seconds))

        assert latched == [False, False, False, False, True]

    @pytest.mark.asyncio
    async def test_a_live_authentication_fault_marks_auth_loss(self, clock: SettableClock):
        transport = GatedTransport({'lane-k1': refused()})
        transport.release('lane-k1')
        lane = _lane(transport, clock)
        assert lane.auth_lost is False

        await _live(lane, 'lane-k1')

        assert lane.auth_lost is True


class TestBackgroundFold:
    @pytest.mark.asyncio
    async def test_a_pass_folds_once_and_never_after_its_block(self, clock: SettableClock):
        lane = _lane(GatedTransport(), clock)
        async with lane.background_pass() as scoring:
            scoring.fold(ScoreResult.IDLE)
            with pytest.raises(RuntimeError):
                scoring.fold(ScoreResult.SUCCESS)
        async with lane.background_pass() as late:
            pass
        with pytest.raises(RuntimeError):
            late.fold(ScoreResult.FAILURE)

        assert lane.shedding is False

    @pytest.mark.asyncio
    async def test_a_probe_passes_fold_is_in_before_the_probe_is_released(self, clock: SettableClock):
        transport = GatedTransport({'lane-t0': throttled(5)})
        transport.release('lane-t0')
        lane = _lane(transport, clock)
        await _live(lane, 'lane-t0')
        clock.advance(timedelta(seconds=CONFIG.throttle_floor_seconds))

        async with lane.background_pass() as scoring:
            assert scoring.mode is ScoreMode.PROBE
            scoring.fold(ScoreResult.FAILURE)
            assert lane.shedding

        async with lane.background_pass() as after:
            assert after.mode is ScoreMode.SHED

    @pytest.mark.asyncio
    async def test_a_background_refused_key_marks_auth_loss_until_a_success(self, clock: SettableClock):
        transport = GatedTransport()
        transport.release('lane-s1')
        lane = _lane(transport, clock)

        async with lane.background_pass() as scoring:
            scoring.fold(ScoreResult.FAILURE, stopped_by=CallFault.AUTHENTICATION)
        assert lane.auth_lost is True
        clock.advance(timedelta(seconds=CONFIG.throttle_floor_seconds))
        assert isinstance(await _live(lane, 'lane-s1'), CandidateDecision)

        assert lane.auth_lost is False


class TestEpochs:
    async def _faulted(self, lane: CandidateLane, transport: GatedTransport, clock: SettableClock) -> None:
        for attempt in range(CONFIG.failure_latch):
            marker = f'lane-k{attempt}'
            transport.script(marker, refused())
            transport.release(marker)
            assert isinstance(await _live(lane, marker), CandidateDecision)
            clock.advance(timedelta(seconds=CONFIG.throttle_floor_seconds))

    @pytest.mark.asyncio
    async def test_a_new_epoch_clears_the_failure_latch_and_auth_loss_but_not_the_back_off(
        self, clock: SettableClock,
    ):
        transport = GatedTransport()
        lane = _lane(transport, clock)
        lane.enter_epoch('epoch-1')
        await self._faulted(lane, transport, clock)
        transport.script('lane-t', throttled(300))
        transport.release('lane-t')
        await _live(lane, 'lane-t')
        assert lane.latched and lane.auth_lost

        lane.enter_epoch('epoch-2')

        assert lane.latched is False
        assert lane.auth_lost is False
        assert lane.shedding is True

    @pytest.mark.asyncio
    async def test_the_same_epoch_and_the_first_one_noted_keep_the_latch(self, clock: SettableClock):
        transport = GatedTransport()
        lane = _lane(transport, clock)
        await self._faulted(lane, transport, clock)

        lane.enter_epoch('epoch-1')
        lane.enter_epoch('epoch-1')

        assert lane.latched and lane.auth_lost
