"""WorkerPasses over a real TriageStore, WriteJournal and TriageObserver: one supervised tick (leaf η).

The subject is ``server/triage_worker.py::WorkerPasses.run_tick``. The
candidate transport and the parent reader are the doubles. The clock is a
SettableClock the test moves, so back-off and saturation timing never sleep;
only the per-pass deadline test waits on a real (short) deadline.
"""

from __future__ import annotations

import asyncio
import contextlib
import sqlite3
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from _triage_controller_fixtures import (
    SETTLE_GRACE,
    HangingTransport,
    WorkerRig,
    held_write_lock,
    refused,
    worker_rig,
)
from _triage_observer_fixtures import (
    CHILD_TEXT,
    PARENT_TEXT,
    POLICY,
    CandidateTransport,
    GatedTransport,
    journal_write_op,
    live_request,
    throttled,
)

from fused_memory.config.triage_rollout import TriageRolloutConfig
from fused_memory.maintenance.triage_rollout_status import (
    PRODUCER_ATTEMPTS,
    PRODUCER_JOURNAL_ADDS,
    PRODUCER_RUNNING,
)
from fused_memory.server.triage_candidate import CandidateDecision
from fused_memory.server.triage_candidate_lane import CandidateLane
from fused_memory.server.triage_duplicates import DuplicateProbe
from fused_memory.server.triage_latency import LatencyLog
from fused_memory.server.triage_separation_checks import SeparationChecks
from fused_memory.server.triage_worker import StoreLossWatch, TickReport, WorkerPasses
from fused_memory.services.triage_controls import ControlFault, require_text_free
from fused_memory.services.triage_evidence import (
    ArmRequest,
    GapReason,
    Phase,
    TransitionCause,
    TriageLimits,
    UncheckedSeparation,
    WatermarkSource,
    WorkState,
)
from fused_memory.services.triage_measurements import LatencyKind
from fused_memory.services.triage_observation import (
    ObservedAction,
    ObservedKeepReason,
    ShadowVerdict,
)
from fused_memory.services.triage_store import TriageStore, UnavailableReason

pytestmark = pytest.mark.medium

CONFIG = TriageRolloutConfig()


def _lane(rig: WorkerRig, transport: Any, config: TriageRolloutConfig = CONFIG) -> CandidateLane:
    return CandidateLane(transport, config=config, clock=rig.clock)


async def _no_duplicate(*_args: Any, **_kwargs: Any) -> bool:
    return False


async def _reads_back(_found: UncheckedSeparation) -> bool:
    return True


def _checks(rig: WorkerRig, duplicate_probe: DuplicateProbe = _no_duplicate) -> SeparationChecks:
    """The real check pass over the rig's store; the lookups behind it are the doubles."""
    return SeparationChecks(
        rig.store, duplicate_probe=duplicate_probe, reader=_reads_back, clock=rig.clock,
        lookup_seconds=CONFIG.store_deadline_seconds,
    )


def _latency(rig: WorkerRig, **kwargs: Any) -> LatencyLog:
    return LatencyLog(rig.store.measurements, clock=rig.clock, **kwargs)


def _passes(rig: WorkerRig, transport: Any, *, lane: CandidateLane | None = None, **kwargs: Any) -> WorkerPasses:
    kwargs.setdefault('config', CONFIG)
    kwargs.setdefault('checks', _checks(rig))
    kwargs.setdefault('latency', _latency(rig))
    shared = _lane(rig, transport, kwargs['config']) if lane is None else lane
    return WorkerPasses(rig.store, rig.observer, shared, **kwargs)


async def _verdict(store: TriageStore, write_op_id: str) -> ShadowVerdict | None:
    evidence = await store.trial_evidence(write_op_id)
    assert evidence is not None
    return evidence.verdict


async def _pending(store: TriageStore, write_op_id: str) -> bool:
    evidence = await store.trial_evidence(write_op_id)
    assert evidence is not None
    return evidence.record.work is WorkState.PENDING


def _text_free(report: TickReport) -> None:
    detail = report.beat_detail
    assert require_text_free(detail) == detail
    assert CHILD_TEXT not in repr(detail)
    assert PARENT_TEXT not in repr(detail)


class TestOneTick:
    @pytest.mark.asyncio
    async def test_a_tick_settles_audits_scores_purges_and_beats_text_free(self, tmp_path: Path):
        async with worker_rig(tmp_path) as rig:
            ops = await rig.linked('a-1', 'a-2')
            rig.clock.advance(SETTLE_GRACE * 2)
            transport = CandidateTransport()
            passes = _passes(rig, transport)

            report = await passes.run_tick(rig.clock())

            assert report.faults == frozenset()
            assert report.shed is False
            assert transport.trials_sent(['trial-a-1', 'trial-a-2']) == {'trial-a-1', 'trial-a-2'}
            for name, op in ops.items():
                assert await _verdict(rig.store, op) is not None, name
            _text_free(report)
            detail = report.beat_detail
            status = rig.observer.status()
            assert detail[PRODUCER_RUNNING] is True
            assert detail[PRODUCER_ATTEMPTS] == status.attempts == 2
            assert detail['offers'] == {outcome.value: n for outcome, n in status.offers.items()}
            assert detail['settled'] == {'settled': 2}
            assert detail['scanned'] == 2
            assert detail[PRODUCER_JOURNAL_ADDS] == 2
            assert sum(detail['scored'].values()) == 2
            assert detail['pending_count'] == 0 == await rig.store.pending_count()
            journal_mark = (await rig.store.watermarks(rig.epoch.epoch_id))[WatermarkSource.JOURNAL]
            assert journal_mark > 0
            assert detail['watermarks'] == {WatermarkSource.JOURNAL.value: journal_mark}
            assert {'pair_texts_deleted', 'receipts_expired', 'more_remaining'} <= set(detail['purged'])

            again = await passes.run_tick(rig.clock())

            assert again.beat_detail['scanned'] == 0
            assert again.beat_detail[PRODUCER_JOURNAL_ADDS] == 2


async def _checked(store: TriageStore, write_op_id: str) -> bool:
    evidence = await store.trial_evidence(write_op_id)
    assert evidence is not None
    return evidence.check is not None


class TestSeparationChecks:
    @pytest.mark.asyncio
    async def test_a_tick_checks_the_separations_it_scored(self, tmp_path: Path):
        async with worker_rig(tmp_path) as rig:
            ops = await rig.linked('c-1', 'c-2')

            async def finds_one(project_id: str, content: str, **_kwargs: Any) -> bool:
                return 'trial-c-2' in content

            report = await _passes(rig, CandidateTransport(), checks=_checks(rig, finds_one)).run_tick(rig.clock())

            assert report.beat_detail['separations'] == {
                'checked': 2, 'duplicates': 1, 'unreadable': 0, 'failed': 0,
            }
            assert report.faults == frozenset()
            _text_free(report)
            found = {name: await rig.store.trial_evidence(op) for name, op in ops.items()}
            assert {name: e and e.check and e.check.duplicate for name, e in found.items()} == {
                'c-1': False, 'c-2': True,
            }

    @pytest.mark.asyncio
    async def test_a_tick_checks_at_most_eight_and_later_ticks_the_rest(self, tmp_path: Path):
        async with worker_rig(tmp_path) as rig:
            names = [f'm-{n}' for n in range(10)]
            ops = await rig.linked(*names)
            passes = _passes(rig, CandidateTransport())

            first = await passes.run_tick(rig.clock())
            unchecked = [found.trial for found in await rig.store.unchecked_separations(20)]
            second = await passes.run_tick(rig.clock())

            assert first.beat_detail['separations']['checked'] == 8
            settled = {op: await rig.store.trial_evidence(op) for op in ops.values()}
            order = sorted(
                (e.record for e in settled.values() if e is not None),
                key=lambda record: (record.settled_at, record.key.write_key),
            )
            assert unchecked == order[8:]
            assert second.beat_detail['separations']['checked'] == 2
            assert all([await _checked(rig.store, op) for op in ops.values()])

    @pytest.mark.asyncio
    async def test_a_check_pass_the_store_ends_is_store_lost_and_ends_no_other_pass(self, tmp_path: Path):
        async with worker_rig(tmp_path) as rig:
            ops = await rig.linked('s-1')
            with contextlib.closing(sqlite3.connect(rig.store.db_path, isolation_level=None)) as raw:
                raw.execute(
                    'CREATE TRIGGER refuse_check BEFORE INSERT ON separation_checks'
                    " BEGIN SELECT RAISE(ABORT, 'refused'); END"
                )

            report = await _passes(rig, CandidateTransport()).run_tick(rig.clock())

            assert report.beat_detail['pass_errors'] == {'separations': UnavailableReason.STORAGE.value}
            assert ControlFault.STORE_LOST in report.faults
            assert report.beat_detail['separations'] == {}
            assert await _verdict(rig.store, ops['s-1']) is not None
            assert report.beat_detail['purged'] and report.beat_detail['pending_count'] == 0

    @pytest.mark.asyncio
    async def test_reconcile_runs_no_check(self, tmp_path: Path):
        async with worker_rig(tmp_path) as rig:
            ops = await rig.linked('r-1')
            await rig.observer.settle_offered(10)
            evidence = await rig.store.trial_evidence(ops['r-1'])
            assert evidence is not None
            separated = ShadowVerdict(
                action=ObservedAction.STANDALONE, keep_reason=None, keep_check=None, critical_path_seconds=1.0,
                spend_usd=0.001, spend_is_bound=False, policy_digest=POLICY,
            )
            await rig.store.finish_work(evidence.record.key, separated)
            passes = _passes(rig, CandidateTransport())

            report = await passes.reconcile()

            assert 'separations' not in report.beat_detail
            assert not await _checked(rig.store, ops['r-1'])
            await passes.run_tick(rig.clock())
            assert await _checked(rig.store, ops['r-1'])


class TestLatencyFlush:
    @staticmethod
    async def _reads(rig: WorkerRig) -> int:
        day = timedelta(days=1)
        return len(await rig.store.measurements.latencies(
            LatencyKind.READ, since=rig.clock() - day, before=rig.clock() + day,
        ))

    @pytest.mark.asyncio
    async def test_a_tick_writes_the_buffered_samples(self, tmp_path: Path):
        async with worker_rig(tmp_path) as rig:
            latency = _latency(rig, capacity=2)
            for _ in range(3):
                latency.note_read(latency.now(), noted=False)

            report = await _passes(rig, CandidateTransport(), latency=latency).run_tick(rig.clock())

            assert report.beat_detail['latency'] == {'written': 2, 'dropped': 1}
            assert await self._reads(rig) == 2
            _text_free(report)

    @pytest.mark.asyncio
    async def test_a_failed_flush_is_store_lost_ends_no_other_pass_and_is_retried(self, tmp_path: Path):
        async with worker_rig(tmp_path) as rig:
            latency = _latency(rig)
            passes = _passes(rig, CandidateTransport(), latency=latency)
            with contextlib.closing(sqlite3.connect(rig.store.db_path, isolation_level=None)) as raw:
                raw.execute('ALTER TABLE latency_samples RENAME TO latency_aside')
                empty = await passes.run_tick(rig.clock())
                latency.note_read(latency.now(), noted=False)

                failed = await passes.run_tick(rig.clock())

                raw.execute('ALTER TABLE latency_aside RENAME TO latency_samples')
            again = await passes.run_tick(rig.clock())

            # With nothing buffered the pass never asks the store.
            assert (empty.beat_detail['pass_errors'], empty.faults) == ({}, frozenset())
            assert failed.beat_detail['pass_errors'] == {'latency': UnavailableReason.STORAGE.value}
            assert ControlFault.STORE_LOST in failed.faults
            assert failed.beat_detail['latency'] == {'written': 0, 'dropped': 0}
            assert failed.beat_detail['purged'] and failed.beat_detail['pending_count'] == 0
            assert again.beat_detail['latency'] == {'written': 1, 'dropped': 0}
            assert await self._reads(rig) == 1


class TestCandidateBackoff:
    @pytest.mark.asyncio
    async def test_one_throttle_keeps_baseline_sheds_until_retry_after_then_one_probe_reopens(
        self, tmp_path: Path,
    ):
        async with worker_rig(tmp_path) as rig:
            names = ['t-1', 't-2', 't-3', 't-4', 't-5']
            ops = await rig.linked(*names)
            transport = CandidateTransport({'trial-t-1': throttled(90)})
            passes = _passes(rig, transport)
            start = rig.clock()

            first = await passes.run_tick(start)

            assert first.faults == frozenset()
            assert first.shed is False
            verdict = await _verdict(rig.store, ops['t-1'])
            assert verdict is not None
            assert verdict.action is ObservedAction.KEEP
            assert verdict.keep_reason is ObservedKeepReason.THROTTLED
            waiting = [name for name in names if await _pending(rig.store, ops[name])]
            assert len(waiting) >= 3
            sent = len(transport.sent)

            for offset in (30, 60, 89):
                rig.clock.now = start + timedelta(seconds=offset)
                shed = await passes.run_tick(rig.clock())
                assert shed.shed is True, offset
                assert shed.faults == frozenset(), offset
            assert len(transport.sent) == sent

            rig.clock.now = start + timedelta(seconds=90)
            probe = await passes.run_tick(rig.clock())

            assert probe.shed is False
            assert probe.faults == frozenset()
            still = [name for name in waiting if await _pending(rig.store, ops[name])]
            assert len(still) == len(waiting) - 1

            rig.clock.advance(timedelta(seconds=1))
            reopened = await passes.run_tick(rig.clock())

            assert reopened.faults == frozenset()
            assert reopened.shed is False
            assert [name for name in names if await _pending(rig.store, ops[name])] == []

    @pytest.mark.asyncio
    async def test_five_consecutive_failures_latch_probe_failures(self, tmp_path: Path):
        async with worker_rig(tmp_path) as rig:
            await rig.linked(*[f'f-{index}' for index in range(8)])
            passes = _passes(rig, CandidateTransport({'trial-f-': throttled(5)}))
            start = rig.clock()

            first = await passes.run_tick(start)
            rig.clock.now = start + timedelta(seconds=59)
            floor = await passes.run_tick(rig.clock())
            probes: list[TickReport] = []
            for probe in range(1, 5):
                rig.clock.now = start + timedelta(seconds=60 * probe)
                probes.append(await passes.run_tick(rig.clock()))

            assert first.faults == frozenset()
            assert floor.shed is True, 'the 60 s floor outlasts a shorter Retry-After'
            assert [report.shed for report in probes] == [False] * 4
            assert [ControlFault.PROBE_FAILURES in report.faults for report in probes] == [
                False, False, False, True,
            ]

    @pytest.mark.asyncio
    async def test_an_authentication_fault_is_auth_lost_at_once(self, tmp_path: Path):
        async with worker_rig(tmp_path) as rig:
            await rig.linked('k-1')

            report = await _passes(rig, CandidateTransport({'trial-k-': refused()})).run_tick(rig.clock())

            assert ControlFault.AUTH_LOST in report.faults


class TestSharedLane:
    """Live decisions on the controller's lane shed, and latch through, the background worker."""

    @pytest.mark.asyncio
    async def test_a_live_throttle_sheds_the_next_tick(self, tmp_path: Path):
        async with worker_rig(tmp_path) as rig:
            await rig.linked('w-1')
            transport = CandidateTransport({'live-1': throttled(90)})
            lane = _lane(rig, transport)
            passes = _passes(rig, transport, lane=lane)

            live = await lane.decide_live(live_request('live-1'), budget_seconds=15.0)
            report = await passes.run_tick(rig.clock())

            assert isinstance(live, CandidateDecision)
            assert report.shed is True
            assert transport.trials_sent(['trial-w-1']) == set()

    @pytest.mark.asyncio
    async def test_five_failed_live_probes_latch_probe_failures(self, tmp_path: Path):
        async with worker_rig(tmp_path) as rig:
            transport = CandidateTransport({'live-': throttled(5)})
            lane = _lane(rig, transport)
            passes = _passes(rig, transport, lane=lane)
            for attempt in range(5):
                assert isinstance(
                    await lane.decide_live(live_request(f'live-{attempt}'), budget_seconds=15.0),
                    CandidateDecision,
                )
                rig.clock.advance(timedelta(seconds=CONFIG.throttle_floor_seconds))

            report = await passes.run_tick(rig.clock())

            assert ControlFault.PROBE_FAILURES in report.faults

    @pytest.mark.asyncio
    async def test_a_live_authentication_fault_is_auth_lost_at_the_next_tick(self, tmp_path: Path):
        async with worker_rig(tmp_path) as rig:
            transport = CandidateTransport({'live-k': refused()})
            lane = _lane(rig, transport)
            passes = _passes(rig, transport, lane=lane)

            await lane.decide_live(live_request('live-k'), budget_seconds=15.0)
            report = await passes.run_tick(rig.clock())

            assert ControlFault.AUTH_LOST in report.faults

    @pytest.mark.asyncio
    async def test_a_rearmed_epoch_starts_clear_of_the_stopped_ones_auth_loss(self, tmp_path: Path):
        async with worker_rig(tmp_path) as rig:
            transport = CandidateTransport({'live-k': refused()})
            lane = _lane(rig, transport)
            passes = _passes(rig, transport, lane=lane)
            await passes.run_tick(rig.clock())
            await lane.decide_live(live_request('live-k'), budget_seconds=15.0)
            assert ControlFault.AUTH_LOST in (await passes.run_tick(rig.clock())).faults
            epoch_id = rig.epoch.epoch_id
            assert (await rig.store.stop(epoch_id, cause=TransitionCause.OPERATOR_STOP, at=rig.clock())).applied
            armed = await rig.store.arm_epoch(ArmRequest(
                release_id='rel-rearmed', policy_digest=POLICY, expected_prior_epoch=epoch_id, at=rig.clock(),
            ))
            assert armed.applied, armed.refusal

            report = await passes.run_tick(rig.clock())

            assert ControlFault.AUTH_LOST not in report.faults

    @pytest.mark.asyncio
    async def test_a_pass_whose_trials_are_all_preempted_keeps_them_pending_and_folds_no_failure(
        self, tmp_path: Path,
    ):
        async with worker_rig(tmp_path) as rig:
            ops = await rig.linked('lane-p1', 'lane-p2')
            transport = GatedTransport()
            lane = _lane(rig, transport)
            passes = _passes(rig, transport, lane=lane)
            tick = asyncio.create_task(passes.run_tick(rig.clock()))
            await transport.entered('lane-p1')
            await transport.entered('lane-p2')

            live = [
                asyncio.create_task(lane.decide_live(live_request(f'lane-l{n}'), budget_seconds=15.0))
                for n in (1, 2)
            ]
            transport.release('lane-l1', 'lane-l2')
            for decision in live:
                assert isinstance(await decision, CandidateDecision)
            report = await tick

            assert report.beat_detail['preempted'] == 2
            assert report.beat_detail['scored'] == {}
            assert transport.cancelled == {'lane-p1', 'lane-p2'}
            for name, op in ops.items():
                assert await _pending(rig.store, op), name
                assert await _verdict(rig.store, op) is None, name
            assert report.faults == frozenset()
            assert report.beat_detail['candidate'] == {'mode': 'score', 'failures': 0, 'reopen_at': None}
            transport.release('lane-p1', 'lane-p2')
            assert (await passes.run_tick(rig.clock())).shed is False


#: A pending queue of two, handed to the store and the worker alike.
TIGHT = TriageLimits(pending_capacity=2)


class TestQueuePressure:
    @pytest.mark.asyncio
    async def test_saturation_latches_only_once_sustained_and_counts_the_gap(self, tmp_path: Path):
        async with worker_rig(tmp_path, limits=TIGHT, settle_grace=timedelta(hours=1)) as rig:
            await rig.unreceipted('q-1', 'q-2', 'q-3')
            gaps = await rig.store.gap_counts(rig.epoch.epoch_id)
            assert gaps[GapReason.QUEUE_FULL] == 1
            passes = _passes(rig, CandidateTransport(), limits=TIGHT)
            start = rig.clock()

            for offset in (0, 150, 299):
                rig.clock.now = start + timedelta(seconds=offset)
                report = await passes.run_tick(rig.clock())
                assert report.faults == frozenset(), offset
                assert report.beat_detail['pending_count'] == 2, offset
            rig.clock.now = start + timedelta(seconds=300)
            sustained = await passes.run_tick(rig.clock())

            assert ControlFault.SATURATION in sustained.faults
            assert (await rig.store.gap_counts(rig.epoch.epoch_id))[GapReason.QUEUE_FULL] == 1

    @pytest.mark.asyncio
    async def test_dropping_below_capacity_resets_the_window(self, tmp_path: Path):
        async with worker_rig(tmp_path, limits=TIGHT, settle_grace=timedelta(hours=1)) as rig:
            ops = await rig.unreceipted('r-1', 'r-2')
            passes = _passes(rig, CandidateTransport(), limits=TIGHT)
            start = rig.clock()

            assert (await passes.run_tick(start)).faults == frozenset()
            await journal_write_op(rig.journal, ops['r-1'], success=False)
            rig.clock.now = start + timedelta(seconds=200)
            below = await passes.run_tick(rig.clock())
            await rig.unreceipted('r-3')
            reports = []
            for offset in (300, 599, 600):
                rig.clock.now = start + timedelta(seconds=offset)
                reports.append(await passes.run_tick(rig.clock()))

            assert below.beat_detail['pending_count'] == 1
            assert below.faults == frozenset()
            assert [ControlFault.SATURATION in report.faults for report in reports] == [False, False, True]


class TestStoreLoss:
    @pytest.mark.asyncio
    async def test_a_closed_store_is_store_lost_and_the_tick_never_raises(self, tmp_path: Path):
        async with worker_rig(tmp_path) as rig:
            await rig.linked('s-1')
            await rig.store.close()

            report = await _passes(rig, CandidateTransport()).run_tick(rig.clock())

            assert ControlFault.STORE_LOST in report.faults
            assert report.beat_detail['pending_count'] is None
            _text_free(report)

    @pytest.mark.asyncio
    async def test_a_busy_store_latches_store_lost_only_after_failure_latch_consecutive_ticks(
        self, tmp_path: Path,
    ):
        async with worker_rig(tmp_path, busy_timeout_ms=50) as rig:
            passes = _passes(rig, CandidateTransport(), config=TriageRolloutConfig(failure_latch=3))

            with held_write_lock(rig.store.db_path):
                reports = [await passes.run_tick(rig.clock()) for _ in range(3)]

            for early in reports[:2]:
                assert ControlFault.STORE_LOST not in early.faults
                assert 'busy' in early.beat_detail['pass_errors'].values()
            assert ControlFault.STORE_LOST in reports[2].faults

    @pytest.mark.asyncio
    async def test_a_tick_the_store_answers_resets_the_busy_streak(self, tmp_path: Path):
        async with worker_rig(tmp_path, busy_timeout_ms=50) as rig:
            passes = _passes(rig, CandidateTransport(), config=TriageRolloutConfig(failure_latch=3))

            with held_write_lock(rig.store.db_path):
                reports = [await passes.run_tick(rig.clock()) for _ in range(2)]
            answered = await passes.run_tick(rig.clock())
            with held_write_lock(rig.store.db_path):
                reports += [await passes.run_tick(rig.clock()) for _ in range(2)]

            assert answered.beat_detail['pass_errors'] == {}
            assert not any(ControlFault.STORE_LOST in report.faults for report in [*reports, answered])

    @pytest.mark.asyncio
    @pytest.mark.defect('followup:15174:esc-15174-1-deferred-suggestions')
    async def test_a_refused_finish_of_a_treated_trial_is_store_lost_and_backs_nothing_off(self, tmp_path: Path):
        async with worker_rig(tmp_path, phase=Phase.FULL) as rig:
            ops = await rig.linked('l-1')
            with contextlib.closing(sqlite3.connect(rig.store.db_path, isolation_level=None)) as raw:
                raw.execute(
                    "CREATE TRIGGER refuse_finish BEFORE UPDATE OF work ON trials "
                    "WHEN OLD.work = 'pending' AND NEW.work = 'done' "
                    "BEGIN SELECT RAISE(ABORT, 'refused'); END"
                )
            transport = CandidateTransport()

            report = await _passes(rig, transport).run_tick(rig.clock())

            await self._store_lost_with_nothing_backed_off(rig, report, transport, ops['l-1'])

    @pytest.mark.asyncio
    @pytest.mark.defect('followup:15174:esc-15174-1-deferred-suggestions')
    async def test_an_unreadable_epoch_history_is_store_lost_and_backs_nothing_off(self, tmp_path: Path):
        async with worker_rig(tmp_path) as rig:
            ops = await rig.linked('r-1')
            with contextlib.closing(sqlite3.connect(rig.store.db_path, isolation_level=None)) as raw:
                # Only store.transitions(), the treated-trial predicate's read, uses this table.
                raw.execute('ALTER TABLE transitions RENAME TO transitions_aside')
            transport = CandidateTransport()

            report = await _passes(rig, transport).run_tick(rig.clock())

            await self._store_lost_with_nothing_backed_off(rig, report, transport, ops['r-1'])

    @staticmethod
    async def _store_lost_with_nothing_backed_off(
        rig: WorkerRig, report: TickReport, transport: CandidateTransport, write_op_id: str,
    ) -> None:
        assert ControlFault.STORE_LOST in report.faults
        assert report.beat_detail['pass_errors']['score'] == UnavailableReason.STORAGE.value
        assert report.beat_detail['candidate'] == {'mode': 'score', 'failures': 0, 'reopen_at': None}
        assert transport.sent == []
        assert await _pending(rig.store, write_op_id)


class TestStoreLossWatch:
    def test_a_non_transient_reason_beside_a_transient_one_latches_at_once(self):
        watch = StoreLossWatch(failure_latch=3)

        assert watch.observe((UnavailableReason.BUSY, UnavailableReason.CLOSED))

    def test_a_transient_only_streak_latches_at_failure_latch(self):
        watch = StoreLossWatch(failure_latch=3)

        assert [watch.observe((UnavailableReason.TIMEOUT,)) for _ in range(3)] == [False, False, True]

    def test_a_tick_without_store_failures_resets_the_streak(self):
        watch = StoreLossWatch(failure_latch=2)

        latched = [watch.observe(reasons) for reasons in (
            (UnavailableReason.BUSY,), (), (UnavailableReason.BUSY,), (UnavailableReason.BUSY,),
        )]

        assert latched == [False, False, False, True]


class TestPassDeadline:
    @pytest.mark.asyncio
    @pytest.mark.timing(reason='the per-pass deadline cutting a hung candidate transport is the behaviour under test')
    async def test_a_hanging_transport_is_cut_by_the_pass_deadline_and_counted_as_a_failure(
        self, tmp_path: Path,
    ):
        async with worker_rig(tmp_path) as rig:
            ops = await rig.linked('h-1')
            transport = HangingTransport()
            passes = _passes(rig, transport, score_deadline_seconds=0.2)

            report = await passes.run_tick(rig.clock())

            assert transport.entered.is_set()
            assert report.faults == frozenset()
            assert report.beat_detail['candidate']['failures'] == 1
            assert await _pending(rig.store, ops['h-1'])
            assert await _verdict(rig.store, ops['h-1']) is None
            _text_free(report)
            rig.clock.advance(timedelta(seconds=1))
            assert (await passes.run_tick(rig.clock())).shed is True
