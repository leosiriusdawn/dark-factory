"""TriageObserver over a real TriageStore and WriteJournal: capture, handoff, enrollment.

No LLM and no network. The parent reader is the one double; every assertion
reads the store's public methods or the observer's own status.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import sqlite3
from collections.abc import AsyncIterator
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from _mem0_intent_fixtures import set_mem0_intent_created_at
from _triage_observer_fixtures import (
    CANDIDATE_USAGE,
    CHILD_TEXT,
    HANG,
    JUDGE_MODEL,
    PARENT_TEXT,
    PROJECT,
    SETTINGS_DIGEST,
    CandidateTransport,
    ParentReader,
    SettableClock,
    attach_decision,
    candidate_reply,
    capture,
    frozen_over,
    journal_intent,
    journal_write_op,
    live_request,
    open_journal,
    parent_record,
    shadow_store,
    store_at,
    stored_decision,
    throttled,
)
from server.write_triage_harness import configure_triage_config

from fused_memory.config.triage_rollout import TriageRolloutConfig
from fused_memory.maintenance.link_heal_store import text_sha256
from fused_memory.server import triage_candidate, write_triage
from fused_memory.server.triage_candidate import (
    CallerControl,
    CallFault,
    CandidateAction,
    CandidateDecision,
    decide_candidate,
)
from fused_memory.server.triage_candidate_lane import CandidateLane
from fused_memory.server.triage_observer import ParentReader as ParentReaderFn
from fused_memory.server.triage_observer import (
    TriageCapture,
    TriageObserver,
    receipt_of,
    settings_digest,
)
from fused_memory.services.triage_control_store import TriageControlUnavailable
from fused_memory.services.triage_evidence import (
    EpochState,
    GapReason,
    OfferOutcome,
    Receipt,
    ReceiptState,
    SettleOutcome,
    Tally,
    TransitionCause,
    TriageLimits,
    TrialRecord,
    TrialState,
    WatermarkSource,
    WorkState,
)
from fused_memory.services.triage_observation import (
    JudgeAttempt,
    JudgeMeasurement,
    ObservedAction,
    ObservedAttachRefusal,
    ObservedCallerControl,
    ObservedCheck,
    ObservedFailOpenStage,
    ObservedFault,
    ObservedKeepReason,
    ObservedOutcome,
    TargetState,
)
from fused_memory.services.triage_store import (
    MAX_PAGE,
    TriageStore,
    TriageStoreUnavailable,
    UnavailableReason,
)
from fused_memory.services.write_journal import (
    JournaledIntent,
    Mem0IntentStatus,
    Mem0WriteReceipt,
    WriteJournal,
)

pytestmark = pytest.mark.medium


@pytest_asyncio.fixture
async def live(tmp_path: Path) -> AsyncIterator[tuple[TriageStore, EpochState]]:
    store, epoch = await shadow_store(tmp_path / 'triage')
    try:
        yield store, epoch
    finally:
        await store.close()


@pytest_asyncio.fixture
async def journal(tmp_path: Path) -> AsyncIterator[WriteJournal]:
    opened = await open_journal(tmp_path / 'journal')
    try:
        yield opened
    finally:
        await opened.close()


@pytest.fixture
def reader() -> ParentReader:
    return ParentReader()


def _observer(
    store: TriageStore, journal: WriteJournal, reader: ParentReaderFn, **kwargs,
) -> TriageObserver:
    kwargs.setdefault('clock', SettableClock())
    kwargs.setdefault('read_deadline_s', 1.0)
    kwargs.setdefault('settle_grace', timedelta(minutes=10))
    kwargs.setdefault('scope_of', frozen_over(PROJECT))
    return TriageObserver(store, parent_reader=reader, journal=journal, **kwargs)


@pytest_asyncio.fixture
async def observer(
    live: tuple[TriageStore, EpochState], journal: WriteJournal, reader: ParentReader,
) -> AsyncIterator[TriageObserver]:
    made = _observer(live[0], journal, reader)
    try:
        yield made
    finally:
        await made.aclose()


async def _drain(observer: TriageObserver) -> None:
    observer.start()
    await observer.drained()


async def _only_trial(store: TriageStore) -> TrialRecord:
    trials = await store.unsettled(256)
    assert len(trials) == 1, trials
    return trials[0]


_JUDGED = JudgeMeasurement(
    judge_called=True, budget_seconds=8.0, elapsed_seconds=1.1,
    attempts=(
        JudgeAttempt(0.4, None, None, None, 'InternalServerError'),
        JudgeAttempt(0.6, 812, 41, 17, None),
    ),
)


class TestMirroredVocabularies:
    """Every ``Observed*`` mirror in services/triage_observation.py matches its server source value for value."""

    @pytest.mark.parametrize(('mirror', 'source'), [
        (ObservedCallerControl, triage_candidate.CallerControl),
        (ObservedFailOpenStage, write_triage.FailOpenStage),
        (ObservedAttachRefusal, write_triage.AttachRefusal),
        (ObservedAction, triage_candidate.CandidateAction),
        (ObservedKeepReason, triage_candidate.KeepReason),
        (ObservedCheck, triage_candidate.Check),
        (ObservedFault, triage_candidate.CallFault),
    ])
    def test_enum_mirror(self, mirror, source):
        assert {m.value for m in mirror} == {m.value for m in source}

    def test_outcome_mirror(self):
        assert {m.value for m in ObservedOutcome} == set(write_triage.TRIAGE_OUTCOMES)


class TestHandoff:
    @pytest.mark.asyncio
    async def test_offer_is_sync_and_drops_past_capacity(
        self, observer: TriageObserver, live: tuple[TriageStore, EpochState],
    ):
        store, epoch = live
        assert not inspect.iscoroutinefunction(TriageObserver.offer)

        ids = [observer.offer(capture(f'wk-{i}')) for i in range(129)]

        assert all(isinstance(op, str) and op for op in ids)
        assert len(set(ids)) == 129
        assert observer.status().dropped == 1
        await _drain(observer)
        gaps = await store.gap_counts(epoch.epoch_id)
        assert gaps[GapReason.HANDOFF_FULL] == 1
        trials = await store.unsettled(256)
        assert len(trials) == 128
        assert {t.write_op_id for t in trials} == set(ids[:128])
        status = observer.status()
        assert status.attempts == 129
        assert status.offers[OfferOutcome.ENROLLED] == 128

    @pytest.mark.asyncio
    async def test_a_store_fault_is_counted_and_the_drainer_continues(
        self, observer: TriageObserver, live: tuple[TriageStore, EpochState],
    ):
        store, _ = live
        await store.close()
        observer.offer(capture('wk-1'))
        observer.offer(capture('wk-2'))

        await _drain(observer)

        status = observer.status()
        assert status.store_faults == 2
        assert status.running


class TestEnrollment:
    @pytest.mark.asyncio
    async def test_hoisted_attach_enrolls_the_final_parent_pair(
        self, observer: TriageObserver, live: tuple[TriageStore, EpochState], reader: ParentReader,
    ):
        store, epoch = live
        reader.answers = {'mem-root': parent_record('mem-root')}
        decision = attach_decision('mem-root', source_id='mem-hit')

        op = observer.offer(capture(decision=decision, judge=_JUDGED))
        await _drain(observer)

        trial = await _only_trial(store)
        assert trial.write_op_id == op
        assert trial.parent_id == 'mem-root'
        assert trial.parent_sha256 == text_sha256(PARENT_TEXT)
        assert trial.child_sha256 == text_sha256(CHILD_TEXT)
        assert trial.epoch_id == epoch.epoch_id
        assert reader.calls == [(PROJECT, 'mem-root')]
        evidence = await store.trial_evidence(op)
        assert evidence is not None and evidence.measures is not None
        measures = evidence.measures
        assert measures.hoisted is True
        assert measures.canonical_id == 'mem-root'
        assert measures.source_id == 'mem-hit'
        assert measures.outcome is ObservedOutcome.AMENDED
        assert measures.target_state is TargetState.READ
        assert measures.judge == _JUDGED
        assert measures.child_sha256 == text_sha256(CHILD_TEXT)
        assert measures.settings_digest == SETTINGS_DIGEST
        assert measures.judge_model == JUDGE_MODEL
        assert measures.caller_controls == frozenset()
        # The frozen pair carries the re-read parent's text, seen once the trial settles.
        await store.settle(Receipt(op, ReceiptState.DURABLE, ('mem-new',), trial.offered_at, 'mem-root'))
        (pending,) = await store.pending_work(10)
        assert pending.pair.parent_text == PARENT_TEXT
        assert pending.pair.child_text == CHILD_TEXT

    @pytest.mark.asyncio
    async def test_unhoisted_attach_is_not_hoisted(
        self, observer: TriageObserver, live: tuple[TriageStore, EpochState], reader: ParentReader,
    ):
        store, _ = live
        reader.answers = {'mem-parent': parent_record('mem-parent')}

        op = observer.offer(capture(decision=attach_decision('mem-parent')))
        await _drain(observer)

        evidence = await store.trial_evidence(op)
        assert evidence is not None and evidence.measures is not None
        assert evidence.measures.hoisted is False
        assert evidence.measures.source_id == 'mem-parent'

    @pytest.mark.asyncio
    @pytest.mark.parametrize('control', list(CallerControl))
    async def test_caller_control_is_recorded_without_a_pair(
        self, observer: TriageObserver, live: tuple[TriageStore, EpochState], reader: ParentReader,
        control: CallerControl,
    ):
        store, _ = live
        reader.answers = {'mem-parent': parent_record('mem-parent')}

        op = observer.offer(capture(
            decision=attach_decision('mem-parent'), caller_controls=frozenset({control}),
        ))
        await _drain(observer)

        trial = await _only_trial(store)
        assert trial.parent_id is None
        evidence = await store.trial_evidence(op)
        assert evidence is not None and evidence.measures is not None
        assert evidence.measures.caller_controls == frozenset({ObservedCallerControl(control.value)})

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('answer', 'expected'), [
        pytest.param(None, TargetState.MISSING, id='missing'),
        pytest.param(
            parent_record('mem-parent', parent_id='mem-grand'), TargetState.REPARENTED, id='reparented',
        ),
        pytest.param(TimeoutError(), TargetState.READ_FAILED, id='timeout'),
        pytest.param(RuntimeError('backend down'), TargetState.READ_FAILED, id='error'),
        # Waits out the real 50 ms read deadline: the deadline is the behaviour under test.
        pytest.param(
            HANG, TargetState.READ_FAILED, id='past-deadline',
            marks=pytest.mark.timing(reason='parent read deadline'),
        ),
    ])
    async def test_an_unreadable_parent_is_one_trial_without_a_pair(
        self, live: tuple[TriageStore, EpochState], journal: WriteJournal, reader: ParentReader,
        answer: object, expected: TargetState,
    ):
        store, _ = live
        reader.answers = {'mem-parent': answer}
        observer = _observer(store, journal, reader, read_deadline_s=0.05)
        try:
            op = observer.offer(capture(decision=attach_decision('mem-parent')))
            await _drain(observer)
        finally:
            await observer.aclose()

        trial = await _only_trial(store)
        assert trial.parent_id is None
        evidence = await store.trial_evidence(op)
        assert evidence is not None and evidence.measures is not None
        assert evidence.measures.target_state is expected

    @pytest.mark.asyncio
    async def test_a_stored_write_is_not_attached_and_reads_nothing(
        self, observer: TriageObserver, live: tuple[TriageStore, EpochState], reader: ParentReader,
    ):
        store, _ = live

        op = observer.offer(capture(decision=stored_decision()))
        await _drain(observer)

        trial = await _only_trial(store)
        assert trial.parent_id is None
        assert reader.calls == []
        evidence = await store.trial_evidence(op)
        assert evidence is not None and evidence.measures is not None
        assert evidence.measures.target_state is TargetState.NOT_ATTACHED
        assert evidence.measures.outcome is ObservedOutcome.STORED
        assert evidence.measures.canonical_id is None


class TestNoLiveEpoch:
    @pytest.mark.asyncio
    async def test_an_unarmed_store_enrolls_nothing(
        self, tmp_path: Path, journal: WriteJournal, reader: ParentReader,
    ):
        store = store_at(tmp_path / 'unarmed')
        await store.open()
        observer = _observer(store, journal, reader)
        try:
            observer.offer(capture('wk-1'))
            await _drain(observer)
            assert observer.status().offers[OfferOutcome.NO_LIVE_EPOCH] == 1
            assert await store.unsettled(10) == ()
        finally:
            await observer.aclose()
            await store.close()


class TestNoNoteText:
    @pytest.mark.asyncio
    async def test_no_log_record_carries_note_text(
        self, observer: TriageObserver, reader: ParentReader, caplog: pytest.LogCaptureFixture,
    ):
        reader.answers = {
            'mem-parent': parent_record('mem-parent'),
            'mem-gone': RuntimeError(PARENT_TEXT),
        }
        caplog.set_level(logging.DEBUG)

        observer.offer(capture('wk-1', decision=attach_decision('mem-parent')))
        observer.offer(capture('wk-2', decision=attach_decision('mem-gone')))
        await _drain(observer)
        await observer.aclose()

        for record in caplog.records:
            rendered = record.getMessage() + repr(record.args) + str(record.exc_text or '')
            assert CHILD_TEXT not in rendered
            assert PARENT_TEXT not in rendered
        assert CHILD_TEXT not in repr(capture())


class TestClose:
    @pytest.mark.asyncio
    async def test_aclose_cancels_a_blocked_drainer_and_later_offers_are_dropped(
        self, observer: TriageObserver, reader: ParentReader, live: tuple[TriageStore, EpochState],
        journal: WriteJournal,
    ):
        store, epoch = live
        reader.answers = {'mem-parent': HANG}
        blocked = _observer(store, journal, reader, read_deadline_s=600.0)
        in_flight = blocked.offer(capture(decision=attach_decision('mem-parent')))
        blocked.start()
        await reader.entered.wait()

        await blocked.aclose()

        assert not blocked.status().running
        assert (await store.gap_counts(epoch.epoch_id))[GapReason.OBSERVER_CLOSED] == 1
        receipt = Receipt(in_flight, ReceiptState.DURABLE, ('mem-1',), datetime.now(UTC))
        assert (await store.settle(receipt)).outcome is SettleOutcome.UNENROLLED
        op = blocked.offer(capture('wk-after'))
        assert isinstance(op, str)
        assert blocked.status().dropped == 1
        assert blocked.status().drops_pending_record == 1
        assert await store.unsettled(10) == ()
        await blocked.aclose()


class TestSettingsDigest:
    def _service(self, **overrides) -> AsyncMock:
        service = AsyncMock()
        configure_triage_config(service, **overrides)
        return service

    def test_same_settings_same_digest(self):
        digest, model = settings_digest(self._service())
        again, _ = settings_digest(self._service())
        assert digest == again
        assert len(digest) == 64 and int(digest, 16) >= 0
        assert isinstance(model, str) and model

    @pytest.mark.parametrize('override', [
        {'candidate_k': 7}, {'t_high': 0.95}, {'t_low': 0.6}, {'min_parent_cosine': 0.5},
        {'hoist_max_cosine_gap': 0.1},
    ])
    def test_any_triage_setting_changes_the_digest(self, override):
        assert settings_digest(self._service(**override))[0] != settings_digest(self._service())[0]


# ---------------------------------------------------------------------------
# Settling from the journal, auditing missing producers, scoring, redirects.
# ---------------------------------------------------------------------------

GRACE = timedelta(minutes=10)


@pytest.fixture
def clock() -> SettableClock:
    """Real wall time: the journal stamps created_at with now, and the audit compares against it."""
    return SettableClock(datetime.now(UTC))


@pytest_asyncio.fixture
async def settling(
    live: tuple[TriageStore, EpochState], journal: WriteJournal, reader: ParentReader,
    clock: SettableClock,
) -> AsyncIterator[TriageObserver]:
    made = _observer(live[0], journal, reader, clock=clock, settle_grace=GRACE)
    try:
        yield made
    finally:
        await made.aclose()


async def _enrolled(observer: TriageObserver, *captures: TriageCapture) -> list[str]:
    ops = [observer.offer(c) for c in captures]
    await _drain(observer)
    return ops


async def _record(store: TriageStore, op: str) -> TrialRecord:
    evidence = await store.trial_evidence(op)
    assert evidence is not None
    return evidence.record


class TestSettleOffered:
    @pytest.mark.asyncio
    async def test_one_completed_intent_settles_with_its_id_and_link(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState], journal: WriteJournal,
    ):
        store, _ = live
        (op,) = await _enrolled(settling, capture())
        await journal_write_op(journal, op)
        await journal_intent(
            journal, op, status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-new',), parent_id='mem-p',
        )

        counts = await settling.settle_offered(10)

        assert counts[SettleOutcome.SETTLED] == 1
        record = await _record(store, op)
        assert record.state is TrialState.SETTLED
        assert record.stored_id == 'mem-new'
        assert record.linked_parent_id == 'mem-p'
        again = await settling.settle_offered(10)
        assert sum(again.values()) == 0
        assert await _record(store, op) == record

    @pytest.mark.asyncio
    @pytest.mark.parametrize('status', [Mem0IntentStatus.PENDING, Mem0IntentStatus.RETRYING])
    async def test_an_unfinished_intent_stays_offered_until_it_lands(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState], journal: WriteJournal,
        clock: SettableClock, status: Mem0IntentStatus,
    ):
        store, _ = live
        (op,) = await _enrolled(settling, capture())
        await journal_write_op(journal, op)
        intent = await journal_intent(journal, op, status=status)
        clock.advance(GRACE * 3)

        await settling.settle_offered(10)
        assert (await _record(store, op)).state is TrialState.OFFERED

        assert await journal.resolve_mem0_intent(
            intent, Mem0IntentStatus.COMPLETED, memory_ids=['mem-late'],
        )
        await settling.settle_offered(10)
        record = await _record(store, op)
        assert record.state is TrialState.SETTLED
        assert record.stored_id == 'mem-late'

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('intents', 'write_ok', 'expected'), [
        ([(Mem0IntentStatus.FAILED, None)], False, TrialState.FAILED),
        ([(Mem0IntentStatus.DEAD, None)], True, TrialState.FAILED),
        ([(Mem0IntentStatus.FAILED, None), (Mem0IntentStatus.DEAD, None)], True, TrialState.FAILED),
        ([(Mem0IntentStatus.COMPLETED, ('m-a',)), (Mem0IntentStatus.COMPLETED, ('m-b',))], True,
         TrialState.AMBIGUOUS),
        ([(Mem0IntentStatus.COMPLETED, None)], True, TrialState.AMBIGUOUS),
        ([], True, TrialState.AMBIGUOUS),
        ([], False, TrialState.FAILED),
    ], ids=[
        'failed', 'dead', 'failed-and-dead', 'two-landed', 'completed-without-ids',
        'write-op-only', 'rejected-write-op',
    ])
    async def test_terminal_receipts(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState], journal: WriteJournal,
        intents: list[tuple[Mem0IntentStatus, tuple[str, ...] | None]], write_ok: bool,
        expected: TrialState,
    ):
        store, _ = live
        (op,) = await _enrolled(settling, capture())
        await journal_write_op(journal, op, success=write_ok)
        for status, ids in intents:
            await journal_intent(journal, op, status=status, memory_ids=ids)

        await settling.settle_offered(10)
        first = await _record(store, op)
        await settling.settle_offered(10)

        assert first.state is expected
        assert first.stored_id is None
        assert await _record(store, op) == first

    @pytest.mark.asyncio
    async def test_no_trace_is_pending_inside_grace_and_failed_after(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState], clock: SettableClock,
    ):
        store, _ = live
        (op,) = await _enrolled(settling, capture())

        await settling.settle_offered(10)
        assert (await _record(store, op)).state is TrialState.OFFERED

        clock.advance(GRACE + timedelta(seconds=1))
        await settling.settle_offered(10)
        assert (await _record(store, op)).state is TrialState.FAILED

    @pytest.mark.asyncio
    async def test_a_same_key_reoffer_settles_a_failed_prior_and_enrolls_lifetime_two(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState], journal: WriteJournal,
    ):
        store, _ = live
        (first,) = await _enrolled(settling, capture('wk-same'))
        await journal_write_op(journal, first, success=False)

        (second,) = await _enrolled(settling, capture('wk-same'))

        prior = await _record(store, first)
        assert prior.state is TrialState.FAILED
        fresh = await _record(store, second)
        assert fresh.key.write_key == 'wk-same'
        assert fresh.key.lifetime == 2
        assert fresh.state is TrialState.OFFERED


class TestReceiptOf:
    """The one journal-to-store mapping carries the stored note's related-note reference."""

    _AT = datetime(2026, 12, 24, tzinfo=UTC)

    def _receipt(self, *intents: JournaledIntent) -> Receipt:
        return receipt_of(
            Mem0WriteReceipt('op', intents, write_op_logged=True, write_op_success=True),
            offered_at=self._AT, now=self._AT, grace=GRACE,
        )

    def test_a_single_completed_intent_carries_its_earlier_id(self):
        receipt = self._receipt(
            JournaledIntent(Mem0IntentStatus.COMPLETED, ('m-1',), None, related_earlier_id='e-1'),
        )
        assert receipt.related_earlier_id == 'e-1'

    def test_two_completed_intents_carry_none_as_the_link_does(self):
        receipt = self._receipt(
            JournaledIntent(Mem0IntentStatus.COMPLETED, ('m-1',), 'p-1', related_earlier_id='e-1'),
            JournaledIntent(Mem0IntentStatus.COMPLETED, ('m-2',), 'p-1', related_earlier_id='e-1'),
        )
        assert (receipt.linked_parent_id, receipt.related_earlier_id) == (None, None)


class TestAuditJournal:
    @pytest.mark.asyncio
    async def test_counts_a_missing_offer_once_and_settles_a_known_write(
        self, tmp_path: Path, settling: TriageObserver, live: tuple[TriageStore, EpochState],
        journal: WriteJournal, reader: ParentReader, clock: SettableClock,
    ):
        store, epoch = live
        (known,) = await _enrolled(settling, capture())
        await journal_write_op(journal, known)
        await journal_intent(journal, known, status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-k',))
        missing = 'op-never-offered'
        await journal_write_op(journal, missing)
        await journal_intent(journal, missing, status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-m',))
        auto = 'op-auto-category'
        await journal_write_op(journal, auto, category_source='auto')
        await journal_intent(journal, auto, status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-a',))
        before_epoch = 'op-before-epoch'
        await journal_write_op(journal, before_epoch)
        old = await journal_intent(
            journal, before_epoch, status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-o',),
        )
        set_mem0_intent_created_at(journal, old, epoch.armed_at - timedelta(days=1))
        clock.advance(GRACE * 2)

        await settling.audit_journal(50)

        gaps = await store.gap_counts(epoch.epoch_id)
        assert gaps[GapReason.MISSING_OFFER] == 1
        record = await _record(store, known)
        assert record.state is TrialState.SETTLED
        assert record.stored_id == 'mem-k'
        watermark = (await store.watermarks(epoch.epoch_id))[WatermarkSource.JOURNAL]
        assert watermark > 0

        await settling.aclose()
        await store.close()
        reopened = store_at(tmp_path / 'triage')
        await reopened.open()
        again = _observer(reopened, journal, reader, clock=clock, settle_grace=GRACE)
        try:
            await again.audit_journal(50)
            assert (await reopened.gap_counts(epoch.epoch_id))[GapReason.MISSING_OFFER] == 1
            assert (await reopened.watermarks(epoch.epoch_id))[WatermarkSource.JOURNAL] == watermark
        finally:
            await again.aclose()
            await reopened.close()

    @pytest.mark.asyncio
    @pytest.mark.defect('review:14596:33d156b90aa6')
    async def test_a_failed_audit_record_is_retried_without_recounting(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState],
        journal: WriteJournal, clock: SettableClock, monkeypatch: pytest.MonkeyPatch,
    ):
        store, epoch = live
        missing = 'op-never-offered'
        await journal_write_op(journal, missing)
        await journal_intent(journal, missing, status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-m',))
        clock.advance(GRACE * 2)
        record_journal_audit = store.record_journal_audit
        failures = [TriageStoreUnavailable(UnavailableReason.BUSY, 'record_journal_audit')]

        async def busy_once(*args, **kwargs):
            if failures:
                raise failures.pop()
            return await record_journal_audit(*args, **kwargs)

        monkeypatch.setattr(store, 'record_journal_audit', busy_once)

        with pytest.raises(TriageStoreUnavailable):
            await settling.audit_journal(50)
        assert (await store.gap_counts(epoch.epoch_id))[GapReason.MISSING_OFFER] == 0
        assert WatermarkSource.JOURNAL not in await store.watermarks(epoch.epoch_id)
        await settling.audit_journal(50)

        assert (await store.gap_counts(epoch.epoch_id))[GapReason.MISSING_OFFER] == 1
        assert (await store.watermarks(epoch.epoch_id))[WatermarkSource.JOURNAL] > 0

    @pytest.mark.asyncio
    @pytest.mark.parametrize('limit_b', [50, 1], ids=['same-rows', 'fewer-rows'])
    async def test_overlapping_audit_passes_record_each_write_once(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState],
        journal: WriteJournal, clock: SettableClock, monkeypatch: pytest.MonkeyPatch, limit_b: int,
    ):
        """A pass that read from a watermark another pass has since moved records nothing and raises nothing."""
        store, epoch = live
        for op in ('op-unoffered-1', 'op-unoffered-2'):
            await journal_write_op(journal, op)
            await journal_intent(journal, op, status=Mem0IntentStatus.COMPLETED, memory_ids=(f'mem-{op}',))
        clock.advance(GRACE * 2)
        last_rowid = (await journal.scan_mcp_and_interrupted_adds(
            after_rowid=0, created_before=clock() - GRACE, limit=50,
        ))[-1].rowid
        record_journal_audit = store.record_journal_audit
        entered = asyncio.Event()
        release = asyncio.Event()
        calls: list[None] = []

        async def first_waits(*args, **kwargs):
            calls.append(None)
            if len(calls) == 1:
                entered.set()
                await release.wait()
            return await record_journal_audit(*args, **kwargs)

        monkeypatch.setattr(store, 'record_journal_audit', first_waits)

        pass_b = asyncio.create_task(settling.audit_journal(limit_b))
        try:
            await entered.wait()
            pass_a = await settling.audit_journal(50)
        finally:
            release.set()
        summary_b = await pass_b

        assert (await store.gap_counts(epoch.epoch_id))[GapReason.MISSING_OFFER] == 2
        reported = sum(s.gaps.get(GapReason.MISSING_OFFER, 0) for s in (pass_a, summary_b))
        assert reported == 2
        assert (pass_a.applied, summary_b.applied) == (True, False)
        assert summary_b.gaps == {}
        assert (await store.watermarks(epoch.epoch_id))[WatermarkSource.JOURNAL] == last_rowid

    @pytest.mark.asyncio
    async def test_a_stale_pass_that_read_further_leaves_its_extra_rows_to_the_next_pass(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState],
        journal: WriteJournal, clock: SettableClock, monkeypatch: pytest.MonkeyPatch,
    ):
        """A stale pass says so: rows it read past the winning pass's position are audited by the next pass."""
        store, epoch = live
        for op in ('op-unoffered-1', 'op-unoffered-2'):
            await journal_write_op(journal, op)
            await journal_intent(journal, op, status=Mem0IntentStatus.COMPLETED, memory_ids=(f'mem-{op}',))
        clock.advance(GRACE * 2)
        rows = await journal.scan_mcp_and_interrupted_adds(
            after_rowid=0, created_before=clock() - GRACE, limit=50,
        )
        record_journal_audit = store.record_journal_audit
        entered = asyncio.Event()
        release = asyncio.Event()
        calls: list[None] = []

        async def first_waits(*args, **kwargs):
            calls.append(None)
            if len(calls) == 1:
                entered.set()
                await release.wait()
            return await record_journal_audit(*args, **kwargs)

        monkeypatch.setattr(store, 'record_journal_audit', first_waits)

        further = asyncio.create_task(settling.audit_journal(50))
        try:
            await entered.wait()
            winner = await settling.audit_journal(1)
        finally:
            release.set()
        stale = await further

        assert (winner.applied, winner.scanned, winner.gaps) == (True, 1, {GapReason.MISSING_OFFER: 1})
        assert (stale.applied, stale.scanned, stale.gaps) == (False, 2, {})
        assert (await store.watermarks(epoch.epoch_id))[WatermarkSource.JOURNAL] == rows[0].rowid

        following = await settling.audit_journal(50)

        assert (following.applied, following.scanned, following.gaps) == (
            True, 1, {GapReason.MISSING_OFFER: 1},
        )
        assert (await store.gap_counts(epoch.epoch_id))[GapReason.MISSING_OFFER] == 2
        assert (await store.watermarks(epoch.epoch_id))[WatermarkSource.JOURNAL] == rows[-1].rowid

    @pytest.mark.asyncio
    async def test_a_write_younger_than_grace_is_not_audited_yet(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState], journal: WriteJournal,
    ):
        store, epoch = live
        await journal_write_op(journal, 'op-young')
        await journal_intent(journal, 'op-young', status=Mem0IntentStatus.PENDING)

        summary = await settling.audit_journal(50)

        assert (summary.applied, summary.scanned, summary.gaps) == (True, 0, {})
        assert (await store.gap_counts(epoch.epoch_id))[GapReason.MISSING_OFFER] == 0

    @pytest.mark.asyncio
    @pytest.mark.defect('review:14669:e5e4e97adb3a')
    @pytest.mark.parametrize('limit', [0, -1, MAX_PAGE + 1], ids=['zero', 'negative', 'over-a-page'])
    async def test_a_limit_outside_one_page_is_refused_before_anything_is_read(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState],
        journal: WriteJournal, clock: SettableClock, limit: int,
    ):
        """A pass reads at most one store page, so its gaps always fit the page the store accepts."""
        store, epoch = live
        (known,) = await _enrolled(settling, capture())
        await journal_write_op(journal, known)
        await journal_intent(journal, known, status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-k',))
        missing = 'op-never-offered'
        await journal_write_op(journal, missing)
        await journal_intent(journal, missing, status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-m',))
        clock.advance(GRACE * 2)

        with pytest.raises(ValueError, match=f'1 to {MAX_PAGE} rows; got {limit}$'):
            await settling.audit_journal(limit)

        assert (await store.gap_counts(epoch.epoch_id))[GapReason.MISSING_OFFER] == 0
        assert WatermarkSource.JOURNAL not in await store.watermarks(epoch.epoch_id)
        assert (await _record(store, known)).state is TrialState.OFFERED

        summary = await settling.audit_journal(MAX_PAGE)

        assert summary.gaps == {GapReason.MISSING_OFFER: 1}
        assert (await _record(store, known)).state is TrialState.SETTLED

    @pytest.mark.asyncio
    async def test_a_bulk_bypass_is_audited_one_page_per_pass(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState],
        journal: WriteJournal, clock: SettableClock,
    ):
        """A producer bypassing the hook in bulk is drained a page per pass, never wedged."""
        store, epoch = live
        for n in range(MAX_PAGE + 4):
            op = f'op-bulk-{n}'
            await journal_write_op(journal, op)
            await journal_intent(journal, op, status=Mem0IntentStatus.COMPLETED, memory_ids=(f'mem-{n}',))
        clock.advance(GRACE * 2)
        last_rowid = (await journal.scan_mcp_and_interrupted_adds(
            after_rowid=0, created_before=clock() - GRACE, limit=MAX_PAGE + 4,
        ))[-1].rowid

        first = await settling.audit_journal(MAX_PAGE)

        assert first.scanned == MAX_PAGE
        assert first.gaps == {GapReason.MISSING_OFFER: MAX_PAGE}

        second = await settling.audit_journal(MAX_PAGE)

        assert second.scanned == 4
        assert second.gaps == {GapReason.MISSING_OFFER: 4}
        assert (await store.gap_counts(epoch.epoch_id))[GapReason.MISSING_OFFER] == MAX_PAGE + 4
        assert (await store.watermarks(epoch.epoch_id))[WatermarkSource.JOURNAL] == last_rowid


class TestOverflowIsNotAMissingOffer:
    """A write the shadow dropped, or the store refused, is one gap under its own reason only.

    test_counts_a_missing_offer_once_and_settles_a_known_write stays the
    positive control: a write no producer offered is still counted once.
    """

    @pytest.mark.asyncio
    @pytest.mark.defect('review:14596:edb76f1de607')
    async def test_a_dropped_or_refused_write_is_not_also_a_missing_offer(
        self, tmp_path: Path, journal: WriteJournal, reader: ParentReader,
    ):
        store, epoch = await shadow_store(
            tmp_path / 'overflow', limits=TriageLimits(pending_capacity=1),
        )
        clock = SettableClock(datetime.now(UTC))
        observer = _observer(
            store, journal, reader, handoff_capacity=1, clock=clock, settle_grace=GRACE,
        )
        try:
            op_a = observer.offer(capture('wk-a'))
            op_b = observer.offer(capture('wk-b'))
            await _drain(observer)
            op_c = observer.offer(capture('wk-c'))
            await observer.drained()
            for n, op in enumerate((op_a, op_b, op_c)):
                await journal_write_op(journal, op)
                await journal_intent(
                    journal, op, status=Mem0IntentStatus.COMPLETED, memory_ids=(f'mem-{n}',),
                )
            clock.advance(GRACE * 2)

            summary = await observer.audit_journal(50)

            gaps = await store.gap_counts(epoch.epoch_id)
            assert gaps[GapReason.MISSING_OFFER] == 0
            assert gaps[GapReason.HANDOFF_FULL] == 1
            assert gaps[GapReason.QUEUE_FULL] == 1
            assert summary.gaps == {}
            record = await _record(store, op_a)
            assert record.state is TrialState.SETTLED
            assert record.stored_id == 'mem-0'
        finally:
            await observer.aclose()
            await store.close()

    @pytest.mark.asyncio
    async def test_the_drop_id_buffer_is_bounded_and_never_double_counts(
        self, live: tuple[TriageStore, EpochState], journal: WriteJournal, reader: ParentReader,
    ):
        store, epoch = live
        observer = _observer(store, journal, reader, handoff_capacity=1, drop_id_capacity=2)
        try:
            for n in range(4):
                observer.offer(capture(f'wk-{n}'))

            status = observer.status()
            assert status.dropped == 3
            assert status.drops_pending_record == 2
            assert status.drops_unrecorded == 1

            await _drain(observer)

            assert (await store.gap_counts(epoch.epoch_id))[GapReason.HANDOFF_FULL] == 2
            assert observer.status().drops_pending_record == 0
        finally:
            await observer.aclose()


def _tagged(name: str) -> str:
    return f'{CHILD_TEXT} trial-{name}'


def _lane(transport: CandidateTransport, clock: SettableClock) -> CandidateLane:
    return CandidateLane(transport, config=TriageRolloutConfig(), clock=clock)


async def _no_trial_decided_live(_record: object) -> bool:
    return False


class TestScorePending:
    async def _settled_pairs(
        self, observer: TriageObserver, journal: WriteJournal, reader: ParentReader, names: list[str],
    ) -> dict[str, str]:
        """Enroll one hoist-free attach per name, each settled linked to its own parent."""
        answers = dict(reader.answers)
        captures = []
        for name in names:
            parent = f'mem-parent-{name}'
            answers[parent] = parent_record(parent, text=f'{PARENT_TEXT} {name}')
            captures.append(capture(f'wk-{name}', decision=attach_decision(parent), content=_tagged(name)))
        reader.answers = answers
        ops = await _enrolled(observer, *captures)
        for name, op in zip(names, ops, strict=True):
            await journal_write_op(journal, op)
            await journal_intent(
                journal, op, status=Mem0IntentStatus.COMPLETED,
                memory_ids=(f'mem-child-{name}',), parent_id=f'mem-parent-{name}',
            )
        await observer.settle_offered(50)
        return dict(zip(names, ops, strict=True))

    @pytest.mark.asyncio
    async def test_scores_only_settled_linked_pairs_two_at_a_time(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState], journal: WriteJournal,
        reader: ParentReader, clock: SettableClock,
    ):
        store, _ = live
        scored = await self._settled_pairs(
            settling, journal, reader, ['good-1', 'good-2', 'good-3', 'malformed'],
        )
        unscored = ['elsewhere', 'standalone', 'pending', 'failed', 'ambiguous', 'pairless']
        for name in unscored[:5]:
            parent = f'mem-parent-{name}'
            reader.answers = {**reader.answers, parent: parent_record(parent)}
        ops = await _enrolled(settling, *[
            capture(f'wk-{name}', decision=attach_decision(f'mem-parent-{name}'), content=_tagged(name))
            for name in unscored[:5]
        ], capture('wk-pairless', content=_tagged('pairless')))
        by_name = dict(zip(unscored, ops, strict=True))
        for op in ops:
            await journal_write_op(journal, op)
        await journal_intent(journal, by_name['elsewhere'], status=Mem0IntentStatus.COMPLETED,
                             memory_ids=('m-e',), parent_id='mem-other')
        await journal_intent(journal, by_name['standalone'], status=Mem0IntentStatus.COMPLETED,
                             memory_ids=('m-s',))
        await journal_intent(journal, by_name['pending'])
        await journal_intent(journal, by_name['failed'], status=Mem0IntentStatus.FAILED)
        for ids in (('m-x',), ('m-y',)):
            await journal_intent(journal, by_name['ambiguous'], status=Mem0IntentStatus.COMPLETED,
                                 memory_ids=ids, parent_id='mem-parent-ambiguous')
        await journal_intent(journal, by_name['pairless'], status=Mem0IntentStatus.COMPLETED,
                             memory_ids=('m-p',))
        await settling.settle_offered(50)
        transport = CandidateTransport(
            {'trial-malformed': candidate_reply('not json at all')}, await_peak=2,
        )

        summary = await settling.score_pending(
            _lane(transport, clock), limit=50, decided_live=_no_trial_decided_live,
        )

        assert transport.trials_sent([f'trial-{n}' for n in [*scored, *unscored]]) == {
            f'trial-{n}' for n in scored
        }
        assert transport.peak_trials == 2
        assert summary.stopped_by is None
        assert summary.counts[CandidateAction.KEEP] == 1
        assert sum(summary.counts.values()) == 4
        for name, op in scored.items():
            evidence = await store.trial_evidence(op)
            assert evidence is not None and evidence.verdict is not None, name
            assert evidence.record.work is WorkState.DONE
        malformed = await store.trial_evidence(scored['malformed'])
        assert malformed is not None and malformed.verdict is not None
        assert malformed.verdict.action is ObservedAction.KEEP
        assert malformed.verdict.keep_reason is ObservedKeepReason.MALFORMED
        good = await store.trial_evidence(scored['good-1'])
        assert good is not None and good.verdict is not None
        assert good.verdict.action is not ObservedAction.KEEP
        assert len(good.verdict.calls) == 3
        assert all(call.input_tokens == CANDIDATE_USAGE.input_tokens for call in good.verdict.calls)
        assert await store.pending_work(50) == ()
        for name in unscored:
            evidence = await store.trial_evidence(by_name[name])
            assert evidence is not None and evidence.verdict is None, name

    @pytest.mark.asyncio
    async def test_a_trial_decided_live_is_finished_without_a_verdict_or_a_call(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState], journal: WriteJournal,
        reader: ParentReader, clock: SettableClock,
    ):
        store, _ = live
        ops = await self._settled_pairs(settling, journal, reader, ['u-1', 'u-2'])
        transport = CandidateTransport()

        async def every_trial(_record: object) -> bool:
            return True

        summary = await settling.score_pending(_lane(transport, clock), limit=50, decided_live=every_trial)

        assert transport.sent == []
        assert summary.live_unrecorded == 2
        assert sum(summary.counts.values()) == 0
        for op in ops.values():
            evidence = await store.trial_evidence(op)
            assert evidence is not None
            assert evidence.verdict is None
            assert evidence.record.work is WorkState.DONE

    @pytest.mark.asyncio
    async def test_a_throttle_stops_the_pass_with_its_retry_after(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState], journal: WriteJournal,
        reader: ParentReader, clock: SettableClock,
    ):
        store, _ = live
        await self._settled_pairs(settling, journal, reader, ['t-1', 't-2', 't-3', 't-4'])
        transport = CandidateTransport({'trial-t-': throttled(30)})

        summary = await settling.score_pending(
            _lane(transport, clock), limit=50, decided_live=_no_trial_decided_live,
        )

        assert summary.stopped_by is CallFault.THROTTLED
        assert summary.retry_after_seconds == 30
        assert len(transport.trials_sent([f'trial-t-{i}' for i in range(1, 5)])) <= 2
        assert len(await store.pending_work(50)) >= 2


class TestLiveReports:
    """record_live hands the live writer's decision to the drainer, which records it as the trial's verdict."""

    async def _decision(self) -> CandidateDecision:
        return await decide_candidate(live_request('live-x'), model_call=CandidateTransport())

    async def _offered(self, observer: TriageObserver, reader: ParentReader, name: str = 'l-1') -> str:
        parent = f'mem-parent-{name}'
        reader.answers = {**reader.answers, parent: parent_record(parent)}
        return observer.offer(capture(f'wk-{name}', decision=attach_decision(parent), content=_tagged(name)))

    @pytest.mark.asyncio
    async def test_a_live_decision_becomes_the_trial_verdict(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState], reader: ParentReader,
    ):
        store, _ = live
        decision = await self._decision()
        op = await self._offered(settling, reader)

        settling.record_live(op, decision)
        await _drain(settling)

        evidence = await store.trial_evidence(op)
        assert evidence is not None and evidence.verdict is not None
        verdict = evidence.verdict
        assert verdict.action.value == decision.action.value
        assert verdict.keep_reason is None and decision.keep_reason is None
        assert verdict.policy_digest == decision.policy_digest
        assert (verdict.spend_usd, verdict.spend_is_bound) == (decision.spend_usd, decision.spend_is_bound)
        assert [(c.check.value, c.fault, c.input_tokens, c.output_tokens) for c in verdict.calls] == [
            (c.check.value, None, CANDIDATE_USAGE.input_tokens, CANDIDATE_USAGE.output_tokens)
            for c in decision.calls
        ]
        assert (evidence.record.state, evidence.record.work) == (TrialState.OFFERED, WorkState.DONE)
        assert settling.status().live_recorded == 1

    @pytest.mark.asyncio
    async def test_a_report_without_a_decision_ends_the_work_with_no_verdict(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState], reader: ParentReader,
    ):
        store, _ = live
        op = await self._offered(settling, reader)

        settling.record_live(op, None)
        await _drain(settling)

        evidence = await store.trial_evidence(op)
        assert evidence is not None
        assert evidence.verdict is None
        assert evidence.record.work is WorkState.DONE

    @pytest.mark.asyncio
    async def test_a_report_for_a_write_that_never_became_a_trial_is_unenrolled(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState], reader: ParentReader,
        clock: SettableClock,
    ):
        store, epoch = live
        decision = await self._decision()
        settling.record_live('op-never-offered', decision)
        await _drain(settling)
        stopped = await store.stop(epoch.epoch_id, cause=TransitionCause.OPERATOR_STOP, at=clock())
        assert stopped.applied
        op = await self._offered(settling, reader, 'l-stopped')
        settling.record_live(op, decision)
        await _drain(settling)

        status = settling.status()
        assert status.offers[OfferOutcome.NO_LIVE_EPOCH] == 1
        assert status.live_unenrolled == 2
        assert status.live_recorded == 0
        assert await store.trial_evidence(op) is None

    @pytest.mark.asyncio
    async def test_a_report_the_handoff_cannot_take_is_dropped_and_never_raises(
        self, live: tuple[TriageStore, EpochState], journal: WriteJournal, reader: ParentReader,
    ):
        decision = await self._decision()
        full = _observer(live[0], journal, reader, handoff_capacity=1)
        op = await self._offered(full, reader)

        full.record_live(op, decision)
        assert full.status().live_dropped == 1
        await full.aclose()
        full.record_live(op, decision)
        assert full.status().live_dropped == 2

    @pytest.mark.asyncio
    async def test_a_report_still_queued_at_close_is_dropped(
        self, live: tuple[TriageStore, EpochState], journal: WriteJournal, reader: ParentReader,
    ):
        queued = _observer(live[0], journal, reader)
        op = await self._offered(queued, reader)
        queued.record_live(op, None)

        await queued.aclose()

        assert queued.status().live_dropped == 1

    @pytest.mark.asyncio
    async def test_a_queued_report_owns_its_write_until_recorded(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState], journal: WriteJournal,
        reader: ParentReader, clock: SettableClock,
    ):
        store, epoch = live
        op = await self._offered(settling, reader)
        await _drain(settling)
        await journal_write_op(journal, op)
        await journal_intent(
            journal, op, status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-child-l-1',),
            parent_id='mem-parent-l-1',
        )
        clock.advance(GRACE * 2)
        reporting = _observer(store, journal, reader, clock=clock, settle_grace=GRACE)
        try:
            reporting.record_live(op, await self._decision())

            assert sum((await reporting.settle_offered(10)).values()) == 0
            assert (await _record(store, op)).state is TrialState.OFFERED
            assert (await reporting.audit_journal(10)).scanned == 0

            await _drain(reporting)
            counts = await reporting.settle_offered(10)
        finally:
            await reporting.aclose()

        assert counts[SettleOutcome.SETTLED] == 1
        (row,) = await store.evaluated_trials(epoch.epoch_id, limit=10)
        assert row.evidence.verdict is not None
        assert row.pair is not None

    @pytest.mark.asyncio
    async def test_live_reports_log_and_count_ids_only(
        self, settling: TriageObserver, reader: ParentReader, caplog: pytest.LogCaptureFixture,
    ):
        caplog.set_level(logging.DEBUG)
        decision = await self._decision()
        op = await self._offered(settling, reader)
        settling.record_live(op, decision)
        settling.record_live('op-never-offered', None)
        await _drain(settling)

        for record in caplog.records:
            rendered = record.getMessage() + repr(record.args) + str(record.exc_text or '')
            assert CHILD_TEXT not in rendered
            assert PARENT_TEXT not in rendered
        assert CHILD_TEXT not in repr(settling.status())


class TestRedirects:
    @pytest.mark.asyncio
    async def test_note_redirects_is_sync_and_counts_linked_stored_ids(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState], journal: WriteJournal,
    ):
        store, epoch = live
        assert not inspect.iscoroutinefunction(TriageObserver.note_redirects)
        (op,) = await _enrolled(settling, capture())
        await journal_write_op(journal, op)
        await journal_intent(
            journal, op, status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-new',), parent_id='mem-p',
        )
        await settling.settle_offered(10)

        assert settling.note_redirects(PROJECT, ['mem-new', 'mem-unknown']) is None
        await settling.drained()

        assert (await store.tallies(epoch.epoch_id))[Tally.REDIRECT] == 1


class TestUnenrolledOffers:
    """Every offer that never became a trial is recorded by its id, once, under its own reason."""

    @pytest.mark.asyncio
    async def test_the_audit_flushes_dropped_ids_first(
        self, live: tuple[TriageStore, EpochState], journal: WriteJournal, reader: ParentReader,
        clock: SettableClock,
    ):
        store, epoch = live
        observer = _observer(
            store, journal, reader, handoff_capacity=1, clock=clock, settle_grace=GRACE,
        )
        try:
            observer.offer(capture('wk-a'))
            dropped = observer.offer(capture('wk-b'))
            await journal_write_op(journal, dropped)
            await journal_intent(
                journal, dropped, status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-b',),
            )
            clock.advance(GRACE * 2)

            summary = await observer.audit_journal(50)

            gaps = await store.gap_counts(epoch.epoch_id)
            assert gaps[GapReason.HANDOFF_FULL] == 1
            assert gaps[GapReason.MISSING_OFFER] == 0
            assert summary.settled[SettleOutcome.UNENROLLED] == 1
            assert summary.gaps == {}
        finally:
            await observer.aclose()

    @pytest.mark.asyncio
    @pytest.mark.defect('review:14596:06b6977830d9')
    async def test_an_audit_whose_flush_fails_counts_a_dropped_write_once(
        self, live: tuple[TriageStore, EpochState], journal: WriteJournal, reader: ParentReader,
        clock: SettableClock, monkeypatch: pytest.MonkeyPatch,
    ):
        store, epoch = live
        observer = _observer(
            store, journal, reader, handoff_capacity=1, clock=clock, settle_grace=GRACE,
        )
        try:
            observer.offer(capture('wk-a'))
            dropped = observer.offer(capture('wk-b'))
            await journal_write_op(journal, dropped)
            await journal_intent(
                journal, dropped, status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-b',),
            )
            clock.advance(GRACE * 2)
            record_unenrolled = store.record_unenrolled
            failures = [TriageStoreUnavailable(UnavailableReason.BUSY, 'record_unenrolled')]

            async def busy_once(*args, **kwargs):
                if failures:
                    raise failures.pop()
                return await record_unenrolled(*args, **kwargs)

            monkeypatch.setattr(store, 'record_unenrolled', busy_once)

            first = await observer.audit_journal(50)
            observer.start()
            await observer.drained()
            await observer.audit_journal(50)

            gaps = await store.gap_counts(epoch.epoch_id)
            assert first.gaps == {}
            assert gaps[GapReason.MISSING_OFFER] == 0
            assert gaps[GapReason.HANDOFF_FULL] == 1
        finally:
            await observer.aclose()

    @pytest.mark.asyncio
    @pytest.mark.defect('review:14596:06e15b1dac44')
    async def test_an_audit_during_a_failing_drainer_flush_counts_a_dropped_write_once(
        self, live: tuple[TriageStore, EpochState], journal: WriteJournal, reader: ParentReader,
        clock: SettableClock, monkeypatch: pytest.MonkeyPatch,
    ):
        store, epoch = live
        observer = _observer(
            store, journal, reader, handoff_capacity=1, clock=clock, settle_grace=GRACE,
        )
        try:
            observer.offer(capture('wk-a'))
            dropped = observer.offer(capture('wk-b'))
            await journal_write_op(journal, dropped)
            await journal_intent(
                journal, dropped, status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-b',),
            )
            clock.advance(GRACE * 2)
            record_unenrolled = store.record_unenrolled
            entered = asyncio.Event()
            release = asyncio.Event()
            calls: list[None] = []

            async def blocked_then_busy(*args, **kwargs):
                calls.append(None)
                if len(calls) == 1:
                    entered.set()
                    await release.wait()
                    raise TriageStoreUnavailable(UnavailableReason.BUSY, 'record_unenrolled')
                return await record_unenrolled(*args, **kwargs)

            monkeypatch.setattr(store, 'record_unenrolled', blocked_then_busy)

            observer.start()
            await entered.wait()
            during = await observer.audit_journal(50)
            release.set()
            observer.offer(capture('wk-c'))
            await observer.drained()
            after = await observer.audit_journal(50)

            gaps = await store.gap_counts(epoch.epoch_id)
            assert during.gaps == {}
            assert after.gaps == {}
            assert gaps[GapReason.MISSING_OFFER] == 0
            assert gaps[GapReason.HANDOFF_FULL] == 1
            assert after.settled[SettleOutcome.UNENROLLED] == 1
        finally:
            release.set()
            await observer.aclose()

    @pytest.mark.asyncio
    async def test_close_records_what_the_observer_still_holds(
        self, live: tuple[TriageStore, EpochState], journal: WriteJournal, reader: ParentReader,
    ):
        store, epoch = live
        observer = _observer(store, journal, reader, handoff_capacity=2)
        ops = [observer.offer(capture(f'wk-{name}')) for name in ('x', 'y', 'z')]

        await observer.aclose()

        gaps = await store.gap_counts(epoch.epoch_id)
        assert gaps[GapReason.OBSERVER_CLOSED] == 2
        assert gaps[GapReason.HANDOFF_FULL] == 1
        for op in ops:
            receipt = Receipt(op, ReceiptState.DURABLE, ('mem-1',), datetime.now(UTC))
            assert (await store.settle(receipt)).outcome is SettleOutcome.UNENROLLED, op
        assert await store.unsettled(10) == ()
        assert observer.status().drops_pending_record == 0

    @pytest.mark.asyncio
    async def test_a_close_that_cannot_reach_the_store_keeps_the_ids(
        self, live: tuple[TriageStore, EpochState], journal: WriteJournal, reader: ParentReader,
    ):
        store, _ = live
        observer = _observer(store, journal, reader, handoff_capacity=1)
        observer.offer(capture('wk-queued'))
        observer.offer(capture('wk-dropped'))
        faults = observer.status().store_faults
        await store.close()

        await observer.aclose()

        status = observer.status()
        assert status.store_faults == faults + 1
        assert status.drops_pending_record == 2

    @pytest.mark.asyncio
    async def test_a_fresh_write_of_a_taken_lifetime_is_counted_lifetime_taken(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState], journal: WriteJournal,
        clock: SettableClock,
    ):
        store, epoch = live
        (first,) = await _enrolled(settling, capture('wk-same'))
        await journal_write_op(journal, first)
        await journal_intent(journal, first, status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-1st',))
        assert (await settling.settle_offered(10))[SettleOutcome.SETTLED] == 1

        (second,) = await _enrolled(settling, capture('wk-same'))
        assert settling.status().offers[OfferOutcome.SAME_LIFETIME] == 1
        await journal_write_op(journal, second)
        await journal_intent(journal, second, status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-2nd',))
        clock.advance(GRACE * 2)

        await settling.audit_journal(50)

        gaps = await store.gap_counts(epoch.epoch_id)
        assert gaps[GapReason.LIFETIME_TAKEN] == 1
        assert gaps[GapReason.MISSING_OFFER] == 0
        record = await _record(store, first)
        assert record.state is TrialState.SETTLED
        assert record.stored_id == 'mem-1st'


class TestAuditReadsEachWriteOnce:
    """One write is one gap at most, whatever the journal holds for it or wherever its notice is."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize('page', [50, 1], ids=['one-pass', 'pass-per-row'])
    async def test_an_attach_and_its_fallback_are_one_missing_offer(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState],
        journal: WriteJournal, clock: SettableClock, page: int,
    ):
        store, epoch = live
        unoffered = 'op-attach-then-fallback'
        await journal_write_op(journal, unoffered)
        await journal_intent(
            journal, unoffered, status=Mem0IntentStatus.FAILED, parent_id='mem-parent',
        )
        await journal_intent(
            journal, unoffered, status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-fallback',),
        )
        clock.advance(GRACE * 2)

        missing = 0
        for _ in range(2 // page + 1):
            missing += (await settling.audit_journal(page)).gaps.get(GapReason.MISSING_OFFER, 0)

        assert missing == 1
        assert (await store.gap_counts(epoch.epoch_id))[GapReason.MISSING_OFFER] == 1

    @pytest.mark.asyncio
    async def test_an_add_whose_write_ops_row_never_landed_is_an_interrupted_write(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState],
        journal: WriteJournal, clock: SettableClock,
    ):
        """A process death mid-write leaves the intent and no write_ops row: a visible gap, not a missing offer.

        test_counts_a_missing_offer_once_and_settles_a_known_write stays the
        positive control: a logged MCP add no producer offered is still MISSING_OFFER.
        """
        store, epoch = live
        await journal_intent(
            journal, 'op-interrupted', status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-late',),
        )
        clock.advance(GRACE * 2)

        summary = await settling.audit_journal(50)

        assert summary.gaps == {GapReason.INTERRUPTED: 1}
        gaps = await store.gap_counts(epoch.epoch_id)
        assert gaps[GapReason.INTERRUPTED] == 1
        assert gaps[GapReason.MISSING_OFFER] == 0

    @pytest.mark.asyncio
    async def test_a_queued_notice_is_audited_after_it_is_enrolled_not_before(
        self, live: tuple[TriageStore, EpochState], journal: WriteJournal, reader: ParentReader,
        clock: SettableClock,
    ):
        store, epoch = live
        observer = _observer(store, journal, reader, clock=clock, settle_grace=GRACE)
        try:
            await journal_write_op(journal, 'op-never-offered')
            await journal_intent(
                journal, 'op-never-offered', status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-m',),
            )
            queued = observer.offer(capture('wk-queued'))
            await journal_write_op(journal, queued)
            await journal_intent(journal, queued, status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-q',))
            clock.advance(GRACE * 2)

            held = await observer.audit_journal(50)
            first_mark = (await store.watermarks(epoch.epoch_id))[WatermarkSource.JOURNAL]
            await _drain(observer)
            after = await observer.audit_journal(50)

            assert (held.scanned, held.gaps) == (1, {GapReason.MISSING_OFFER: 1})
            assert after.settled == {SettleOutcome.SETTLED: 1}
            assert after.gaps == {}
            assert (await store.watermarks(epoch.epoch_id))[WatermarkSource.JOURNAL] > first_mark
            assert (await store.gap_counts(epoch.epoch_id))[GapReason.MISSING_OFFER] == 1
            record = await _record(store, queued)
            assert (record.state, record.stored_id) == (TrialState.SETTLED, 'mem-q')
        finally:
            await observer.aclose()

    @pytest.mark.asyncio
    async def test_a_failed_drop_flush_does_not_cost_the_notice_its_trial(
        self, live: tuple[TriageStore, EpochState], journal: WriteJournal, reader: ParentReader,
        monkeypatch: pytest.MonkeyPatch,
    ):
        store, epoch = live
        observer = _observer(store, journal, reader, handoff_capacity=1)
        record_unenrolled = store.record_unenrolled
        failures = [TriageStoreUnavailable(UnavailableReason.BUSY, 'record_unenrolled')]

        async def busy_once(*args, **kwargs):
            if failures:
                raise failures.pop()
            return await record_unenrolled(*args, **kwargs)

        monkeypatch.setattr(store, 'record_unenrolled', busy_once)
        try:
            enrolled = observer.offer(capture('wk-enrolled'))
            dropped = observer.offer(capture('wk-dropped'))
            await _drain(observer)

            status = observer.status()
            assert status.offers[OfferOutcome.ENROLLED] == 1
            assert (await _only_trial(store)).write_op_id == enrolled
            assert status.store_faults == 1
            assert status.drops_pending_record == 1

            await observer.audit_journal(50)
            assert (await store.gap_counts(epoch.epoch_id))[GapReason.HANDOFF_FULL] == 1
            receipt = Receipt(dropped, ReceiptState.DURABLE, ('mem-d',), datetime.now(UTC))
            assert (await store.settle(receipt)).outcome is SettleOutcome.UNENROLLED
        finally:
            await observer.aclose()


def _poison(journal: WriteJournal, intent_id: str) -> None:
    with closing(sqlite3.connect(journal.db_path)) as conn, conn:
        conn.execute("UPDATE mem0_intents SET memory_ids = 'not json' WHERE id = ?", (intent_id,))


class TestUndecodableJournalRows:
    """One row that cannot decode is that row's fault: counted, skipped, and never a wedge."""

    @pytest.mark.asyncio
    async def test_settle_skips_a_poisoned_trial_and_settles_the_rest(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState], journal: WriteJournal,
    ):
        store, _ = live
        poisoned, healthy = await _enrolled(settling, capture('wk-poisoned'), capture('wk-healthy'))
        _poison(journal, await journal_intent(
            journal, poisoned, status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-p',),
        ))
        await journal_intent(journal, healthy, status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-h',))
        faults = settling.status().journal_faults

        passes = [await settling.settle_offered(10) for _ in range(2)]

        assert [dict(counts) for counts in passes] == [{SettleOutcome.SETTLED: 1}, {}]
        assert (await _record(store, healthy)).state is TrialState.SETTLED
        assert (await _record(store, poisoned)).state is TrialState.OFFERED
        status = settling.status()
        assert status.undecodable_reads == 2
        assert status.journal_faults == faults

    @pytest.mark.asyncio
    async def test_the_audit_advances_past_a_poisoned_row(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState],
        journal: WriteJournal, clock: SettableClock,
    ):
        store, epoch = live
        await journal_write_op(journal, 'op-poisoned')
        _poison(journal, await journal_intent(
            journal, 'op-poisoned', status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-p',),
        ))
        await journal_write_op(journal, 'op-after')
        await journal_intent(journal, 'op-after', status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-a',))
        clock.advance(GRACE * 2)

        first = await settling.audit_journal(50)
        again = await settling.audit_journal(50)

        assert first.scanned == 2
        assert first.gaps == {GapReason.MISSING_OFFER: 1, GapReason.UNDECODABLE_JOURNAL_ROW: 1}
        assert again.scanned == 0
        assert settling.status().undecodable_reads == 1
        gaps = await store.gap_counts(epoch.epoch_id)
        assert gaps[GapReason.UNDECODABLE_JOURNAL_ROW] == 1
        assert gaps[GapReason.MISSING_OFFER] == 1

    @pytest.mark.asyncio
    async def test_a_poisoned_row_of_an_enrolled_write_is_no_gap(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState],
        journal: WriteJournal, clock: SettableClock,
    ):
        store, epoch = live
        (enrolled,) = await _enrolled(settling, capture('wk-enrolled'))
        await journal_write_op(journal, enrolled)
        _poison(journal, await journal_intent(
            journal, enrolled, status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-e',),
        ))
        clock.advance(GRACE * 2)

        await settling.audit_journal(50)

        assert (await store.gap_counts(epoch.epoch_id))[GapReason.UNDECODABLE_JOURNAL_ROW] == 0
        assert (await _record(store, enrolled)).state is TrialState.OFFERED
        assert settling.status().undecodable_reads == 1


#: A project no epoch of these tests is frozen over.
ELSEWHERE = 'elsewhere_project'


async def _counted_gaps(store: TriageStore, epoch: EpochState) -> dict[GapReason, int]:
    return {reason: count for reason, count in (await store.gap_counts(epoch.epoch_id)).items() if count}


class _BusyScope:
    """A ``scope_of`` over a control store that cannot answer until :meth:`release`, then frozen over PROJECT."""

    def __init__(self) -> None:
        self._busy = True

    def release(self) -> None:
        self._busy = False

    async def __call__(self, epoch_id: str) -> frozenset[str] | None:
        if self._busy:
            raise TriageControlUnavailable(UnavailableReason.BUSY, 'freeze')
        return frozenset({PROJECT})


class TestEpochScope:
    """An epoch enrolls only the projects it was frozen over; a write elsewhere is counted once as an exclusion."""

    @pytest.mark.asyncio
    async def test_a_write_outside_the_scope_is_excluded_and_reads_no_parent(
        self, live: tuple[TriageStore, EpochState], journal: WriteJournal, reader: ParentReader,
    ):
        store, epoch = live
        reader.answers = {'mem-in': parent_record('mem-in'), 'mem-out': parent_record('mem-out')}
        observer = _observer(store, journal, reader, scope_of=frozen_over(PROJECT))
        try:
            inside = observer.offer(capture('wk-in', decision=attach_decision('mem-in')))
            outside = observer.offer(capture(
                'wk-out', decision=attach_decision('mem-out'), project_id=ELSEWHERE,
            ))
            await _drain(observer)
        finally:
            await observer.aclose()

        assert (await _only_trial(store)).write_op_id == inside
        assert await store.trial_evidence(outside) is None
        assert await _counted_gaps(store, epoch) == {GapReason.OUT_OF_SCOPE: 1}
        assert reader.calls == [(PROJECT, 'mem-in')]

    @pytest.mark.asyncio
    async def test_a_dropped_write_outside_the_scope_is_an_exclusion_not_a_gap(
        self, live: tuple[TriageStore, EpochState], journal: WriteJournal, reader: ParentReader,
    ):
        store, epoch = live
        observer = _observer(store, journal, reader, handoff_capacity=1)
        try:
            observer.offer(capture('wk-queued'))
            observer.offer(capture('wk-dropped-out', project_id=ELSEWHERE))
            observer.offer(capture('wk-dropped-in'))
            await _drain(observer)
        finally:
            await observer.aclose()

        assert await _counted_gaps(store, epoch) == {GapReason.HANDOFF_FULL: 1, GapReason.OUT_OF_SCOPE: 1}

    @pytest.mark.asyncio
    async def test_a_write_outside_the_scope_queued_at_close_is_an_exclusion_not_a_gap(
        self, live: tuple[TriageStore, EpochState], journal: WriteJournal, reader: ParentReader,
    ):
        store, epoch = live
        observer = _observer(store, journal, reader)
        observer.offer(capture('wk-in'))
        observer.offer(capture('wk-out', project_id=ELSEWHERE))

        await observer.aclose()

        assert await _counted_gaps(store, epoch) == {GapReason.OBSERVER_CLOSED: 1, GapReason.OUT_OF_SCOPE: 1}

    @pytest.mark.asyncio
    async def test_the_audit_counts_a_write_outside_the_scope_once_and_never_as_missing(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState],
        journal: WriteJournal, clock: SettableClock,
    ):
        """Whatever became of it: excluded when offered, never offered, interrupted, or undecodable."""
        store, epoch = live
        (offered,) = await _enrolled(settling, capture('wk-out', project_id=ELSEWHERE))
        for op in (offered, 'op-never-offered', 'op-poisoned'):
            await journal_write_op(journal, op, project_id=ELSEWHERE)
        for op in (offered, 'op-never-offered'):
            await journal_intent(
                journal, op, status=Mem0IntentStatus.COMPLETED, memory_ids=(f'mem-{op}',), project_id=ELSEWHERE,
            )
        await journal_intent(journal, 'op-interrupted', project_id=ELSEWHERE)
        _poison(journal, await journal_intent(
            journal, 'op-poisoned', status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-p',), project_id=ELSEWHERE,
        ))
        await journal_write_op(journal, 'op-owed')
        await journal_intent(journal, 'op-owed', status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-owed',))
        clock.advance(GRACE * 2)

        first = await settling.audit_journal(50)
        again = await settling.audit_journal(50)

        assert (first.scanned, first.gaps) == (5, {GapReason.OUT_OF_SCOPE: 3, GapReason.MISSING_OFFER: 1})
        assert (again.scanned, again.gaps) == (0, {})
        assert await _counted_gaps(store, epoch) == {GapReason.OUT_OF_SCOPE: 4, GapReason.MISSING_OFFER: 1}

    @pytest.mark.asyncio
    async def test_a_journaled_write_that_names_no_project_is_never_excused(
        self, settling: TriageObserver, live: tuple[TriageStore, EpochState],
        journal: WriteJournal, clock: SettableClock,
    ):
        store, epoch = live
        await journal_write_op(journal, 'op-nowhere')
        await journal_intent(
            journal, 'op-nowhere', status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-n',), project_id=None,
        )
        clock.advance(GRACE * 2)

        summary = await settling.audit_journal(50)

        assert (summary.scanned, summary.gaps) == (1, {GapReason.MISSING_OFFER: 1})
        assert await _counted_gaps(store, epoch) == {GapReason.MISSING_OFFER: 1}

    @pytest.mark.asyncio
    async def test_an_armed_epoch_with_no_freeze_is_neither_enrolled_nor_audited_until_it_has_one(
        self, live: tuple[TriageStore, EpochState], journal: WriteJournal, reader: ParentReader, clock: SettableClock,
    ):
        store, epoch = live
        frozen: list[frozenset[str]] = []

        async def scope_of(epoch_id: str) -> frozenset[str] | None:
            return frozen[0] if frozen else None

        observer = _observer(store, journal, reader, clock=clock, settle_grace=GRACE, scope_of=scope_of)
        try:
            (op,) = await _enrolled(observer, capture())
            assert observer.status().offers[OfferOutcome.NO_LIVE_EPOCH] == 1
            assert await store.trial_evidence(op) is None
            await journal_write_op(journal, op)
            await journal_intent(journal, op, status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-1',))
            clock.advance(GRACE * 2)

            unfrozen = await observer.audit_journal(50)

            assert (unfrozen.scanned, unfrozen.gaps) == (0, {})
            assert WatermarkSource.JOURNAL not in await store.watermarks(epoch.epoch_id)

            frozen.append(frozenset({PROJECT}))
            judged = await observer.audit_journal(50)

            assert (judged.scanned, judged.gaps) == (1, {GapReason.MISSING_OFFER: 1})
            assert (await store.watermarks(epoch.epoch_id))[WatermarkSource.JOURNAL] > 0
        finally:
            await observer.aclose()
        assert await _counted_gaps(store, epoch) == {GapReason.MISSING_OFFER: 1}

    @pytest.mark.asyncio
    async def test_a_dropped_write_waits_out_an_unreadable_scope_and_keeps_its_own_reason(
        self, live: tuple[TriageStore, EpochState], journal: WriteJournal, reader: ParentReader, clock: SettableClock,
    ):
        store, epoch = live
        scope = _BusyScope()
        observer = _observer(
            store, journal, reader, clock=clock, settle_grace=GRACE, handoff_capacity=1, scope_of=scope,
        )
        try:
            queued = observer.offer(capture('wk-queued'))
            dropped = observer.offer(capture('wk-dropped'))
            await _drain(observer)

            status = observer.status()
            # One for the queued write's flush of the drop, one for the queued write itself.
            assert (status.errors, status.store_faults) == (2, 0)
            assert status.running
            assert status.drops_pending_record == 1
            for op in (queued, dropped):
                await journal_write_op(journal, op)
                await journal_intent(journal, op, status=Mem0IntentStatus.COMPLETED, memory_ids=(f'mem-{op}',))
            clock.advance(GRACE * 2)

            held = await observer.audit_journal(50)

            assert (held.scanned, held.gaps) == (0, {})
            status = observer.status()
            assert (status.errors, status.drops_pending_record) == (3, 1)
            assert await _counted_gaps(store, epoch) == {}
            assert WatermarkSource.JOURNAL not in await store.watermarks(epoch.epoch_id)

            scope.release()
            judged = await observer.audit_journal(50)
            again = await observer.audit_journal(50)

            assert (judged.scanned, judged.gaps) == (2, {GapReason.MISSING_OFFER: 1})
            assert (again.scanned, again.gaps) == (0, {})
            status = observer.status()
            assert (status.errors, status.drops_pending_record) == (3, 0)
            assert await _counted_gaps(store, epoch) == {GapReason.HANDOFF_FULL: 1, GapReason.MISSING_OFFER: 1}
        finally:
            await observer.aclose()

    @pytest.mark.asyncio
    async def test_an_audit_that_cannot_read_the_scope_raises_and_judges_nothing(
        self, live: tuple[TriageStore, EpochState], journal: WriteJournal, reader: ParentReader, clock: SettableClock,
    ):
        """With no drop to wait for, the failure reaches the caller: it is not an epoch without a freeze."""
        store, epoch = live
        scope = _BusyScope()
        observer = _observer(store, journal, reader, clock=clock, settle_grace=GRACE, scope_of=scope)
        try:
            await journal_write_op(journal, 'op-owed')
            await journal_intent(journal, 'op-owed', status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-owed',))
            clock.advance(GRACE * 2)

            with pytest.raises(TriageControlUnavailable):
                await observer.audit_journal(50)

            assert WatermarkSource.JOURNAL not in await store.watermarks(epoch.epoch_id)

            scope.release()
            judged = await observer.audit_journal(50)

            assert (judged.scanned, judged.gaps) == (1, {GapReason.MISSING_OFFER: 1})
            assert await _counted_gaps(store, epoch) == {GapReason.MISSING_OFFER: 1}
        finally:
            await observer.aclose()


class TestCloseDuringAudit:
    """A write the observer still owns when it closes is OBSERVER_CLOSED, even to an audit already reading."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize('where', ['buffered', 'in_flush'])
    async def test_a_write_in_flight_at_close_is_observer_closed_not_missing(
        self, live: tuple[TriageStore, EpochState], journal: WriteJournal, clock: SettableClock,
        monkeypatch: pytest.MonkeyPatch, where: str,
    ):
        """The cases differ only in when the held audit resumes: 'buffered' as close cancels the read, with
        the drop buffered; 'in_flush' once close's flush has taken the drop and not yet recorded it."""
        store, epoch = live
        reading = asyncio.Event()
        scanned = asyncio.Event()
        flushing = asyncio.Event()
        release = asyncio.Event()

        async def hung_reader(project_id: str, memory_id: str) -> None:
            reading.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                if where == 'buffered':
                    release.set()
                raise

        # A large read deadline keeps the hung read from timing out and enrolling the trial.
        observer = _observer(store, journal, hung_reader, clock=clock, settle_grace=GRACE, read_deadline_s=3600)
        try:
            op = observer.offer(capture('wk-a', decision=attach_decision()))
            observer.start()
            await reading.wait()
            await journal_write_op(journal, op)
            await journal_intent(journal, op, status=Mem0IntentStatus.COMPLETED, memory_ids=('mem-a',))
            clock.advance(GRACE * 2)
            (op_row,) = await journal.scan_mcp_and_interrupted_adds(
                after_rowid=0, created_before=clock() - GRACE, limit=50,
            )

            scan = journal.scan_mcp_and_interrupted_adds

            async def scan_then_wait(**kwargs):
                rows = await scan(**kwargs)
                scanned.set()
                await release.wait()
                return rows

            monkeypatch.setattr(journal, 'scan_mcp_and_interrupted_adds', scan_then_wait)
            audit = asyncio.create_task(observer.audit_journal(50))
            await scanned.wait()
            record_unenrolled = store.record_unenrolled

            async def flush_after_audit(*args, **kwargs):
                flushing.set()
                if where == 'in_flush':
                    release.set()
                await asyncio.wait({audit})
                return await record_unenrolled(*args, **kwargs)

            monkeypatch.setattr(store, 'record_unenrolled', flush_after_audit)

            await observer.aclose()
            summary = await audit

            assert flushing.is_set()
            gaps = await store.gap_counts(epoch.epoch_id)
            assert gaps[GapReason.MISSING_OFFER] == 0
            assert gaps[GapReason.OBSERVER_CLOSED] == 1
            assert summary.gaps == {}
            assert (await store.watermarks(epoch.epoch_id)).get(WatermarkSource.JOURNAL, 0) < op_row.rowid
        finally:
            release.set()
            await observer.aclose()
