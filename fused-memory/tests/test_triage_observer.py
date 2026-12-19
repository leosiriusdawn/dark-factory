"""TriageObserver over a real TriageStore and WriteJournal: capture, handoff, enrollment.

No LLM and no network. The parent reader is the one double; every assertion
reads the store's public methods or the observer's own status.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
from collections.abc import AsyncIterator
from datetime import timedelta
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from _triage_observer_fixtures import (
    CHILD_TEXT,
    HANG,
    JUDGE_MODEL,
    PARENT_TEXT,
    PROJECT,
    SETTINGS_DIGEST,
    ParentReader,
    SettableClock,
    attach_decision,
    capture,
    open_journal,
    parent_record,
    shadow_store,
    store_at,
    stored_decision,
)
from server.write_triage_harness import configure_triage_config

from fused_memory.maintenance.link_heal_store import text_sha256
from fused_memory.server import triage_candidate, write_triage
from fused_memory.server.triage_candidate import CallerControl
from fused_memory.server.triage_observer import TriageObserver, settings_digest
from fused_memory.services.triage_evidence import (
    EpochState,
    GapReason,
    OfferOutcome,
    Receipt,
    ReceiptState,
    TrialRecord,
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
from fused_memory.services.triage_store import TriageStore
from fused_memory.services.write_journal import WriteJournal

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
    store: TriageStore, journal: WriteJournal, reader: ParentReader, **kwargs,
) -> TriageObserver:
    kwargs.setdefault('clock', SettableClock())
    kwargs.setdefault('read_deadline_s', 1.0)
    kwargs.setdefault('settle_grace', timedelta(minutes=10))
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
    async with asyncio.timeout(10):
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
        (None, TargetState.MISSING),
        (parent_record('mem-parent', parent_id='mem-grand'), TargetState.REPARENTED),
        (TimeoutError(), TargetState.READ_FAILED),
        (RuntimeError('backend down'), TargetState.READ_FAILED),
        (HANG, TargetState.READ_FAILED),
    ], ids=['missing', 'reparented', 'timeout', 'error', 'past-deadline'])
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
        store, _ = live
        reader.answers = {'mem-parent': HANG}
        blocked = _observer(store, journal, reader, read_deadline_s=600.0)
        blocked.offer(capture(decision=attach_decision('mem-parent')))
        blocked.start()
        async with asyncio.timeout(5):
            await reader.entered.wait()

        async with asyncio.timeout(5):
            await blocked.aclose()

        assert not blocked.status().running
        op = blocked.offer(capture('wk-after'))
        assert isinstance(op, str)
        assert blocked.status().dropped == 1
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
