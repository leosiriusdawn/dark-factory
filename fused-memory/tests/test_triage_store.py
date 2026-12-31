"""TriageStore over real SQLite files: opening, epoch authority, trial joins, retention and erasure.

Every assertion reads through the store's public methods or the real files on
disk. A restart is a second TriageStore opened over the same file while the
first is still open, so nothing a graceful close would flush is relied on.
"""

import asyncio
import dataclasses
import hashlib
import logging
import math
import os
import sqlite3
import stat
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager, closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import aiosqlite
import pytest
import pytest_asyncio
from shared.async_sqlite_base import AtomicConnection

from fused_memory.services.triage_evidence import (
    UNENROLLED_GAPS,
    ArmRequest,
    EpochChange,
    EpochState,
    EvaluatedCursor,
    EvaluatedTrial,
    FrozenReport,
    GapReason,
    JournalAudit,
    JournalAuditResult,
    OfferOutcome,
    OfferResult,
    Phase,
    PurgeReport,
    Receipt,
    ReceiptState,
    SeparationCheck,
    SettleOutcome,
    SettleResult,
    Tally,
    TransitionCause,
    TransitionRefusal,
    TransitionRequest,
    TriageLimits,
    TrialEvidence,
    TrialKey,
    TrialOffer,
    TrialPair,
    TrialRecord,
    TrialState,
    UncheckedSeparation,
    WatermarkSource,
    WorkPriority,
    WorkState,
)
from fused_memory.services.triage_observation import (
    JudgeAttempt,
    JudgeMeasurement,
    ObservedAction,
    ObservedCallerControl,
    ObservedCheck,
    ObservedKeepReason,
    ObservedOutcome,
    ShadowVerdict,
    TargetState,
    TrialMeasures,
    VerdictCall,
)
from fused_memory.services.triage_store import (
    MAX_PAGE,
    STORE_FILENAME,
    TriageStore,
    TriageStoreUnavailable,
    UnavailableReason,
)
from fused_memory.services.triage_store_schema import REQUIRED_TABLES, SCHEMA_VERSION

pytestmark = pytest.mark.medium

REPLAY_WINDOW = timedelta(hours=1)
T0 = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
POLICY = hashlib.sha256(b'write-triage policy v1').hexdigest()


def _store(data_dir: Path, **kwargs) -> TriageStore:
    kwargs.setdefault('replay_window', REPLAY_WINDOW)
    kwargs.setdefault('limits', TriageLimits(pending_capacity=4))
    return TriageStore.in_data_dir(data_dir, **kwargs)


@pytest_asyncio.fixture
async def store(tmp_path: Path) -> AsyncIterator[TriageStore]:
    opened = _store(tmp_path)
    await opened.open()
    try:
        yield opened
    finally:
        await opened.close()


def _private_file(path: Path, content: bytes = b'') -> Path:
    """Create *path* owner-only, as the store itself would, so only its content is under test."""
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        os.write(fd, content)
    finally:
        os.close(fd)
    return path


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


async def _refused(store: TriageStore) -> TriageStoreUnavailable:
    with pytest.raises(TriageStoreUnavailable) as caught:
        await store.open()
    await store.close()
    return caught.value


async def _opens(data_dir: Path) -> bool:
    """Whether a store over *data_dir* opens and answers a read."""
    store = _store(data_dir)
    await store.open()
    try:
        await store.current_epoch()
    finally:
        await store.close()
    return True


@pytest.mark.parametrize('reason', list(UnavailableReason))
def test_only_busy_and_timeout_are_transient(reason: UnavailableReason):
    assert reason.transient is (reason in {UnavailableReason.BUSY, UnavailableReason.TIMEOUT})


class TestOpeningAndAvailability:
    @pytest.mark.asyncio
    async def test_a_fresh_open_creates_an_owner_only_file(self, store: TriageStore, tmp_path: Path):
        path = tmp_path / STORE_FILENAME

        assert path.is_file()
        assert _mode(path) == 0o600
        assert path.stat().st_uid == os.geteuid()

    @pytest.mark.asyncio
    async def test_a_group_readable_file_is_refused_and_left_alone(self, tmp_path: Path):
        first = _store(tmp_path)
        await first.open()
        await first.close()
        path = tmp_path / STORE_FILENAME
        path.chmod(0o644)

        refusal = await _refused(_store(tmp_path))

        assert refusal.reason is UnavailableReason.PERMISSIONS
        assert _mode(path) == 0o644

    @pytest.mark.asyncio
    @pytest.mark.parametrize('suffix', ['-wal', '-shm', '-journal'])
    async def test_a_readable_sibling_file_is_refused_and_left_alone(self, tmp_path: Path, suffix: str):
        """SQLite reuses a sibling as it finds it, so a readable one would expose the note text written to it."""
        first = _store(tmp_path)
        await first.open()
        await first.close()
        sibling = tmp_path / (STORE_FILENAME + suffix)
        assert not sibling.exists()
        sibling.write_bytes(b'')
        sibling.chmod(0o644)

        refusal = await _refused(_store(tmp_path))

        assert refusal.reason is UnavailableReason.PERMISSIONS
        assert _mode(sibling) == 0o644
        sibling.chmod(0o600)
        assert await _opens(tmp_path), 'positive control: an owner-only sibling is accepted'

    @pytest.mark.asyncio
    async def test_a_newer_schema_is_refused(self, tmp_path: Path):
        path = _private_file(tmp_path / STORE_FILENAME)
        with closing(sqlite3.connect(path)) as raw:
            raw.execute(f'PRAGMA user_version = {SCHEMA_VERSION + 1}')
            raw.commit()

        refusal = await _refused(_store(tmp_path))

        assert refusal.reason is UnavailableReason.SCHEMA_MISMATCH

    @pytest.mark.asyncio
    async def test_a_foreign_unversioned_database_is_refused(self, tmp_path: Path):
        path = _private_file(tmp_path / STORE_FILENAME)
        with closing(sqlite3.connect(path)) as raw:
            raw.execute('CREATE TABLE something_else (x INTEGER)')
            raw.commit()

        refusal = await _refused(_store(tmp_path))

        assert refusal.reason is UnavailableReason.SCHEMA_MISMATCH

    @pytest.mark.asyncio
    async def test_a_current_version_missing_a_table_is_refused(self, tmp_path: Path):
        first = _store(tmp_path)
        await first.open()
        await first.close()
        assert 'trial_pairs' in REQUIRED_TABLES
        with closing(sqlite3.connect(tmp_path / STORE_FILENAME)) as raw:
            raw.execute('DROP TABLE trial_pairs')
            raw.commit()

        refusal = await _refused(_store(tmp_path))

        assert refusal.reason is UnavailableReason.SCHEMA_MISMATCH

    @pytest.mark.asyncio
    async def test_a_file_that_is_not_a_database_is_a_storage_fault(self, tmp_path: Path):
        _private_file(tmp_path / STORE_FILENAME, b'this is not a sqlite database. ' * 200)

        refusal = await _refused(_store(tmp_path))

        assert refusal.reason is UnavailableReason.STORAGE

    @pytest.mark.asyncio
    async def test_a_file_it_created_reopens_empty(self, tmp_path: Path):
        first = _store(tmp_path)
        await first.open()
        await first.close()

        again = _store(tmp_path)
        await again.open()
        try:
            assert await again.current_epoch() is None
        finally:
            await again.close()

    @pytest.mark.asyncio
    async def test_a_store_that_is_not_open_refuses_reads(self, tmp_path: Path):
        never = _store(tmp_path)
        with pytest.raises(TriageStoreUnavailable) as before_open:
            await never.current_epoch()
        assert before_open.value.reason is UnavailableReason.CLOSED

        opened = _store(tmp_path)
        await opened.open()
        await opened.close()
        await opened.close()
        with pytest.raises(TriageStoreUnavailable) as after_close:
            await opened.current_epoch()
        assert after_close.value.reason is UnavailableReason.CLOSED

    @pytest.mark.asyncio
    @pytest.mark.parametrize('operation', ['arm_epoch', 'current_epoch', 'pending_count'])
    async def test_a_unit_a_close_overtakes_is_refused_as_closed(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, operation: str,
    ):
        """A close that takes the connection after a unit passed the open check, but before the unit's lock.

        Nothing in today's path suspends between the two, so the test adds a
        yield in front of the connection lock to open that window.
        """
        write, read_all = AtomicConnection.write, AtomicConnection.read_all

        @asynccontextmanager
        async def write_after_a_yield(self: AtomicConnection) -> AsyncIterator[aiosqlite.Connection]:
            await asyncio.sleep(0)
            async with write(self) as unit:
                yield unit

        async def read_all_after_a_yield(self: AtomicConnection, sql: str, params=()) -> list:
            await asyncio.sleep(0)
            return await read_all(self, sql, params)

        store = _store(tmp_path)
        await store.open()
        monkeypatch.setattr(AtomicConnection, 'write', write_after_a_yield)
        monkeypatch.setattr(AtomicConnection, 'read_all', read_all_after_a_yield)
        calls = {
            'arm_epoch': lambda: store.arm_epoch(_arm()),
            'current_epoch': store.current_epoch,
            'pending_count': store.pending_count,
        }

        overtaken, closed = await asyncio.gather(calls[operation](), store.close(), return_exceptions=True)

        assert closed is None
        assert isinstance(overtaken, TriageStoreUnavailable), repr(overtaken)
        assert (overtaken.reason, overtaken.operation) == (UnavailableReason.CLOSED, operation)

    @pytest.mark.asyncio
    async def test_a_spent_deadline_is_a_timeout_and_leaves_the_path_usable(self, tmp_path: Path):
        refusal = await _refused(_store(tmp_path, op_deadline_s=0))

        assert refusal.reason is UnavailableReason.TIMEOUT
        later = _store(tmp_path)
        await later.open()
        try:
            assert await later.current_epoch() is None
        finally:
            await later.close()

    @pytest.mark.asyncio
    async def test_every_refusal_names_its_reason_and_operation(self, tmp_path: Path):
        never = _store(tmp_path)
        with pytest.raises(TriageStoreUnavailable) as closed:
            await never.current_epoch()
        _private_file(tmp_path / STORE_FILENAME, b'garbage ' * 600)
        storage = await _refused(_store(tmp_path))

        for refusal in (closed.value, storage):
            assert refusal.reason.value in str(refusal)
            assert refusal.operation in str(refusal)
        assert closed.value.operation == 'current_epoch'
        assert storage.operation == 'open'


def _at(hours: float) -> datetime:
    return T0 + timedelta(hours=hours)


def _arm(release: str = 'rel-1', prior: str | None = None, at: datetime = T0) -> ArmRequest:
    return ArmRequest(release_id=release, policy_digest=POLICY, expected_prior_epoch=prior, at=at)


async def _armed(store: TriageStore, release: str = 'rel-1', prior: str | None = None) -> EpochState:
    change = await store.arm_epoch(_arm(release, prior))
    assert change.applied, change.refusal
    assert change.state is not None
    return change.state


#: The cause a request for each move carries; every other target is a promotion.
_MOVE_CAUSES = {Phase.BASELINE: TransitionCause.ARMED, Phase.STOPPED: TransitionCause.OPERATOR_STOP}


def _move(
    state: EpochState,
    target: Phase,
    at: datetime,
    *,
    report: FrozenReport | None = None,
    watermarks: Mapping[WatermarkSource, int] | None = None,
    version: int | None = None,
    epoch_id: str | None = None,
) -> TransitionRequest:
    return TransitionRequest(
        epoch_id=state.epoch_id if epoch_id is None else epoch_id,
        expected_version=state.version if version is None else version,
        target=target,
        cause=_MOVE_CAUSES.get(target, TransitionCause.PROMOTED),
        at=at,
        report=report,
        watermarks={} if watermarks is None else watermarks,
    )


async def _advanced(store: TriageStore, state: EpochState, target: Phase) -> EpochState:
    """Walk *state* forward one legal edge at a time until it reaches *target*."""
    path = [Phase.BASELINE, Phase.SHADOW, Phase.CANARY, Phase.FULL]
    for step, phase in enumerate(path[path.index(state.phase) + 1:path.index(target) + 1], start=1):
        change = await store.transition(_move(state, phase, _at(step)))
        assert change.applied, change.refusal
        assert change.state is not None
        state = change.state
    return state


def _journal_audit(
    epoch_id: str, after: int, position: int, *missing: str, at: datetime | None = None,
) -> JournalAudit:
    """A journal audit from *after* to *position* that found *missing* with no trial."""
    return JournalAudit(
        epoch_id=epoch_id, after=after, position=position,
        gaps={GapReason.MISSING_OFFER: missing}, at=_at(1) if at is None else at,
    )


def _lock_holder(store: TriageStore) -> closing[sqlite3.Connection]:
    """A raw connection that can take the write lock out from under *store*.

    Connect only after the store has created its file: a raw connect would
    otherwise create it first, with the umask's mode rather than 0600.
    """
    assert store.db_path.is_file()
    return closing(sqlite3.connect(store.db_path, timeout=0, isolation_level=None))


class TestEpochAuthority:
    @pytest.mark.asyncio
    async def test_epoch_recovery(self, store: TriageStore, tmp_path: Path):
        armed = await store.arm_epoch(_arm(at=T0))
        assert armed.applied
        assert armed.state is not None
        assert (armed.state.phase, armed.state.version) == (Phase.BASELINE, 1)
        report = FrozenReport(report_id='report-shadow-1', metrics={'w': 1000, 'd': 3.4, 'ok': True})
        promoted = await store.transition(_move(
            armed.state, Phase.SHADOW, _at(1), report=report,
            watermarks={WatermarkSource.JOURNAL: 40, WatermarkSource.LEDGER: 7},
        ))
        assert promoted.applied
        last = promoted.state
        assert last is not None

        second = _store(tmp_path)
        await second.open()
        try:
            restored = await second.current_epoch()
            assert restored == last
            assert restored is not None
            assert (restored.phase, restored.version, restored.release_id) == (Phase.SHADOW, 2, 'rel-1')
            assert restored.phase_started_at == _at(1)
            assert restored.routing_salt == armed.state.routing_salt
            assert restored.policy_digest == POLICY
            for n in range(20):
                assert restored.bucket(f'wk-{n}') == last.bucket(f'wk-{n}')
            frozen = await second.report('report-shadow-1')
            assert frozen is not None
            assert dict(frozen.metrics) == {'w': 1000, 'd': 3.4, 'ok': True}
            assert dict(await second.watermarks(last.epoch_id)) == {
                WatermarkSource.JOURNAL: 40, WatermarkSource.LEDGER: 7,
            }
            history = await second.transitions(last.epoch_id)
            assert [(h.version, h.from_phase, h.to_phase, h.cause) for h in history] == [
                (1, Phase.OFF, Phase.BASELINE, TransitionCause.ARMED),
                (2, Phase.BASELINE, Phase.SHADOW, TransitionCause.PROMOTED),
            ]
            assert history[1].report_id == 'report-shadow-1'
            rearm = await second.arm_epoch(_arm('rel-1', prior=last.epoch_id, at=_at(2)))
            assert rearm.refusal is TransitionRefusal.RELEASE_CONSUMED
            assert rearm.state == last
        finally:
            await second.close()

    @pytest.mark.asyncio
    async def test_a_live_epoch_refuses_an_arm_without_consuming_its_release(self, store: TriageStore):
        live = await _armed(store, 'rel-1')

        refused = await store.arm_epoch(_arm('rel-2', prior=live.epoch_id, at=_at(1)))

        assert refused.refusal is TransitionRefusal.EPOCH_LIVE
        assert refused.state == live
        stopped = await store.stop(live.epoch_id, cause=TransitionCause.OPERATOR_STOP, at=_at(2))
        assert stopped.applied
        rearmed = await store.arm_epoch(_arm('rel-2', prior=live.epoch_id, at=_at(3)))
        assert rearmed.applied
        assert rearmed.state is not None
        assert rearmed.state.epoch_id != live.epoch_id
        assert rearmed.state.routing_salt != live.routing_salt
        assert (rearmed.state.phase, rearmed.state.version) == (Phase.BASELINE, 1)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('prior', [None, 'not-the-stopped-epoch'])
    async def test_an_arm_must_name_the_stopped_epoch(self, store: TriageStore, prior: str | None):
        live = await _armed(store, 'rel-1')
        stopped = await store.stop(live.epoch_id, cause=TransitionCause.OPERATOR_STOP, at=_at(1))

        refused = await store.arm_epoch(_arm('rel-2', prior=prior, at=_at(2)))

        assert refused.refusal is TransitionRefusal.STALE_EPOCH
        assert refused.state == stopped.state
        assert (await store.arm_epoch(_arm('rel-2', prior=live.epoch_id, at=_at(3)))).applied

    @pytest.mark.asyncio
    async def test_the_first_arm_names_no_prior_epoch(self, store: TriageStore):
        refused = await store.arm_epoch(_arm('rel-1', prior='an-epoch-that-never-was'))

        assert refused.refusal is TransitionRefusal.STALE_EPOCH
        assert refused.state is None
        assert await store.current_epoch() is None

    @pytest.mark.asyncio
    async def test_a_stale_version_changes_nothing(self, store: TriageStore):
        shadow = await _advanced(store, await _armed(store), Phase.SHADOW)

        stale = await store.transition(_move(shadow, Phase.CANARY, _at(5), version=1))

        assert stale.refusal is TransitionRefusal.STALE_VERSION
        assert stale.state == shadow
        assert await store.current_epoch() == shadow
        assert len(await store.transitions(shadow.epoch_id)) == 2

    @pytest.mark.asyncio
    async def test_a_wrong_epoch_is_stale(self, store: TriageStore):
        live = await _armed(store)

        stale = await store.transition(_move(live, Phase.SHADOW, _at(1), epoch_id='other-epoch'))

        assert stale.refusal is TransitionRefusal.STALE_EPOCH
        assert await store.current_epoch() == live

    @pytest.mark.asyncio
    async def test_a_skipped_phase_is_an_illegal_edge(self, store: TriageStore):
        live = await _armed(store)

        illegal = await store.transition(_move(live, Phase.CANARY, _at(1)))

        assert illegal.refusal is TransitionRefusal.ILLEGAL_EDGE
        assert await store.current_epoch() == live

    @pytest.mark.asyncio
    async def test_a_replayed_transition_is_stale(self, store: TriageStore):
        live = await _armed(store)
        request = _move(live, Phase.SHADOW, _at(1))
        assert (await store.transition(request)).applied

        replayed = await store.transition(request)

        assert replayed.refusal is TransitionRefusal.STALE_VERSION
        assert len(await store.transitions(live.epoch_id)) == 2

    @pytest.mark.asyncio
    async def test_two_racing_transitions_apply_once(self, store: TriageStore):
        live = await _armed(store)
        report = FrozenReport(report_id='race-report', metrics={'w': 1})
        request = _move(live, Phase.SHADOW, _at(1), report=report)

        results: list[EpochChange] = list(
            await asyncio.gather(store.transition(request), store.transition(request)),
        )

        assert sorted(str(r.refusal) for r in results) == ['None', 'stale_version']
        assert len(await store.transitions(live.epoch_id)) == 2
        assert await store.report('race-report') == report

    @pytest.mark.asyncio
    async def test_a_duplicate_report_refuses_the_whole_transition(self, store: TriageStore):
        live = await _armed(store)
        first = FrozenReport(report_id='report-1', metrics={'w': 1})
        shadow = (await store.transition(_move(
            live, Phase.SHADOW, _at(1), report=first, watermarks={WatermarkSource.JOURNAL: 10},
        ))).state
        assert shadow is not None

        again = await store.transition(_move(
            shadow, Phase.CANARY, _at(2),
            report=FrozenReport(report_id='report-1', metrics={'w': 999}),
            watermarks={WatermarkSource.JOURNAL: 99, WatermarkSource.LEDGER: 5},
        ))

        assert again.refusal is TransitionRefusal.DUPLICATE_REPORT
        assert await store.current_epoch() == shadow
        assert dict(await store.watermarks(shadow.epoch_id)) == {WatermarkSource.JOURNAL: 10}
        assert len(await store.transitions(shadow.epoch_id)) == 2
        assert await store.report('report-1') == first

    @pytest.mark.asyncio
    async def test_a_refused_transition_stores_no_report(self, store: TriageStore):
        live = await _armed(store)

        refused = await store.transition(_move(
            live, Phase.SHADOW, _at(1), version=7,
            report=FrozenReport(report_id='never-frozen', metrics={'w': 1}),
        ))

        assert refused.refusal is TransitionRefusal.STALE_VERSION
        assert await store.report('never-frozen') is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize('phase', [Phase.BASELINE, Phase.SHADOW, Phase.CANARY, Phase.FULL])
    async def test_a_stop_applies_from_every_trial_phase_and_latches(self, store: TriageStore, phase: Phase):
        live = await _advanced(store, await _armed(store), phase)

        stopped = await store.stop(live.epoch_id, cause=TransitionCause.OPERATOR_STOP, at=_at(9))

        assert stopped.applied
        assert stopped.state is not None
        assert (stopped.state.phase, stopped.state.version) == (Phase.STOPPED, live.version + 1)
        assert stopped.state.phase_started_at == _at(9)
        again = await store.stop(live.epoch_id, cause=TransitionCause.POLICY_STOP, at=_at(10))
        assert again.refusal is TransitionRefusal.ILLEGAL_EDGE
        for target in (Phase.BASELINE, Phase.SHADOW, Phase.FULL):
            out = await store.transition(_move(stopped.state, target, _at(11)))
            assert out.refusal is TransitionRefusal.ILLEGAL_EDGE
        assert await store.current_epoch() == stopped.state
        history = await store.transitions(live.epoch_id)
        assert (history[-1].to_phase, history[-1].cause) == (Phase.STOPPED, TransitionCause.OPERATOR_STOP)

    @pytest.mark.asyncio
    async def test_a_stop_naming_another_epoch_is_stale(self, store: TriageStore):
        live = await _armed(store)

        stale = await store.stop('other-epoch', cause=TransitionCause.OPERATOR_STOP, at=_at(1))

        assert stale.refusal is TransitionRefusal.STALE_EPOCH
        assert await store.current_epoch() == live

    @pytest.mark.asyncio
    @pytest.mark.parametrize('cause', [TransitionCause.ARMED, TransitionCause.PROMOTED])
    async def test_a_stop_recorded_with_a_cause_that_is_no_stop_is_refused(
        self, store: TriageStore, cause: TransitionCause,
    ):
        live = await _armed(store)

        with pytest.raises(ValueError) as caught:
            await store.stop(live.epoch_id, cause=cause, at=_at(1))

        assert cause.value in str(caught.value)
        assert await store.current_epoch() == live
        assert len(await store.transitions(live.epoch_id)) == 1
        assert (await store.stop(live.epoch_id, cause=TransitionCause.POLICY_STOP, at=_at(2))).applied

    @pytest.mark.asyncio
    async def test_a_regressing_watermark_refuses_the_whole_transition(self, store: TriageStore):
        live = await _armed(store)
        shadow = (await store.transition(_move(
            live, Phase.SHADOW, _at(1), watermarks={WatermarkSource.JOURNAL: 10},
        ))).state
        assert shadow is not None

        with pytest.raises(ValueError) as caught:
            await store.transition(_move(
                shadow, Phase.CANARY, _at(2),
                report=FrozenReport(report_id='regressed', metrics={'w': 1}),
                watermarks={WatermarkSource.LEDGER: 4, WatermarkSource.JOURNAL: 9},
            ))

        assert 'journal' in str(caught.value)
        assert await store.current_epoch() == shadow
        assert len(await store.transitions(shadow.epoch_id)) == 2
        assert await store.report('regressed') is None
        assert dict(await store.watermarks(shadow.epoch_id)) == {WatermarkSource.JOURNAL: 10}

    @pytest.mark.asyncio
    async def test_watermarks_only_advance(self, store: TriageStore):
        live = await _armed(store)

        assert await store.advance_watermark(live.epoch_id, WatermarkSource.JOURNAL, 5, _at(1)) == 5
        assert await store.advance_watermark(live.epoch_id, WatermarkSource.JOURNAL, 5, _at(2)) == 5
        assert await store.advance_watermark(live.epoch_id, WatermarkSource.JOURNAL, 12, _at(3)) == 12
        with pytest.raises(ValueError) as caught:
            await store.advance_watermark(live.epoch_id, WatermarkSource.JOURNAL, 11, _at(4))

        message = str(caught.value)
        assert 'journal' in message
        assert '12' in message
        assert '11' in message
        assert dict(await store.watermarks(live.epoch_id)) == {WatermarkSource.JOURNAL: 12}

    @pytest.mark.asyncio
    async def test_a_journal_audit_counts_and_advances_together_or_not_at_all(self, store: TriageStore):
        live = await _armed(store)

        first = await store.record_journal_audit(_journal_audit(live.epoch_id, 0, 8, 'op-1', 'op-2'))
        stale = await store.record_journal_audit(_journal_audit(live.epoch_id, 0, 9, 'op-3', at=_at(2)))
        with pytest.raises(ValueError, match='no-such-epoch'):
            await store.record_journal_audit(_journal_audit('no-such-epoch', 8, 9, 'op-6', at=_at(3)))

        assert first == JournalAuditResult(applied=True, position=8, recorded={GapReason.MISSING_OFFER: 2})
        assert stale == JournalAuditResult(applied=False, position=8, recorded={})
        assert (await store.gap_counts(live.epoch_id))[GapReason.MISSING_OFFER] == 2
        assert dict(await store.watermarks(live.epoch_id)) == {WatermarkSource.JOURNAL: 8}
        for refused in ('op-3', 'op-6'):
            assert (await store.settle(_receipt(refused, _at(4)))).outcome is SettleOutcome.UNKNOWN_WRITE_OP

    def test_a_journal_audit_request_is_validated_at_construction(self):
        with pytest.raises(ValueError) as caught:
            _journal_audit('epoch', 7, 6, 'op-1')
        assert '7' in str(caught.value)
        assert '6' in str(caught.value)
        with pytest.raises(ValueError, match=GapReason.HANDOFF_FULL.value):
            JournalAudit(
                epoch_id='epoch', after=0, position=1,
                gaps={GapReason.HANDOFF_FULL: ('op-1',)}, at=_at(1),
            )
        with pytest.raises(ValueError):
            JournalAudit(
                epoch_id='epoch', after=0, position=1,
                gaps={GapReason.MISSING_OFFER: 'op-1'}, at=_at(1),
            )

    @pytest.mark.asyncio
    async def test_a_missing_offer_is_counted_once_per_write_op_id(self, store: TriageStore):
        """One write journals an attach and its fallback under one id: a second sight of it counts nothing."""
        live = await _armed(store)

        once = await store.record_journal_audit(_journal_audit(live.epoch_id, 0, 3, 'op-m', 'op-m'))
        again = await store.record_journal_audit(_journal_audit(live.epoch_id, 3, 4, 'op-m', at=_at(2)))

        assert once.recorded == {GapReason.MISSING_OFFER: 1}
        assert (again.applied, again.position, again.recorded) == (True, 4, {})
        assert (await store.gap_counts(live.epoch_id))[GapReason.MISSING_OFFER] == 1
        assert await store.settle(_receipt('op-m', _at(3))) == SettleResult(SettleOutcome.UNENROLLED, None)

    @pytest.mark.asyncio
    async def test_an_interrupted_write_is_recorded_by_its_id(self, store: TriageStore):
        live = await _armed(store)

        result = await store.record_journal_audit(JournalAudit(
            epoch_id=live.epoch_id, after=0, position=2,
            gaps={GapReason.INTERRUPTED: ('op-i',)}, at=_at(1),
        ))

        assert result == JournalAuditResult(applied=True, position=2, recorded={GapReason.INTERRUPTED: 1})
        assert (await store.gap_counts(live.epoch_id))[GapReason.INTERRUPTED] == 1
        assert await store.settle(_receipt('op-i', _at(2))) == SettleResult(SettleOutcome.UNENROLLED, None)

    @pytest.mark.asyncio
    async def test_a_journal_audit_is_page_bounded(self, store: TriageStore):
        live = await _armed(store)

        with pytest.raises(ValueError, match=str(MAX_PAGE + 1)):
            await store.record_journal_audit(
                _journal_audit(live.epoch_id, 0, 1, *(f'op-{n}' for n in range(MAX_PAGE + 1))),
            )

        assert (await store.gap_counts(live.epoch_id))[GapReason.MISSING_OFFER] == 0
        assert WatermarkSource.JOURNAL not in await store.watermarks(live.epoch_id)

    @pytest.mark.asyncio
    async def test_a_held_write_lock_is_busy_then_clears(self, tmp_path: Path):
        store = _store(tmp_path, busy_timeout_ms=50)
        await store.open()
        try:
            live = await _armed(store)
            request = _move(live, Phase.SHADOW, _at(1))
            with _lock_holder(store) as holder:
                holder.execute('BEGIN IMMEDIATE')

                with pytest.raises(TriageStoreUnavailable) as caught:
                    await store.transition(request)

                assert caught.value.reason is UnavailableReason.BUSY
                assert caught.value.operation == 'transition'
                holder.execute('ROLLBACK')
            assert (await store.transition(request)).applied
        finally:
            await store.close()

    @pytest.mark.asyncio
    async def test_a_cancelled_transition_rolls_back_and_the_store_stays_usable(self, tmp_path: Path):
        """A transition cancelled while another connection holds the write lock leaves its own connection usable.

        No transaction is left open on it, so once the lock is free the same
        request applies exactly once.
        """
        store = _store(tmp_path, busy_timeout_ms=200)
        await store.open()
        try:
            live = await _armed(store)
            report = FrozenReport(report_id='interrupted', metrics={'w': 3})
            request = _move(
                live, Phase.SHADOW, _at(1), report=report,
                watermarks={WatermarkSource.JOURNAL: 8},
            )
            with _lock_holder(store) as holder:
                holder.execute('BEGIN IMMEDIATE')
                pending = asyncio.create_task(store.transition(request))
                for _ in range(5):
                    await asyncio.sleep(0)
                pending.cancel()

                with pytest.raises(asyncio.CancelledError):
                    await pending
                holder.execute('ROLLBACK')

            assert await store.current_epoch() == live
            assert len(await store.transitions(live.epoch_id)) == 1
            assert dict(await store.watermarks(live.epoch_id)) == {}
            assert await store.report('interrupted') is None
            assert (await store.transition(request)).applied
            assert (await store.transition(request)).refusal is TransitionRefusal.STALE_VERSION
            assert await store.report('interrupted') == report
        finally:
            await store.close()


NOTE_PARENT = 'parent-note-7f3a: deploy through the blue cluster, never green'
NOTE_CHILD = 'child-note-91c4: the green cluster is retired as of the 12th'


def _pair(parent_id: str = 'mem-parent-1', tag: str = '') -> TrialPair:  # PAIR_PARENT
    parent, child = NOTE_PARENT + tag, NOTE_CHILD + tag
    return TrialPair(
        parent_id=parent_id,
        parent_sha256=hashlib.sha256(parent.encode()).hexdigest(),
        child_sha256=hashlib.sha256(child.encode()).hexdigest(),
        parent_text=parent,
        child_text=child,
    )


async def _shadow(store: TriageStore) -> EpochState:
    return await _advanced(store, await _armed(store), Phase.SHADOW)


def _offer(
    epoch: EpochState,
    write_key: str,
    at: datetime,
    *,
    op: str | None = None,
    priority: WorkPriority = WorkPriority.BACKGROUND,
    pair: TrialPair | None = None,
    epoch_id: str | None = None,
) -> TrialOffer:
    return TrialOffer(
        epoch_id=epoch.epoch_id if epoch_id is None else epoch_id,
        phase_version=epoch.version,
        write_key=write_key,
        write_op_id=f'op-{write_key}' if op is None else op,
        project_id='dark_factory',
        priority=priority,
        at=at,
        pair=pair,
    )


#: The parent :func:`_pair` names by default.
PAIR_PARENT = 'mem-parent-1'


def _receipt(
    op: str, at: datetime, *, state: ReceiptState = ReceiptState.DURABLE, ids: tuple[str, ...] = ('m-1',),
    parent: str | None = PAIR_PARENT,
) -> Receipt:
    """A journal receipt; by default the stored record links to :func:`_pair`'s parent, which keeps the pair (task 14596)."""
    return Receipt(write_op_id=op, state=state, stored_ids=ids, at=at, linked_parent_id=parent)


async def _enrolled(store: TriageStore, offer: TrialOffer) -> TrialRecord:
    result = await store.offer(offer)
    assert result.outcome is OfferOutcome.ENROLLED, result.outcome
    assert result.trial is not None
    return result.trial


def _minutes(n: float) -> datetime:
    return _at(2) + timedelta(minutes=n)


class TestTrialJoins:
    @pytest.mark.asyncio
    async def test_an_offer_enrolls_a_trial(self, store: TriageStore):
        epoch = await _shadow(store)

        result = await store.offer(_offer(epoch, 'wk-a', _minutes(0)))

        assert result.outcome is OfferOutcome.ENROLLED
        trial = result.trial
        assert trial is not None
        assert trial.key == TrialKey('wk-a', 1)
        assert (trial.state, trial.work) == (TrialState.OFFERED, WorkState.PENDING)
        assert trial.bucket == epoch.bucket('wk-a')
        assert (trial.epoch_id, trial.phase_version) == (epoch.epoch_id, epoch.version)
        assert trial.offered_at == _minutes(0)
        assert await store.pending_count() == 1

    @pytest.mark.asyncio
    async def test_one_trial_per_replay_lifetime(self, store: TriageStore):
        epoch = await _shadow(store)
        first = await _enrolled(store, _offer(epoch, 'wk-a', _minutes(0)))

        again = await store.offer(_offer(epoch, 'wk-a', _minutes(10), op='op-retry'))

        assert again == OfferResult(OfferOutcome.SAME_LIFETIME, first)
        assert await store.pending_count() == 1
        later = await _enrolled(store, _offer(epoch, 'wk-a', _minutes(120), op='op-later'))
        assert later.key == TrialKey('wk-a', 2)
        assert await store.pending_count() == 2

    @pytest.mark.asyncio
    async def test_a_failed_write_ends_its_lifetime(self, store: TriageStore):
        epoch = await _shadow(store)
        await _enrolled(store, _offer(epoch, 'wk-a', _minutes(0)))
        failed = await store.settle(_receipt('op-wk-a', _minutes(1), state=ReceiptState.FAILED, ids=()))
        assert failed.outcome is SettleOutcome.FAILED

        retry = await _enrolled(store, _offer(epoch, 'wk-a', _minutes(5), op='op-retry'))

        assert retry.key == TrialKey('wk-a', 2)

    @pytest.mark.asyncio
    async def test_a_bound_write_op_cannot_join_another_key(self, store: TriageStore):
        epoch = await _shadow(store)
        await _enrolled(store, _offer(epoch, 'wk-a', _minutes(0)))

        clash = await store.offer(_offer(epoch, 'wk-b', _minutes(1), op='op-wk-a'))

        assert clash == OfferResult(OfferOutcome.WRITE_OP_CONFLICT, None)
        assert await store.pending_count() == 1
        assert [t.key for t in await store.unsettled(10)] == [TrialKey('wk-a', 1)]

    @pytest.mark.asyncio
    async def test_no_live_epoch_enrolls_nothing(self, store: TriageStore):
        before = await store.offer(TrialOffer(
            epoch_id='no-epoch-yet', phase_version=1, write_key='wk-a', write_op_id='op-a',
            project_id='dark_factory', priority=WorkPriority.LIVE, at=_minutes(0),
        ))
        epoch = await _shadow(store)
        elsewhere = await store.offer(_offer(epoch, 'wk-b', _minutes(1), epoch_id='other-epoch'))
        stopped = await store.stop(epoch.epoch_id, cause=TransitionCause.POLICY_STOP, at=_minutes(2))
        assert stopped.applied
        after = await store.offer(_offer(epoch, 'wk-c', _minutes(3)))

        for result in (before, elsewhere, after):
            assert result == OfferResult(OfferOutcome.NO_LIVE_EPOCH, None)
        assert await store.pending_count() == 0
        assert await store.unsettled(10) == ()
        assert all(count == 0 for count in (await store.gap_counts(epoch.epoch_id)).values())

    @pytest.mark.asyncio
    async def test_a_durable_single_id_settles(self, store: TriageStore):
        epoch = await _shadow(store)
        await _enrolled(store, _offer(epoch, 'wk-bare', _minutes(0)))
        await _enrolled(store, _offer(epoch, 'wk-paired', _minutes(1), pair=_pair()))

        bare = await store.settle(_receipt('op-wk-bare', _minutes(2), ids=('m-bare',)))
        paired = await store.settle(_receipt('op-wk-paired', _minutes(3), ids=('m-child',)))

        assert bare.outcome is SettleOutcome.SETTLED
        assert bare.trial is not None
        assert (bare.trial.state, bare.trial.work, bare.trial.stored_id) == (
            TrialState.SETTLED, WorkState.DONE, 'm-bare',
        )
        assert bare.trial.settled_at == _minutes(2)
        assert paired.trial is not None
        assert (paired.trial.state, paired.trial.work, paired.trial.stored_id) == (
            TrialState.SETTLED, WorkState.PENDING, 'm-child',
        )
        assert (paired.trial.parent_id, paired.trial.parent_sha256) == ('mem-parent-1', _pair().parent_sha256)
        again = await store.settle(_receipt('op-wk-paired', _minutes(4), ids=('m-other',)))
        assert again.outcome is SettleOutcome.ALREADY_TERMINAL
        assert again.trial == paired.trial

    @pytest.mark.asyncio
    async def test_a_pending_receipt_changes_nothing(self, store: TriageStore):
        epoch = await _shadow(store)
        offered = await _enrolled(store, _offer(epoch, 'wk-a', _minutes(0)))

        pending = await store.settle(_receipt('op-wk-a', _minutes(1), state=ReceiptState.PENDING, ids=()))

        assert pending == SettleResult(SettleOutcome.STILL_PENDING, offered)
        assert await store.unsettled(10) == (offered,)

    @pytest.mark.asyncio
    async def test_a_failed_write_never_counts_as_success(self, store: TriageStore):
        epoch = await _shadow(store)
        await _enrolled(store, _offer(epoch, 'wk-a', _minutes(0), pair=_pair()))

        failed = await store.settle(_receipt('op-wk-a', _minutes(1), state=ReceiptState.FAILED, ids=()))

        assert failed.outcome is SettleOutcome.FAILED
        assert failed.trial is not None
        assert (failed.trial.state, failed.trial.work, failed.trial.stored_id) == (
            TrialState.FAILED, WorkState.DONE, None,
        )
        assert await store.pending_count() == 0

    @pytest.mark.asyncio
    @pytest.mark.parametrize('ids', [(), ('m-1', 'm-2')], ids=['zero', 'two'])
    async def test_a_durable_receipt_without_one_id_is_ambiguous(self, store: TriageStore, ids):
        epoch = await _shadow(store)
        await _enrolled(store, _offer(epoch, 'wk-a', _minutes(0), pair=_pair()))

        result = await store.settle(_receipt('op-wk-a', _minutes(1), ids=ids))

        assert result.outcome is SettleOutcome.AMBIGUOUS
        assert result.trial is not None
        assert (result.trial.state, result.trial.work, result.trial.stored_id) == (
            TrialState.AMBIGUOUS, WorkState.DONE, None,
        )
        assert await store.pending_work(10) == ()

    @pytest.mark.asyncio
    async def test_an_unknown_write_op_is_reported(self, store: TriageStore):
        await _shadow(store)

        result = await store.settle(_receipt('op-never-offered', _minutes(0)))

        assert (result.outcome, result.trial) == (SettleOutcome.UNKNOWN_WRITE_OP, None)

    @pytest.mark.asyncio
    async def test_a_full_queue_sheds_background_for_live_then_refuses(self, store: TriageStore):
        epoch = await _shadow(store)
        background = [
            await _enrolled(store, _offer(epoch, f'wk-bg-{n}', _minutes(n))) for n in range(4)
        ]

        full = await store.offer(_offer(epoch, 'wk-bg-4', _minutes(4)))

        assert full == OfferResult(OfferOutcome.QUEUE_FULL, None)
        gaps = await store.gap_counts(epoch.epoch_id)
        assert (gaps[GapReason.QUEUE_FULL], gaps[GapReason.SHED]) == (1, 0)
        live = await _enrolled(store, _offer(epoch, 'wk-live-0', _minutes(5), priority=WorkPriority.LIVE))
        assert live.priority is WorkPriority.LIVE
        assert (await store.gap_counts(epoch.epoch_id))[GapReason.SHED] == 1
        unsettled = {t.key: t for t in await store.unsettled(10)}
        assert unsettled[background[0].key].work is WorkState.SHED
        assert all(unsettled[t.key].work is WorkState.PENDING for t in background[1:])
        assert await store.pending_count() == 4
        shed_settles = await store.settle(_receipt('op-wk-bg-0', _minutes(6)))
        assert shed_settles.outcome is SettleOutcome.SETTLED
        assert shed_settles.trial is not None
        assert shed_settles.trial.work is WorkState.SHED

        for n in range(1, 4):
            await _enrolled(store, _offer(epoch, f'wk-live-{n}', _minutes(6 + n), priority=WorkPriority.LIVE))
        assert (await store.gap_counts(epoch.epoch_id))[GapReason.SHED] == 4
        refused = await store.offer(_offer(epoch, 'wk-live-9', _minutes(10), priority=WorkPriority.LIVE))
        assert refused == OfferResult(OfferOutcome.QUEUE_FULL, None)
        assert (await store.gap_counts(epoch.epoch_id))[GapReason.QUEUE_FULL] == 2

        await store.finish_work(live.key)
        await _enrolled(store, _offer(epoch, 'wk-live-10', _minutes(11), priority=WorkPriority.LIVE))
        failed = await store.settle(_receipt('op-wk-live-1', _minutes(12), state=ReceiptState.FAILED, ids=()))
        assert failed.outcome is SettleOutcome.FAILED
        await _enrolled(store, _offer(epoch, 'wk-bg-11', _minutes(13)))
        assert await store.pending_count() == 4

    @pytest.mark.asyncio
    async def test_pending_work_is_settled_paired_work_live_first(self, store: TriageStore):
        epoch = await _shadow(store)
        pairs = {name: _pair(f'mem-{name}', tag=f' [{name}]') for name in ('a', 'b', 'c', 'e')}
        await _enrolled(store, _offer(epoch, 'wk-a', _minutes(1), pair=pairs['a']))
        await _enrolled(store, _offer(epoch, 'wk-b', _minutes(2), pair=pairs['b'], priority=WorkPriority.LIVE))
        await _enrolled(store, _offer(epoch, 'wk-c', _minutes(3), pair=pairs['c']))
        await _enrolled(store, _offer(epoch, 'wk-d', _minutes(4)))
        for n, name in enumerate('abcd'):
            settled = await store.settle(
                _receipt(f'op-wk-{name}', _minutes(5 + n), ids=(f'm-{name}',), parent=f'mem-{name}'),
            )
            assert settled.outcome is SettleOutcome.SETTLED
        await _enrolled(store, _offer(epoch, 'wk-e', _minutes(10), pair=pairs['e']))

        work = await store.pending_work(10)

        assert [w.trial.key.write_key for w in work] == ['wk-b', 'wk-a', 'wk-c']
        assert [w.pair for w in work] == [pairs['b'], pairs['a'], pairs['c']]
        assert [w.trial.key.write_key for w in await store.pending_work(1)] == ['wk-b']
        await store.finish_work(work[0].trial.key)
        await store.finish_work(work[0].trial.key)
        assert [w.trial.key.write_key for w in await store.pending_work(10)] == ['wk-a', 'wk-c']

    @pytest.mark.asyncio
    @pytest.mark.parametrize('limit', [0, -1, MAX_PAGE + 1])
    async def test_every_list_read_is_bounded(self, store: TriageStore, limit: int):
        with pytest.raises(ValueError):
            await store.pending_work(limit)
        with pytest.raises(ValueError):
            await store.unsettled(limit)

    @pytest.mark.asyncio
    async def test_unsettled_lists_offered_trials_oldest_first(self, store: TriageStore):
        epoch = await _shadow(store)
        await _enrolled(store, _offer(epoch, 'wk-c', _minutes(3)))
        await _enrolled(store, _offer(epoch, 'wk-a', _minutes(1)))
        await _enrolled(store, _offer(epoch, 'wk-b', _minutes(2)))
        await store.settle(_receipt('op-wk-a', _minutes(4)))

        assert [t.key.write_key for t in await store.unsettled(10)] == ['wk-b', 'wk-c']
        assert [t.key.write_key for t in await store.unsettled(1)] == ['wk-b']

    @pytest.mark.asyncio
    async def test_trial_recovery(self, store: TriageStore, tmp_path: Path):
        epoch = await _shadow(store)
        for n in range(4):
            pair = _pair(f'mem-{n}', tag=f' [{n}]') if n == 1 else None
            await _enrolled(store, _offer(epoch, f'wk-{n}', _minutes(n), pair=pair))
        assert (await store.offer(_offer(epoch, 'wk-full', _minutes(5)))).outcome is OfferOutcome.QUEUE_FULL
        await _enrolled(store, _offer(epoch, 'wk-live', _minutes(6), priority=WorkPriority.LIVE))
        settled = await store.settle(_receipt('op-wk-1', _minutes(7), ids=('m-1',), parent='mem-1'))
        assert settled.outcome is SettleOutcome.SETTLED

        second = _store(tmp_path)
        await second.open()
        try:
            assert await second.pending_count() == await store.pending_count() == 4
            assert dict(await second.gap_counts(epoch.epoch_id)) == dict(await store.gap_counts(epoch.epoch_id))
            assert (await second.gap_counts(epoch.epoch_id))[GapReason.SHED] == 1
            assert await second.unsettled(10) == await store.unsettled(10)
            assert await second.pending_work(10) == await store.pending_work(10)
            assert [w.trial.key for w in await second.pending_work(10)] == [TrialKey('wk-1', 1)]

            replayed = await second.offer(_offer(epoch, 'wk-1', _minutes(20), op='op-wk-1-retry'))
            assert replayed.outcome is OfferOutcome.SAME_LIFETIME
            assert (await second.settle(_receipt('op-wk-1', _minutes(21)))).outcome is (
                SettleOutcome.ALREADY_TERMINAL
            )
            first_settle = await second.settle(_receipt('op-wk-2', _minutes(22), ids=('m-2',)))
            assert first_settle.outcome is SettleOutcome.SETTLED
            assert (await store.settle(_receipt('op-wk-2', _minutes(23), ids=('m-2',)))).outcome is (
                SettleOutcome.ALREADY_TERMINAL
            )
        finally:
            await second.close()


SECRET_PARENT = 'parent-note-7f3a-SECRET: rotate the staging token every Tuesday'
SECRET_CHILD = 'child-note-91c4-SECRET: staging token rotation moved to Thursdays'
#: Repeated in the overflow tail: short enough that any surviving fragment of the tail still holds it.
OVERFLOW_MARK = 'overflow-tail-5e2b'
#: Pads a parent past one 4096-byte page, so its tail lives on an overflow page.
OVERFLOW_TAIL = f'{OVERFLOW_MARK} ' * 300
SECRETS = (SECRET_PARENT, SECRET_CHILD, OVERFLOW_MARK)


def _secret_pair(parent_id: str, *, overflow: bool = False) -> TrialPair:
    parent = SECRET_PARENT + (' ' + OVERFLOW_TAIL if overflow else '')
    return TrialPair(
        parent_id=parent_id,
        parent_sha256=hashlib.sha256(parent.encode()).hexdigest(),
        child_sha256=hashlib.sha256(SECRET_CHILD.encode()).hexdigest(),
        parent_text=parent,
        child_text=SECRET_CHILD,
    )


def _disk(store: TriageStore) -> dict[str, bytes]:
    """The raw bytes of the db file and every sibling SQLite keeps beside it."""
    files = [store.db_path] + [
        store.db_path.with_name(store.db_path.name + suffix) for suffix in ('-wal', '-shm', '-journal')
    ]
    return {path.name: path.read_bytes() for path in files if path.exists()}


def _leaks(store: TriageStore, needles: tuple[str, ...] = SECRETS) -> list[str]:
    return [
        f'{needle[:24]}… in {name}'
        for name, content in _disk(store).items()
        for needle in needles
        if needle.encode() in content
    ]


async def _settled(store: TriageStore, offer: TrialOffer, stored_id: str, at: datetime) -> TrialRecord:
    await _enrolled(store, offer)
    parent = None if offer.pair is None else offer.pair.parent_id
    result = await store.settle(_receipt(offer.write_op_id, at, ids=(stored_id,), parent=parent))
    assert result.outcome is SettleOutcome.SETTLED
    assert result.trial is not None
    return result.trial


@pytest_asyncio.fixture
async def roomy_store(tmp_path: Path) -> AsyncIterator[TriageStore]:
    opened = _store(tmp_path, limits=TriageLimits(pending_capacity=50))
    await opened.open()
    try:
        yield opened
    finally:
        await opened.close()


@asynccontextmanager
async def _restarted(store: TriageStore) -> AsyncIterator[TriageStore]:
    """A second store over *store*'s file, opened while *store* stays open, so no close has flushed anything."""
    second = _store(store.db_path.parent, limits=TriageLimits(pending_capacity=50))
    await second.open()
    try:
        yield second
    finally:
        await second.close()


async def _filler(store: TriageStore, epoch: EpochState, n: int, at: datetime) -> str:
    """Settle a paired trial holding no secret, its evaluation left pending; returns its write_key."""
    write_key = f'wk-fill-{n}'
    pair = _pair(f'mem-fill-{n}', tag=f' [{n}]')
    await _settled(store, _offer(epoch, write_key, at, pair=pair), f'm-fill-{n}', at + timedelta(seconds=30))
    return write_key


async def _pending_keys(store: TriageStore) -> list[str]:
    return [w.trial.key.write_key for w in await store.pending_work(10)]


def _all_secrets_on_disk(store: TriageStore, needles: tuple[str, ...] = SECRETS) -> bool:
    return all(_leaks(store, (needle,)) for needle in needles)


class TestRetentionAndErasure:
    @pytest.mark.asyncio
    async def test_pair_text_expires_and_the_trial_keeps_its_ids(self, store: TriageStore):
        epoch = await _shadow(store)
        old_pair, young_pair = _pair('mem-old', tag=' [old]'), _pair('mem-young', tag=' [young]')
        old = await _settled(store, _offer(epoch, 'wk-old', _at(2), pair=old_pair), 'm-old', _at(3))
        await _settled(store, _offer(epoch, 'wk-young', _at(2) + timedelta(days=2), pair=young_pair),
                       'm-young', _at(3) + timedelta(days=2))

        report = await store.purge_expired(_at(2) + timedelta(days=36), limit=100)

        assert report == PurgeReport(
            pair_texts_deleted=1, receipts_expired=0, more_remaining=False, wal_truncated=True,
        )
        assert [w.pair for w in await store.pending_work(10)] == [young_pair]
        kept = await store.settle(_receipt('op-wk-old', _at(4), ids=('m-old',)))
        assert kept.outcome is SettleOutcome.ALREADY_TERMINAL
        assert kept.trial is not None
        assert (kept.trial.parent_id, kept.trial.parent_sha256, kept.trial.child_sha256) == (
            'mem-old', old_pair.parent_sha256, old_pair.child_sha256,
        )
        assert (kept.trial.stored_id, kept.trial.state, kept.trial.work) == (
            old.stored_id, TrialState.SETTLED, WorkState.DONE,
        )
        assert (await store.gap_counts(epoch.epoch_id))[GapReason.EVIDENCE_EXPIRED] == 1

    @pytest.mark.asyncio
    async def test_an_unreceipted_trial_expires_after_the_hold(self, store: TriageStore):
        epoch = await _shadow(store)
        await _enrolled(store, _offer(epoch, 'wk-stale', _at(2)))
        fresh = await _enrolled(store, _offer(epoch, 'wk-fresh', _at(2) + timedelta(hours=71)))

        report = await store.purge_expired(_at(2) + timedelta(hours=73), limit=100)

        assert (report.pair_texts_deleted, report.receipts_expired, report.more_remaining) == (0, 1, False)
        assert await store.unsettled(10) == (fresh,)
        late = await store.settle(_receipt('op-wk-stale', _at(80)))
        assert late.outcome is SettleOutcome.ALREADY_TERMINAL
        assert late.trial is not None
        assert (late.trial.state, late.trial.work) == (TrialState.EXPIRED, WorkState.DONE)
        assert (await store.gap_counts(epoch.epoch_id))[GapReason.RECEIPT_EXPIRED] == 1
        assert await store.pending_count() == 1

    @pytest.mark.asyncio
    async def test_a_purge_is_bounded_and_says_when_more_remain(self, store: TriageStore):
        epoch = await _shadow(store)
        for n in range(3):
            await _settled(store, _offer(epoch, f'wk-{n}', _at(2) + timedelta(minutes=n),
                                         pair=_pair(f'mem-{n}', tag=f' [{n}]')), f'm-{n}', _at(3))
        now = _at(2) + timedelta(days=40)

        first = await store.purge_expired(now, limit=2)
        second = await store.purge_expired(now, limit=2)

        assert (first.pair_texts_deleted, first.more_remaining) == (2, True)
        assert (second.pair_texts_deleted, second.more_remaining) == (1, False)
        assert await store.pending_work(10) == ()

    @pytest.mark.asyncio
    async def test_erasure_by_parent_or_child_id_drops_the_pending_evaluation(self, store: TriageStore):
        epoch = await _shadow(store)
        for name in ('s1', 's2'):
            await _settled(store, _offer(epoch, f'wk-{name}', _minutes(0),
                                         pair=_pair('mem-shared', tag=f' [{name}]')), f'm-{name}', _minutes(1))
        await _settled(store, _offer(epoch, 'wk-c', _minutes(2), pair=_pair('mem-other', tag=' [c]')),
                       'm-child-c', _minutes(3))

        by_parent = await store.erase_memory('mem-shared', at=_minutes(4))

        assert by_parent == PurgeReport(
            pair_texts_deleted=2, receipts_expired=0, more_remaining=False, wal_truncated=True,
        )
        assert [w.trial.key.write_key for w in await store.pending_work(10)] == ['wk-c']
        assert (await store.gap_counts(epoch.epoch_id))[GapReason.SOURCE_ERASED] == 2
        by_child = await store.erase_memory('m-child-c', at=_minutes(5))
        assert by_child.pair_texts_deleted == 1
        assert await store.pending_work(10) == ()
        assert await store.pending_count() == 0
        assert (await store.gap_counts(epoch.epoch_id))[GapReason.SOURCE_ERASED] == 3
        unknown = await store.erase_memory('mem-never-seen', at=_minutes(6))
        assert (unknown.pair_texts_deleted, unknown.wal_truncated) == (0, True)

    @pytest.mark.asyncio
    async def test_durable_authority_survives_purge_and_erasure(self, store: TriageStore):
        epoch = await _armed(store)
        report = FrozenReport(report_id='kept-report', metrics={'w': 10})
        shadow = (await store.transition(_move(
            epoch, Phase.SHADOW, _at(1), report=report, watermarks={WatermarkSource.LEDGER: 3},
        ))).state
        assert shadow is not None
        await _settled(store, _offer(shadow, 'wk-a', _at(2), pair=_pair('mem-a')), 'm-a', _at(3))

        await store.purge_expired(_at(2) + timedelta(days=400), limit=100)
        await store.erase_memory('mem-a', at=_at(4))
        stopped = await store.stop(shadow.epoch_id, cause=TransitionCause.OPERATOR_STOP, at=_at(5))
        assert stopped.applied

        rearm = await store.arm_epoch(_arm('rel-1', prior=shadow.epoch_id, at=_at(6)))
        assert rearm.refusal is TransitionRefusal.RELEASE_CONSUMED
        assert await store.report('kept-report') == report
        assert [h.to_phase for h in await store.transitions(shadow.epoch_id)] == [
            Phase.BASELINE, Phase.SHADOW, Phase.STOPPED,
        ]
        assert dict(await store.watermarks(shadow.epoch_id)) == {WatermarkSource.LEDGER: 3}

    @pytest.mark.asyncio
    async def test_no_note_bytes_survive_on_disk_while_open(self, roomy_store: TriageStore):
        store = roomy_store
        epoch = await _shadow(store)
        for n in range(3):
            await _settled(store, _offer(epoch, f'wk-fill-{n}', _at(2) + timedelta(days=30, minutes=n),
                                         pair=_pair(f'mem-fill-{n}', tag=f' [{n}]')), f'm-fill-{n}', _at(800))
        await _settled(store, _offer(epoch, 'wk-erase', _at(2) + timedelta(days=30, minutes=5),
                                     pair=_secret_pair('mem-secret-erase', overflow=True)), 'm-erase', _at(800))
        for n in range(3, 6):
            await _settled(store, _offer(epoch, f'wk-fill-{n}', _at(2) + timedelta(days=30, minutes=10 + n),
                                         pair=_pair(f'mem-fill-{n}', tag=f' [{n}]')), f'm-fill-{n}', _at(800))
        assert _leaks(store, (SECRET_PARENT, OVERFLOW_MARK)), 'positive control: the text is on disk'
        for suffix in ('-wal', '-shm'):
            assert _mode(store.db_path.with_name(store.db_path.name + suffix)) == 0o600

        erased = await store.erase_memory('mem-secret-erase', at=_at(801))

        assert erased.wal_truncated
        assert erased.pair_texts_deleted == 1
        assert _leaks(store) == []
        assert len(await store.pending_work(10)) == 6

        await _settled(store, _offer(epoch, 'wk-expire', _at(2), pair=_secret_pair('mem-secret-old')),
                       'm-old', _at(3))
        assert _leaks(store, (SECRET_PARENT,)), 'positive control: the text is on disk again'
        purged = await store.purge_expired(_at(2) + timedelta(days=36), limit=100)
        assert (purged.pair_texts_deleted, purged.wal_truncated) == (1, True)
        assert _leaks(store) == []
        assert len(await store.pending_work(10)) == 6
        for path_name in _disk(store):
            assert _mode(store.db_path.with_name(path_name)) == 0o600

    @pytest.mark.asyncio
    async def test_no_note_text_reaches_a_log_record_or_an_error(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ):
        caplog.set_level(logging.DEBUG)
        store = _store(tmp_path, busy_timeout_ms=50, limits=TriageLimits(pending_capacity=1))
        seen: list[object] = []
        await store.open()
        try:
            epoch = await _shadow(store)
            seen.append(await store.offer(_offer(epoch, 'wk-1', _minutes(0), pair=_secret_pair('mem-p1'))))
            seen.append(await store.settle(_receipt('op-wk-1', _minutes(1), ids=('m-c1',), parent='mem-p1')))
            work = await store.pending_work(10)
            assert len(work) == 1
            seen.extend(work)
            await store.finish_work(work[0].trial.key)
            seen.append(await store.offer(_offer(epoch, 'wk-2', _minutes(2), pair=_secret_pair('mem-p2'))))
            full = await store.offer(_offer(epoch, 'wk-3', _minutes(3), pair=_secret_pair('mem-p3')))
            assert full.outcome is OfferOutcome.QUEUE_FULL
            clash = await store.offer(_offer(epoch, 'wk-4', _minutes(4), op='op-wk-2',
                                             pair=_secret_pair('mem-p4', overflow=True)))
            assert clash.outcome is OfferOutcome.WRITE_OP_CONFLICT
            seen.extend((full, clash))
            await store.finish_work(TrialKey('wk-2', 1))
            with _lock_holder(store) as holder:
                holder.execute('BEGIN IMMEDIATE')
                with pytest.raises(TriageStoreUnavailable) as busy:
                    await store.offer(_offer(epoch, 'wk-5', _minutes(5),
                                             pair=_secret_pair('mem-p5', overflow=True)))
                holder.execute('ROLLBACK')
            assert busy.value.reason is UnavailableReason.BUSY
            seen.append(busy.value)
            seen.append(await store.purge_expired(_minutes(0) + timedelta(days=40), limit=100))
            seen.append(await store.erase_memory('mem-p1', at=_minutes(0) + timedelta(days=40)))
        finally:
            await store.close()

        assert any(record.name == 'aiosqlite' for record in caplog.records), (
            'positive control: the driver logs every statement at DEBUG'
        )
        for needle in SECRETS:
            assert needle not in caplog.text
            for item in seen:
                assert needle not in repr(item)
                assert needle not in str(item)

    @pytest.mark.asyncio
    @pytest.mark.defect('review:14595:36939c2474c4')
    @pytest.mark.parametrize('erased_id', ['m-amb-1', 'm-amb-2'])
    async def test_an_ambiguous_write_leaves_no_note_text_to_erase(self, roomy_store: TriageStore, erased_id: str):
        store = roomy_store
        epoch = await _shadow(store)
        fillers = [await _filler(store, epoch, n, _minutes(n)) for n in range(2)]
        await _enrolled(store, _offer(epoch, 'wk-amb', _minutes(2),
                                      pair=_secret_pair('mem-amb-parent', overflow=True)))
        fillers += [await _filler(store, epoch, n, _minutes(n + 1)) for n in range(2, 4)]
        assert _all_secrets_on_disk(store), 'positive control: the text is on disk'

        ambiguous = await store.settle(_receipt('op-wk-amb', _minutes(6), ids=('m-amb-1', 'm-amb-2')))
        assert ambiguous.outcome is SettleOutcome.AMBIGUOUS
        erased = await store.erase_memory(erased_id, at=_minutes(7))

        assert erased.wal_truncated
        assert _leaks(store) == []
        assert await _pending_keys(store) == fillers
        async with _restarted(store) as second:
            assert await _pending_keys(second) == fillers

    @pytest.mark.asyncio
    @pytest.mark.defect('review:14595:36939c2474c4')
    async def test_an_erasure_before_the_receipt_is_honoured_when_it_settles(self, roomy_store: TriageStore):
        store = roomy_store
        epoch = await _shadow(store)
        fillers = [await _filler(store, epoch, n, _minutes(n)) for n in range(2)]
        await _enrolled(store, _offer(epoch, 'wk-early', _minutes(2), pair=_secret_pair('mem-early-parent')))
        fillers.append(await _filler(store, epoch, 2, _minutes(3)))

        erased = await store.erase_memory('m-early', at=_minutes(4))

        assert erased.pair_texts_deleted == 0
        assert _all_secrets_on_disk(store, (SECRET_PARENT, SECRET_CHILD)), 'positive control: the text is on disk'
        async with _restarted(store) as second:
            before = await second.pending_count()
            settled = await second.settle(_receipt('op-wk-early', _minutes(5), ids=('m-early',)))
            assert _leaks(store) == []
            assert settled.outcome is SettleOutcome.SETTLED
            assert settled.trial is not None
            assert (settled.trial.stored_id, settled.trial.work) == ('m-early', WorkState.DONE)
            assert await _pending_keys(second) == fillers
            assert (await second.gap_counts(epoch.epoch_id))[GapReason.SOURCE_ERASED] == 1
            assert await second.pending_count() == before - 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('ending', 'purge_after', 'receipts_expired', 'pair_texts_deleted'),
        [
            (ReceiptState.FAILED, timedelta(hours=1), 0, 0),
            (ReceiptState.DURABLE, timedelta(hours=1), 0, 0),
            (None, timedelta(hours=73), 1, 1),
        ],
        ids=['failed', 'durable-zero-ids', 'receipt-hold-expired'],
    )
    async def test_a_trial_that_can_never_be_evaluated_keeps_no_pair(
        self,
        roomy_store: TriageStore,
        ending: ReceiptState | None,
        purge_after: timedelta,
        receipts_expired: int,
        pair_texts_deleted: int,
    ):
        store = roomy_store
        epoch = await _shadow(store)
        fillers = [await _filler(store, epoch, n, _minutes(n)) for n in range(2)]
        target = await _enrolled(store, _offer(epoch, 'wk-never', _minutes(2),
                                               pair=_secret_pair('mem-never-parent', overflow=True)))
        fillers.append(await _filler(store, epoch, 2, _minutes(3)))
        assert _all_secrets_on_disk(store), 'positive control: the text is on disk'
        if ending is not None:
            ended = await store.settle(_receipt('op-wk-never', _minutes(4), state=ending, ids=()))
            assert ended.trial is not None
            assert ended.trial.work is WorkState.DONE

        purged = await store.purge_expired(target.offered_at + purge_after, limit=100)

        assert (purged.receipts_expired, purged.pair_texts_deleted) == (receipts_expired, pair_texts_deleted)
        assert purged.wal_truncated
        assert _leaks(store) == []
        assert await _pending_keys(store) == fillers

    @pytest.mark.asyncio
    @pytest.mark.parametrize('settled_before_shed', [False, True], ids=['shed-then-settled', 'settled-then-shed'])
    async def test_a_shed_trial_keeps_no_pair(self, store: TriageStore, settled_before_shed: bool):
        """A shed trial is never evaluated, so its text goes at once rather than at the 35-day purge."""
        epoch = await _shadow(store)
        await _enrolled(store, _offer(epoch, 'wk-shed', _minutes(0),
                                      pair=_secret_pair('mem-shed-parent', overflow=True)))
        if settled_before_shed:
            early = await store.settle(
                _receipt('op-wk-shed', _minutes(1), ids=('m-shed',), parent='mem-shed-parent'),
            )
            assert early.trial is not None
            assert early.trial.work is WorkState.PENDING
        fillers = [await _filler(store, epoch, n, _minutes(2 + n)) for n in range(3)]
        assert _all_secrets_on_disk(store), 'positive control: the text is on disk'

        await _enrolled(store, _offer(epoch, 'wk-live', _minutes(6), priority=WorkPriority.LIVE))
        ended = await store.settle(_receipt('op-wk-shed', _minutes(7), ids=('m-shed',)))
        checkpointed = await store.purge_expired(_minutes(8), limit=100)

        assert (await store.gap_counts(epoch.epoch_id))[GapReason.SHED] == 1
        assert ended.trial is not None
        assert (ended.trial.state, ended.trial.work) == (TrialState.SETTLED, WorkState.SHED)
        assert (checkpointed.pair_texts_deleted, checkpointed.wal_truncated) == (0, True)
        assert _leaks(store) == []
        assert await _pending_keys(store) == fillers

    @pytest.mark.asyncio
    async def test_a_settle_whose_checkpoint_is_refused_has_committed_and_a_retry_is_terminal(
        self, tmp_path: Path,
    ):
        first = _store(tmp_path)
        await first.open()
        epoch = await _shadow(first)
        await _enrolled(first, _offer(epoch, 'wk-late', _minutes(0), pair=_secret_pair('mem-late-parent')))
        await first.erase_memory('m-late', at=_minutes(1))
        receipt = _receipt('op-wk-late', _minutes(2), ids=('m-late',))

        refused, closed = await asyncio.gather(first.settle(receipt), first.close(), return_exceptions=True)

        assert closed is None
        assert isinstance(refused, TriageStoreUnavailable), repr(refused)
        assert (refused.reason, refused.operation) == (UnavailableReason.CLOSED, 'settle')
        async with _restarted(first) as second:
            retried = await second.settle(receipt)
            assert retried.outcome is SettleOutcome.ALREADY_TERMINAL
            assert retried.trial is not None
            assert (retried.trial.state, retried.trial.work, retried.trial.stored_id) == (
                TrialState.SETTLED, WorkState.DONE, 'm-late',
            )
            assert (await second.gap_counts(epoch.epoch_id))[GapReason.SOURCE_ERASED] == 1
            assert _leaks(second) == []

    @pytest.mark.asyncio
    async def test_an_erased_parent_is_never_stored_by_a_later_offer(self, store: TriageStore):
        epoch = await _shadow(store)
        await store.erase_memory('mem-gone', at=_minutes(0))
        pair = _secret_pair('mem-gone')

        trial = await _enrolled(store, _offer(epoch, 'wk-gone', _minutes(1), pair=pair))

        assert (trial.parent_id, trial.parent_sha256, trial.child_sha256) == (
            'mem-gone', pair.parent_sha256, pair.child_sha256,
        )
        assert (await store.gap_counts(epoch.epoch_id))[GapReason.SOURCE_ERASED] == 1
        assert _leaks(store) == []
        settled = await store.settle(_receipt('op-wk-gone', _minutes(2), ids=('m-gone-child',)))
        assert settled.outcome is SettleOutcome.SETTLED
        assert settled.trial is not None
        assert settled.trial.work is WorkState.DONE
        assert await store.pending_work(10) == ()
        await _enrolled(store, _offer(epoch, 'wk-kept', _minutes(3), pair=_secret_pair('mem-kept')))
        assert _all_secrets_on_disk(store, (SECRET_PARENT, SECRET_CHILD)), (
            'positive control: a parent that was not erased does keep its text'
        )

    @pytest.mark.asyncio
    async def test_an_erasure_is_remembered_until_no_trial_could_still_bind_it(self, store: TriageStore):
        epoch = await _shadow(store)
        start = _minutes(0)
        await _enrolled(store, _offer(epoch, 'wk-a', start, pair=_pair('mem-a', tag=' [a]')))
        await _enrolled(store, _offer(epoch, 'wk-b', start + timedelta(minutes=1), pair=_pair('mem-b', tag=' [b]')))
        await store.erase_memory('m-b', at=start + timedelta(minutes=2))

        first = await store.purge_expired(start + timedelta(hours=100), limit=1)

        assert (first.receipts_expired, first.more_remaining) == (1, True)
        assert [t.key.write_key for t in await store.unsettled(10)] == ['wk-b']
        late = await store.settle(_receipt('op-wk-b', start + timedelta(hours=100), ids=('m-b',)))
        assert late.trial is not None
        assert late.trial.work is WorkState.DONE
        assert await store.pending_work(10) == ()
        assert (await store.gap_counts(epoch.epoch_id))[GapReason.SOURCE_ERASED] == 1

        await store.purge_expired(start + timedelta(hours=100), limit=100)
        reused = await _settled(store, _offer(epoch, 'wk-c', start + timedelta(hours=101),
                                              pair=_pair('mem-c', tag=' [c]')), 'm-b', start + timedelta(hours=102))
        assert reused.work is WorkState.PENDING
        assert await _pending_keys(store) == ['wk-c']


# ---------------------------------------------------------------------------
# The shadow's typed evidence (task 14596, write-triage shadow PRD leaf gamma)
# ---------------------------------------------------------------------------


def _measures(**overrides: object) -> TrialMeasures:
    fields: dict[str, Any] = {
        'category': 'procedural_knowledge',
        'caller_controls': frozenset(),
        'outcome': ObservedOutcome.AMENDED,
        'canonical_id': 'mem-parent-1',
        'source_id': 'mem-source-1',
        'hoisted': True,
        'similarity': 0.81,
        't_high': 0.92,
        't_low': 0.70,
        'fail_open_stage': None,
        'attach_refusals': frozenset(),
        'judge': JudgeMeasurement(
            judge_called=True, budget_seconds=8.0, elapsed_seconds=0.9,
            attempts=(
                JudgeAttempt(0.3, None, None, None, 'InternalServerError'),
                JudgeAttempt(0.5, 700, 30, 12, None),
            ),
        ),
        'target_state': TargetState.READ,
        'child_sha256': hashlib.sha256(NOTE_CHILD.encode()).hexdigest(),
        'settings_digest': 'a' * 64,
        'judge_model': 'gpt-judge-test',
        'agent_id': 'agent-1',
    }
    fields.update(overrides)
    return TrialMeasures(**fields)


def _verdict(**overrides: object) -> ShadowVerdict:
    fields: dict[str, Any] = {
        'action': ObservedAction.KEEP,
        'keep_reason': ObservedKeepReason.CHECK_KEPT,
        'keep_check': ObservedCheck.SHARED_CLAIM,
        'critical_path_seconds': 1.25,
        'spend_usd': 0.0004,
        'spend_is_bound': False,
        'policy_digest': 'b' * 64,
        'calls': (
            VerdictCall(
                check=ObservedCheck.SHARED_CLAIM, fault=None, passed=False,
                latency_seconds=1.2, input_tokens=300, output_tokens=40,
            ),
        ),
    }
    fields.update(overrides)
    return ShadowVerdict(**fields)


def _measured_offer(
    epoch: EpochState, write_key: str, at: datetime, *, pair: TrialPair | None = None,
    measures: TrialMeasures | None = None,
) -> TrialOffer:
    return dataclasses.replace(
        _offer(epoch, write_key, at, pair=pair),
        measures=_measures() if measures is None else measures,
    )


class TestObservationEvidence:
    @pytest.mark.asyncio
    async def test_an_offer_persists_its_measures_in_the_same_unit(self, store: TriageStore):
        epoch = await _shadow(store)
        measures = _measures()
        trial = await _enrolled(store, _measured_offer(epoch, 'wk-m', _minutes(0), measures=measures))

        evidence = await store.trial_evidence('op-wk-m')

        assert evidence == TrialEvidence(record=trial, measures=measures, verdict=None)
        assert await store.trial_evidence('op-unknown') is None

    def test_a_measure_outside_its_enum_is_refused_naming_it(self):
        with pytest.raises(ValueError, match='bogus-outcome'):
            _measures(outcome='bogus-outcome')
        with pytest.raises(ValueError, match='bogus-control'):
            _measures(caller_controls=frozenset({'bogus-control'}))
        with pytest.raises(ValueError, match='bogus-state'):
            _measures(target_state='bogus-state')

    def test_the_records_round_trip_through_their_json_codec(self):
        measures = _measures(caller_controls=frozenset({ObservedCallerControl.COMPLETION_RECORD}))
        verdict = _verdict()
        assert TrialMeasures.from_json(measures.to_json()) == measures
        assert ShadowVerdict.from_json(verdict.to_json()) == verdict
        unbounded = _measures(judge=JudgeMeasurement(True, math.inf, 0.1, ()))
        assert TrialMeasures.from_json(unbounded.to_json()) == unbounded

    @pytest.mark.asyncio
    async def test_a_finish_persists_its_verdict_once(self, store: TriageStore):
        epoch = await _shadow(store)
        pair = _pair()
        trial = await _enrolled(store, _measured_offer(epoch, 'wk-v', _minutes(0), pair=pair))
        await store.settle(_linked('op-wk-v', _minutes(1), pair.parent_id))
        first = _verdict()

        await store.finish_work(trial.key, verdict=first)
        await store.finish_work(trial.key, verdict=_verdict(action=ObservedAction.STANDALONE,
                                                            keep_reason=None, keep_check=None))

        evidence = await store.trial_evidence('op-wk-v')
        assert evidence is not None
        assert evidence.verdict == first
        assert evidence.record.work is WorkState.DONE

    @pytest.mark.asyncio
    async def test_a_receipt_linking_the_pairs_parent_keeps_the_pair(self, store: TriageStore):
        epoch = await _shadow(store)
        pair = _pair()
        await _enrolled(store, _measured_offer(epoch, 'wk-l', _minutes(0), pair=pair))

        result = await store.settle(_linked('op-wk-l', _minutes(1), pair.parent_id))

        assert result.outcome is SettleOutcome.SETTLED
        assert result.trial is not None
        assert result.trial.linked_parent_id == pair.parent_id
        assert [w.trial.key.write_key for w in await store.pending_work(10)] == ['wk-l']

    @pytest.mark.asyncio
    @pytest.mark.parametrize('linked', [None, 'mem-another-parent'], ids=['no-link', 'other-parent'])
    async def test_a_receipt_not_linking_the_pairs_parent_ends_the_work(
        self, store: TriageStore, linked: str | None,
    ):
        epoch = await _shadow(store)
        await _enrolled(store, _measured_offer(epoch, 'wk-n', _minutes(0), pair=_pair()))

        result = await store.settle(_linked('op-wk-n', _minutes(1), linked))

        assert result.outcome is SettleOutcome.SETTLED
        assert result.trial is not None
        assert result.trial.linked_parent_id == linked
        assert result.trial.work is WorkState.DONE
        assert await store.pending_work(10) == ()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('reason', [
        GapReason.MISSING_OFFER,
        GapReason.QUEUE_FULL,
        GapReason.HANDOFF_FULL,
        GapReason.OBSERVER_CLOSED,
        GapReason.LIFETIME_TAKEN,
        GapReason.INTERRUPTED,
        GapReason.UNDECODABLE_JOURNAL_ROW,
        GapReason.OUT_OF_SCOPE,
    ])
    async def test_record_gaps_refuses_a_gap_counted_per_write(self, store: TriageStore, reason: GapReason):
        """A gap counted once per write_op_id never enters as a bare count, so one write cannot count twice."""
        epoch = await _shadow(store)

        with pytest.raises(ValueError, match=reason.value):
            await store.record_gaps(epoch.epoch_id, reason, 1)
        await store.record_gaps(epoch.epoch_id, GapReason.SHED, 2)

        counts = await store.gap_counts(epoch.epoch_id)
        assert counts[GapReason.SHED] == 2
        assert sum(counts.values()) == 2

    @pytest.mark.asyncio
    @pytest.mark.parametrize('count', [True, -1], ids=['bool', 'negative'])
    async def test_record_gaps_refuses_a_count_that_is_not_a_non_negative_int(
        self, store: TriageStore, count: int,
    ):
        epoch = await _shadow(store)

        with pytest.raises(ValueError, match='non-negative int'):
            await store.record_gaps(epoch.epoch_id, GapReason.SHED, count)
        await store.record_gaps(epoch.epoch_id, GapReason.SHED, 0)
        await store.record_gaps(epoch.epoch_id, GapReason.RECEIPT_EXPIRED, 3)

        counts = await store.gap_counts(epoch.epoch_id)
        assert counts[GapReason.SHED] == 0
        assert counts[GapReason.RECEIPT_EXPIRED] == 3
        assert sum(counts.values()) == 3

    @pytest.mark.asyncio
    async def test_redirects_count_only_settled_linked_trials_of_the_epoch(
        self, roomy_store: TriageStore,
    ):
        store = roomy_store
        epoch = await _shadow(store)
        pair = _pair()
        await _enrolled(store, _measured_offer(epoch, 'wk-r1', _minutes(0), pair=pair))
        await store.settle(_linked('op-wk-r1', _minutes(1), pair.parent_id, ids=('m-linked',)))
        await _enrolled(store, _measured_offer(epoch, 'wk-r2', _minutes(0)))
        await store.settle(_linked('op-wk-r2', _minutes(1), None, ids=('m-standalone',)))

        added = await store.count_redirects(
            epoch.epoch_id, ('m-linked', 'm-standalone', 'm-unknown'),
        )
        await store.count_redirects(epoch.epoch_id, ('m-linked',))

        assert added == 1
        assert (await store.tallies(epoch.epoch_id))[Tally.REDIRECT] == 2
        assert (await store.tallies('another-epoch'))[Tally.REDIRECT] == 0

    @pytest.mark.asyncio
    async def test_measures_and_verdicts_survive_a_restart(self, store: TriageStore):
        epoch = await _shadow(store)
        pair = _pair()
        trial = await _enrolled(store, _measured_offer(epoch, 'wk-s', _minutes(0), pair=pair))
        await store.settle(_linked('op-wk-s', _minutes(1), pair.parent_id))
        await store.finish_work(trial.key, verdict=_verdict())
        before = await store.trial_evidence('op-wk-s')

        async with _restarted(store) as second:
            assert await second.trial_evidence('op-wk-s') == before

    @pytest.mark.asyncio
    async def test_no_note_text_reaches_the_measures_or_verdicts(self, store: TriageStore):
        epoch = await _shadow(store)
        pair = _secret_pair('mem-secret-parent')
        trial = await _enrolled(store, _measured_offer(epoch, 'wk-t', _minutes(0), pair=pair))
        await store.settle(_linked('op-wk-t', _minutes(1), pair.parent_id))
        await store.finish_work(trial.key, verdict=_verdict())

        with closing(sqlite3.connect(store.db_path)) as raw:
            rows = [
                *raw.execute('SELECT * FROM trial_measures'),
                *raw.execute('SELECT * FROM trial_verdicts'),
            ]
        assert len(rows) == 2
        dumped = repr(rows)
        assert not [needle for needle in SECRETS if needle in dumped]


def _linked(
    op: str, at: datetime, parent: str | None, *, ids: tuple[str, ...] = ('m-1',),
) -> Receipt:
    return Receipt(
        write_op_id=op, state=ReceiptState.DURABLE, stored_ids=ids, at=at, linked_parent_id=parent,
    )


class TestUnenrolledOffers:
    """An offer that never became a trial keeps one text-free row, so its write is counted once, by id."""

    @pytest.mark.asyncio
    async def test_a_refused_offer_settles_unenrolled_and_its_id_stays_bound(self, store: TriageStore):
        epoch = await _shadow(store)
        live = [
            await _enrolled(store, _offer(epoch, f'wk-{n}', _minutes(n), priority=WorkPriority.LIVE))
            for n in range(4)
        ]

        refused = await store.offer(_offer(epoch, 'wk-full', _minutes(5), priority=WorkPriority.LIVE))

        assert refused == OfferResult(OfferOutcome.QUEUE_FULL, None)
        settled = await store.settle(_receipt('op-wk-full', _minutes(6)))
        assert settled == SettleResult(SettleOutcome.UNENROLLED, None)
        assert (await store.gap_counts(epoch.epoch_id))[GapReason.QUEUE_FULL] == 1
        await store.finish_work(live[0].key)
        again = await store.offer(_offer(epoch, 'wk-full', _minutes(7), priority=WorkPriority.LIVE))
        assert again == OfferResult(OfferOutcome.WRITE_OP_CONFLICT, None)
        assert len(await store.unsettled(10)) == 4
        assert (await store.gap_counts(epoch.epoch_id))[GapReason.QUEUE_FULL] == 1

    @pytest.mark.asyncio
    async def test_record_unenrolled_counts_each_id_once(self, store: TriageStore):
        epoch = await _shadow(store)

        first = await store.record_unenrolled(
            epoch.epoch_id, GapReason.HANDOFF_FULL, ['op-a', 'op-b'], _minutes(0),
        )
        assert first == 2
        assert (await store.gap_counts(epoch.epoch_id))[GapReason.HANDOFF_FULL] == 2
        retried = await store.record_unenrolled(
            epoch.epoch_id, GapReason.HANDOFF_FULL, ['op-a', 'op-b', 'op-c'], _minutes(1),
        )
        assert retried == 1
        assert (await store.gap_counts(epoch.epoch_id))[GapReason.HANDOFF_FULL] == 3

        trial = await _enrolled(store, _offer(epoch, 'wk-e', _minutes(2)))
        bound = await store.record_unenrolled(
            epoch.epoch_id, GapReason.HANDOFF_FULL, ['op-wk-e'], _minutes(3),
        )
        assert bound == 0
        assert (await store.gap_counts(epoch.epoch_id))[GapReason.HANDOFF_FULL] == 3
        assert await store.unsettled(10) == (trial,)

        for op in ('op-a', 'op-b', 'op-c'):
            assert await store.settle(_receipt(op, _minutes(4))) == SettleResult(SettleOutcome.UNENROLLED, None)
        clash = await store.offer(_offer(epoch, 'wk-a', _minutes(5), op='op-a'))
        assert clash == OfferResult(OfferOutcome.WRITE_OP_CONFLICT, None)

        async with _restarted(store) as second:
            for op in ('op-a', 'op-b', 'op-c'):
                assert await second.settle(_receipt(op, _minutes(6))) == SettleResult(
                    SettleOutcome.UNENROLLED, None,
                )

    @pytest.mark.asyncio
    @pytest.mark.parametrize('reason', [
        GapReason.OBSERVER_CLOSED, GapReason.LIFETIME_TAKEN, GapReason.OUT_OF_SCOPE,
    ])
    async def test_every_unenrolled_reason_is_counted_under_itself(
        self, store: TriageStore, reason: GapReason,
    ):
        epoch = await _shadow(store)

        assert await store.record_unenrolled(epoch.epoch_id, reason, ['op-x'], _minutes(0)) == 1

        counts = await store.gap_counts(epoch.epoch_id)
        assert counts[reason] == 1
        assert sum(counts.values()) == 1

    @pytest.mark.asyncio
    async def test_refusals_name_the_value_and_count_nothing(self, store: TriageStore):
        epoch = await _shadow(store)
        assert GapReason.MISSING_OFFER not in UNENROLLED_GAPS

        with pytest.raises(ValueError, match=GapReason.MISSING_OFFER.value):
            await store.record_unenrolled(epoch.epoch_id, GapReason.MISSING_OFFER, ['op-a'], _minutes(0))
        with pytest.raises(ValueError, match='epoch-nope'):
            await store.record_unenrolled('epoch-nope', GapReason.HANDOFF_FULL, ['op-a'], _minutes(0))
        with pytest.raises(ValueError, match=str(MAX_PAGE + 1)):
            await store.record_unenrolled(
                epoch.epoch_id, GapReason.HANDOFF_FULL,
                [f'op-{n}' for n in range(MAX_PAGE + 1)], _minutes(0),
            )
        with pytest.raises(ValueError, match=GapReason.HANDOFF_FULL.value):
            await store.record_gaps(epoch.epoch_id, GapReason.HANDOFF_FULL, 1)

        assert set((await store.gap_counts(epoch.epoch_id)).values()) == {0}
        assert await store.settle(_receipt('op-a', _minutes(1))) == SettleResult(
            SettleOutcome.UNKNOWN_WRITE_OP, None,
        )
        assert await store.record_unenrolled(epoch.epoch_id, GapReason.HANDOFF_FULL, [], _minutes(0)) == 0


# ---------------------------------------------------------------------------
# The audit's paged read of an epoch's evaluated trials (task 14599, PRD leaf epsilon)
# ---------------------------------------------------------------------------


async def _settled_with(
    store: TriageStore, epoch: EpochState, write_key: str, minute: float, *,
    verdict: ShadowVerdict | None = None, pair: TrialPair | None = None,
) -> TrialRecord:
    """A trial offered with measures and *pair*, settled linking the pair's parent, finished with *verdict* if given."""
    frozen = _pair(tag=f' [{write_key}]') if pair is None else pair
    trial = await _enrolled(store, _measured_offer(epoch, write_key, _minutes(minute), pair=frozen))
    settled = await store.settle(_linked(
        f'op-{write_key}', _minutes(minute + 0.5), frozen.parent_id, ids=(f'm-{write_key}',),
    ))
    assert settled.trial is not None
    if verdict is not None:
        await store.finish_work(trial.key, verdict=verdict)
    return settled.trial


async def _all_evaluated(store: TriageStore, epoch_id: str, limit: int) -> list[EvaluatedTrial]:
    rows: list[EvaluatedTrial] = []
    after: EvaluatedCursor | None = None
    while page := await store.evaluated_trials(epoch_id, after=after, limit=limit):
        rows.extend(page)
        after = page[-1].cursor
    return rows


class TestEvaluatedTrials:
    @pytest.mark.asyncio
    async def test_a_settled_trial_comes_back_with_its_measures_verdict_and_pair(
        self, roomy_store: TriageStore,
    ):
        epoch = await _shadow(roomy_store)
        pair = _pair(tag=' [wk-e]')
        verdict = _verdict(action=ObservedAction.STANDALONE, keep_reason=None, keep_check=None)
        trial = await _settled_with(roomy_store, epoch, 'wk-e', 0, verdict=verdict, pair=pair)

        (row,) = await roomy_store.evaluated_trials(epoch.epoch_id, limit=10)

        assert trial.settled_at is not None
        assert row.evidence.record == dataclasses.replace(trial, work=WorkState.DONE)
        assert row.evidence.measures == _measures()
        assert row.evidence.verdict == verdict
        assert row.pair == pair
        assert row.cursor == EvaluatedCursor(trial.settled_at, 'wk-e', 1)

    @pytest.mark.asyncio
    async def test_pending_work_shows_with_no_verdict_and_unsettled_trials_are_left_out(
        self, roomy_store: TriageStore,
    ):
        epoch = await _shadow(roomy_store)
        await _settled_with(roomy_store, epoch, 'wk-pending', 0)
        await _enrolled(roomy_store, _offer(epoch, 'wk-expired', _minutes(1), pair=_pair(tag=' [x]')))
        await _enrolled(roomy_store, _offer(epoch, 'wk-offered', _minutes(180), pair=_pair(tag=' [o]')))
        await roomy_store.purge_expired(_minutes(1) + timedelta(hours=73), limit=10)
        expired = await roomy_store.trial_evidence('op-wk-expired')
        offered = await roomy_store.trial_evidence('op-wk-offered')
        assert expired is not None and expired.record.state is TrialState.EXPIRED
        assert offered is not None and offered.record.state is TrialState.OFFERED

        rows = await roomy_store.evaluated_trials(epoch.epoch_id, limit=10)

        assert [row.evidence.record.key.write_key for row in rows] == ['wk-pending']
        assert rows[0].evidence.verdict is None
        assert rows[0].evidence.record.work is WorkState.PENDING

    @pytest.mark.asyncio
    async def test_another_epochs_trials_are_left_out(self, roomy_store: TriageStore):
        first = await _shadow(roomy_store)
        await _settled_with(roomy_store, first, 'wk-first', 0, verdict=_verdict())
        stopped = await roomy_store.stop(first.epoch_id, cause=TransitionCause.OPERATOR_STOP, at=_minutes(5))
        assert stopped.applied
        second = await _advanced(roomy_store, await _armed(roomy_store, 'rel-2', first.epoch_id), Phase.SHADOW)
        await _settled_with(roomy_store, second, 'wk-second', 10, verdict=_verdict())

        first_rows = await roomy_store.evaluated_trials(first.epoch_id, limit=10)
        second_rows = await roomy_store.evaluated_trials(second.epoch_id, limit=10)

        assert [r.evidence.record.key.write_key for r in first_rows] == ['wk-first']
        assert [r.evidence.record.key.write_key for r in second_rows] == ['wk-second']
        assert await roomy_store.evaluated_trials('epoch-unknown', limit=10) == ()

    @pytest.mark.asyncio
    async def test_purged_or_erased_pair_text_shows_as_no_pair(self, roomy_store: TriageStore):
        epoch = await _shadow(roomy_store)
        await _settled_with(roomy_store, epoch, 'wk-purged', 0, verdict=_verdict())
        await _settled_with(roomy_store, epoch, 'wk-erased', 1, verdict=_verdict())
        await _settled_with(roomy_store, epoch, 'wk-kept', 60 * 24 * 40, verdict=_verdict())
        await roomy_store.erase_memory('m-wk-erased', at=_minutes(2))
        await roomy_store.purge_expired(_minutes(60 * 24 * 36), limit=10)

        rows = await roomy_store.evaluated_trials(epoch.epoch_id, limit=10)

        pairs = {row.evidence.record.key.write_key: row.pair for row in rows}
        assert pairs['wk-purged'] is None
        assert pairs['wk-erased'] is None
        assert pairs['wk-kept'] is not None
        assert all(row.evidence.verdict == _verdict() for row in rows)

    @pytest.mark.asyncio
    async def test_an_erasure_that_dropped_the_pair_text_is_marked_and_a_purge_is_not(
        self, roomy_store: TriageStore,
    ):
        store = roomy_store
        epoch = await _shadow(store)
        # Erased after it settled with a verdict: the pair goes when its stored id is erased.
        await _settled_with(store, epoch, 'wk-after', 0, verdict=_verdict())
        await store.erase_memory('m-wk-after', at=_minutes(1))
        # Erased before its receipt: the settle that names the erased id drops the pair.
        before = _pair('mem-before-parent', tag=' [wk-before]')
        await _enrolled(store, _measured_offer(epoch, 'wk-before', _minutes(2), pair=before))
        await store.erase_memory('m-wk-before', at=_minutes(3))
        settled = await store.settle(
            _linked('op-wk-before', _minutes(4), before.parent_id, ids=('m-wk-before',)),
        )
        assert settled.outcome is SettleOutcome.SETTLED
        # The parent erased before the offer: the pair text is never stored.
        await store.erase_memory('mem-gone', at=_minutes(5))
        gone = _pair('mem-gone', tag=' [wk-gone]')
        await _enrolled(store, _measured_offer(epoch, 'wk-gone', _minutes(6), pair=gone))
        settled = await store.settle(_linked('op-wk-gone', _minutes(7), gone.parent_id, ids=('m-wk-gone',)))
        assert settled.outcome is SettleOutcome.SETTLED
        # Purged at retention, which also forgets the erasures' tombstones, and kept.
        await _settled_with(store, epoch, 'wk-purged', 8, verdict=_verdict())
        await _settled_with(store, epoch, 'wk-kept', 60 * 24 * 40, verdict=_verdict())
        await store.purge_expired(_minutes(60 * 24 * 36), limit=10)
        expected = {'wk-after': True, 'wk-before': True, 'wk-gone': True, 'wk-purged': False, 'wk-kept': False}

        rows = await store.evaluated_trials(epoch.epoch_id, limit=10)

        assert {row.evidence.record.key.write_key: row.pair_erased for row in rows} == expected
        pairs = {row.evidence.record.key.write_key: row.pair for row in rows}
        assert [key for key, erased in expected.items() if erased and pairs[key] is not None] == []
        assert pairs['wk-purged'] is None and pairs['wk-kept'] is not None
        async with _restarted(store) as second:
            again = await second.evaluated_trials(epoch.epoch_id, limit=10)
            assert {row.evidence.record.key.write_key: row.pair_erased for row in again} == expected

    @pytest.mark.asyncio
    async def test_the_cursor_resumes_without_repeats_or_gaps_across_a_restart(
        self, roomy_store: TriageStore, tmp_path: Path,
    ):
        epoch = await _shadow(roomy_store)
        # Settle order differs from offer order and from write_key order.
        for key, minute in [('wk-c', 3), ('wk-a', 5), ('wk-d', 1), ('wk-b', 4), ('wk-e', 2)]:
            await _settled_with(roomy_store, epoch, key, minute, verdict=_verdict())
        first_page = await roomy_store.evaluated_trials(epoch.epoch_id, limit=2)

        restarted = _store(tmp_path, limits=TriageLimits(pending_capacity=50))
        await restarted.open()
        try:
            every = await _all_evaluated(restarted, epoch.epoch_id, limit=2)
            resumed = await restarted.evaluated_trials(
                epoch.epoch_id, after=first_page[-1].cursor, limit=MAX_PAGE,
            )
        finally:
            await restarted.close()

        assert list(first_page) == every[:2]
        assert list(resumed) == every[2:]
        order = [row.evidence.record.key.write_key for row in (*first_page, *resumed)]
        assert order == ['wk-d', 'wk-e', 'wk-c', 'wk-b', 'wk-a']

    @pytest.mark.asyncio
    async def test_a_page_above_max_page_is_refused(self, store: TriageStore):
        epoch = await _shadow(store)
        with pytest.raises(ValueError, match=str(MAX_PAGE)):
            await store.evaluated_trials(epoch.epoch_id, limit=MAX_PAGE + 1)
        with pytest.raises(ValueError):
            await store.evaluated_trials(epoch.epoch_id, limit=0)


def _separated(action: ObservedAction = ObservedAction.STANDALONE) -> ShadowVerdict:
    return _verdict(action=action, keep_reason=None, keep_check=None)


class TestSeparationChecks:
    """A separation's two facts about the live stores are looked up once, after it settled, and kept."""

    async def _unchecked_keys(self, store: TriageStore, limit: int = 10) -> list[str]:
        return [found.trial.key.write_key for found in await store.unchecked_separations(limit)]

    @pytest.mark.asyncio
    async def test_settled_separations_await_a_check_oldest_settled_first(self, roomy_store: TriageStore):
        epoch = await _shadow(roomy_store)
        later = await _settled_with(
            roomy_store, epoch, 'wk-later', 5, verdict=_separated(ObservedAction.STANDALONE_WITH_PREVIEW),
        )
        earlier = await _settled_with(roomy_store, epoch, 'wk-earlier', 1, verdict=_separated())

        found = await roomy_store.unchecked_separations(10)

        assert found == (
            UncheckedSeparation(
                trial=dataclasses.replace(earlier, work=WorkState.DONE),
                action=ObservedAction.STANDALONE, child_text=NOTE_CHILD + ' [wk-earlier]',
            ),
            UncheckedSeparation(
                trial=dataclasses.replace(later, work=WorkState.DONE),
                action=ObservedAction.STANDALONE_WITH_PREVIEW, child_text=NOTE_CHILD + ' [wk-later]',
            ),
        )
        assert await self._unchecked_keys(roomy_store, 1) == ['wk-earlier']
        assert NOTE_CHILD not in repr(found)

    @pytest.mark.asyncio
    async def test_a_trial_with_nothing_to_check_is_left_out(self, roomy_store: TriageStore):
        epoch = await _shadow(roomy_store)
        await _settled_with(roomy_store, epoch, 'wk-kept', 0, verdict=_verdict())
        await _settled_with(roomy_store, epoch, 'wk-pending', 1)
        offered = await _enrolled(roomy_store, _measured_offer(epoch, 'wk-offered', _minutes(2), pair=_pair()))
        await roomy_store.finish_work(offered.key, verdict=_separated())
        await _settled_with(roomy_store, epoch, 'wk-erased', 3, verdict=_separated())
        await roomy_store.erase_memory('m-wk-erased', at=_minutes(4))

        assert await self._unchecked_keys(roomy_store) == []

        await _settled_with(roomy_store, epoch, 'wk-purged', 5, verdict=_separated())
        assert await self._unchecked_keys(roomy_store) == ['wk-purged']
        await roomy_store.purge_expired(_minutes(5) + timedelta(days=36), limit=10)
        assert await self._unchecked_keys(roomy_store) == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize('readable', [None, True, False])
    async def test_the_first_check_of_a_trial_stands(self, roomy_store: TriageStore, readable: bool | None):
        epoch = await _shadow(roomy_store)
        trial = await _settled_with(roomy_store, epoch, 'wk-c', 0, verdict=_separated())
        await _settled_with(roomy_store, epoch, 'wk-d', 1, verdict=_separated())
        check = SeparationCheck(duplicate=True, readable=readable, checked_at=_minutes(2))

        await roomy_store.record_separation_check(trial.key, check)
        await roomy_store.record_separation_check(
            trial.key, SeparationCheck(duplicate=False, readable=None, checked_at=_minutes(3)),
        )

        assert await self._unchecked_keys(roomy_store) == ['wk-d']
        async with _restarted(roomy_store) as second:
            rows = await second.evaluated_trials(epoch.epoch_id, limit=10)
            evidence = await second.trial_evidence('op-wk-c')
        assert [row.evidence.check for row in rows] == [check, None]
        assert evidence is not None
        assert evidence.check == check


class TestEndedTrialStates:
    """The paged read answers any final state on request, and settled trials only by default."""

    @pytest.mark.asyncio
    async def test_failed_and_ambiguous_trials_page_with_their_measures(self, roomy_store: TriageStore):
        epoch = await _shadow(roomy_store)
        await _settled_with(roomy_store, epoch, 'wk-s', 0)
        for minute, (write_key, state) in enumerate(
            {'wk-f': ReceiptState.FAILED, 'wk-a': ReceiptState.DURABLE}.items(), start=1,
        ):
            await _enrolled(roomy_store, _measured_offer(epoch, write_key, _minutes(minute), pair=_pair()))
            await roomy_store.settle(_receipt(f'op-{write_key}', _minutes(minute), state=state, ids=()))
        ended = frozenset({TrialState.FAILED, TrialState.AMBIGUOUS})

        first = await roomy_store.evaluated_trials(epoch.epoch_id, limit=1, states=ended)
        rest = await roomy_store.evaluated_trials(
            epoch.epoch_id, after=first[-1].cursor, limit=10, states=ended,
        )

        assert [(row.evidence.record.key.write_key, row.evidence.record.state) for row in (*first, *rest)] == [
            ('wk-f', TrialState.FAILED), ('wk-a', TrialState.AMBIGUOUS),
        ]
        assert all(row.evidence.measures == _measures() for row in (*first, *rest))
        default = await roomy_store.evaluated_trials(epoch.epoch_id, limit=10)
        assert [row.evidence.record.key.write_key for row in default] == ['wk-s']


class TestRelatedNoteReference:
    """A settled trial stores the earlier record its stored note's related-note reference names."""

    @pytest.mark.asyncio
    async def test_a_settled_receipt_stores_its_earlier_id(self, roomy_store: TriageStore):
        epoch = await _shadow(roomy_store)
        pair = _pair(tag=' [wk-r]')
        await _enrolled(roomy_store, _measured_offer(epoch, 'wk-r', _minutes(0), pair=pair))
        receipt = dataclasses.replace(
            _linked('op-wk-r', _minutes(1), None, ids=('m-wk-r',)), related_earlier_id=pair.parent_id,
        )

        settled = await roomy_store.settle(receipt)

        assert settled.trial is not None
        assert settled.trial.related_earlier_id == pair.parent_id
        evidence = await roomy_store.trial_evidence('op-wk-r')
        assert evidence is not None
        assert evidence.record.related_earlier_id == pair.parent_id
        (row,) = await roomy_store.evaluated_trials(epoch.epoch_id, limit=10)
        assert row.evidence.record.related_earlier_id == pair.parent_id

    @pytest.mark.asyncio
    @pytest.mark.parametrize('state', [ReceiptState.FAILED, ReceiptState.DURABLE])
    async def test_a_failed_or_ambiguous_ending_stores_none(
        self, roomy_store: TriageStore, state: ReceiptState,
    ):
        epoch = await _shadow(roomy_store)
        await _enrolled(roomy_store, _measured_offer(epoch, 'wk-f', _minutes(0), pair=_pair()))
        receipt = Receipt(
            write_op_id='op-wk-f', state=state, stored_ids=(), at=_minutes(1),
            related_earlier_id=PAIR_PARENT,
        )

        settled = await roomy_store.settle(receipt)

        assert settled.outcome is not SettleOutcome.SETTLED
        evidence = await roomy_store.trial_evidence('op-wk-f')
        assert evidence is not None
        assert evidence.record.related_earlier_id is None


#: What each version added over the one before it, undone: a file of an older version is a current one without these.
_UNDO: dict[int, tuple[str, ...]] = {
    5: (
        'DROP TABLE separation_checks',
        'DROP TABLE latency_samples',
        'DROP TABLE overdue_repair_days',
    ),
    4: ('ALTER TABLE trials DROP COLUMN related_earlier_id',),
}


def _downgrade(data_dir: Path, version: int) -> None:
    """Turn the current, closed store file under *data_dir* into one of *version*."""
    with closing(sqlite3.connect(data_dir / STORE_FILENAME)) as raw:
        for added_in in range(SCHEMA_VERSION, version, -1):
            for statement in _UNDO[added_in]:
                raw.execute(statement)
        raw.execute(f'PRAGMA user_version = {version}')
        raw.commit()


def _file_version(data_dir: Path) -> int:
    with closing(sqlite3.connect(data_dir / STORE_FILENAME)) as raw:
        return raw.execute('PRAGMA user_version').fetchone()[0]


def _file_shape(data_dir: Path) -> dict[str, list[tuple]]:
    """Every table and index in the file, each with its columns."""
    with closing(sqlite3.connect(data_dir / STORE_FILENAME)) as raw:
        shape = {
            f'{kind} {name}': raw.execute(f'PRAGMA {kind}_info({name})').fetchall()
            for kind, name in raw.execute(
                "SELECT type, name FROM sqlite_master WHERE type IN ('table', 'index')",
            ).fetchall()
        }
    return shape


async def _created(data_dir: Path) -> None:
    created = _store(data_dir)
    await created.open()
    await created.close()


class TestSchemaUpgrade:
    """An older file with a known path to the current schema is upgraded in place when it opens; any other is refused."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize('older', [3, 4])
    async def test_an_older_file_opens_with_its_records_unchanged(self, tmp_path: Path, older: int):
        first = _store(tmp_path)
        await first.open()
        epoch = await _shadow(first)
        trial = await _settled_with(first, epoch, 'wk-u', 0, verdict=_verdict())
        await first.close()
        _downgrade(tmp_path, older)

        upgraded = _store(tmp_path)
        await upgraded.open()
        try:
            assert await upgraded.current_epoch() == epoch
            evidence = await upgraded.trial_evidence('op-wk-u')
        finally:
            await upgraded.close()

        assert evidence is not None
        assert evidence.record == dataclasses.replace(trial, work=WorkState.DONE)
        assert evidence.record.related_earlier_id is None
        assert evidence.measures == _measures()
        assert _file_version(tmp_path) == SCHEMA_VERSION == 5

    @pytest.mark.asyncio
    @pytest.mark.parametrize('older', [3, 4])
    async def test_an_upgraded_file_has_the_shape_of_a_fresh_one(self, tmp_path: Path, older: int):
        fresh, aged = tmp_path / 'fresh', tmp_path / 'aged'
        for data_dir in (fresh, aged):
            data_dir.mkdir()
            await _created(data_dir)
        _downgrade(aged, older)
        assert _file_shape(aged) != _file_shape(fresh)

        assert await _opens(aged)

        assert _file_shape(aged) == _file_shape(fresh)

    @pytest.mark.asyncio
    async def test_an_upgraded_file_opens_again(self, tmp_path: Path):
        await _created(tmp_path)
        _downgrade(tmp_path, 3)

        assert await _opens(tmp_path)
        assert await _opens(tmp_path)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('version', [1, 2, SCHEMA_VERSION + 1])
    async def test_a_version_with_no_upgrade_path_is_refused_and_left_alone(self, tmp_path: Path, version: int):
        await _created(tmp_path)
        with closing(sqlite3.connect(tmp_path / STORE_FILENAME)) as raw:
            raw.execute(f'PRAGMA user_version = {version}')
            raw.commit()

        refusal = await _refused(_store(tmp_path))

        assert refusal.reason is UnavailableReason.SCHEMA_MISMATCH
        assert _file_version(tmp_path) == version

    @pytest.mark.asyncio
    async def test_an_older_file_missing_a_table_is_refused_and_not_half_upgraded(self, tmp_path: Path):
        await _created(tmp_path)
        _downgrade(tmp_path, 3)
        with closing(sqlite3.connect(tmp_path / STORE_FILENAME)) as raw:
            raw.execute('DROP TABLE trial_pairs')
            raw.commit()
        before = _file_shape(tmp_path)

        refusal = await _refused(_store(tmp_path))

        assert refusal.reason is UnavailableReason.SCHEMA_MISMATCH
        assert _file_version(tmp_path) == 3
        assert _file_shape(tmp_path) == before


class TestVerdictBeforeSettle:
    """A live verdict recorded while the trial is OFFERED sticks, and its pair stays where it can be evaluated."""

    _SEPARATED = {'action': ObservedAction.STANDALONE, 'keep_reason': None, 'keep_check': None}

    async def _offered(self, store: TriageStore, write_key: str) -> tuple[EpochState, TrialRecord, TrialPair]:
        epoch = await _shadow(store)
        pair = _pair(tag=f' [{write_key}]')
        trial = await _enrolled(store, _measured_offer(epoch, write_key, _minutes(0), pair=pair))
        return epoch, trial, pair

    async def _row(self, store: TriageStore, epoch: EpochState) -> EvaluatedTrial:
        (row,) = await store.evaluated_trials(epoch.epoch_id, limit=10)
        return row

    @pytest.mark.asyncio
    async def test_a_verdict_recorded_while_offered_sticks(self, roomy_store: TriageStore):
        _, trial, _ = await self._offered(roomy_store, 'wk-v')
        before = await roomy_store.pending_count()

        await roomy_store.finish_work(trial.key, verdict=_verdict())

        evidence = await roomy_store.trial_evidence('op-wk-v')
        assert evidence is not None
        assert evidence.verdict == _verdict()
        assert (evidence.record.state, evidence.record.work) == (TrialState.OFFERED, WorkState.DONE)
        assert await roomy_store.pending_count() == before - 1

    @pytest.mark.asyncio
    async def test_a_kept_link_keeps_its_pair_bound_to_the_stored_id(self, roomy_store: TriageStore):
        epoch, trial, pair = await self._offered(roomy_store, 'wk-k')
        await roomy_store.finish_work(trial.key, verdict=_verdict())

        settled = await roomy_store.settle(_linked('op-wk-k', _minutes(1), pair.parent_id, ids=('m-wk-k',)))

        assert settled.outcome is SettleOutcome.SETTLED
        row = await self._row(roomy_store, epoch)
        assert row.pair == pair
        assert row.evidence.verdict == _verdict()
        await roomy_store.erase_memory('m-wk-k', at=_minutes(2))
        row = await self._row(roomy_store, epoch)
        assert row.pair is None and row.pair_erased

    @pytest.mark.asyncio
    async def test_a_separation_with_a_standalone_receipt_keeps_its_pair(self, roomy_store: TriageStore):
        epoch, trial, pair = await self._offered(roomy_store, 'wk-s')
        verdict = _verdict(**self._SEPARATED)
        await roomy_store.finish_work(trial.key, verdict=verdict)

        await roomy_store.settle(_linked('op-wk-s', _minutes(1), None, ids=('m-wk-s',)))

        row = await self._row(roomy_store, epoch)
        assert row.pair == pair
        assert row.evidence.verdict == verdict
        await roomy_store.erase_memory('m-wk-s', at=_minutes(2))
        assert (await self._row(roomy_store, epoch)).pair is None

    @pytest.mark.asyncio
    async def test_work_ended_without_a_verdict_drops_the_pair(self, roomy_store: TriageStore):
        epoch, trial, pair = await self._offered(roomy_store, 'wk-n')
        await roomy_store.finish_work(trial.key)

        await roomy_store.settle(_linked('op-wk-n', _minutes(1), pair.parent_id, ids=('m-wk-n',)))

        row = await self._row(roomy_store, epoch)
        assert row.pair is None and not row.pair_erased

    @pytest.mark.asyncio
    async def test_a_keep_verdict_with_a_standalone_receipt_drops_the_pair(self, roomy_store: TriageStore):
        epoch, trial, _ = await self._offered(roomy_store, 'wk-ks')
        await roomy_store.finish_work(trial.key, verdict=_verdict())

        await roomy_store.settle(_linked('op-wk-ks', _minutes(1), None, ids=('m-wk-ks',)))

        assert (await self._row(roomy_store, epoch)).pair is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize('separated', [False, True])
    async def test_an_erased_stored_id_drops_the_pair(self, roomy_store: TriageStore, separated: bool):
        epoch, trial, pair = await self._offered(roomy_store, 'wk-e')
        verdict = _verdict(**self._SEPARATED) if separated else _verdict()
        await roomy_store.finish_work(trial.key, verdict=verdict)
        await roomy_store.erase_memory('m-wk-e', at=_minutes(1))

        parent = None if separated else pair.parent_id
        await roomy_store.settle(_linked('op-wk-e', _minutes(2), parent, ids=('m-wk-e',)))

        row = await self._row(roomy_store, epoch)
        assert row.pair is None and row.pair_erased
        assert row.evidence.verdict == verdict

    @pytest.mark.asyncio
    async def test_the_shadow_path_is_unchanged(self, roomy_store: TriageStore):
        epoch, trial, pair = await self._offered(roomy_store, 'wk-sh')

        await roomy_store.settle(_linked('op-wk-sh', _minutes(1), pair.parent_id, ids=('m-wk-sh',)))
        assert (await self._row(roomy_store, epoch)).pair == pair
        await roomy_store.finish_work(trial.key, verdict=_verdict())

        row = await self._row(roomy_store, epoch)
        assert row.pair == pair
        assert row.evidence.verdict == _verdict()
