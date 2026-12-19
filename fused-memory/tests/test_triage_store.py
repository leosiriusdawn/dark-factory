"""TriageStore over real SQLite files: opening, epoch authority, trial joins, retention and erasure.

Every assertion reads through the store's public methods or the real files on
disk. A restart is a second TriageStore opened over the same file while the
first is still open, so nothing a graceful close would flush is relied on.
"""

import asyncio
import hashlib
import os
import sqlite3
import stat
from collections.abc import AsyncIterator, Mapping
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import pytest_asyncio

from fused_memory.services.triage_evidence import (
    ArmRequest,
    EpochChange,
    EpochState,
    FrozenReport,
    Phase,
    TransitionCause,
    TransitionRefusal,
    TransitionRequest,
    TriageLimits,
    WatermarkSource,
)
from fused_memory.services.triage_store import (
    REQUIRED_TABLES,
    SCHEMA_VERSION,
    STORE_FILENAME,
    TriageStore,
    TriageStoreUnavailable,
    UnavailableReason,
)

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
        cause=TransitionCause.PROMOTED,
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
    async def test_an_interrupted_transition_leaves_nothing_behind(self, tmp_path: Path):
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
