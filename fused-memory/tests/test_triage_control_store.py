"""The rollout controller's own durable controls, each proved to survive a reopen (PRD write-triage-shadow §§5–6, leaf η)."""

from __future__ import annotations

import os
import sqlite3
import stat
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import pytest_asyncio
from _triage_gate_fixtures import SYNTHETIC, build_ops
from shared.async_sqlite_base import CheckpointResult

from fused_memory.maintenance.triage_cohort import CohortOp
from fused_memory.services.triage_control_store import (
    CONTROL_FILENAME,
    TriageControlStore,
    TriageControlUnavailable,
)
from fused_memory.services.triage_controls import (
    AlertKind,
    ControlFault,
    ControlRefusal,
    EpochFreeze,
    Pulse,
    StopFlag,
    StopReason,
)
from fused_memory.services.triage_evidence import TransitionCause
from fused_memory.services.triage_store import UnavailableReason

T0 = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)

FREEZE = EpochFreeze(
    settings_digest='settings-a',
    embedder_provider='local',
    embedder_model='embed-v2',
    embedder_dimensions=1024,
    candidate_policy_digest='candidate-1',
    gate_policy_digest='gates-7',
    renderer_version=1,
    adjudicator_fingerprint='adjudicator-1',
    project_scope=frozenset({'dark_factory', 'reify'}),
)


@pytest_asyncio.fixture
async def reopen(tmp_path: Path) -> AsyncIterator[Callable[[], Awaitable[TriageControlStore]]]:
    """Open the store at *tmp_path*, closing any earlier instance first, so each call is a restart."""
    opened: list[TriageControlStore] = []

    async def _reopen() -> TriageControlStore:
        for store in opened:
            await store.close()
        store = TriageControlStore.in_data_dir(tmp_path)
        await store.open()
        opened.append(store)
        return store

    yield _reopen
    for store in opened:
        await store.close()


def _flag(epoch_id: str = 'epoch-1', *, report_id: str | None = 'report-1') -> StopFlag:
    return StopFlag(
        epoch_id=epoch_id, cause=TransitionCause.OPERATOR_STOP, reason=StopReason.OPERATOR,
        at=T0, report_id=report_id,
    )


class TestStopFlag:
    @pytest.mark.asyncio
    async def test_the_first_latch_holds_and_survives_a_restart(self, reopen):
        store = await reopen()
        assert await store.stop_flag() is None

        first = await store.latch_stop(_flag())
        second = await store.latch_stop(_flag('epoch-2', report_id='report-2'))

        assert first.latched is True
        assert second.latched is False
        assert second.flag == _flag()
        assert await (await reopen()).stop_flag() == _flag()

    @pytest.mark.asyncio
    async def test_clear_is_compare_and_swap_on_the_latched_epoch(self, reopen):
        store = await reopen()
        assert await store.clear_stop('epoch-1', at=T0) is ControlRefusal.NOT_LATCHED
        await store.latch_stop(_flag())

        assert await store.clear_stop('epoch-other', at=T0) is ControlRefusal.STALE_EPOCH
        assert await store.stop_flag() == _flag()
        assert await store.clear_stop('epoch-1', at=T0) is None

        reopened = await reopen()
        assert await reopened.stop_flag() is None
        assert (await reopened.latch_stop(_flag('epoch-2'))).latched is True


class TestFaults:
    @pytest.mark.asyncio
    async def test_a_fault_is_sticky_per_epoch(self, reopen):
        store = await reopen()
        await store.latch_fault(ControlFault.PROBE_FAILURES, 'epoch-1', at=T0)
        await store.latch_fault(ControlFault.PROBE_FAILURES, 'epoch-1', at=T0 + timedelta(minutes=5))
        await store.latch_fault(ControlFault.AUTH_LOST, 'epoch-1', at=T0 + timedelta(minutes=6))

        reopened = await reopen()
        faults = {record.fault: record for record in await reopened.faults('epoch-1')}

        probe = faults[ControlFault.PROBE_FAILURES]
        assert (probe.first_at, probe.last_at, probe.count) == (T0, T0 + timedelta(minutes=5), 2)
        assert faults[ControlFault.AUTH_LOST].count == 1
        assert await reopened.faults('epoch-fresh') == ()


class TestBeats:
    @pytest.mark.asyncio
    async def test_each_pulse_keeps_its_latest_beat(self, reopen):
        store = await reopen()
        await store.beat(Pulse.WORKER, at=T0, detail={'pending_count': 3})
        await store.beat(Pulse.WORKER, at=T0 + timedelta(seconds=30), detail={
            'pending_count': 4, 'phase': 'shadow', 'running': True,
            'watermarks': {'journal': 'op-0042'}, 'rate': 0.5, 'epoch_id': None,
        })
        await store.beat(Pulse.PRODUCER, at=T0, detail={'attempts': 0})

        beats = await (await reopen()).beats()

        assert beats[Pulse.WORKER].at == T0 + timedelta(seconds=30)
        assert beats[Pulse.WORKER].detail['pending_count'] == 4
        assert beats[Pulse.WORKER].detail['watermarks'] == {'journal': 'op-0042'}
        assert beats[Pulse.PRODUCER].detail == {'attempts': 0}
        assert Pulse.RENDERERS not in beats

    @pytest.mark.parametrize('detail', [
        {'note': 'remember to reboot the box'},
        {'nested': {'text': 'a sentence of note text'}},
        {'ids': ['op-1', 'free text here']},
        {'bad key': 1},
        {'long': 'x' * 300},
    ])
    @pytest.mark.asyncio
    async def test_text_in_a_beat_is_refused(self, reopen, detail):
        store = await reopen()
        with pytest.raises(ValueError):
            await store.beat(Pulse.WORKER, at=T0, detail=detail)
        assert await store.beats() == {}


class TestAlertOutbox:
    @pytest.mark.asyncio
    async def test_a_dedup_key_enqueues_once(self, reopen):
        store = await reopen()
        assert await store.enqueue_alert('stop:epoch-1:report-1', AlertKind.STOP, 'epoch-1', 'report-1', at=T0)
        assert not await store.enqueue_alert(
            'stop:epoch-1:report-1', AlertKind.FAULT, 'epoch-1', 'report-9', at=T0 + timedelta(hours=1),
        )

        due = await (await reopen()).due_alerts(T0, limit=10)

        assert [(alert.dedup_key, alert.kind, alert.report_id) for alert in due] == [
            ('stop:epoch-1:report-1', AlertKind.STOP, 'report-1'),
        ]

    @pytest.mark.asyncio
    async def test_due_alerts_are_bounded_ordered_and_exclude_the_delivered(self, reopen):
        store = await reopen()
        for minute in (3, 1, 2):
            await store.enqueue_alert(f'k{minute}', AlertKind.FAULT, 'epoch-1', None, at=T0 + timedelta(minutes=minute))
        later = T0 + timedelta(hours=1)

        assert [alert.dedup_key for alert in await store.due_alerts(later, limit=2)] == ['k1', 'k2']

        await store.record_attempt('k1', at=later, escalation_id='esc-1')
        await store.record_attempt(
            'k2', at=later, error_class='TimeoutError', next_attempt_at=later + timedelta(minutes=2),
        )

        reopened = await reopen()
        assert [alert.dedup_key for alert in await reopened.due_alerts(later, limit=10)] == ['k3']
        records = {alert.dedup_key: alert for alert in await reopened.alerts(limit=10)}
        assert (records['k1'].delivered_at, records['k1'].escalation_id, records['k1'].attempts) == (
            later, 'esc-1', 1,
        )
        assert records['k2'].delivered_at is None
        assert (records['k2'].last_error, records['k2'].attempts) == ('TimeoutError', 1)
        assert records['k2'].next_attempt_at == later + timedelta(minutes=2)
        assert [alert.dedup_key for alert in await reopened.due_alerts(later + timedelta(minutes=2), limit=10)] == [
            'k3', 'k2',
        ]


class TestEpochFreeze:
    @pytest.mark.asyncio
    async def test_a_freeze_is_write_once(self, reopen):
        store = await reopen()
        assert await store.freeze('epoch-1') is None
        assert await store.write_freeze('epoch-1', FREEZE, at=T0) is None
        assert await store.write_freeze('epoch-1', FREEZE, at=T0) is None

        drifted = EpochFreeze(**{**FREEZE.as_record(), 'embedder_dimensions': 768})
        assert await store.write_freeze('epoch-1', drifted, at=T0) is ControlRefusal.FREEZE_CONFLICT

        assert await (await reopen()).freeze('epoch-1') == FREEZE

    @pytest.mark.asyncio
    async def test_an_epochs_project_scope_is_its_freezes_and_none_before_it_has_one(self, reopen):
        store = await reopen()
        assert await store.project_scope('epoch-1') is None

        assert await store.write_freeze('epoch-1', FREEZE, at=T0) is None

        assert await store.project_scope('epoch-1') == FREEZE.project_scope
        assert await store.project_scope('epoch-2') is None
        assert await (await reopen()).project_scope('epoch-1') == FREEZE.project_scope

    def test_a_freeze_round_trips_its_record(self):
        assert EpochFreeze.from_record(FREEZE.as_record()) == FREEZE


class TestEvaluationCarry:
    @pytest.mark.asyncio
    async def test_the_cut_is_write_once_per_phase_version(self, reopen):
        store = await reopen()
        cut = T0 + timedelta(days=14)

        assert await store.save_cut('epoch-1', 2, cut) == cut
        assert await store.save_cut('epoch-1', 2, cut + timedelta(days=1)) == cut
        assert await store.save_cut('epoch-1', 3, cut + timedelta(days=9)) == cut + timedelta(days=9)

        carry = await (await reopen()).carry('epoch-1', 2)
        assert carry.cut == cut

    @pytest.mark.asyncio
    async def test_refusals_and_prior_ops_are_replaced_as_one_unit(self, reopen):
        store = await reopen()
        ops = build_ops(SYNTHETIC)[:5]
        await store.save_carry(
            'epoch-1', refusals={'drift_policy': T0}, ops=[op.as_record() for op in ops],
        )
        await store.save_carry(
            'epoch-1', refusals={'render_unavailable': T0 + timedelta(hours=1)}, ops=[op.as_record() for op in ops[:2]],
        )

        reopened = await reopen()
        carry = await reopened.carry('epoch-1', 1)

        assert carry.cut is None
        assert dict(carry.refusals) == {'render_unavailable': T0 + timedelta(hours=1)}
        assert sorted(
            (CohortOp.from_record(record) for record in carry.ops), key=lambda op: op.op_id,
        ) == sorted(ops[:2], key=lambda op: op.op_id)
        assert (await reopened.carry('epoch-other', 1)).ops == ()


class TestRemediation:
    @pytest.mark.asyncio
    async def test_remediation_ids_are_kept_and_read_bounded(self, reopen):
        store = await reopen()
        assert await store.record_remediation('report-1', ['op-3', 'op-1', 'op-2', 'op-1'], at=T0) == 3

        reopened = await reopen()
        assert await reopened.remediation('report-1', limit=2) == ('op-1', 'op-2')
        assert await reopened.remediation('report-1', limit=10) == ('op-1', 'op-2', 'op-3')
        assert await reopened.remediation_count('report-1') == 3
        assert await reopened.remediation('report-none', limit=10) == ()


class TestReleases:
    @pytest.mark.asyncio
    async def test_a_release_is_first_seen_once(self, reopen):
        store = await reopen()
        assert await store.release_first_seen('write-triage-v1') is None
        assert await store.release_first_seen('write-triage-v1') is None
        assert await store.note_release('write-triage-v1', at=T0) == T0
        assert await store.release_first_seen('write-triage-v1') == T0
        assert await (await reopen()).note_release('write-triage-v1', at=T0 + timedelta(days=1)) == T0


class TestMechanics:
    @pytest.mark.asyncio
    async def test_the_file_is_owner_only_and_checkpoints(self, reopen, tmp_path: Path):
        store = await reopen()

        assert stat.S_IMODE(os.stat(tmp_path / CONTROL_FILENAME).st_mode) == 0o600
        result = await store.checkpoint()
        assert isinstance(result, CheckpointResult)
        assert result.busy == 0

    @pytest.mark.asyncio
    async def test_a_closed_store_refuses_and_checkpoints_unavailable(self, tmp_path: Path):
        store = TriageControlStore.in_data_dir(tmp_path)
        assert await store.checkpoint() == CheckpointResult.unavailable()
        with pytest.raises(TriageControlUnavailable) as refused:
            await store.stop_flag()
        assert refused.value.reason is UnavailableReason.CLOSED

    @pytest.mark.asyncio
    async def test_a_schema_mismatch_is_refused(self, tmp_path: Path):
        path = tmp_path / CONTROL_FILENAME
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        os.close(fd)
        with closing(sqlite3.connect(path)) as raw:
            raw.execute('CREATE TABLE something_else (x INTEGER)')
            raw.execute('PRAGMA user_version = 99')
            raw.commit()

        store = TriageControlStore.in_data_dir(tmp_path)
        with pytest.raises(TriageControlUnavailable) as refused:
            await store.open()
        assert refused.value.reason is UnavailableReason.SCHEMA_MISMATCH
