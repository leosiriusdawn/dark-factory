"""The rollout's operator alerts: one escalation per incident, durable dedup, bounded retry and reminder (PRD η §5)."""

from __future__ import annotations

import json
import threading
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import pytest_asyncio
from shared.project_layout import escalation_queue_dir

from fused_memory.config.triage_rollout import TriageRolloutConfig
from fused_memory.middleware import _folded_escalation
from fused_memory.server.triage_alerts import (
    AGENT_ROLE,
    ANCHOR_PREFIX,
    AlertFacts,
    DeliveryReport,
    alert_anchor,
    deliver_due_alerts,
    emit_triage_rollout_escalation,
    watch_alert_key,
    watch_alert_prefix,
    watch_incident_prefix,
)
from fused_memory.server.write_triage import _ANCHOR_TASK_ID as FAIL_OPEN_ANCHOR
from fused_memory.services.triage_control_store import TriageControlStore
from fused_memory.services.triage_controls import AlertKind, AlertRecord

T0 = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
CONFIG = TriageRolloutConfig()
OP_ID = 'op-secret-0042'
NOTE_TEXT = 'zebra-quill alert note body'

_needs_escalation = pytest.mark.skipif(
    not _folded_escalation.HAS_ESCALATION, reason='escalation package unavailable (minimal env)',
)


def _alert(kind: AlertKind = AlertKind.STOP, epoch_id: str = 'epoch1', report_id: str | None = 'report-1') -> AlertRecord:
    return AlertRecord(
        dedup_key=f'{kind.value}:{epoch_id}:{report_id}', kind=kind, epoch_id=epoch_id,
        report_id=report_id, enqueued_at=T0, next_attempt_at=T0,
    )


def _watch_key(finding: str, generation: int = 0, anchor: str = 'e1') -> str:
    return watch_alert_key(watch_alert_prefix(anchor, finding, None), generation)


def _watch(dedup_key: str, epoch_id: str = 'e1') -> AlertRecord:
    return AlertRecord(
        dedup_key=dedup_key, kind=AlertKind.WATCH, epoch_id=epoch_id,
        report_id=None, enqueued_at=T0, next_attempt_at=T0,
    )


FACTS = AlertFacts(
    reason='gates', observed={'d_points': 1.2}, required={'d_points': 3.0}, affected_ops=7,
)


def _filed(root: Path) -> list[dict]:
    return [json.loads(path.read_text()) for path in sorted(escalation_queue_dir(root).glob('esc-*.json'))]


@pytest_asyncio.fixture
async def control(tmp_path: Path) -> AsyncIterator[TriageControlStore]:
    store = TriageControlStore.in_data_dir(tmp_path / 'data_dir')
    (tmp_path / 'data_dir').mkdir()
    await store.open()
    try:
        yield store
    finally:
        await store.close()


class _Emit:
    """A scripted emit: answers in order, recording the thread and the reminder flag of each call."""

    def __init__(self, *answers: str | BaseException | None) -> None:
        self.answers = list(answers)
        self.calls: list[tuple[str, bool]] = []
        self.threads: set[int] = set()

    def __call__(self, alert: AlertRecord, *, reminder: bool) -> str | None:
        self.calls.append((alert.dedup_key, reminder))
        self.threads.add(threading.get_ident())
        answer = self.answers.pop(0) if self.answers else 'esc-default'
        if isinstance(answer, BaseException):
            raise answer
        return answer


@_needs_escalation
class TestTheEscalation:
    def test_one_record_per_incident_carrying_handles_and_counts_only(self, tmp_path: Path):
        esc_id = emit_triage_rollout_escalation(str(tmp_path), _alert(), FACTS)

        filed = _filed(tmp_path)
        assert [record['id'] for record in filed] == [esc_id]
        record = filed[0]
        assert record['task_id'] == alert_anchor(_alert().dedup_key)
        assert record['agent_role'] == AGENT_ROLE
        assert record['category'] == 'write_triage_rollout_stop'
        assert record['severity'] == 'blocking'
        assert record['level'] == 1
        detail = record['detail']
        for needle in ('report-1', 'd_points', '1.2', '3.0', 'affected_ops=7',
                       'triage_rollout.py remediation report-1', 'status', 'rearm'):
            assert needle in detail, needle
        assert OP_ID not in json.dumps(record)
        assert NOTE_TEXT not in json.dumps(record)

    def test_a_second_emit_while_open_folds_into_the_same_record(self, tmp_path: Path):
        first = emit_triage_rollout_escalation(str(tmp_path), _alert(), FACTS)
        second = emit_triage_rollout_escalation(str(tmp_path), _alert(), FACTS)

        assert first == second
        assert len(_filed(tmp_path)) == 1

    @pytest.mark.defect('review:14601:6c44897dede6')
    def test_two_different_incidents_of_one_kind_and_epoch_file_two_records(self, tmp_path: Path):
        stale = _watch(_watch_key('worker_stale'))
        audit = _watch(_watch_key('audit_stale'))

        first = emit_triage_rollout_escalation(str(tmp_path), stale, FACTS)
        second = emit_triage_rollout_escalation(str(tmp_path), audit, FACTS)

        assert first is not None and second is not None
        assert first != second
        filed = _filed(tmp_path)
        assert sorted(record['id'] for record in filed) == sorted([first, second])
        by_id = {record['id']: record['detail'] for record in filed}
        assert f'dedup_key={stale.dedup_key}' in by_id[first]
        assert f'dedup_key={audit.dedup_key}' in by_id[second]

    @pytest.mark.defect('review:14601:6c44897dede6')
    def test_a_reminder_folds_into_its_own_incident_and_a_recurrence_files_anew(self, tmp_path: Path):
        first = emit_triage_rollout_escalation(str(tmp_path), _watch(_watch_key('worker_stale')), FACTS)
        reminder = emit_triage_rollout_escalation(
            str(tmp_path), _watch(_watch_key('worker_stale')), FACTS, reminder=True,
        )
        recurrence = emit_triage_rollout_escalation(str(tmp_path), _watch(_watch_key('worker_stale', 1)), FACTS)

        assert reminder == first
        assert recurrence != first
        assert len(_filed(tmp_path)) == 2

    def test_a_watch_key_is_its_incident_prefix_and_generation(self):
        prefix = watch_alert_prefix('e1', 'worker_stale', None)

        assert prefix == 'watch:e1:worker_stale:-'
        assert watch_alert_prefix('e1', 'store_unavailable', 'write_triage') == 'watch:e1:store_unavailable:write_triage'
        assert watch_alert_key(prefix, 3) == 'watch:e1:worker_stale:-#3'
        assert watch_incident_prefix(watch_alert_key(prefix, 3)) == prefix

    def test_the_anchor_is_its_own_and_never_the_fail_open_storms(self):
        keys = [
            'stop:e1:r1', 'stop:e2:r1', 'fault:e1:untrusted_epoch', _watch_key('worker_stale'),
            _watch_key('audit_stale'), _watch_key('worker_stale', 1), _watch_key('release_mismatch', anchor='r-1'),
            _watch_key('release_mismatch', anchor='r.1'),
        ]
        anchors = {alert_anchor(key) for key in keys}

        assert len(anchors) == len(keys)
        assert all(set(anchor) <= set('abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-')
                   for anchor in anchors)
        assert all(anchor.startswith(ANCHOR_PREFIX) for anchor in anchors)
        assert FAIL_OPEN_ANCHOR not in anchors
        assert not FAIL_OPEN_ANCHOR.startswith(ANCHOR_PREFIX)


class TestDelivery:
    @pytest.mark.asyncio
    async def test_success_stamps_delivery_once(self, control: TriageControlStore):
        await control.enqueue_alert('stop:e1:r1', AlertKind.STOP, 'e1', 'r1', at=T0)
        emit = _Emit('esc-1')

        first = await deliver_due_alerts(control, emit, T0, CONFIG)
        again = await deliver_due_alerts(control, emit, T0 + timedelta(minutes=5), CONFIG)

        assert (first.delivered, again.delivered) == (1, 0)
        assert emit.calls == [('stop:e1:r1', False)]
        [record] = await control.alerts(limit=4)
        assert (record.escalation_id, record.delivered_at, record.attempts) == ('esc-1', T0, 1)

    @pytest.mark.asyncio
    async def test_a_failure_stays_visible_and_backs_off_exponentially_to_the_cap(
        self, control: TriageControlStore,
    ):
        config = TriageRolloutConfig(alert_retry_max_seconds=200)
        await control.enqueue_alert('fault:e1:x', AlertKind.FAULT, 'e1', None, at=T0)
        emit = _Emit(None, RuntimeError('queue down'), None, None)
        now = T0
        gaps = []
        for _ in range(4):
            report = await deliver_due_alerts(control, emit, now, config)
            assert report.failed == 1
            [record] = await control.alerts(limit=4)
            gaps.append((record.next_attempt_at - now).total_seconds())
            assert await deliver_due_alerts(control, emit, now + timedelta(seconds=1), config) == DeliveryReport()
            now = record.next_attempt_at

        assert gaps == [60, 120, 200, 200]
        [record] = await control.alerts(limit=4)
        assert record.delivered_at is None
        assert record.attempts == 4
        assert len(emit.calls) == 4
        failures = await control.alerts(limit=4)
        assert failures[0].last_error == 'NoEscalationId'

    @pytest.mark.asyncio
    async def test_a_raised_exception_is_recorded_by_class_name(self, control: TriageControlStore):
        await control.enqueue_alert('fault:e1:x', AlertKind.FAULT, 'e1', None, at=T0)

        await deliver_due_alerts(control, _Emit(RuntimeError(NOTE_TEXT)), T0, CONFIG)

        [record] = await control.alerts(limit=4)
        assert record.last_error == 'RuntimeError'
        assert record.delivered_at is None

    @pytest.mark.asyncio
    async def test_a_standing_incident_is_reminded_at_most_once_per_reminder_period(
        self, control: TriageControlStore,
    ):
        await control.enqueue_alert('stop:e1:r1', AlertKind.STOP, 'e1', 'r1', at=T0)
        emit = _Emit('esc-1', 'esc-1', 'esc-1')
        await deliver_due_alerts(control, emit, T0, CONFIG)
        period = timedelta(hours=CONFIG.alert_reminder_hours)

        early = await deliver_due_alerts(control, emit, T0 + period - timedelta(minutes=1), CONFIG)
        due = await deliver_due_alerts(control, emit, T0 + period, CONFIG)
        twice = await deliver_due_alerts(control, emit, T0 + period + timedelta(hours=1), CONFIG)

        assert (early.reminded, due.reminded, twice.reminded) == (0, 1, 0)
        assert emit.calls == [('stop:e1:r1', False), ('stop:e1:r1', True)]

    @pytest.mark.asyncio
    async def test_a_cleared_incident_is_never_reminded(self, control: TriageControlStore):
        await control.enqueue_alert('stop:e1:r1', AlertKind.STOP, 'e1', 'r1', at=T0)
        emit = _Emit('esc-1')
        await deliver_due_alerts(control, emit, T0, CONFIG)
        later = T0 + timedelta(hours=CONFIG.alert_reminder_hours + 1)

        report = await deliver_due_alerts(control, emit, later, CONFIG, standing=lambda alert: False)

        assert report.reminded == 0
        assert len(emit.calls) == 1
        assert await deliver_due_alerts(control, emit, later + timedelta(days=3), CONFIG) == DeliveryReport()


class TestNeverRaisesAndRunsOffTheLoop:
    @pytest.mark.asyncio
    async def test_filing_runs_on_a_worker_thread(self, control: TriageControlStore):
        await control.enqueue_alert('stop:e1:r1', AlertKind.STOP, 'e1', 'r1', at=T0)
        emit = _Emit('esc-1')

        await deliver_due_alerts(control, emit, T0, CONFIG)

        assert emit.threads and threading.get_ident() not in emit.threads

    @pytest.mark.asyncio
    @pytest.mark.timing(reason='the filing timeout cutting a hung filer is the behaviour under test')
    async def test_a_hanging_filer_is_cut_by_the_timeout(self, control: TriageControlStore):
        await control.enqueue_alert('stop:e1:r1', AlertKind.STOP, 'e1', 'r1', at=T0)
        release = threading.Event()

        def _hang(alert: AlertRecord, *, reminder: bool) -> str | None:
            release.wait()
            return 'esc-late'

        try:
            report = await deliver_due_alerts(control, _hang, T0, CONFIG, filing_timeout_s=0.1)
            filer_still_hung = not release.is_set()
        finally:
            release.set()

        assert filer_still_hung
        assert report.failed == 1
        [record] = await control.alerts(limit=4)
        assert record.last_error == 'TimeoutError'

    @pytest.mark.asyncio
    async def test_an_unavailable_control_store_is_reported_not_raised(self, control: TriageControlStore):
        await control.close()

        report = await deliver_due_alerts(control, _Emit('esc-1'), T0, CONFIG)

        assert report.store_unavailable is True
