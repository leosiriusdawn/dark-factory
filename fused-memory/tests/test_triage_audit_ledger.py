"""The audit's own durable, text-free, owner-only state (PRD plans/write-triage-shadow-prd.md §4, leaf ε).

``maintenance/triage_audit_ledger.py::AuditLedger`` over a real
``write_triage_audit.db`` in a tmp data dir: receipts, readings, the daily
call budget, reader route health, run heartbeats and reader proofs. Pair text lives only in
the trial store; the needle scan below proves none reaches this file.
"""

from __future__ import annotations

import json
import os
import sqlite3
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _triage_audit_fixtures import CHILD_TEXT, LOSS_SPAN, PARENT_TEXT, ReplayReaderCall

from fused_memory.config.triage_audit import TriageAuditConfig
from fused_memory.maintenance.triage_audit_ledger import (
    AUDIT_LEDGER_FILENAME,
    SCHEMA_VERSION,
    AuditKey,
    AuditLedger,
    AuditLedgerFault,
    AuditLedgerUnavailable,
    GapKind,
    QueueSummary,
    RouteState,
    RunOutcome,
    ledger_path,
)
from fused_memory.maintenance.triage_readers import (
    Question,
    ReaderFault,
    ReaderId,
    ReaderItem,
    ReaderOutcome,
    ReaderRoute,
    ask_reader,
)

# Medium: sqlite on tmp.
pytestmark = pytest.mark.medium

T0 = datetime(2026, 12, 20, 9, 0, tzinfo=UTC)
EPOCH = 'epoch-1'
CONFIG = TriageAuditConfig(
    daily_call_cap=5, pending_capacity=4, latch_after_failures=3, receipt_deadline_hours=72.0,
)
DIGEST_A = 'a' * 64
DIGEST_B = 'b' * 64


def key(item: str, reader: ReaderId = ReaderId.OPUS, question: Question = Question.HARM) -> AuditKey:
    return AuditKey(item_id=item, reader=reader, question=question)


@pytest.fixture
def data_dir(tmp_path: Path) -> Path:
    return tmp_path / 'data'


@pytest.fixture
def ledger(data_dir: Path):
    opened = AuditLedger(ledger_path(data_dir), config=CONFIG)
    yield opened
    opened.close()


async def harm_outcome(item_id: str) -> ReaderOutcome:
    """A real HARM reading of the synthetic pair, as ask_reader builds it."""
    route = ReaderRoute(
        reader=ReaderId.OPUS, base_url='http://127.0.0.1:8787', api_key='synthetic-key',
        call_timeout_seconds=5.0, throttle_floor_seconds=60.0,
    )
    item = ReaderItem(item_id=item_id, child_text=CHILD_TEXT, parent_text=PARENT_TEXT)
    outcome = await ask_reader(route, Question.HARM, item, call=ReplayReaderCall.answering('opus'))
    assert outcome.reading is not None, outcome
    return outcome


def throttled(item_id: str) -> ReaderOutcome:
    return ReaderOutcome(
        reader=ReaderId.OPUS, question=Question.HARM, item_id=item_id,
        fault=ReaderFault.THROTTLED, retry_after=90.0,
    )


class TestOwnerOnlyFile:
    def test_it_is_created_owner_only_at_the_named_path(self, data_dir: Path, ledger: AuditLedger):
        path = data_dir / AUDIT_LEDGER_FILENAME
        assert ledger_path(data_dir) == path
        assert path.stat().st_mode & 0o777 == 0o600
        with sqlite3.connect(path) as raw:
            assert raw.execute('PRAGMA user_version').fetchone()[0] == SCHEMA_VERSION == 2

    def test_a_group_readable_file_is_refused(self, data_dir: Path):
        data_dir.mkdir()
        path = ledger_path(data_dir)
        path.touch(mode=0o640)
        os.chmod(path, 0o640)
        with pytest.raises(AuditLedgerUnavailable) as refused:
            AuditLedger(path, config=CONFIG)
        assert refused.value.reason is AuditLedgerFault.PERMISSIONS

    def test_a_group_readable_sibling_is_refused(self, data_dir: Path, ledger: AuditLedger):
        ledger.close()
        wal = data_dir / f'{AUDIT_LEDGER_FILENAME}-wal'
        wal.touch()
        os.chmod(wal, 0o644)
        with pytest.raises(AuditLedgerUnavailable) as refused:
            AuditLedger(ledger_path(data_dir), config=CONFIG)
        assert refused.value.reason is AuditLedgerFault.PERMISSIONS

    def test_a_newer_schema_version_is_refused_and_left_alone(self, data_dir: Path, ledger: AuditLedger):
        ledger.close()
        path = ledger_path(data_dir)
        with sqlite3.connect(path) as raw:
            raw.execute(f'PRAGMA user_version = {SCHEMA_VERSION + 1}')
        with pytest.raises(AuditLedgerUnavailable) as refused:
            AuditLedger(path, config=CONFIG)
        assert refused.value.reason is AuditLedgerFault.SCHEMA_MISMATCH
        with sqlite3.connect(path) as raw:
            assert raw.execute('PRAGMA user_version').fetchone()[0] == SCHEMA_VERSION + 1

    def test_a_foreign_unversioned_database_is_refused(self, data_dir: Path):
        data_dir.mkdir()
        path = ledger_path(data_dir)
        with sqlite3.connect(path) as raw:
            raw.execute('CREATE TABLE something_else (x)')
        os.chmod(path, 0o600)
        with pytest.raises(AuditLedgerUnavailable) as refused:
            AuditLedger(path, config=CONFIG)
        assert refused.value.reason is AuditLedgerFault.SCHEMA_MISMATCH


class TestReceipts:
    def test_each_key_is_enrolled_once_with_its_deadline(self, ledger: AuditLedger):
        report = ledger.enroll(EPOCH, [key('i1'), key('i2', ReaderId.ASTRA)], at=T0)
        again = ledger.enroll(EPOCH, [key('i1'), key('i2', ReaderId.ASTRA)], at=T0 + timedelta(hours=1))

        assert (report.enrolled, report.already, report.shed) == (2, 0, 0)
        assert (again.enrolled, again.already, again.shed) == (0, 2, 0)
        due = ledger.due(EPOCH, at=T0)
        assert [d.key for d in due] == [key('i1'), key('i2', ReaderId.ASTRA)]
        assert {d.first_seen_at for d in due} == {T0}
        assert {d.due_by for d in due} == {T0 + timedelta(hours=72)}
        assert not any(d.overdue for d in due)
        assert all(d.overdue for d in ledger.due(EPOCH, at=T0 + timedelta(hours=73)))

    def test_epochs_are_kept_apart(self, ledger: AuditLedger):
        ledger.enroll(EPOCH, [key('i1')], at=T0)
        ledger.enroll('epoch-2', [key('i1')], at=T0)
        assert [d.key for d in ledger.due('epoch-2', at=T0)] == [key('i1')]
        assert len(ledger.due(EPOCH, at=T0)) == 1

    def test_items_past_pending_capacity_are_shed_as_a_visible_gap(self, ledger: AuditLedger):
        report = ledger.enroll(EPOCH, [key(f'i{n}') for n in range(6)], at=T0)

        assert (report.enrolled, report.shed) == (4, 2)
        assert [d.key.item_id for d in ledger.due(EPOCH, at=T0)] == ['i0', 'i1', 'i2', 'i3']
        assert ledger.gaps(EPOCH) == {GapKind.AUDIT_SHED: 2}

    @pytest.mark.asyncio
    async def test_an_answered_item_frees_its_place(self, ledger: AuditLedger):
        ledger.enroll(EPOCH, [key(f'i{n}') for n in range(4)], at=T0)
        ledger.record_reading(EPOCH, key('i0'), rendering_digest=None, outcome=await harm_outcome('i0'), at=T0)

        report = ledger.enroll(EPOCH, [key('i4')], at=T0)
        assert (report.enrolled, report.shed) == (1, 0)

    @pytest.mark.defect('review:14599:81992db4d7d0')
    def test_capacity_counts_each_epochs_open_receipts_only(self, ledger: AuditLedger):
        ledger.enroll(EPOCH, [key(f'i{n}') for n in range(4)], at=T0)

        report = ledger.enroll('epoch-2', [key('j0')], at=T0)

        assert (report.enrolled, report.shed) == (1, 0)
        assert [d.key for d in ledger.due('epoch-2', at=T0)] == [key('j0')]

    @pytest.mark.asyncio
    @pytest.mark.defect('review:14599:81992db4d7d0')
    async def test_enroll_reports_the_keys_it_holds(self, ledger: AuditLedger):
        keys = [key(f'i{n}') for n in range(6)]

        first = ledger.enroll(EPOCH, keys, at=T0)
        again = ledger.enroll(EPOCH, keys, at=T0)

        assert first.askable == frozenset(keys[:4])
        assert again.askable == frozenset(keys[:4])
        assert (again.enrolled, again.already, again.shed) == (0, 4, 2)

        ledger.record_reading(EPOCH, key('i0'), rendering_digest=None, outcome=await harm_outcome('i0'), at=T0)
        third = ledger.enroll(EPOCH, keys, at=T0)
        assert key('i0') in third.askable, 'an answered key is still held'
        assert third.askable == frozenset(keys[:5])
        assert (third.enrolled, third.shed) == (1, 1)

    @pytest.mark.asyncio
    @pytest.mark.defect('review:14599:81992db4d7d0')
    async def test_withdraw_retires_open_receipts_not_kept(self, ledger: AuditLedger):
        ledger.enroll(EPOCH, [key(f'i{n}') for n in range(4)], at=T0)
        ledger.enroll('epoch-2', [key('i2')], at=T0)
        answered = await harm_outcome('i0')
        ledger.record_reading(EPOCH, key('i0'), rendering_digest=None, outcome=answered, at=T0)

        withdrawn = ledger.withdraw(EPOCH, keep=[key('i1')], at=T0)

        assert withdrawn == 2, 'i2 and i3: open and not kept'
        assert [d.key for d in ledger.due(EPOCH, at=T0)] == [key('i1')]
        assert [r.key for r in ledger.readings(EPOCH)] == [key('i0')], 'an answered key is untouched'
        assert [d.key for d in ledger.due('epoch-2', at=T0)] == [key('i2')], 'another epoch is untouched'
        with pytest.raises(LookupError):
            ledger.record_reading(EPOCH, key('i2'), rendering_digest=None, outcome=throttled('i2'), at=T0)

        # The withdrawn keys freed their places: three new ones fit beside i1.
        fresh = ledger.enroll(EPOCH, [key('i4'), key('i5'), key('i6')], at=T0)
        assert (fresh.enrolled, fresh.shed) == (3, 0)
        full = ledger.enroll(EPOCH, [key('i0'), key('i2')], at=T0)
        assert full.askable == frozenset({key('i0')}), 'a withdrawn key is not held'
        assert (full.already, full.shed) == (1, 1)

        ledger.withdraw(EPOCH, keep=[key('i1'), key('i4'), key('i5')], at=T0)
        reopened = ledger.enroll(EPOCH, [key('i2')], at=T0)
        assert (reopened.enrolled, reopened.shed) == (1, 0)
        assert reopened.askable == frozenset({key('i2')})
        assert key('i2') in {d.key for d in ledger.due(EPOCH, at=T0)}

    @pytest.mark.defect('review:14599:81992db4d7d0')
    def test_queue_summary_counts_due_overdue_gaps_and_withdrawn(self, ledger: AuditLedger):
        ledger.enroll(EPOCH, [key(f'i{n}') for n in range(6)], at=T0)
        ledger.record_reading(EPOCH, key('i1'), rendering_digest=None, outcome=throttled('i1'), at=T0)
        ledger.withdraw(EPOCH, keep=[key(f'i{n}') for n in (0, 1, 2, 4, 5)], at=T0)
        ledger.enroll('epoch-2', [key('j0')], at=T0)

        on_time = ledger.queue_summary(EPOCH, at=T0)
        late = ledger.queue_summary(EPOCH, at=T0 + timedelta(hours=73))

        assert (on_time.due, on_time.overdue, on_time.overdue_items) == (3, 0, frozenset())
        assert late.due == late.overdue == 3
        assert late.overdue_items == frozenset({'i0', 'i1', 'i2'})
        assert late.gaps == {GapKind.AUDIT_SHED: 2}
        assert late.faults == {ReaderFault.THROTTLED: 1}
        assert (late.withdrawn, late.exhausted) == (1, 0)
        record = late.as_record()
        assert json.loads(json.dumps(record)) == record == {
            'due': 3, 'overdue': 3, 'gaps': {'audit_shed': 2}, 'faults': {'throttled': 1},
            'exhausted': 0, 'withdrawn': 1,
        }
        assert ledger.queue_summary('epoch-none', at=T0).as_record() == {
            'due': 0, 'overdue': 0, 'gaps': {}, 'faults': {}, 'exhausted': 0, 'withdrawn': 0,
        }

    @pytest.mark.asyncio
    @pytest.mark.defect('followup:14599:esc-14599-1-defects')
    async def test_a_key_shed_on_every_enrol_is_one_gap_until_it_is_held(self, ledger: AuditLedger):
        keys = [key(f'i{n}') for n in range(6)]
        for _ in range(3):
            ledger.enroll(EPOCH, keys, at=T0)

        assert ledger.gaps(EPOCH) == {GapKind.AUDIT_SHED: 2}, 'i4 and i5, however often they were shed'
        assert ledger.queue_summary(EPOCH, at=T0).as_record()['gaps'] == {'audit_shed': 2}
        with pytest.raises(LookupError):
            ledger.record_reading(EPOCH, key('i5'), rendering_digest=None, outcome=await harm_outcome('i5'), at=T0)

        ledger.record_reading(EPOCH, key('i0'), rendering_digest=None, outcome=await harm_outcome('i0'), at=T0)
        ledger.enroll(EPOCH, keys, at=T0)
        assert key('i4') in {d.key for d in ledger.due(EPOCH, at=T0)}
        assert ledger.gaps(EPOCH) == {GapKind.AUDIT_SHED: 1}

        ledger.record_reading(EPOCH, key('i1'), rendering_digest=None, outcome=await harm_outcome('i1'), at=T0)
        ledger.enroll(EPOCH, keys, at=T0)
        assert key('i5') in {d.key for d in ledger.due(EPOCH, at=T0)}
        assert ledger.gaps(EPOCH) == {}

    @pytest.mark.defect('followup:14599:esc-14599-1-defects')
    def test_a_shed_key_whose_member_leaves_is_no_longer_a_gap(self, ledger: AuditLedger):
        ledger.enroll(EPOCH, [key(f'i{n}') for n in range(6)], at=T0)

        withdrawn = ledger.withdraw(EPOCH, keep=[key(f'i{n}') for n in range(5)], at=T0)

        assert withdrawn == 1, 'i5: shed and not kept'
        assert ledger.gaps(EPOCH) == {GapKind.AUDIT_SHED: 1}
        assert ledger.queue_summary(EPOCH, at=T0).withdrawn == 1

        again = ledger.enroll(EPOCH, [key('i5')], at=T0)
        assert again.shed == 1, 'still no room'
        assert ledger.gaps(EPOCH) == {GapKind.AUDIT_SHED: 2}

    def test_the_empty_summary_is_what_an_epoch_without_receipts_reads(self, ledger: AuditLedger):
        """``status`` reports QueueSummary.empty() when no epoch is live: it must match a real read."""
        ledger.enroll(EPOCH, [key('i0')], at=T0)

        read = ledger.queue_summary('epoch-none', at=T0)

        assert QueueSummary.empty() == read
        assert QueueSummary.empty().as_record() == read.as_record()


class TestReadings:
    @pytest.mark.asyncio
    async def test_a_reading_answers_its_item(self, ledger: AuditLedger):
        ledger.enroll(EPOCH, [key('i1'), key('i2')], at=T0)
        outcome = await harm_outcome('i1')
        ledger.record_reading(EPOCH, key('i1'), rendering_digest=None, outcome=outcome, at=T0)

        assert [d.key for d in ledger.due(EPOCH, at=T0)] == [key('i2')]
        [stored] = ledger.readings(EPOCH)
        assert stored.key == key('i1')
        assert stored.record == outcome.as_record()
        assert stored.rendering_digest is None
        assert stored.at == T0

    @pytest.mark.asyncio
    async def test_the_latest_reading_carries_its_rendering_digest(self, ledger: AuditLedger):
        rendered = key('i1', question=Question.RENDERED)
        ledger.enroll(EPOCH, [rendered], at=T0)
        first = await harm_outcome('i1')
        ledger.record_reading(EPOCH, rendered, rendering_digest=DIGEST_A, outcome=first, at=T0)
        ledger.record_reading(
            EPOCH, rendered, rendering_digest=DIGEST_B, outcome=first, at=T0 + timedelta(minutes=5),
        )

        [stored] = ledger.readings(EPOCH)
        assert stored.rendering_digest == DIGEST_B
        assert stored.at == T0 + timedelta(minutes=5)

    @pytest.mark.asyncio
    async def test_a_fault_is_recorded_but_answers_nothing(self, ledger: AuditLedger):
        ledger.enroll(EPOCH, [key('i1')], at=T0)
        ledger.record_reading(EPOCH, key('i1'), rendering_digest=None, outcome=throttled('i1'), at=T0)

        assert [d.key for d in ledger.due(EPOCH, at=T0)] == [key('i1')]
        assert ledger.readings(EPOCH) == ()
        assert ledger.fault_counts(EPOCH) == {ReaderFault.THROTTLED: 1}

        good = await harm_outcome('i1')
        ledger.record_reading(EPOCH, key('i1'), rendering_digest=None, outcome=good, at=T0)
        ledger.record_reading(EPOCH, key('i1'), rendering_digest=None, outcome=throttled('i1'), at=T0)
        [stored] = ledger.readings(EPOCH)
        assert stored.record == good.as_record()

    @pytest.mark.asyncio
    async def test_a_reading_for_an_unenrolled_item_is_refused(self, ledger: AuditLedger):
        with pytest.raises(LookupError):
            ledger.record_reading(EPOCH, key('ghost'), rendering_digest=None, outcome=throttled('ghost'), at=T0)

    @pytest.mark.asyncio
    async def test_no_pair_text_reaches_the_file(self, data_dir: Path, ledger: AuditLedger):
        ledger.enroll(EPOCH, [key('i1'), key('i2', ReaderId.ASTRA)], at=T0)
        ledger.record_reading(EPOCH, key('i1'), rendering_digest=DIGEST_A, outcome=await harm_outcome('i1'), at=T0)
        ledger.begin_run('run-1', at=T0)
        ledger.finish_run('run-1', RunOutcome.COMPLETED, {'calls': 1}, at=T0)

        files = [p for p in data_dir.iterdir() if p.name.startswith(AUDIT_LEDGER_FILENAME)]
        assert files
        blob = b''.join(p.read_bytes() for p in files)
        for needle in (PARENT_TEXT, CHILD_TEXT, LOSS_SPAN, 'keyctl', 'signing key'):
            assert needle.encode('utf-8') not in blob, needle


def answer_fault(item_id: str, fault: ReaderFault = ReaderFault.INVALID_EVIDENCE) -> ReaderOutcome:
    return ReaderOutcome(reader=ReaderId.OPUS, question=Question.HARM, item_id=item_id, fault=fault)


@pytest.fixture
def limited(data_dir: Path):
    """A ledger that exhausts a key at its second answer fault."""
    opened = AuditLedger(ledger_path(data_dir), config=CONFIG.model_copy(update={'answer_fault_limit': 2}))
    yield opened
    opened.close()


class TestAnswerFaults:
    @pytest.mark.defect('review:14599:c163d0b95146')
    @pytest.mark.parametrize('faults', [
        (ReaderFault.INVALID_EVIDENCE, ReaderFault.INVALID_EVIDENCE),
        (ReaderFault.MALFORMED, ReaderFault.INCOMPLETE),
    ])
    def test_answer_faults_exhaust_a_key_at_the_limit(self, limited: AuditLedger, faults):
        keys = [key(f'i{n}') for n in range(4)]
        limited.enroll(EPOCH, keys, at=T0)
        for fault in faults:
            limited.record_reading(EPOCH, key('i0'), rendering_digest=None, outcome=answer_fault('i0', fault), at=T0)

        assert key('i0') not in {d.key for d in limited.due(EPOCH, at=T0)}
        again = limited.enroll(EPOCH, [*keys, key('i4')], at=T0)
        assert key('i0') not in again.askable
        assert (again.enrolled, again.already, again.shed) == (1, 4, 0), 'its place is freed for i4'
        with pytest.raises(LookupError):
            limited.record_reading(
                EPOCH, key('i0'), rendering_digest=None, outcome=answer_fault('i0'), at=T0,
            )
        assert limited.queue_summary(EPOCH, at=T0).exhausted == 1

    @pytest.mark.defect('review:14599:c163d0b95146')
    def test_route_faults_never_exhaust_a_key(self, limited: AuditLedger):
        limited.enroll(EPOCH, [key('i0')], at=T0)
        for _ in range(3):
            limited.record_reading(EPOCH, key('i0'), rendering_digest=None, outcome=throttled('i0'), at=T0)

        assert [d.key for d in limited.due(EPOCH, at=T0)] == [key('i0')]
        assert limited.queue_summary(EPOCH, at=T0).exhausted == 0

    @pytest.mark.asyncio
    @pytest.mark.defect('review:14599:c163d0b95146')
    async def test_a_stale_rendered_reask_that_keeps_faulting_is_exhausted(self, limited: AuditLedger):
        rendered = key('i0', question=Question.RENDERED)
        limited.enroll(EPOCH, [rendered], at=T0)
        answered = await harm_outcome('i0')
        limited.record_reading(EPOCH, rendered, rendering_digest=DIGEST_A, outcome=answered, at=T0)
        for _ in range(2):
            limited.record_reading(EPOCH, rendered, rendering_digest=DIGEST_B, outcome=answer_fault('i0'), at=T0)

        assert limited.queue_summary(EPOCH, at=T0).exhausted == 1
        assert rendered not in limited.enroll(EPOCH, [rendered], at=T0).askable
        [stored] = limited.readings(EPOCH)
        assert (stored.key, stored.rendering_digest) == (rendered, DIGEST_A)
        assert stored.record == answered.as_record()


class TestDailyCallBudget:
    def test_calls_are_counted_per_utc_day_across_readers(self, ledger: AuditLedger):
        assert ledger.calls_left(T0) == 5
        for n in range(5):
            reader = ReaderId.OPUS if n % 2 else ReaderId.ASTRA
            assert ledger.charge_call(reader, at=T0 + timedelta(minutes=n))
        assert ledger.calls_left(T0) == 0
        assert not ledger.charge_call(ReaderId.OPUS, at=T0)
        assert ledger.calls_left(T0) == 0

    def test_the_budget_resets_at_utc_midnight(self, ledger: AuditLedger):
        late = datetime(2026, 12, 20, 23, 59, tzinfo=UTC)
        for _ in range(5):
            ledger.charge_call(ReaderId.OPUS, at=late)
        assert ledger.calls_left(late) == 0
        assert ledger.calls_left(datetime(2026, 12, 21, 0, 0, tzinfo=UTC)) == 5

    def test_a_naive_time_is_refused(self, ledger: AuditLedger):
        with pytest.raises(ValueError):
            ledger.charge_call(ReaderId.OPUS, at=datetime(2026, 12, 20, 9, 0))


class TestRouteHealth:
    def test_an_unseen_route_is_open(self, ledger: AuditLedger):
        health = ledger.route_health(ReaderId.ASTRA, at=T0)
        assert health.state is RouteState.OPEN
        assert health.consecutive_failures == 0

    def test_a_throttle_backs_off_until_its_retry_after(self, ledger: AuditLedger):
        ledger.record_fault(ReaderId.OPUS, ReaderFault.THROTTLED, retry_after=90.0, at=T0)

        health = ledger.route_health(ReaderId.OPUS, at=T0 + timedelta(seconds=30))
        assert health.state is RouteState.BACKING_OFF
        assert health.backing_off_until == T0 + timedelta(seconds=90)
        assert health.consecutive_failures == 1
        assert health.last_fault is ReaderFault.THROTTLED
        assert ledger.route_health(ReaderId.OPUS, at=T0 + timedelta(seconds=91)).state is RouteState.OPEN
        assert ledger.route_health(ReaderId.ASTRA, at=T0).state is RouteState.OPEN

    def test_a_success_resets_the_failures(self, ledger: AuditLedger):
        ledger.record_fault(ReaderId.OPUS, ReaderFault.LATE, retry_after=None, at=T0)
        ledger.record_fault(ReaderId.OPUS, ReaderFault.LATE, retry_after=None, at=T0)
        ledger.record_success(ReaderId.OPUS, at=T0)
        ledger.record_fault(ReaderId.OPUS, ReaderFault.LATE, retry_after=None, at=T0)

        health = ledger.route_health(ReaderId.OPUS, at=T0)
        assert (health.state, health.consecutive_failures) == (RouteState.OPEN, 1)

    def test_consecutive_failures_latch_until_cleared(self, ledger: AuditLedger):
        for _ in range(3):
            ledger.record_fault(ReaderId.ASTRA, ReaderFault.AUTHENTICATION, retry_after=None, at=T0)

        assert ledger.route_health(ReaderId.ASTRA, at=T0 + timedelta(days=3)).state is RouteState.LATCHED
        ledger.record_success(ReaderId.ASTRA, at=T0)
        assert ledger.route_health(ReaderId.ASTRA, at=T0).state is RouteState.LATCHED

        ledger.clear_latch(ReaderId.ASTRA)
        health = ledger.route_health(ReaderId.ASTRA, at=T0)
        assert (health.state, health.consecutive_failures) == (RouteState.OPEN, 0)

    def test_a_plan_cap_backs_off_and_never_counts_toward_the_latch(self, ledger: AuditLedger):
        # Leo's rule (shared/src/shared/cli_invoke.py): a plan's cap is waited out, never a failure.
        ledger.record_fault(ReaderId.OPUS, ReaderFault.LATE, retry_after=None, at=T0)
        for _ in range(CONFIG.latch_after_failures + 2):
            ledger.record_plan_cap(ReaderId.OPUS, retry_after=90.0, at=T0)

        health = ledger.route_health(ReaderId.OPUS, at=T0 + timedelta(seconds=30))
        assert health.state is RouteState.BACKING_OFF
        assert health.backing_off_until == T0 + timedelta(seconds=90)
        assert health.consecutive_failures == 1, 'only the earlier LATE fault counts'
        assert health.last_fault is ReaderFault.PLAN_CAPPED
        assert ledger.route_health(ReaderId.OPUS, at=T0 + timedelta(seconds=91)).state is RouteState.OPEN
        assert ledger.route_health(ReaderId.ASTRA, at=T0).state is RouteState.OPEN

    def test_a_success_clears_a_plan_caps_back_off(self, ledger: AuditLedger):
        ledger.record_plan_cap(ReaderId.ASTRA, retry_after=90.0, at=T0)
        ledger.record_success(ReaderId.ASTRA, at=T0 + timedelta(seconds=1))

        health = ledger.route_health(ReaderId.ASTRA, at=T0 + timedelta(seconds=2))
        assert health.state is RouteState.OPEN
        assert health.backing_off_until is None
        assert health.consecutive_failures == 0

    def test_a_plan_cap_leaves_a_latch_in_place(self, ledger: AuditLedger):
        for _ in range(CONFIG.latch_after_failures):
            ledger.record_fault(ReaderId.ASTRA, ReaderFault.AUTHENTICATION, retry_after=None, at=T0)

        ledger.record_plan_cap(ReaderId.ASTRA, retry_after=90.0, at=T0)

        health = ledger.route_health(ReaderId.ASTRA, at=T0 + timedelta(days=1))
        assert health.state is RouteState.LATCHED
        assert health.consecutive_failures == CONFIG.latch_after_failures


class TestRunHeartbeats:
    def test_runs_are_readable_newest_first(self, ledger: AuditLedger):
        ledger.begin_run('run-1', at=T0)
        ledger.finish_run('run-1', RunOutcome.DISABLED, {}, at=T0 + timedelta(seconds=1))
        ledger.begin_run('run-2', at=T0 + timedelta(hours=1))
        ledger.finish_run('run-2', RunOutcome.COMPLETED, {'calls': 3, 'readings': 2}, at=T0 + timedelta(hours=2))

        second, first = ledger.last_runs(limit=5)
        assert (second.run_id, second.outcome, second.counts) == ('run-2', RunOutcome.COMPLETED, {'calls': 3, 'readings': 2})
        assert (second.started_at, second.finished_at) == (T0 + timedelta(hours=1), T0 + timedelta(hours=2))
        assert (first.run_id, first.outcome) == ('run-1', RunOutcome.DISABLED)
        assert len(ledger.last_runs(limit=1)) == 1

    def test_an_unfinished_run_is_visible_from_a_second_connection(self, data_dir: Path, ledger: AuditLedger):
        ledger.begin_run('run-1', at=T0)
        other = AuditLedger(ledger_path(data_dir), config=CONFIG)
        try:
            [run] = other.last_runs(limit=5)
            assert (run.run_id, run.finished_at, run.outcome) == ('run-1', None, None)
        finally:
            other.close()

    def test_finishing_an_unknown_or_finished_run_is_refused(self, ledger: AuditLedger):
        with pytest.raises(LookupError):
            ledger.finish_run('ghost', RunOutcome.FAILED, {}, at=T0)
        ledger.begin_run('run-1', at=T0)
        ledger.finish_run('run-1', RunOutcome.IDLE, {}, at=T0)
        with pytest.raises(LookupError):
            ledger.finish_run('run-1', RunOutcome.IDLE, {}, at=T0)

    def test_every_outcome_is_persisted_as_its_value(self, data_dir: Path, ledger: AuditLedger):
        for n, outcome in enumerate(RunOutcome):
            ledger.begin_run(f'run-{n}', at=T0)
            ledger.finish_run(f'run-{n}', outcome, {}, at=T0)
        with sqlite3.connect(ledger_path(data_dir)) as raw:
            stored = {row[0] for row in raw.execute('SELECT outcome FROM audit_runs')}
        assert stored == {outcome.value for outcome in RunOutcome}
        assert {o.value for o in RunOutcome} == {
            'completed', 'idle', 'disabled', 'deadline', 'budget_exhausted', 'refused', 'failed',
        }


class TestReaderProofs:
    """What a baseline's audit run proves of a reader: that it answered, in that epoch, at that time."""

    def test_a_proof_is_read_back_and_a_later_one_replaces_its_time(self, ledger: AuditLedger):
        later = T0 + timedelta(hours=6)
        ledger.record_reader_proof(EPOCH, ReaderId.OPUS, at=T0)
        ledger.record_reader_proof(EPOCH, ReaderId.ASTRA, at=T0)
        assert ledger.reader_proofs(EPOCH) == {ReaderId.OPUS: T0, ReaderId.ASTRA: T0}

        ledger.record_reader_proof(EPOCH, ReaderId.OPUS, at=later)

        assert ledger.reader_proofs(EPOCH) == {ReaderId.OPUS: later, ReaderId.ASTRA: T0}

    def test_epochs_are_kept_apart(self, ledger: AuditLedger):
        ledger.record_reader_proof(EPOCH, ReaderId.OPUS, at=T0)
        ledger.record_reader_proof('epoch-2', ReaderId.ASTRA, at=T0)

        assert ledger.reader_proofs(EPOCH) == {ReaderId.OPUS: T0}
        assert ledger.reader_proofs('epoch-none') == {}

    def test_a_proof_is_no_receipt_and_no_reading(self, ledger: AuditLedger):
        ledger.record_reader_proof(EPOCH, ReaderId.OPUS, at=T0)

        assert ledger.readings(EPOCH) == ()
        assert ledger.queue_summary(EPOCH, at=T0) == QueueSummary.empty()

    def test_a_proof_survives_close_and_reopen(self, data_dir: Path, ledger: AuditLedger):
        ledger.record_reader_proof(EPOCH, ReaderId.OPUS, at=T0)
        ledger.close()

        reopened = AuditLedger(ledger_path(data_dir), config=CONFIG)
        try:
            assert reopened.reader_proofs(EPOCH) == {ReaderId.OPUS: T0}
        finally:
            reopened.close()

    def test_a_naive_time_is_refused(self, ledger: AuditLedger):
        with pytest.raises(ValueError):
            ledger.record_reader_proof(EPOCH, ReaderId.OPUS, at=datetime(2026, 12, 20, 9, 0))


def _downgrade_to_v1(path: Path) -> None:
    """Take a current file back to version 1: drop what version 2 added."""
    with closing(sqlite3.connect(path)) as raw:
        raw.execute('DROP TABLE reader_proofs')
        raw.execute('PRAGMA user_version = 1')
        raw.commit()


def _file_shape(path: Path) -> set[tuple[str, str, str | None]]:
    """The version and every table and index of the file, as sqlite stores their definitions."""
    with closing(sqlite3.connect(path)) as raw:
        objects = raw.execute('SELECT type, name, sql FROM sqlite_master').fetchall()
        version = raw.execute('PRAGMA user_version').fetchone()[0]
    return {('version', str(version), None), *objects}


class TestSchemaUpgrade:
    """A version-1 file, which the live host already has, gains the proofs in place when it opens."""

    @pytest.mark.asyncio
    async def test_a_version_1_file_opens_with_its_records_unchanged(self, data_dir: Path, ledger: AuditLedger):
        ledger.enroll(EPOCH, [key('i1'), key('i2')], at=T0)
        ledger.record_reading(EPOCH, key('i1'), rendering_digest=DIGEST_A, outcome=await harm_outcome('i1'), at=T0)
        ledger.begin_run('run-1', at=T0)
        ledger.finish_run('run-1', RunOutcome.COMPLETED, {'calls': 1}, at=T0)
        for _ in range(CONFIG.latch_after_failures):
            ledger.record_fault(ReaderId.ASTRA, ReaderFault.LATE, retry_after=None, at=T0)

        def held(opened: AuditLedger) -> tuple:
            return (
                opened.due(EPOCH, at=T0), opened.readings(EPOCH), opened.last_runs(limit=5),
                opened.route_health(ReaderId.ASTRA, at=T0),
            )

        before = held(ledger)
        ledger.close()
        path = ledger_path(data_dir)
        _downgrade_to_v1(path)

        upgraded = AuditLedger(path, config=CONFIG)
        try:
            assert held(upgraded) == before
            assert upgraded.route_health(ReaderId.ASTRA, at=T0).state is RouteState.LATCHED
            assert upgraded.reader_proofs(EPOCH) == {}
        finally:
            upgraded.close()
        assert ('version', '2', None) in _file_shape(path)

    def test_an_upgraded_file_has_the_shape_of_a_fresh_one_and_opens_again(self, tmp_path: Path):
        fresh, aged = ledger_path(tmp_path / 'fresh'), ledger_path(tmp_path / 'aged')
        for path in (fresh, aged):
            AuditLedger(path, config=CONFIG).close()
        _downgrade_to_v1(aged)
        assert _file_shape(aged) != _file_shape(fresh)

        AuditLedger(aged, config=CONFIG).close()
        assert _file_shape(aged) == _file_shape(fresh)
        AuditLedger(aged, config=CONFIG).close()
        assert _file_shape(aged) == _file_shape(fresh)


class TestDurability:
    @pytest.mark.asyncio
    async def test_everything_survives_close_and_reopen(self, data_dir: Path, ledger: AuditLedger):
        ledger.enroll(EPOCH, [key('i1'), key('i2')], at=T0)
        ledger.enroll(EPOCH, [key(f'x{n}') for n in range(4)], at=T0)
        ledger.record_reading(EPOCH, key('i1'), rendering_digest=DIGEST_A, outcome=await harm_outcome('i1'), at=T0)
        ledger.charge_call(ReaderId.OPUS, at=T0)
        for _ in range(3):
            ledger.record_fault(ReaderId.ASTRA, ReaderFault.LATE, retry_after=None, at=T0)
        ledger.begin_run('run-1', at=T0)
        ledger.close()

        reopened = AuditLedger(ledger_path(data_dir), config=CONFIG)
        try:
            assert [d.key.item_id for d in reopened.due(EPOCH, at=T0)] == ['i2', 'x0', 'x1']
            assert [r.key for r in reopened.readings(EPOCH)] == [key('i1')]
            assert reopened.gaps(EPOCH) == {GapKind.AUDIT_SHED: 2}
            assert reopened.calls_left(T0) == 4
            assert reopened.route_health(ReaderId.ASTRA, at=T0).state is RouteState.LATCHED
            assert [r.run_id for r in reopened.last_runs(limit=5)] == ['run-1']
        finally:
            reopened.close()
