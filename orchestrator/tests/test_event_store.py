"""Tests for the event store."""

from __future__ import annotations

import dataclasses
import json
import logging
import sqlite3
from collections.abc import Callable
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from typing import TypedDict

import pytest
from _train_landing_events import (
    emit_attributed_train_landing,
    emit_coalesced_train_landing,
    emit_legacy_attributed_train_landing,
)
from shared.run_events import IDEMPOTENT_EVENT_TYPES, IdempotentEvent
from shared.train_merged import TrainLandingKind, TrainMerged

from orchestrator.event_store import (
    EventStore,
    EventType,
    MergeFinalizedKey,
    TrainLanding,
    emit_train_merged,
)


def _query_all(db_path: Path) -> list[dict]:
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    rows = conn.execute('SELECT * FROM events ORDER BY id').fetchall()
    conn.close()
    return [dict(r) for r in rows]


class TestEventStore:
    def test_emit_writes_event(self, tmp_path: Path) -> None:
        db_path = tmp_path / 'test.db'
        store = EventStore(db_path, 'run-abc123')
        store.emit(
            EventType.invocation_end,
            task_id='42',
            phase='execute',
            role='implementer',
            cost_usd=0.35,
            duration_ms=12000,
            data={'turns': 8, 'model': 'opus', 'success': True},
        )

        rows = _query_all(db_path)
        assert len(rows) == 1
        row = rows[0]
        assert row['run_id'] == 'run-abc123'
        assert row['task_id'] == '42'
        assert row['event_type'] == 'invocation_end'
        assert row['phase'] == 'execute'
        assert row['role'] == 'implementer'
        assert row['cost_usd'] == 0.35
        assert row['duration_ms'] == 12000

        data = json.loads(row['data'])
        assert data['turns'] == 8
        assert data['model'] == 'opus'
        assert data['success'] is True

    def test_emit_multiple_events(self, tmp_path: Path) -> None:
        db_path = tmp_path / 'test.db'
        store = EventStore(db_path, 'run-xyz')

        store.emit(EventType.task_started, task_id='10')
        store.emit(EventType.phase_enter, task_id='10', phase='plan')
        store.emit(
            EventType.invocation_end,
            task_id='10', phase='plan', role='architect',
            cost_usd=0.12,
        )
        store.emit(EventType.phase_exit, task_id='10', phase='plan', cost_usd=0.12)
        store.emit(EventType.task_completed, task_id='10', data={'outcome': 'done'})

        rows = _query_all(db_path)
        assert len(rows) == 5
        types = [r['event_type'] for r in rows]
        assert types == [
            'task_started', 'phase_enter', 'invocation_end',
            'phase_exit', 'task_completed',
        ]

    def test_emit_with_no_data(self, tmp_path: Path) -> None:
        db_path = tmp_path / 'test.db'
        store = EventStore(db_path, 'run-minimal')
        store.emit(EventType.waste_detected, task_id='5')

        rows = _query_all(db_path)
        assert len(rows) == 1
        assert json.loads(rows[0]['data']) == {}
        assert rows[0]['cost_usd'] is None
        assert rows[0]['duration_ms'] is None

    def test_fire_and_forget_bad_path(self, tmp_path: Path) -> None:
        """Emit on a broken DB path should not raise."""
        bad_path = tmp_path / 'nonexistent' / 'deep' / 'path' / 'db.sqlite'
        store = EventStore.__new__(EventStore)
        store.db_path = bad_path
        store.run_id = 'run-broken'

        # Should not raise
        store.emit(EventType.cap_hit, task_id='99', data={'test': True})

    def test_schema_idempotent(self, tmp_path: Path) -> None:
        """Creating EventStore twice on the same DB should not fail."""
        db_path = tmp_path / 'test.db'
        store1 = EventStore(db_path, 'run-1')
        store1.emit(EventType.task_started, task_id='1')

        store2 = EventStore(db_path, 'run-2')
        store2.emit(EventType.task_started, task_id='2')

        rows = _query_all(db_path)
        assert len(rows) == 2
        assert rows[0]['run_id'] == 'run-1'
        assert rows[1]['run_id'] == 'run-2'

    def test_all_event_types_valid(self) -> None:
        """Ensure all EventType values are strings."""
        for et in EventType:
            assert isinstance(et.value, str)
            assert et.value == et.name

    def test_event_type_includes_merge_queued_and_dequeued(self, tmp_path: Path) -> None:
        """merge_queued and merge_dequeued EventType members must exist and round-trip."""
        # Members exist
        assert EventType.merge_queued == 'merge_queued'
        assert EventType.merge_dequeued == 'merge_dequeued'

        # value == name (matching project convention)
        assert EventType.merge_queued.value == EventType.merge_queued.name
        assert EventType.merge_dequeued.value == EventType.merge_dequeued.name

        # Round-trip: emit and verify the row
        db_path = tmp_path / 'test.db'
        store = EventStore(db_path, 'run-1')
        store.emit(
            EventType.merge_queued,
            task_id='42',
            phase='merge',
            data={'branch': 'task/42'},
        )

        conn = sqlite3.connect(str(db_path))
        rows = conn.execute(
            "SELECT event_type, task_id, json_extract(data, '$.branch') AS branch "
            "FROM events WHERE event_type = 'merge_queued'"
        ).fetchall()
        conn.close()

        assert len(rows) == 1
        assert rows[0][0] == 'merge_queued'
        assert rows[0][1] == '42'
        assert rows[0][2] == 'task/42'

    def test_query_by_event_type(self, tmp_path: Path) -> None:
        """Verify SQL queries against the events table work."""
        db_path = tmp_path / 'test.db'
        store = EventStore(db_path, 'run-q')

        store.emit(EventType.invocation_end, task_id='1', role='architect', cost_usd=0.10)
        store.emit(EventType.invocation_end, task_id='1', role='implementer', cost_usd=0.50)
        store.emit(EventType.invocation_end, task_id='1', role='reviewer', cost_usd=0.15)
        store.emit(EventType.waste_detected, task_id='1', data={'waste_type': 'replan'})

        conn = sqlite3.connect(str(db_path))
        # Aggregate cost by role
        rows = conn.execute(
            "SELECT role, sum(cost_usd) as total "
            "FROM events WHERE event_type = 'invocation_end' "
            "GROUP BY role ORDER BY total DESC"
        ).fetchall()
        conn.close()

        assert len(rows) == 3
        assert rows[0][0] == 'implementer'
        assert rows[0][1] == 0.50



class TestEmitReturnsTheRowId:
    def test_emit_returns_the_id_the_row_is_read_back_with(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'test.db', 'run-id')

        first = store.emit(EventType.merge_verify, task_id='1', data={'n': 1})
        second = store.emit(EventType.merge_verify, task_id='1', data={'n': 2})

        rows = store.fetch_events_by_type(EventType.merge_verify)
        assert [first, second] == [row['id'] for row in rows]
        assert isinstance(first, int)
        assert isinstance(second, int)
        assert second > first

    def test_a_failed_emit_returns_none_and_does_not_raise(self, tmp_path: Path) -> None:
        db_path = tmp_path / 'test.db'
        store = EventStore(db_path, 'run-id')
        with closing(sqlite3.connect(str(db_path))) as conn:
            conn.execute('DROP TABLE events')
            conn.commit()

        assert store.emit(EventType.merge_verify, task_id='1', data={'n': 1}) is None

class TestMergeFinalizedEventType:
    """EventType.merge_finalized must exist and round-trip through the event store."""

    def test_merge_finalized_member_exists_and_name_equals_value(self) -> None:
        """merge_finalized must exist with value == name (project convention)."""
        assert EventType.merge_finalized == 'merge_finalized'
        assert EventType.merge_finalized.value == EventType.merge_finalized.name

    def test_merge_finalized_round_trip(self, tmp_path: Path) -> None:
        """Emitting merge_finalized writes a row whose data round-trips key fields."""
        db_path = tmp_path / 'mf_test.db'
        store = EventStore(db_path, 'run-mf')
        store.emit(
            EventType.merge_finalized,
            task_id='42',
            phase='merge',
            data={
                'request_id': 'mr-abcd1234',
                'branch': 'task/42',
                'state': 'done',
                'merge_sha': 'deadbeef',
            },
        )

        conn = sqlite3.connect(str(db_path))
        rows = conn.execute(
            "SELECT event_type, task_id, "
            "json_extract(data, '$.request_id') AS request_id, "
            "json_extract(data, '$.branch') AS branch, "
            "json_extract(data, '$.state') AS state "
            "FROM events WHERE event_type = 'merge_finalized'"
        ).fetchall()
        conn.close()

        assert len(rows) == 1
        assert rows[0][0] == 'merge_finalized'
        assert rows[0][1] == '42'
        assert rows[0][2] == 'mr-abcd1234'
        assert rows[0][3] == 'task/42'
        assert rows[0][4] == 'done'


class TestStaleL0StrandDismissedEventType:
    """EventType.stale_l0_strand_dismissed must exist and round-trip (task 3172).

    Emitted by Harness._dismiss_stale_escalations for each level-0 escalation
    that had already been pending longer than the strand threshold when the
    orchestrator restarted and swept it — the class that previously left no
    trace at all beyond an indistinguishable 'benign' dismissal.
    """

    def test_stale_l0_strand_dismissed_member_exists_and_name_equals_value(self) -> None:
        """stale_l0_strand_dismissed must exist with value == name (project convention)."""
        assert EventType.stale_l0_strand_dismissed == 'stale_l0_strand_dismissed'
        assert (
            EventType.stale_l0_strand_dismissed.value
            == EventType.stale_l0_strand_dismissed.name
        )

    def test_stale_l0_strand_dismissed_round_trip(self, tmp_path: Path) -> None:
        """A representative strand payload round-trips through json_extract."""
        db_path = tmp_path / 'strand_test.db'
        store = EventStore(db_path, 'run-strand')
        store.emit(
            EventType.stale_l0_strand_dismissed,
            task_id='5189',
            data={
                'escalation_id': 'esc-5189-7',
                'pending_secs': 75480,
                'severity': 'blocking',
                'workflow_blocked': True,
                'category': 'task_failure',
                'agent_role': 'implementer',
                'resolution_class': 'stale-strand',
            },
        )

        rows = _query_all(db_path)
        assert len(rows) == 1
        assert rows[0]['event_type'] == 'stale_l0_strand_dismissed'
        # Keyed on the REAL task_id so strand rows stay joinable with task_completed.
        assert rows[0]['task_id'] == '5189'

        conn = sqlite3.connect(str(db_path))
        extracted = conn.execute(
            "SELECT json_extract(data, '$.escalation_id'), "
            "json_extract(data, '$.pending_secs'), "
            "json_extract(data, '$.workflow_blocked'), "
            "json_extract(data, '$.severity'), "
            "json_extract(data, '$.resolution_class') "
            "FROM events WHERE event_type = 'stale_l0_strand_dismissed'"
        ).fetchall()
        conn.close()

        assert extracted[0][0] == 'esc-5189-7'
        assert extracted[0][1] == 75480
        assert extracted[0][2] == 1  # SQLite renders JSON true as 1
        assert extracted[0][3] == 'blocking'
        assert extracted[0][4] == 'stale-strand'


class TestInfoL0DispositionedEventType:
    """EventType.info_l0_dispositioned must exist and round-trip
    (plans/info-l0-disposition-router-prd.md D11).

    One row per info-severity L0 the router or the reviewer leg dispositioned,
    keyed on the subject's real task_id.
    """

    _KEYS = ('escalation_id', 'class', 'by', 'exit_kind', 'ticket', 'task_id', 'decided_at')

    def test_info_l0_dispositioned_member_exists_and_name_equals_value(self) -> None:
        assert EventType.info_l0_dispositioned == 'info_l0_dispositioned'
        assert EventType.info_l0_dispositioned.value == EventType.info_l0_dispositioned.name

    def test_info_l0_dispositioned_round_trip(self, tmp_path: Path) -> None:
        db_path = tmp_path / 'events.db'
        payload = {
            'escalation_id': 'esc-5050-4',
            'class': 'converted',
            'by': 'info-l0-router',
            'exit_kind': 'merge_deferred',
            'ticket': 'tkt_abc',
            'task_id': '5050',
            'decided_at': '2026-09-08T12:00:00+00:00',
        }
        EventStore(db_path, 'run-router').emit(
            EventType.info_l0_dispositioned, task_id='5050', data=payload,
        )

        rows = [
            row for row in _query_all(db_path)
            if row['event_type'] == 'info_l0_dispositioned' and row['task_id'] == '5050'
        ]
        assert len(rows) == 1

        conn = sqlite3.connect(str(db_path))
        extracted = conn.execute(
            'SELECT ' + ', '.join(f"json_extract(data, '$.{key}')" for key in self._KEYS)
            + " FROM events WHERE event_type = 'info_l0_dispositioned'"
        ).fetchone()
        conn.close()

        assert dict(zip(self._KEYS, extracted, strict=True)) == payload

    def test_null_ticket_is_stored_as_json_null(self, tmp_path: Path) -> None:
        """A status-info close has no ticket; the key must survive as JSON null."""
        db_path = tmp_path / 'events.db'
        EventStore(db_path, 'run-router').emit(
            EventType.info_l0_dispositioned,
            task_id='5050',
            data={
                'escalation_id': 'esc-5050-5',
                'class': 'status-info',
                'by': 'info-l0-router',
                'exit_kind': 'orphan',
                'ticket': None,
                'task_id': '5050',
                'decided_at': '2026-09-08T12:00:00+00:00',
            },
        )

        conn = sqlite3.connect(str(db_path))
        ticket, ticket_type = conn.execute(
            "SELECT json_extract(data, '$.ticket'), json_type(data, '$.ticket') "
            "FROM events WHERE event_type = 'info_l0_dispositioned'"
        ).fetchone()
        conn.close()

        assert ticket is None
        assert ticket_type == 'null'


class TestMergeBlockedEventType:
    """EventType.merge_blocked must exist and round-trip through the event store.

    Unconditional observability of the generic merge-blocked fall-through in
    TaskWorkflow._submit_to_merge_queue (task 2757): emitted BEFORE _mark_blocked
    and ungated by has_open_l1, so `merge_finalized state=blocked` followed by no
    subsequent observable event becomes structurally impossible.
    """

    def test_merge_blocked_member_exists_and_name_equals_value(self) -> None:
        """merge_blocked must exist with value == name (project convention)."""
        assert EventType.merge_blocked == 'merge_blocked'
        assert EventType.merge_blocked.value == EventType.merge_blocked.name

    def test_merge_blocked_round_trip(self, tmp_path: Path) -> None:
        """Emitting merge_blocked writes exactly one row whose data round-trips."""
        db_path = tmp_path / 'mb_test.db'
        store = EventStore(db_path, 'run-mb')
        store.emit(
            EventType.merge_blocked,
            task_id='42',
            phase='merge',
            data={
                'reason': 'Post-merge verification failed: pytest failed',
                'category': 'post_merge_verify',
                'failure_category': 'test_failure',
                'cause_hint': 'pytest exited non-zero',
            },
        )

        conn = sqlite3.connect(str(db_path))
        rows = conn.execute(
            "SELECT event_type, task_id, "
            "json_extract(data, '$.reason') AS reason, "
            "json_extract(data, '$.category') AS category, "
            "json_extract(data, '$.failure_category') AS failure_category, "
            "json_extract(data, '$.cause_hint') AS cause_hint "
            "FROM events WHERE event_type = 'merge_blocked'"
        ).fetchall()
        conn.close()

        assert len(rows) == 1
        assert rows[0][0] == 'merge_blocked'
        assert rows[0][1] == '42'
        assert rows[0][2] == 'Post-merge verification failed: pytest failed'
        assert rows[0][3] == 'post_merge_verify'
        assert rows[0][4] == 'test_failure'
        assert rows[0][5] == 'pytest exited non-zero'


class TestRoutingDecisionEventType:
    """EventType.routing_decision must exist and round-trip (PRD γ, task 2533)."""

    def test_routing_decision_member_exists_and_name_equals_value(self) -> None:
        """routing_decision must exist with value == name (project convention)."""
        assert EventType.routing_decision == 'routing_decision'
        assert EventType.routing_decision.value == EventType.routing_decision.name

    def test_routing_decision_round_trip(self, tmp_path: Path) -> None:
        """Emitting routing_decision writes one row whose data round-trips key fields."""
        db_path = tmp_path / 'rd_test.db'
        store = EventStore(db_path, 'run-rd')
        store.emit(
            EventType.routing_decision,
            task_id='42',
            role='implementer',
            data={
                'model': 'sonnet',
                'effort': 'high',
                'budget_usd': 10.0,
                'max_turns': 80,
                'source_layer': 'config',
                'rule_id': None,
                'rejected': [],
                'routing_tier': 0,
                'inputs_digest': 'deadbeefcafef00d',
            },
        )

        conn = sqlite3.connect(str(db_path))
        rows = conn.execute(
            "SELECT event_type, task_id, role, "
            "json_extract(data, '$.source_layer') AS source_layer, "
            "json_extract(data, '$.model') AS model "
            "FROM events WHERE event_type = 'routing_decision'"
        ).fetchall()
        conn.close()

        assert len(rows) == 1
        assert rows[0][0] == 'routing_decision'
        assert rows[0][1] == '42'
        assert rows[0][2] == 'implementer'
        assert rows[0][3] == 'config'
        assert rows[0][4] == 'sonnet'

    def test_fetch_events_by_type_surfaces_routing_decision_rows(self, tmp_path: Path) -> None:
        """fetch_events_by_type is the events-query surfacing signal (PRD contract invariant 7)."""
        db_path = tmp_path / 'rd_fetch.db'
        store = EventStore(db_path, 'run-rd-fetch')
        store.emit(
            EventType.routing_decision,
            task_id='99',
            role='debugger',
            data={'model': 'opus', 'source_layer': 'policy_rule', 'rule_id': 'rust-large-plan-implementer'},
        )

        fetched = store.fetch_events_by_type(EventType.routing_decision)
        assert len(fetched) == 1
        assert fetched[0]['task_id'] == '99'
        assert fetched[0]['role'] == 'debugger'
        assert fetched[0]['data']['model'] == 'opus'
        assert fetched[0]['data']['source_layer'] == 'policy_rule'
        assert fetched[0]['data']['rule_id'] == 'rust-large-plan-implementer'


class TestSchedulerOverrideEventTypes:
    """Assert the five priority-override event types exist on EventType.

    Collapsed from five separate assertions into a single membership check.
    The scheduler integration tests (TestOverrideEventEmission) exercise the
    actual emission behavior end-to-end; this test only guards against the
    enum members being accidentally removed.
    """

    def test_override_event_types_are_present(self) -> None:
        expected = {
            'priority_override_set',
            'priority_override_cleared',
            'task_pinned',
            'task_unpinned',
            'pin_queue_reordered',
        }
        actual = {m.name for m in EventType}
        assert expected <= actual, (
            f'Missing EventType members: {expected - actual}'
        )


class TestSchedulerPauseEventTypes:
    """Assert the two scheduler pause event types exist and can round-trip through EventStore."""

    def test_scheduler_pause_event_types_defined(self) -> None:
        """scheduler_paused and scheduler_resumed must exist as EventType members
        with the expected string values."""
        assert EventType.scheduler_paused.value == 'scheduler_paused', (
            f'Expected scheduler_paused, got {EventType.scheduler_paused.value!r}'
        )
        assert EventType.scheduler_resumed.value == 'scheduler_resumed', (
            f'Expected scheduler_resumed, got {EventType.scheduler_resumed.value!r}'
        )

    def test_scheduler_paused_event_writes_and_reads_back(self, tmp_path: Path) -> None:
        """Emitting scheduler_paused writes a row with correct event_type and data JSON."""
        db_path = tmp_path / 'events.db'
        store = EventStore(db_path, 'run-pause-test')
        store.emit(
            EventType.scheduler_paused,
            data={'reason': 'park-stop: 5 tasks blocked', 'threshold': 5, 'window_hours': 1.0},
        )

        rows = _query_all(db_path)
        assert len(rows) == 1
        row = rows[0]
        assert row['event_type'] == 'scheduler_paused'
        data = json.loads(row['data'])
        assert data['reason'] == 'park-stop: 5 tasks blocked'
        assert data['threshold'] == 5
        assert data['window_hours'] == 1.0

    def test_scheduler_pause_restored_event_type_defined(self) -> None:
        """scheduler_pause_restored must exist as an EventType member with the expected value."""
        assert EventType.scheduler_pause_restored.value == 'scheduler_pause_restored', (
            f'Expected scheduler_pause_restored, '
            f'got {EventType.scheduler_pause_restored.value!r}'
        )

    def test_scheduler_pause_restored_event_writes_and_reads_back(
        self, tmp_path: Path
    ) -> None:
        """Emitting scheduler_pause_restored writes a row with the correct payload."""
        db_path = tmp_path / 'events.db'
        store = EventStore(db_path, 'run-restored-test')
        store.emit(
            EventType.scheduler_pause_restored,
            data={
                'reason': 'park-stop: 5 tasks blocked',
                'pause_at': '2026-05-13T22:00:00+00:00',
                'restored_from_run_id': 'prior-run-001',
            },
        )

        rows = _query_all(db_path)
        assert len(rows) == 1
        row = rows[0]
        assert row['event_type'] == 'scheduler_pause_restored'
        data = json.loads(row['data'])
        assert data['reason'] == 'park-stop: 5 tasks blocked'
        assert data['pause_at'] == '2026-05-13T22:00:00+00:00'
        assert data['restored_from_run_id'] == 'prior-run-001'


class TestTrainEventTypes:
    """Assert the four train_* event types exist and can round-trip through EventStore."""

    def test_train_started_value(self) -> None:
        assert EventType.train_started.value == 'train_started'
        assert EventType.train_started.name == EventType.train_started.value

    def test_train_member_deferred_value(self) -> None:
        assert EventType.train_member_deferred.value == 'train_member_deferred'
        assert EventType.train_member_deferred.name == EventType.train_member_deferred.value

    def test_train_merged_value(self) -> None:
        assert EventType.train_merged.value == 'train_merged'
        assert EventType.train_merged.name == EventType.train_merged.value

    def test_train_derailed_value(self) -> None:
        assert EventType.train_derailed.value == 'train_derailed'
        assert EventType.train_derailed.name == EventType.train_derailed.value

    def test_all_four_train_events_round_trip(self, tmp_path: Path) -> None:
        """Emit all four train_* events with documented payloads and verify rows exist."""
        db_path = tmp_path / 'events.db'
        store = EventStore(db_path, 'run-train-test')

        store.emit(
            EventType.train_started,
            task_id='trn-a',
            phase='merge',
            data={
                'train_id': 'train-001',
                'member_task_ids': ['trn-a', 'trn-b', 'trn-c'],
                'member_count': 3,
                'base_sha': 'abc123',
            },
        )
        store.emit(
            EventType.train_member_deferred,
            task_id='trn-b',
            phase='merge',
            data={
                'train_id': 'train-001',
                'deferred_task_id': 'trn-b',
                'deferred_reason': 'status is planning, expected merge-deferred',
                'remaining_members': ['trn-a', 'trn-c'],
            },
        )
        store.emit(
            EventType.train_merged,
            task_id='trn-a',
            phase='merge',
            data={
                'train_id': 'train-001',
                'member_task_ids': ['trn-a', 'trn-b', 'trn-c'],
                'merge_commit_sha': 'def456',
                'base_sha': 'abc123',
            },
        )
        store.emit(
            EventType.train_derailed,
            task_id='trn-a',
            phase='merge',
            data={
                'train_id': 'train-001',
                'member_task_ids': ['trn-a', 'trn-b', 'trn-c'],
                'derail_reason': 'verify failed: test suite red',
            },
        )

        rows = _query_all(db_path)
        assert len(rows) == 4

        types = [r['event_type'] for r in rows]
        assert types == [
            'train_started',
            'train_member_deferred',
            'train_merged',
            'train_derailed',
        ]

        started_data = json.loads(rows[0]['data'])
        assert started_data['train_id'] == 'train-001'
        assert started_data['member_count'] == 3
        assert started_data['base_sha'] == 'abc123'

        deferred_data = json.loads(rows[1]['data'])
        assert deferred_data['deferred_task_id'] == 'trn-b'
        assert 'planning' in deferred_data['deferred_reason']
        assert deferred_data['remaining_members'] == ['trn-a', 'trn-c']

        merged_data = json.loads(rows[2]['data'])
        assert merged_data['merge_commit_sha'] == 'def456'
        assert merged_data['base_sha'] == 'abc123'

        derailed_data = json.loads(rows[3]['data'])
        assert 'verify' in derailed_data['derail_reason']


_ABSENT: object = object()


class _LookupKey(TypedDict, total=False):
    request_id: str
    branch: str
    task_id: str


def _emit_finalized(
    store: EventStore,
    *,
    request_id: str,
    task_id: str,
    branch: str,
    state: str,
    snapshot_tip: str | None = None,
    merge_sha: str | None = None,
    superseded_by: object = _ABSENT,
    absorbed_request_ids: object = _ABSENT,
) -> None:
    """Emit one merge_finalized row; optional keys enter the payload only when passed."""
    data: dict[str, object] = {
        'request_id': request_id,
        'branch': branch,
        'state': state,
        'snapshot_tip': snapshot_tip,
        'merge_sha': merge_sha,
    }
    if superseded_by is not _ABSENT:
        data['superseded_by'] = superseded_by
    if absorbed_request_ids is not _ABSENT:
        data['absorbed_request_ids'] = absorbed_request_ids
    store.emit(EventType.merge_finalized, task_id=task_id, data=data)


class TestLatestMergeFinalized:
    """EventStore.latest_merge_finalized — query helper for the merge_status tool."""

    def test_returns_none_on_empty_store(self, tmp_path: Path) -> None:
        """Returns None when no merge_finalized rows exist."""
        store = EventStore(tmp_path / 'ev.db', 'run-lmf')
        assert store.latest_merge_finalized(request_id='mr-unknown') is None

    def test_lookup_by_request_id(self, tmp_path: Path) -> None:
        """Returns the matching row when looked up by request_id."""
        store = EventStore(tmp_path / 'ev.db', 'run-lmf')
        _emit_finalized(
            store,
            request_id='mr-aa001',
            task_id='T1',
            branch='branch-T1',
            state='done',
            merge_sha='abc123',
            snapshot_tip='tip-sha',
        )

        row = store.latest_merge_finalized(request_id='mr-aa001')
        assert row is not None, 'Expected a result row, got None'
        assert row['request_id'] == 'mr-aa001'
        assert row['task_id'] == 'T1'
        assert row['branch'] == 'branch-T1'
        assert row['state'] == 'done'
        assert row['merge_sha'] == 'abc123'
        assert row['snapshot_tip'] == 'tip-sha'
        assert row['finished_at'] is not None

    def test_lookup_by_request_id_returns_none_for_unknown(self, tmp_path: Path) -> None:
        """Returns None for a request_id that was never recorded."""
        store = EventStore(tmp_path / 'ev.db', 'run-lmf')
        _emit_finalized(store, request_id='mr-exists', task_id='T', branch='b', state='done')
        assert store.latest_merge_finalized(request_id='mr-does-not-exist') is None

    def test_lookup_by_branch_returns_most_recent(self, tmp_path: Path) -> None:
        """branch= lookup returns the most-recent (highest id) matching row."""
        store = EventStore(tmp_path / 'ev.db', 'run-lmf')
        _emit_finalized(
            store, request_id='mr-old', task_id='T1', branch='feature-x', state='conflict'
        )
        _emit_finalized(
            store, request_id='mr-new', task_id='T1', branch='feature-x', state='done'
        )

        row = store.latest_merge_finalized(branch='feature-x')
        assert row is not None
        assert row['request_id'] == 'mr-new', (
            f'Expected most-recent row (mr-new), got {row["request_id"]!r}'
        )
        assert row['state'] == 'done'

    def test_lookup_by_task_id_returns_most_recent(self, tmp_path: Path) -> None:
        """task_id= lookup returns the most-recent matching row."""
        store = EventStore(tmp_path / 'ev.db', 'run-lmf')
        _emit_finalized(
            store, request_id='mr-first', task_id='T42', branch='b1', state='blocked'
        )
        _emit_finalized(
            store, request_id='mr-second', task_id='T42', branch='b2', state='done'
        )

        row = store.latest_merge_finalized(task_id='T42')
        assert row is not None
        assert row['request_id'] == 'mr-second', (
            f'Expected most-recent row (mr-second), got {row["request_id"]!r}'
        )
        assert row['state'] == 'done'

    def test_no_lookup_key_returns_none(self, tmp_path: Path) -> None:
        """Calling with no key (all None) returns None immediately."""
        store = EventStore(tmp_path / 'ev.db', 'run-lmf')
        _emit_finalized(store, request_id='mr-x', task_id='T', branch='b', state='done')
        assert store.latest_merge_finalized() is None

    def test_unknown_branch_returns_none(self, tmp_path: Path) -> None:
        """Returns None when branch doesn't match any row."""
        store = EventStore(tmp_path / 'ev.db', 'run-lmf')
        _emit_finalized(store, request_id='mr-y', task_id='T', branch='branch-a', state='done')
        assert store.latest_merge_finalized(branch='branch-z') is None

    def test_request_id_takes_precedence_over_branch(self, tmp_path: Path) -> None:
        """When both request_id and branch are passed, request_id wins."""
        store = EventStore(tmp_path / 'ev.db', 'run-lmf')
        _emit_finalized(
            store, request_id='mr-req', task_id='T1', branch='branch-req', state='done'
        )
        _emit_finalized(
            store, request_id='mr-branch', task_id='T2', branch='branch-other', state='conflict'
        )

        row = store.latest_merge_finalized(request_id='mr-req', branch='branch-other')
        assert row is not None
        assert row['request_id'] == 'mr-req', (
            f'Expected request_id-matched row, got {row["request_id"]!r}'
        )

    _KEY_KINDS = pytest.mark.parametrize(
        'key',
        [{'request_id': 'mr-a1'}, {'branch': 'feature-a'}, {'task_id': 'T-A'}],
        ids=['request_id', 'branch', 'task_id'],
    )

    @staticmethod
    def _restarted_stores(tmp_path: Path) -> tuple[EventStore, EventStore]:
        """A prior run (run-A) holding one finalized row, and the run after it (run-B)."""
        db_path = tmp_path / 'runs.db'
        store_a = EventStore(db_path, 'run-A')
        _emit_finalized(
            store_a,
            request_id='mr-a1',
            task_id='T-A',
            branch='feature-a',
            state='blocked',
            snapshot_tip='tip-a',
            merge_sha=None,
            superseded_by='coalesce-a',
        )
        return store_a, EventStore(db_path, 'run-B')

    @_KEY_KINDS
    def test_default_is_run_scoped_so_a_prior_run_row_is_not_returned(
        self, tmp_path: Path, key: _LookupKey
    ) -> None:
        """The anti-staleness default: a restarted run never reads a prior run's outcome."""
        _, store_b = self._restarted_stores(tmp_path)
        assert store_b.latest_merge_finalized(**key) is None

    @_KEY_KINDS
    def test_cross_run_returns_the_prior_run_row_labelled_as_history(
        self, tmp_path: Path, key: _LookupKey
    ) -> None:
        _, store_b = self._restarted_stores(tmp_path)

        row = store_b.latest_merge_finalized(**key, cross_run=True)

        assert row is not None
        assert row['run_id'] == 'run-A'
        assert row['is_current_run'] is False
        assert row['request_id'] == 'mr-a1'
        assert row['task_id'] == 'T-A'
        assert row['branch'] == 'feature-a'
        assert row['state'] == 'blocked'
        assert row['snapshot_tip'] == 'tip-a'
        assert row['merge_sha'] is None
        assert row['superseded_by'] == 'coalesce-a'
        assert row['reason'] is None
        assert row['finished_at'] is not None

    def test_cross_run_picks_the_newest_row_across_runs(self, tmp_path: Path) -> None:
        db_path = tmp_path / 'runs.db'
        store_a = EventStore(db_path, 'run-A')
        store_b = EventStore(db_path, 'run-B')
        _emit_finalized(store_a, request_id='mr-1', task_id='T', branch='feat', state='conflict')
        _emit_finalized(store_b, request_id='mr-2', task_id='T', branch='feat', state='done')

        row = store_b.latest_merge_finalized(branch='feat', cross_run=True)

        assert row is not None
        assert (row['state'], row['run_id'], row['is_current_run']) == ('done', 'run-B', True)

    def test_cross_run_orders_by_insertion_not_by_current_run(self, tmp_path: Path) -> None:
        db_path = tmp_path / 'runs.db'
        store_a = EventStore(db_path, 'run-A')
        store_b = EventStore(db_path, 'run-B')
        _emit_finalized(store_b, request_id='mr-1', task_id='T', branch='feat', state='conflict')
        _emit_finalized(store_a, request_id='mr-2', task_id='T', branch='feat', state='done')

        row = store_b.latest_merge_finalized(branch='feat', cross_run=True)

        assert row is not None
        assert (row['request_id'], row['run_id'], row['is_current_run']) == (
            'mr-2', 'run-A', False,
        )

    def test_default_mode_row_is_labelled_current_run(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'ev.db', 'run-lmf')
        _emit_finalized(store, request_id='mr-c', task_id='T', branch='b', state='done')

        row = store.latest_merge_finalized(request_id='mr-c')

        assert row is not None
        assert row['run_id'] == 'run-lmf'
        assert row['is_current_run'] is True

    def test_absorbed_request_ids_is_none_on_rows_written_without_the_key(
        self, tmp_path: Path
    ) -> None:
        """Pre-task rows never recorded who they absorbed: unknown, not empty."""
        store = EventStore(tmp_path / 'ev.db', 'run-lmf')
        _emit_finalized(store, request_id='mr-legacy', task_id='T', branch='b', state='done')

        row = store.latest_merge_finalized(request_id='mr-legacy')

        assert row is not None
        assert row['absorbed_request_ids'] is None

    def test_absorbed_request_ids_round_trips_when_written(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'ev.db', 'run-lmf')
        _emit_finalized(
            store,
            request_id='mr-p',
            task_id='T',
            branch='b',
            state='done',
            absorbed_request_ids=['mr-l1'],
        )

        row = store.latest_merge_finalized(request_id='mr-p')

        assert row is not None
        assert row['absorbed_request_ids'] == ['mr-l1']


class TestMergeFinalizedSupersededBy:
    """EventStore.merge_finalized_superseded_by — the member rows a train or generation superseded."""

    @staticmethod
    def _stores_with_members(tmp_path: Path) -> EventStore:
        db_path = tmp_path / 'runs.db'
        store_a = EventStore(db_path, 'run-A')
        store_b = EventStore(db_path, 'run-B')
        _emit_finalized(
            store_a, request_id='mr-m1', task_id='T1', branch='b1', state='superseded',
            superseded_by='coalesce-abc123',
        )
        _emit_finalized(
            store_b, request_id='mr-m2', task_id='T2', branch='b2', state='superseded',
            superseded_by='coalesce-abc123',
        )
        _emit_finalized(
            store_b, request_id='mr-x', task_id='T9', branch='b9', state='superseded',
            superseded_by='coalesce-other',
        )
        _emit_finalized(
            store_b, request_id='mr-m3', task_id='T3', branch='b3', state='superseded',
            superseded_by='coalesce-abc123',
        )
        _emit_finalized(
            store_b, request_id='mr-plain', task_id='T4', branch='b4', state='done',
            superseded_by=None,
        )
        return store_b

    def test_cross_run_returns_every_member_in_emission_order(self, tmp_path: Path) -> None:
        store_b = self._stores_with_members(tmp_path)

        rows = store_b.merge_finalized_superseded_by('coalesce-abc123', cross_run=True)

        assert [
            (r['request_id'], r['run_id'], r['is_current_run']) for r in rows
        ] == [
            ('mr-m1', 'run-A', False),
            ('mr-m2', 'run-B', True),
            ('mr-m3', 'run-B', True),
        ]
        assert rows[1] == store_b.latest_merge_finalized(request_id='mr-m2')

    def test_default_is_run_scoped(self, tmp_path: Path) -> None:
        store_b = self._stores_with_members(tmp_path)

        rows = store_b.merge_finalized_superseded_by('coalesce-abc123')

        assert [r['request_id'] for r in rows] == ['mr-m2', 'mr-m3']

    def test_unknown_and_empty_ids_return_empty_list(self, tmp_path: Path) -> None:
        store_b = self._stores_with_members(tmp_path)

        assert store_b.merge_finalized_superseded_by('coalesce-nope', cross_run=True) == []
        assert store_b.merge_finalized_superseded_by('', cross_run=True) == []


class TestMergeFinalizedAbsorbing:
    """EventStore.merge_finalized_absorbing — a loser's request_id resolves to its primary's row."""

    def test_cross_run_resolves_a_loser_to_the_primary_row(self, tmp_path: Path) -> None:
        db_path = tmp_path / 'runs.db'
        store_a = EventStore(db_path, 'run-A')
        _emit_finalized(
            store_a, request_id='mr-p1', task_id='T', branch='b', state='blocked',
            absorbed_request_ids=['mr-l1', 'mr-l2'],
        )
        store_b = EventStore(db_path, 'run-B')

        row = store_b.merge_finalized_absorbing('mr-l2', cross_run=True)

        assert row is not None
        assert row['request_id'] == 'mr-p1'
        assert row['state'] == 'blocked'
        assert row['run_id'] == 'run-A'
        assert row['is_current_run'] is False
        assert row['absorbed_request_ids'] == ['mr-l1', 'mr-l2']

    def test_default_is_run_scoped(self, tmp_path: Path) -> None:
        db_path = tmp_path / 'runs.db'
        store_a = EventStore(db_path, 'run-A')
        _emit_finalized(
            store_a, request_id='mr-p1', task_id='T', branch='b', state='blocked',
            absorbed_request_ids=['mr-l1'],
        )
        store_b = EventStore(db_path, 'run-B')

        assert store_b.merge_finalized_absorbing('mr-l1') is None
        own_run = store_a.merge_finalized_absorbing('mr-l1')
        assert own_run is not None
        assert own_run['request_id'] == 'mr-p1'

    def test_most_recent_absorbing_row_wins(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-A')
        _emit_finalized(
            store, request_id='mr-p-old', task_id='T', branch='b', state='conflict',
            absorbed_request_ids=['mr-l1'],
        )
        _emit_finalized(
            store, request_id='mr-p-new', task_id='T', branch='b', state='done',
            absorbed_request_ids=['mr-l1'],
        )

        row = store.merge_finalized_absorbing('mr-l1', cross_run=True)

        assert row is not None
        assert row['request_id'] == 'mr-p-new'

    def test_matches_whole_ids_only_never_a_prefix(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-A')
        _emit_finalized(
            store, request_id='mr-p1', task_id='T', branch='b', state='done',
            absorbed_request_ids=['mr-l1'],
        )

        assert store.merge_finalized_absorbing('mr-l', cross_run=True) is None

    def test_rows_with_no_absorbed_ids_never_match(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-A')
        _emit_finalized(store, request_id='mr-legacy', task_id='T', branch='b', state='done')
        _emit_finalized(
            store, request_id='mr-empty', task_id='T', branch='b', state='done',
            absorbed_request_ids=[],
        )
        _emit_finalized(
            store, request_id='mr-null', task_id='T', branch='b', state='done',
            absorbed_request_ids=None,
        )

        assert store.merge_finalized_absorbing('mr-legacy', cross_run=True) is None
        assert store.merge_finalized_absorbing('mr-l1', cross_run=True) is None

    def test_only_a_list_of_ids_aliases_a_loser_never_a_scalar(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-A')
        _emit_finalized(
            store, request_id='mr-listed', task_id='T', branch='b', state='done',
            absorbed_request_ids=['mr-l1'],
        )
        _emit_finalized(
            store, request_id='mr-scalar', task_id='T', branch='b', state='done',
            absorbed_request_ids='mr-l1',
        )
        _emit_finalized(
            store, request_id='mr-scalar-only', task_id='T', branch='b', state='done',
            absorbed_request_ids='mr-l2',
        )

        for cross_run in (True, False):
            row = store.merge_finalized_absorbing('mr-l1', cross_run=cross_run)
            assert row is not None
            assert row['request_id'] == 'mr-listed'
            assert store.merge_finalized_absorbing('mr-l2', cross_run=cross_run) is None

    def test_empty_id_returns_none(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-A')
        _emit_finalized(
            store, request_id='mr-p1', task_id='T', branch='b', state='done',
            absorbed_request_ids=[''],
        )

        assert store.merge_finalized_absorbing('', cross_run=True) is None


def _unreadable(store: EventStore) -> EventStore:
    """Overwrite *store*'s file with non-database bytes, so every later read fails to open it."""
    store.db_path.write_bytes(b'not a database' * 64)
    for sidecar in ('-wal', '-shm'):
        Path(f'{store.db_path}{sidecar}').unlink(missing_ok=True)
    return store


_Read = Callable[..., object]

_READS = pytest.mark.parametrize(
    ('reader', 'read', 'miss'),
    [
        (
            'latest_merge_finalized',
            lambda store, **kw: store.latest_merge_finalized(task_id='T1', **kw),
            None,
        ),
        (
            'merge_finalized_absorbing',
            lambda store, **kw: store.merge_finalized_absorbing('mr-x', **kw),
            None,
        ),
        (
            'merge_finalized_superseded_by',
            lambda store, **kw: store.merge_finalized_superseded_by('coalesce-x', **kw),
            [],
        ),
    ],
    ids=['latest', 'absorbing', 'superseded_by'],
)
_CROSS_RUN = pytest.mark.parametrize('cross_run', [False, True], ids=['run_scoped', 'cross_run'])


class TestMergeFinalizedReadFailure:
    """The merge_finalized readers' two read-failure policies: fire-safe by default, strict on request."""

    @_READS
    @_CROSS_RUN
    def test_an_unreadable_store_raises_when_not_fire_safe(
        self,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
        reader: str,
        read: _Read,
        miss: object,
        cross_run: bool,
    ) -> None:
        store = _unreadable(EventStore(tmp_path / 'runs.db', 'run-A'))
        caplog.set_level(logging.WARNING, logger='orchestrator.event_store')

        with pytest.raises(sqlite3.DatabaseError):
            read(store, cross_run=cross_run, fire_safe=False)

        assert f'event_store.{reader} failed' not in caplog.messages

    @_READS
    @_CROSS_RUN
    def test_an_unreadable_store_reads_as_a_miss_by_default(
        self,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
        reader: str,
        read: _Read,
        miss: object,
        cross_run: bool,
    ) -> None:
        store = _unreadable(EventStore(tmp_path / 'runs.db', 'run-A'))
        caplog.set_level(logging.WARNING, logger='orchestrator.event_store')

        assert read(store, cross_run=cross_run) == miss
        assert any(
            record.levelno == logging.WARNING
            and record.getMessage() == f'event_store.{reader} failed'
            for record in caplog.records
        )

    @_READS
    @_CROSS_RUN
    def test_a_clean_miss_is_not_a_failure(
        self, tmp_path: Path, reader: str, read: _Read, miss: object, cross_run: bool,
    ) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-A')

        assert read(store, cross_run=cross_run, fire_safe=False) == miss

    @_READS
    @_CROSS_RUN
    def test_a_hit_reads_the_same_either_way(
        self, tmp_path: Path, reader: str, read: _Read, miss: object, cross_run: bool,
    ) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-A')
        _emit_finalized(
            store, request_id='mr-p', task_id='T1', branch='b1', state='done',
            absorbed_request_ids=['mr-x'],
        )
        _emit_finalized(
            store, request_id='mr-m', task_id='T2', branch='b2', state='superseded',
            superseded_by='coalesce-x',
        )

        strict = read(store, cross_run=cross_run, fire_safe=False)

        assert strict != miss
        assert strict == read(store, cross_run=cross_run)


_SHA_U = 'a' * 40
_SHA_V = 'c' * 40


class TestEmitTrainMerged:
    @pytest.mark.parametrize(
        'landing',
        [
            TrainMerged('train-9', ('5387', '5388'), _SHA_U, TrainLandingKind.UNION, base_sha=_SHA_V),
            TrainMerged('train-9', ('5388',), _SHA_U, TrainLandingKind.ATTRIBUTED),
        ],
        ids=['union', 'attributed'],
    )
    def test_each_kind_is_written_as_its_own_payload(
        self, tmp_path: Path, landing: TrainMerged,
    ) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-A')

        row_id = emit_train_merged(
            store,
            task_id='5388',
            train_id=landing.train_id,
            member_task_ids=list(landing.member_task_ids),
            merge_commit_sha=landing.merge_commit_sha,
            kind=landing.kind,
            base_sha=landing.base_sha,
        )

        (row,) = _query_all(store.db_path)
        assert (row['id'], row['event_type'], row['task_id'], row['phase']) == (
            row_id, 'train_merged', '5388', 'merge',
        )
        assert json.loads(row['data']) == landing.to_event_data()

    def test_no_store_is_a_no_op(self) -> None:
        assert emit_train_merged(
            None,
            task_id='5388',
            train_id='train-9',
            member_task_ids=['5388'],
            merge_commit_sha=_SHA_U,
            kind=TrainLandingKind.ATTRIBUTED,
        ) is None

    @pytest.mark.parametrize(
        ('members', 'sha'), [([], _SHA_U), (['5388'], '')], ids=['no_members', 'blank_sha'],
    )
    def test_an_invalid_landing_is_logged_and_not_written(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture, members: list[str], sha: str,
    ) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-A')
        caplog.set_level(logging.ERROR, logger='orchestrator.event_store')

        row_id = emit_train_merged(
            store,
            task_id='5388',
            train_id='train-9',
            member_task_ids=members,
            merge_commit_sha=sha,
            kind=TrainLandingKind.UNION,
        )

        assert row_id is None
        assert _query_all(store.db_path) == []
        (record,) = caplog.records
        assert record.levelno == logging.ERROR
        assert 'train-9' in record.getMessage()


_ATTRIBUTED_WRITERS = pytest.mark.parametrize(
    'emit_attributed',
    [emit_attributed_train_landing, emit_legacy_attributed_train_landing],
    ids=['current', 'pre_8597'],
)


class TestLatestTrainLanding:
    """EventStore.latest_train_landing — the train_merged row that landed a task."""

    @staticmethod
    def _only_row(db_path: Path) -> dict:
        (row,) = [r for r in _query_all(db_path) if r['event_type'] == 'train_merged']
        return row

    @pytest.mark.parametrize('task_id', ['5387', '5388'], ids=['non_tip_member', 'tip'])
    def test_a_coalesced_train_member_resolves_to_the_union_merge(
        self, tmp_path: Path, task_id: str,
    ) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-A')
        emit_coalesced_train_landing(
            store, tip='5388', members=['5387', '5388'], sha=_SHA_U, train_id='coalesce-5388-ab',
        )

        landing = store.latest_train_landing(task_id)

        assert landing is not None
        assert (landing.task_id, landing.train_id, landing.merge_sha) == (
            task_id, 'coalesce-5388-ab', _SHA_U,
        )
        assert landing.members == ('5387', '5388')
        assert landing.spans_other_tasks is True
        assert landing.run_id == 'run-A'
        stamped = datetime.fromisoformat(self._only_row(store.db_path)['timestamp'])
        assert landing.landed_at == stamped
        assert landing.landed_at.tzinfo is not None

    @_ATTRIBUTED_WRITERS
    def test_an_attributed_passer_resolves_to_its_own_merge(
        self, tmp_path: Path, emit_attributed: Callable[..., None],
    ) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-A')
        emit_attributed(store, task_id='5390', sha=_SHA_V, train_id='train-9')

        landing = store.latest_train_landing('5390')

        assert landing is not None
        assert (landing.train_id, landing.merge_sha) == ('train-9', _SHA_V)
        assert landing.members == ('5390',)
        assert landing.spans_other_tasks is False

    def test_an_empty_store_is_a_miss(self, tmp_path: Path) -> None:
        assert EventStore(tmp_path / 'runs.db', 'run-A').latest_train_landing('5387') is None

    def test_a_task_no_train_landing_names_is_a_miss(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-A')
        emit_coalesced_train_landing(store, tip='5388', members=['5387', '5388'], sha=_SHA_U)

        assert store.latest_train_landing('5399') is None

    def test_a_derailed_train_is_not_a_landing(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-A')
        store.emit(
            EventType.train_derailed,
            task_id='5388',
            phase='merge',
            data={
                'train_id': 'train-d',
                'member_task_ids': ['5387', '5388'],
                'verdict': 'attributed',
                'derail_reason': 'verify failed',
            },
        )

        assert store.latest_train_landing('5387') is None
        assert store.latest_train_landing('5388') is None

    @_ATTRIBUTED_WRITERS
    def test_another_tasks_attributed_landing_is_a_miss(
        self, tmp_path: Path, emit_attributed: Callable[..., None],
    ) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-A')
        emit_attributed(store, task_id='5390', sha=_SHA_V)

        assert store.latest_train_landing('5391') is None

    @pytest.mark.parametrize('task_id', ['538', '87', '5387 '])
    def test_a_member_match_is_on_the_whole_id(self, tmp_path: Path, task_id: str) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-A')
        emit_coalesced_train_landing(store, tip='5388', members=['5387', '5388'], sha=_SHA_U)

        assert store.latest_train_landing(task_id) is None

    def test_the_newer_train_landing_wins(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-A')
        emit_coalesced_train_landing(
            store, tip='5388', members=['5387', '5388'], sha=_SHA_U, train_id='t-old',
        )
        emit_attributed_train_landing(store, task_id='5387', sha=_SHA_V, train_id='t-new')

        landing = store.latest_train_landing('5387')

        assert landing is not None
        assert (landing.train_id, landing.merge_sha) == ('t-new', _SHA_V)

    def test_the_default_is_run_scoped_and_cross_run_sees_history(self, tmp_path: Path) -> None:
        db_path = tmp_path / 'runs.db'
        emit_coalesced_train_landing(
            EventStore(db_path, 'run-A'), tip='5388', members=['5387', '5388'], sha=_SHA_U,
        )
        store_b = EventStore(db_path, 'run-B')

        assert store_b.latest_train_landing('5387') is None
        landing = store_b.latest_train_landing('5387', cross_run=True)
        assert landing is not None
        assert (landing.run_id, landing.merge_sha) == ('run-A', _SHA_U)

    @pytest.mark.parametrize(
        ('field', 'value', 'named'),
        [
            ('merge_sha', '', 'blank merge_sha'),
            ('landed_at', datetime(2026, 12, 1), 'is naive'),
            ('members', ('5388',), "omit task '5387'"),
        ],
        ids=['blank_sha', 'naive_landed_at', 'members_omit_task'],
    )
    def test_a_train_landing_refuses_an_inconsistent_value(
        self, field: str, value: object, named: str,
    ) -> None:
        valid = TrainLanding(
            task_id='5387', train_id='t', merge_sha=_SHA_U, members=('5387',),
            landed_at=datetime(2026, 12, 1, tzinfo=UTC), run_id='run-A',
        )

        with pytest.raises(ValueError, match=named):
            dataclasses.replace(valid, **{field: value})

    @_CROSS_RUN
    def test_an_unreadable_store_reads_as_a_miss_by_default(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture, cross_run: bool,
    ) -> None:
        store = _unreadable(EventStore(tmp_path / 'runs.db', 'run-A'))
        caplog.set_level(logging.WARNING, logger='orchestrator.event_store')

        assert store.latest_train_landing('5387', cross_run=cross_run) is None
        assert any(
            record.levelno == logging.WARNING
            and record.getMessage() == 'event_store.latest_train_landing failed'
            for record in caplog.records
        )

    @_CROSS_RUN
    def test_an_unreadable_store_raises_when_not_fire_safe(
        self, tmp_path: Path, cross_run: bool,
    ) -> None:
        store = _unreadable(EventStore(tmp_path / 'runs.db', 'run-A'))

        with pytest.raises(sqlite3.DatabaseError):
            store.latest_train_landing('5387', cross_run=cross_run, fire_safe=False)


_MF_INDEXES = {
    MergeFinalizedKey.request_id: 'idx_mf_request_id',
    MergeFinalizedKey.branch: 'idx_mf_branch',
    MergeFinalizedKey.task_id: 'idx_mf_task_id',
    MergeFinalizedKey.superseded_by: 'idx_mf_superseded_by',
    MergeFinalizedKey.absorbs: 'idx_mf_absorbs',
}


def _plan(db_path: Path, statement: tuple[str, tuple[str, ...]]) -> str:
    sql, params = statement
    with closing(sqlite3.connect(db_path)) as conn:
        return ' | '.join(row[3] for row in conn.execute(f'EXPLAIN QUERY PLAN {sql}', params))


def _index_names(db_path: Path) -> set[str]:
    with closing(sqlite3.connect(db_path)) as conn:
        rows = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='events'"
        ).fetchall()
    return {row[0] for row in rows}


class TestMergeFinalizedIndexes:
    """Every merge_finalized read seeks a partial index instead of filtering every such row.

    Plans are read with no sqlite_stat1, as on production's runs.db.
    """

    @pytest.mark.parametrize(
        ('key', 'index', 'latest_only'),
        [
            pytest.param(
                key, index, latest_only,
                id=f'{key.name}-{"latest" if latest_only else "all"}',
            )
            for key, index in _MF_INDEXES.items()
            for latest_only in (True, False)
        ],
    )
    def test_cross_run_lookup_searches_its_own_partial_index(
        self, tmp_path: Path, key: MergeFinalizedKey, index: str, latest_only: bool,
    ) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-A')

        plan = _plan(store.db_path, key.select('mr-miss', run_id=None, latest_only=latest_only))

        assert f'SEARCH events USING INDEX {index} (' in plan, plan

    @pytest.mark.parametrize('key', list(MergeFinalizedKey), ids=lambda key: key.name)
    def test_run_scoped_lookup_never_filters_every_merge_finalized_row(
        self, tmp_path: Path, key: MergeFinalizedKey,
    ) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-A')

        plan = _plan(store.db_path, key.select('mr-miss', run_id='run-A', latest_only=True))

        assert plan.startswith('SEARCH events USING INDEX'), plan
        assert 'idx_events_type' not in plan, plan

    def test_a_store_written_before_the_indexes_gains_them_at_startup(
        self, tmp_path: Path,
    ) -> None:
        db_path = tmp_path / 'runs.db'
        _emit_finalized(
            EventStore(db_path, 'run-A'),
            request_id='mr-old',
            task_id='T-old',
            branch='feature-old',
            state='blocked',
            superseded_by='coalesce-old',
            absorbed_request_ids=['mr-loser'],
        )
        with closing(sqlite3.connect(db_path)) as conn:
            for name in _MF_INDEXES.values():
                conn.execute(f'DROP INDEX IF EXISTS {name}')
            conn.commit()
        assert set(_MF_INDEXES.values()).isdisjoint(_index_names(db_path))

        store_b = EventStore(db_path, 'run-B')

        assert set(_MF_INDEXES.values()) <= _index_names(db_path)
        keys: list[_LookupKey] = [
            {'request_id': 'mr-old'}, {'branch': 'feature-old'}, {'task_id': 'T-old'},
        ]
        for key in keys:
            row = store_b.latest_merge_finalized(**key, cross_run=True)
            assert row is not None, key
            assert (row['request_id'], row['run_id']) == ('mr-old', 'run-A'), key
        members = store_b.merge_finalized_superseded_by('coalesce-old', cross_run=True)
        assert [r['request_id'] for r in members] == ['mr-old']
        primary = store_b.merge_finalized_absorbing('mr-loser', cross_run=True)
        assert primary is not None
        assert primary['request_id'] == 'mr-old'


class TestFetchEventsByTypeAllRuns:
    """``fetch_events_by_type_all_runs`` is the restart-durable (run-agnostic)
    counterpart to ``fetch_events_by_type`` (task 2752).

    The durable verified-green checkpoint must read a ``workflow_verify`` row
    emitted in a PRIOR orchestrator run (a run whose ``run_id`` differs from
    the current one), which the run-scoped ``fetch_events_by_type`` cannot
    see.  The optional ``task_id=`` filter bounds the cross-run result set to
    a single task's handful of rows.
    """

    def test_reads_across_runs_where_run_scoped_reader_sees_nothing(
        self, tmp_path: Path
    ) -> None:
        """A green emitted under run-A is visible to a run-B reader via
        ``fetch_events_by_type_all_runs`` but NOT via ``fetch_events_by_type``."""
        db_path = tmp_path / 'runs.db'
        store_a = EventStore(db_path, run_id='run-A')
        store_a.emit(
            EventType.workflow_verify,
            task_id='42',
            data={'passed': True, 'tip_sha': 'tipA', 'base_sha': 'b'},
        )
        store_a.emit(
            EventType.workflow_verify,
            task_id='99',
            data={'passed': True, 'tip_sha': 'tip99', 'base_sha': 'b'},
        )

        # A fresh run on the SAME db — the cross-restart scenario.
        store_b = EventStore(db_path, run_id='run-B')

        all_runs = store_b.fetch_events_by_type_all_runs(EventType.workflow_verify)
        assert len(all_runs) == 2, all_runs
        assert {row['task_id'] for row in all_runs} == {'42', '99'}
        assert all(row['run_id'] == 'run-A' for row in all_runs)

        # The run-scoped reader on run-B sees no prior-run rows.
        assert store_b.fetch_events_by_type(EventType.workflow_verify) == []

    def test_task_id_filter_returns_only_that_tasks_rows_with_parsed_data(
        self, tmp_path: Path
    ) -> None:
        """The optional ``task_id=`` filter narrows to one task; ``data`` is a dict."""
        db_path = tmp_path / 'runs.db'
        store_a = EventStore(db_path, run_id='run-A')
        store_a.emit(
            EventType.workflow_verify,
            task_id='42',
            data={'passed': True, 'tip_sha': 'tipA', 'base_sha': 'b'},
        )
        store_a.emit(EventType.workflow_verify, task_id='99', data={'passed': True})

        store_b = EventStore(db_path, run_id='run-B')
        rows = store_b.fetch_events_by_type_all_runs(
            EventType.workflow_verify, task_id='42'
        )
        assert len(rows) == 1, rows
        assert rows[0]['task_id'] == '42'
        assert rows[0]['data'] == {'passed': True, 'tip_sha': 'tipA', 'base_sha': 'b'}
        assert isinstance(rows[0]['data'], dict)

    def test_empty_store_and_task_miss_return_empty_list(
        self, tmp_path: Path
    ) -> None:
        """No matching rows (empty store, or a task_id with no rows) → []."""
        db_path = tmp_path / 'runs.db'
        store = EventStore(db_path, run_id='run-A')
        assert store.fetch_events_by_type_all_runs(EventType.workflow_verify) == []

        store.emit(
            EventType.workflow_verify,
            task_id='42',
            data={'passed': True, 'tip_sha': 'tipA'},
        )
        assert store.fetch_events_by_type_all_runs(
            EventType.workflow_verify, task_id='does-not-exist'
        ) == []

    def test_after_id_returns_only_newer_rows_across_runs_oldest_first(
        self, tmp_path: Path
    ) -> None:
        db_path = tmp_path / 'runs.db'
        store_a = EventStore(db_path, run_id='run-A')
        for n in range(2):
            store_a.emit(EventType.merge_verify, task_id=f'a{n}', data={'n': n})
        store_b = EventStore(db_path, run_id='run-B')
        for n in range(2, 4):
            store_b.emit(EventType.merge_verify, task_id=f'b{n}', data={'n': n})
        every = store_b.fetch_events_by_type_all_runs(EventType.merge_verify)
        floor = every[0]['id']

        rows = store_b.fetch_events_by_type_all_runs(EventType.merge_verify, after_id=floor)

        assert [row['data']['n'] for row in rows] == [1, 2, 3]
        assert [row['run_id'] for row in rows] == ['run-A', 'run-B', 'run-B']
        assert all(row['id'] > floor for row in rows)
        assert [row['data']['n'] for row in every] == [0, 1, 2, 3]
        assert store_b.fetch_events_by_type_all_runs(EventType.merge_verify, after_id=0) == every

    def test_an_unreadable_store_raises_when_not_fire_safe(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        store = _unreadable(EventStore(tmp_path / 'runs.db', 'run-A'))
        caplog.set_level(logging.WARNING, logger='orchestrator.event_store')

        with pytest.raises(sqlite3.DatabaseError):
            store.fetch_events_by_type_all_runs(EventType.merge_finalized, fire_safe=False)

        assert 'event_store.fetch_events_by_type_all_runs failed' not in caplog.messages

    def test_an_unreadable_store_reads_as_empty_by_default(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        store = _unreadable(EventStore(tmp_path / 'runs.db', 'run-A'))
        caplog.set_level(logging.WARNING, logger='orchestrator.event_store')

        assert store.fetch_events_by_type_all_runs(EventType.merge_finalized) == []
        assert 'event_store.fetch_events_by_type_all_runs failed' in caplog.messages

    def test_a_review_checkpoint_run_row_round_trips(self, tmp_path: Path) -> None:
        assert EventType.review_checkpoint_run.value == 'review_checkpoint_run'
        db_path = tmp_path / 'runs.db'
        EventStore(db_path, run_id='run-A').emit(
            EventType.review_checkpoint_run, data={'review_id': 'r1', 'mode': 'full'},
        )

        rows = EventStore(db_path, run_id='run-B').fetch_events_by_type_all_runs(
            EventType.review_checkpoint_run, fire_safe=False,
        )

        assert [row['data'] for row in rows] == [{'review_id': 'r1', 'mode': 'full'}]
        assert rows[0]['event_type'] == 'review_checkpoint_run'


class TestFetchRecentEventsByType:
    """``fetch_recent_events_by_type`` reads the newest rows of one type across runs (task 8528)."""

    def test_returns_the_newest_limit_rows_across_runs_oldest_first(
        self, tmp_path: Path
    ) -> None:
        db_path = tmp_path / 'runs.db'
        store_a = EventStore(db_path, run_id='run-A')
        for n in range(3):
            store_a.emit(EventType.merge_verify, task_id=f'a{n}', data={'n': n})
        store_a.emit(EventType.workflow_verify, task_id='other', data={'n': 99})
        store_b = EventStore(db_path, run_id='run-B')
        for n in range(3, 5):
            store_b.emit(EventType.merge_verify, task_id=f'b{n}', data={'n': n})

        rows = store_b.fetch_recent_events_by_type(EventType.merge_verify, limit=4)

        assert [row['data']['n'] for row in rows] == [1, 2, 3, 4]
        assert [row['run_id'] for row in rows] == ['run-A', 'run-A', 'run-B', 'run-B']

    def test_an_empty_store_returns_an_empty_list(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'runs.db', run_id='run-A')

        assert store.fetch_recent_events_by_type(EventType.merge_verify, limit=10) == []


class TestMergeSerialLaneBreachedEventType:
    """EventType.merge_serial_lane_breached must exist and round-trip (task 2930/η).

    The C4 serial-lane TRIPWIRE (PRD merge-worktree-lifecycle-integrity §4 C4,
    §9 row 10): a second concurrent LOCAL merge verify was dispatched while the
    _MERGE_AHEAD_BOUND-derived per-host in-flight bound is 1.  DETECTION ONLY —
    the dispatch is not blocked.  Resolves PRD §11 Open Q4 (the tentative
    `merge_serial_lane_violation` is rejected: no enum member contains
    `violation`, `tripwire` or `guard`; the house shape is
    <subject>_<past-participle-outcome>).
    """

    def test_merge_serial_lane_breached_member_exists_and_name_equals_value(self) -> None:
        """merge_serial_lane_breached must exist with value == name (project convention)."""
        assert EventType.merge_serial_lane_breached == 'merge_serial_lane_breached'
        assert (
            EventType.merge_serial_lane_breached.value
            == EventType.merge_serial_lane_breached.name
        )

    def test_merge_serial_lane_breached_round_trip(self, tmp_path: Path) -> None:
        """Emitting the tripwire event writes exactly one row whose data round-trips.

        The round-trip half is what proves the payload is JSON-serialisable:
        EventStore.emit is documented "Never raises" and wraps its whole body in
        a blanket `except Exception: logger.warning(...)`, so an unserialisable
        value would SILENTLY DROP the row — a mock-only test would never notice.
        """
        db_path = tmp_path / 'sl_test.db'
        store = EventStore(db_path, 'run-sl')
        store.emit(
            EventType.merge_serial_lane_breached,
            task_id='5326',
            phase='merge',
            data={
                'local_inflight': 2,
                'per_host_bound': 1,
                'merge_ahead_bound': 1,
                'num_hosts': 1,
                'branch': 'task/5326',
                'request_id': 'mr-29dfdbc2',
                'host': 'local',
            },
        )

        conn = sqlite3.connect(str(db_path))
        rows = conn.execute(
            "SELECT event_type, task_id, phase, "
            "json_extract(data, '$.local_inflight') AS local_inflight, "
            "json_extract(data, '$.per_host_bound') AS per_host_bound, "
            "json_extract(data, '$.merge_ahead_bound') AS merge_ahead_bound, "
            "json_extract(data, '$.num_hosts') AS num_hosts, "
            "json_extract(data, '$.branch') AS branch, "
            "json_extract(data, '$.request_id') AS request_id, "
            "json_extract(data, '$.host') AS host "
            "FROM events WHERE event_type = 'merge_serial_lane_breached'"
        ).fetchall()
        conn.close()

        assert len(rows) == 1
        assert rows[0][0] == 'merge_serial_lane_breached'
        assert rows[0][1] == '5326'
        assert rows[0][2] == 'merge'
        assert rows[0][3] == 2
        assert rows[0][4] == 1
        assert rows[0][5] == 1
        assert rows[0][6] == 1
        assert rows[0][7] == 'task/5326'
        assert rows[0][8] == 'mr-29dfdbc2'
        assert rows[0][9] == 'local'


class TestPinBlockedEventType:
    """``pin_blocked`` names why a pinned task cannot dispatch (task 6040)."""

    def test_pin_blocked_round_trips(self, tmp_path: Path) -> None:
        assert EventType.pin_blocked.value == EventType.pin_blocked.name == 'pin_blocked'

        db_path = tmp_path / 'e.db'
        store = EventStore(db_path, 'run-1')
        store.emit(
            EventType.pin_blocked,
            task_id='P',
            data={
                'task_id': 'P',
                'pin_order': 1,
                'head': True,
                'blockers': [{'module': 'w.py', 'owner': 'H', 'kind': 'held'}],
            },
        )

        conn = sqlite3.connect(str(db_path))
        rows = conn.execute(
            "SELECT task_id, json_extract(data, '$.blockers[0].owner') "
            "FROM events WHERE event_type = 'pin_blocked'"
        ).fetchall()
        conn.close()

        assert rows == [('P', 'H')]


class TestParkRefusedEventType:
    """``park_refused`` names the parks a candidate waits on, none outranking it (task 6328)."""

    def test_park_refused_round_trips(self, tmp_path: Path) -> None:
        assert EventType.park_refused.value == EventType.park_refused.name == 'park_refused'

        data = {
            'task_id': 'B',
            'priority': 'critical',
            'episode_secs': 1800.0,
            'blockers': [{'module': 'x.py', 'owner': 'A', 'kind': 'parked'}],
            'park_owners': [{
                'owner': 'A',
                'source': 'fairness',
                'tier': 'critical',
                'park_age_secs': 7200.0,
                'waiting_on': [{'module': 'z.py', 'owner': 'H', 'kind': 'held'}],
            }],
        }
        db_path = tmp_path / 'e.db'
        store = EventStore(db_path, 'run-1')
        store.emit(EventType.park_refused, task_id='B', data=data)

        conn = sqlite3.connect(str(db_path))
        rows = conn.execute(
            "SELECT task_id, data FROM events WHERE event_type = 'park_refused'"
        ).fetchall()
        conn.close()

        assert [(task_id, json.loads(raw)) for task_id, raw in rows] == [('B', data)]


_DEFECT_EVENT_DATA = {
    'defect_plan_check': {
        'site': 'plan',
        'mode': 'enforce',
        'outcome': 'missing',
        'defect_refs': ['human:7052:1'],
        'action': 'repair',
        'defect_plan_repairs_total': 0,
        'live_records': True,
    },
    'defect_proof': {'ref': 'human:7052:1', 'result': 'proven'},
    'defect_keep_check': {'refs': ['human:7052:1'], 'kept': True},
}


class TestDefectEventTypes:
    """The defect-test contract's three event types (plans/defect-tests-prd.md leaves ε, ζ2, η)."""

    @pytest.mark.parametrize('value', sorted(_DEFECT_EVENT_DATA))
    def test_round_trips(self, tmp_path: Path, value: str) -> None:
        event_type = EventType(value)
        data = _DEFECT_EVENT_DATA[value]
        store = EventStore(tmp_path / 'e.db', 'run-1')

        store.emit(event_type, task_id='7052', data=data)

        rows = _query_all(tmp_path / 'e.db')
        assert [(row['event_type'], json.loads(row['data'])) for row in rows] == [(value, data)]
        assert event_type.name == value


class TestBatchStateReads:
    """The batch state's write and reads (task 11051, plans/merge-pool-batches-prd.md 6.6)."""

    def test_the_three_batch_state_event_types(self) -> None:
        assert (
            EventType.merge_batch_state.value,
            EventType.merge_batch_state_checkpoint.value,
            EventType.merge_batch_state_rebuild.value,
        ) == ('merge_batch_state', 'merge_batch_state_checkpoint', 'merge_batch_state_rebuild')

    def test_emit_checked_says_the_row_was_written(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'events.db', 'run-a')

        written = store.emit_checked(EventType.merge_batch_state, data={'change': 'alone'})

        assert written is True
        newest = store.fetch_newest(EventType.merge_batch_state)
        assert newest is not None
        assert newest['data'] == {'change': 'alone'}

    def test_emit_checked_says_the_write_failed(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'events.db', 'run-a')
        store.db_path.unlink()
        store.db_path.mkdir()

        assert store.emit_checked(EventType.merge_batch_state, data={'change': 'alone'}) is False

    def test_fetch_events_after_reads_named_types_after_an_id_across_runs(self, tmp_path: Path) -> None:
        first = EventStore(tmp_path / 'events.db', 'run-a')
        second = EventStore(tmp_path / 'events.db', 'run-b')
        before = first.emit(EventType.merge_batch_state, data={'n': 0})
        assert before is not None
        first.emit(EventType.merge_batch_state, data={'n': 1})
        second.emit(EventType.merge_observation, data={'n': 'other type'})
        second.emit(EventType.merge_batch_state, data={'n': 2})
        first.emit(EventType.merge_batch_state_checkpoint, data={'n': 3})

        rows = second.fetch_events_after(
            [EventType.merge_batch_state, EventType.merge_batch_state_checkpoint], before, 10,
        )

        assert [(r['run_id'], r['data']['n']) for r in rows] == [('run-a', 1), ('run-b', 2), ('run-a', 3)]
        assert {'id', 'timestamp', 'run_id', 'data'} <= rows[0].keys()

    def test_fetch_events_after_stops_at_the_limit(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'events.db', 'run-a')
        for n in range(5):
            store.emit(EventType.merge_batch_state, data={'n': n})

        rows = store.fetch_events_after([EventType.merge_batch_state], 0, 3)

        assert [r['data']['n'] for r in rows] == [0, 1, 2]

    def test_fetch_newest_reads_the_newest_row_of_a_type_across_runs(self, tmp_path: Path) -> None:
        first = EventStore(tmp_path / 'events.db', 'run-a')
        second = EventStore(tmp_path / 'events.db', 'run-b')
        first.emit(EventType.merge_batch_state_checkpoint, data={'n': 1})
        second.emit(EventType.merge_batch_state_checkpoint, data={'n': 2})
        first.emit(EventType.merge_batch_state, data={'n': 3})

        newest = first.fetch_newest(EventType.merge_batch_state_checkpoint)

        assert newest is not None
        assert (newest['run_id'], newest['data']) == ('run-b', {'n': 2})

    def test_fetch_newest_is_none_with_no_row(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'events.db', 'run-a')

        assert store.fetch_newest(EventType.merge_batch_state_checkpoint) is None

    def test_fetch_events_after_raises_when_the_store_cannot_be_read(self, tmp_path: Path) -> None:
        store = _unreadable(EventStore(tmp_path / 'events.db', 'run-a'))

        with pytest.raises(sqlite3.DatabaseError):
            store.fetch_events_after([EventType.merge_batch_state], 0, 10)

    def test_fetch_newest_raises_when_the_store_cannot_be_read(self, tmp_path: Path) -> None:
        store = _unreadable(EventStore(tmp_path / 'events.db', 'run-a'))

        with pytest.raises(sqlite3.DatabaseError):
            store.fetch_newest(EventType.merge_batch_state_checkpoint)


class TestMainProbeEventType:
    """``EventType.main_probe`` and the windowed cross-run read (task 12045)."""

    def test_main_probe_round_trips_through_emit(self, tmp_path: Path) -> None:
        db_path = tmp_path / 'runs.db'
        store = EventStore(db_path, 'run-a')

        store.emit(
            EventType.main_probe, task_id='7', phase='verify', role='task',
            data={'path': 'legacy_probe'}, duration_ms=1234,
        )

        assert EventType.main_probe == 'main_probe'
        [row] = _query_all(db_path)
        assert (row['event_type'], row['task_id'], row['phase'], row['role'], row['duration_ms']) == (
            'main_probe', '7', 'verify', 'task', 1234,
        )
        assert json.loads(row['data']) == {'path': 'legacy_probe'}


def _set_timestamp(db_path: Path, row_id: int | None, timestamp: str) -> None:
    with closing(sqlite3.connect(str(db_path))) as conn:
        conn.execute('UPDATE events SET timestamp = ? WHERE id = ?', (timestamp, row_id))
        conn.commit()


class TestFetchEventsSince:
    """``fetch_events_since`` reads one type's rows at or after a moment, across runs (task 12045)."""

    def test_returns_rows_of_the_type_at_or_after_since_oldest_first_across_runs(
        self, tmp_path: Path
    ) -> None:
        db_path = tmp_path / 'runs.db'
        store_a = EventStore(db_path, 'run-A')
        store_b = EventStore(db_path, 'run-B')
        old = store_a.emit(EventType.main_probe, task_id='old', data={'n': 0})
        edge = store_a.emit(EventType.main_probe, task_id='edge', data={'n': 1})
        store_a.emit(EventType.merge_verify, task_id='other-type', data={'n': 9})
        store_b.emit(EventType.main_probe, task_id='new', data={'n': 2})
        since = datetime(2026, 12, 19, 12, 0, tzinfo=UTC)
        _set_timestamp(db_path, old, '2026-12-19T11:59:59+00:00')
        _set_timestamp(db_path, edge, since.isoformat())

        rows = store_b.fetch_events_since(EventType.main_probe, since)

        assert [row['task_id'] for row in rows] == ['edge', 'new']
        assert [row['run_id'] for row in rows] == ['run-A', 'run-B']
        assert [row['data'] for row in rows] == [{'n': 1}, {'n': 2}]
        assert set(rows[0]) == set(store_b.fetch_events_by_type_all_runs(EventType.main_probe)[0])

    def test_exclude_task_id_drops_only_that_tasks_rows(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-A')
        store.emit(EventType.main_probe, task_id='7', data={'n': 1})
        store.emit(EventType.main_probe, task_id='8', data={'n': 2})
        store.emit(EventType.main_probe, task_id=None, data={'n': 3})
        since = datetime(2000, 1, 1, tzinfo=UTC)

        rows = store.fetch_events_since(EventType.main_probe, since, exclude_task_id='7')

        assert [row['data']['n'] for row in rows] == [2, 3]
        assert len(store.fetch_events_since(EventType.main_probe, since)) == 3

    def test_since_in_another_timezone_is_compared_in_utc(self, tmp_path: Path) -> None:
        from datetime import timedelta, timezone

        db_path = tmp_path / 'runs.db'
        store = EventStore(db_path, 'run-A')
        row = store.emit(EventType.main_probe, task_id='t', data={'n': 1})
        _set_timestamp(db_path, row, '2026-12-19T12:30:00+00:00')
        plus_two = timezone(timedelta(hours=2))

        assert store.fetch_events_since(EventType.main_probe, datetime(2026, 12, 19, 14, 0, tzinfo=plus_two))
        assert store.fetch_events_since(EventType.main_probe, datetime(2026, 12, 19, 15, 0, tzinfo=plus_two)) == []

    def test_an_unopenable_db_answers_empty_and_warns(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-A')
        store.db_path = tmp_path  # a directory where the file should be

        with caplog.at_level(logging.WARNING, logger='orchestrator.event_store'):
            rows = store.fetch_events_since(EventType.main_probe, datetime.now(UTC))

        assert rows == []
        assert any('fetch_events_since' in r.getMessage() for r in caplog.records)

    def test_a_store_that_skipped_init_answers_empty(self) -> None:
        store = EventStore.__new__(EventStore)

        assert store.fetch_events_since(EventType.main_probe, datetime.now(UTC)) == []

    def test_fire_safe_false_re_raises_a_failed_read(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-A')
        store.db_path = tmp_path  # a directory where the file should be

        with pytest.raises(sqlite3.OperationalError):
            store.fetch_events_since(EventType.main_probe, datetime.now(UTC), fire_safe=False)


def _pin_event(mutation_id: str, at: datetime, task_id: str = 'T') -> IdempotentEvent:
    return IdempotentEvent(
        EventType.task_pinned, at, task_id,
        {'mutation_id': mutation_id, 'schema_version': 2},
    )


class TestEmitIdempotent:
    _T1 = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    _T2 = datetime(2026, 1, 2, 3, 4, 6, tzinfo=UTC)

    def test_writes_each_event_at_its_own_timestamp(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-1')
        written = store.emit_idempotent([_pin_event('m1', self._T1), _pin_event('m2', self._T2, 'U')])
        assert written == 2
        rows = store.fetch_events_by_type(EventType.task_pinned)
        assert [(r['timestamp'], r['task_id'], r['data']['mutation_id']) for r in rows] == [
            (self._T1.isoformat(), 'T', 'm1'),
            (self._T2.isoformat(), 'U', 'm2'),
        ]

    def test_replaying_a_batch_writes_nothing(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-1')
        batch = [_pin_event('m1', self._T1), _pin_event('m2', self._T2)]
        store.emit_idempotent(batch)
        assert store.emit_idempotent(batch) == 0
        assert len(_query_all(store.db_path)) == 2

    def test_replay_is_deduplicated_across_runs(self, tmp_path: Path) -> None:
        EventStore(tmp_path / 'runs.db', 'run-1').emit_idempotent([_pin_event('m1', self._T1)])
        later = EventStore(tmp_path / 'runs.db', 'run-2')
        assert later.emit_idempotent([_pin_event('m1', self._T1)]) == 0

    def test_a_mixed_batch_writes_only_the_new_event(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-1')
        store.emit_idempotent([_pin_event('m1', self._T1)])
        assert store.emit_idempotent([_pin_event('m1', self._T1), _pin_event('m2', self._T2)]) == 1
        assert [r['data']['mutation_id'] for r in _query_all_data(store.db_path)] == ['m1', 'm2']

    def test_a_non_idempotent_type_cannot_be_constructed(self) -> None:
        with pytest.raises(ValueError, match='invocation_end'):
            IdempotentEvent(EventType.invocation_end, self._T1, None, {'mutation_id': 'm'})

    def test_a_failed_write_raises_unlike_emit(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-1')
        with closing(sqlite3.connect(store.db_path)) as conn:
            conn.execute(
                'CREATE TRIGGER events_down BEFORE INSERT ON events '
                "BEGIN SELECT RAISE(ABORT, 'events down'); END"
            )
            conn.commit()
        assert store.emit(EventType.invocation_end, task_id='T') is None
        with pytest.raises(sqlite3.IntegrityError, match='events down'):
            store.emit_idempotent([_pin_event('m1', self._T1)])

    def test_the_mutation_id_index_exists(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-1')
        assert 'idx_events_pin_mutation_id' in _index_names(store.db_path)

    def test_legacy_rows_without_a_mutation_id_all_persist(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-1')
        with closing(sqlite3.connect(store.db_path)) as conn:
            conn.executemany(
                'INSERT INTO events (timestamp, run_id, task_id, event_type, data) '
                "VALUES (?, 'run-1', ?, 'task_pinned', ?)",
                [
                    (self._T1.isoformat(), 'A', json.dumps({'pin_order': 1})),
                    (self._T2.isoformat(), 'B', json.dumps({'pin_order': 2})),
                ],
            )
            conn.commit()
        assert len(store.fetch_events_by_type(EventType.task_pinned)) == 2

    @pytest.mark.parametrize('event_type', sorted(IDEMPOTENT_EVENT_TYPES))
    def test_emit_refuses_an_idempotent_type(
        self, tmp_path: Path, event_type: EventType, caplog: pytest.LogCaptureFixture,
    ) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-1')
        with caplog.at_level(logging.ERROR, logger='orchestrator.event_store'):
            assert store.emit(event_type, task_id='A', data={'pin_order': 1}) is None
            assert store.emit_checked(event_type, task_id='A') is False
        assert _query_all(store.db_path) == []
        assert 'emit_idempotent' in caplog.text


def _query_all_data(db_path: Path) -> list[dict]:
    return [{**row, 'data': json.loads(row['data'])} for row in _query_all(db_path)]
