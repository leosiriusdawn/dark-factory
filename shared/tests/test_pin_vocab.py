"""The pin journal's vocabulary and wire format: shared.pin_vocab and its run_events contract."""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta

import pytest

from shared.pin_vocab import (
    PIN_TRANSITION_COLUMNS,
    PIN_TRANSITION_INSERT_SQL,
    PIN_TRANSITIONS_DDL,
    DispatchCohort,
    JournalEntry,
    OverrideSource,
    PinActor,
    PinCheckpoint,
    PinMember,
    PinState,
    PinTransitionKind,
    PinTransitionReason,
    decode_checkpoint_event,
    decode_cohort_event,
    decode_transition_event,
    read_optional_source,
    read_reason,
    read_source,
    transition_from_row,
    transition_rows,
    unfinished_dep_predicate,
)
from shared.run_events import IDEMPOTENT_EVENT_TYPES, EventType, IdempotentEvent

_AT = datetime(2026, 12, 24, 12, 0, tzinfo=UTC)
_OP = OverrideSource.OPERATOR
_WD = OverrideSource.STARVATION_WATCHDOG
_MHF = OverrideSource.MAIN_HEALTH_FIX


def _pinned(source: OverrideSource, order: int) -> PinState:
    return PinState(source=source, pinned=True, pin_order=order)


def _unpinned(source: OverrideSource) -> PinState:
    return PinState(source=source, pinned=False, pin_order=None)


def _rows(before, after, *, reason=PinTransitionReason.OPERATOR_SET, **kw):
    return transition_rows(
        before, after, project_root='/proj', reason=reason,
        actor=PinActor.ORCHESTRATOR, effective_at=_AT, **kw,
    )


class TestTransitionRows:
    def test_absent_to_pinned_is_pinned(self) -> None:
        (row,) = _rows({}, {'T': _pinned(_OP, 1)})
        assert row.kind is PinTransitionKind.PINNED
        assert (row.before_source, row.before_order) == (None, None)
        assert (row.after_source, row.after_order) == (_OP, 1)

    def test_pinned_to_absent_is_unpinned(self) -> None:
        (row,) = _rows({'T': _pinned(_OP, 2)}, {})
        assert row.kind is PinTransitionKind.UNPINNED
        assert (row.before_source, row.before_order) == (_OP, 2)
        assert (row.after_source, row.after_order) == (None, None)
        assert row.terminal_status is None

    @pytest.mark.parametrize('status', ['done', 'cancelled'])
    def test_terminal_gc_of_a_pin_stamps_terminal_status(self, status: str) -> None:
        (row,) = _rows(
            {'T': _pinned(_OP, 1)}, {},
            reason=PinTransitionReason.TERMINAL_GC,
            terminal_statuses={'T': status},
        )
        assert row.kind is PinTransitionKind.TERMINAL_GC
        assert row.terminal_status == status
        assert row.before_source is _OP

    def test_clearing_an_automatic_pin_leaves_a_tombstone(self) -> None:
        (row,) = _rows({'T': _pinned(_MHF, 1)}, {'T': _unpinned(_MHF)})
        assert row.kind is PinTransitionKind.UNPINNED
        assert (row.after_source, row.after_order) == (_MHF, None)

    def test_deleting_a_tombstone_is_tombstone_cleared(self) -> None:
        (row,) = _rows({'T': _unpinned(_MHF)}, {})
        assert row.kind is PinTransitionKind.TOMBSTONE_CLEARED
        assert row.before_source is _MHF

    def test_terminal_gc_of_a_tombstone_carries_terminal_status(self) -> None:
        (row,) = _rows(
            {'T': _unpinned(_WD)}, {},
            reason=PinTransitionReason.TERMINAL_GC,
            terminal_statuses={'T': 'done'},
        )
        assert row.kind is PinTransitionKind.TOMBSTONE_CLEARED
        assert row.terminal_status == 'done'

    def test_moved_order_same_source_is_reordered(self) -> None:
        (row,) = _rows({'T': _pinned(_OP, 1)}, {'T': _pinned(_OP, 3)})
        assert row.kind is PinTransitionKind.REORDERED
        assert (row.before_order, row.after_order) == (1, 3)

    def test_source_change_while_pinned_is_owner_changed(self) -> None:
        (row,) = _rows({'T': _pinned(_WD, 4)}, {'T': _pinned(_MHF, 1)})
        assert row.kind is PinTransitionKind.OWNER_CHANGED
        assert (row.before_source, row.before_order) == (_WD, 4)
        assert (row.after_source, row.after_order) == (_MHF, 1)

    def test_unchanged_and_unpinned_operator_rows_give_no_row(self) -> None:
        before = {'A': _pinned(_OP, 1), 'B': _unpinned(_OP), 'C': _unpinned(_OP)}
        after = {'A': _pinned(_OP, 1), 'B': _unpinned(_OP)}
        assert _rows(before, after) == ()

    def test_rows_are_ordered_by_task_id(self) -> None:
        after = {'c': _pinned(_OP, 1), 'a': _pinned(_OP, 2), 'b': _pinned(_OP, 3)}
        assert [r.task_id for r in _rows({}, after)] == ['a', 'b', 'c']

    def test_context_is_carried_verbatim_onto_every_row(self) -> None:
        rows = transition_rows(
            {}, {'a': _pinned(_OP, 1), 'b': _pinned(_OP, 2)},
            project_root='/p', reason=PinTransitionReason.OPERATOR_REORDER,
            actor=PinActor.FUSED_MEMORY, effective_at=_AT, command_id='cmd-1',
        )
        assert len(rows) == 2
        for row in rows:
            assert row.project_root == '/p'
            assert row.reason is PinTransitionReason.OPERATOR_REORDER
            assert row.actor is PinActor.FUSED_MEMORY
            assert row.effective_at == _AT
            assert row.command_id == 'cmd-1'


def _tables(conn: sqlite3.Connection) -> dict[str, set[str]]:
    names = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")]
    return {
        n: {c[1] for c in conn.execute(f'PRAGMA table_info({n})')}
        for n in names if not n.startswith('sqlite_')
    }


class TestDdl:
    def test_creates_the_four_tables_with_their_columns(self) -> None:
        conn = sqlite3.connect(':memory:')
        conn.executescript(PIN_TRANSITIONS_DDL)
        tables = _tables(conn)
        assert tables['pin_queue_meta'] == {
            'project_root', 'pin_revision', 'override_revision', 'synced_seq', 'updated_at',
        }
        assert tables['pin_transitions'] == {
            'seq', 'project_root', 'task_id', 'kind', 'before_source', 'after_source',
            'before_order', 'after_order', 'reason', 'actor', 'effective_at',
            'command_id', 'terminal_status', 'schema_version',
        }
        assert tables['dispatch_pin_cohorts'] == {
            'project_root', 'task_id', 'dispatched_at', 'source', 'pin_order', 'synced_at',
        }
        assert tables['pin_command_results'] == {
            'command_id', 'project_root', 'plan_digest', 'result_json', 'created_at',
        }

    def test_running_it_twice_is_idempotent(self) -> None:
        conn = sqlite3.connect(':memory:')
        conn.executescript(PIN_TRANSITIONS_DDL)
        conn.executescript(PIN_TRANSITIONS_DDL)

    def test_insert_and_read_back_round_trips(self) -> None:
        conn = sqlite3.connect(':memory:')
        conn.executescript(PIN_TRANSITIONS_DDL)
        rows = transition_rows(
            {'a': _pinned(_WD, 2), 'b': _pinned(_OP, 1)},
            {'a': _pinned(_MHF, 1), 'c': _pinned(_OP, 2)},
            project_root='/p', reason=PinTransitionReason.TERMINAL_GC,
            actor=PinActor.ORCHESTRATOR, effective_at=_AT, command_id='c1',
            terminal_statuses={'b': 'cancelled'},
        )
        for row in rows:
            conn.execute(PIN_TRANSITION_INSERT_SQL, row.insert_params())
        read = conn.execute(
            f'SELECT {PIN_TRANSITION_COLUMNS} FROM pin_transitions ORDER BY seq'
        ).fetchall()
        assert tuple(transition_from_row(r).transition for r in read) == rows
        assert [r[0] for r in read] == [1, 2, 3]
        versions = {v for (v,) in conn.execute('SELECT schema_version FROM pin_transitions')}
        assert versions == {2}


class TestReadings:
    @pytest.mark.parametrize('source', list(OverrideSource))
    def test_read_source_maps_known_values(self, source: OverrideSource) -> None:
        assert read_source(source.value) is source

    @pytest.mark.parametrize('raw', ['bogus', None])
    def test_read_source_maps_unknown_values(self, raw: str | None) -> None:
        assert read_source(raw) == 'unknown'

    def test_read_optional_source_keeps_absence_apart_from_unknown(self) -> None:
        assert read_optional_source(None) is None
        assert read_optional_source('operator') is OverrideSource.OPERATOR
        assert read_optional_source('bogus') == 'unknown'

    @pytest.mark.parametrize('reason', list(PinTransitionReason))
    def test_read_reason_maps_known_values(self, reason: PinTransitionReason) -> None:
        assert read_reason(reason.value) is reason

    @pytest.mark.parametrize('raw', ['bogus', None])
    def test_read_reason_maps_unknown_values(self, raw: str | None) -> None:
        assert read_reason(raw) == 'unknown'


class TestUnfinishedDepPredicate:
    @pytest.mark.parametrize('status', ['done', 'cancelled'])
    def test_terminal_is_finished(self, status: str) -> None:
        assert unfinished_dep_predicate(status) is False

    @pytest.mark.parametrize('status', ['pending', 'in-progress', 'blocked', None, 'unknown'])
    def test_anything_else_is_unfinished(self, status: str | None) -> None:
        assert unfinished_dep_predicate(status) is True


def _entry(kind_before, kind_after, *, seq=7, at=_AT, **kw) -> JournalEntry:
    (row,) = transition_rows(
        kind_before, kind_after, project_root='/p',
        reason=kw.pop('reason', PinTransitionReason.OPERATOR_SET),
        actor=PinActor.FUSED_MEMORY, effective_at=at, **kw,
    )
    return JournalEntry(seq=seq, transition=row)


_KIND_CASES = [
    ({}, {'T': _pinned(_OP, 1)}, {}, EventType.task_pinned),
    ({'T': _pinned(_OP, 1)}, {}, {}, EventType.task_unpinned),
    (
        {'T': _pinned(_OP, 1)}, {},
        {'reason': PinTransitionReason.TERMINAL_GC, 'terminal_statuses': {'T': 'done'}},
        EventType.task_unpinned,
    ),
    ({'T': _pinned(_OP, 1)}, {'T': _pinned(_OP, 2)}, {}, EventType.pin_queue_reordered),
    ({'T': _pinned(_WD, 3)}, {'T': _pinned(_MHF, 1)}, {}, EventType.pin_owner_changed),
    ({'T': _unpinned(_MHF)}, {}, {}, EventType.pin_owner_changed),
]


class TestJournalEntryWire:
    @pytest.mark.parametrize(('before', 'after', 'kw', 'event_type'), _KIND_CASES)
    def test_event_type_timestamp_and_round_trip(self, before, after, kw, event_type) -> None:
        entry = _entry(before, after, **kw)
        event = entry.to_event()
        assert event.event_type is event_type
        assert event.timestamp == _AT
        assert event.task_id == 'T'
        decoded = decode_transition_event(event.event_type, event.data)
        row = entry.transition
        assert decoded.kind is row.kind
        assert (decoded.before_source, decoded.after_source) == (row.before_source, row.after_source)
        assert (decoded.before_order, decoded.after_order) == (row.before_order, row.after_order)
        assert decoded.reason is row.reason
        assert decoded.actor is row.actor
        assert decoded.terminal_status == row.terminal_status
        assert decoded.seq == entry.seq

    def test_mutation_id_is_deterministic_and_time_keyed(self) -> None:
        first = _entry({}, {'T': _pinned(_OP, 1)}).to_event()
        again = _entry({}, {'T': _pinned(_OP, 1)}).to_event()
        later = _entry({}, {'T': _pinned(_OP, 1)}, at=_AT + timedelta(seconds=1)).to_event()
        assert first.data['mutation_id'] == again.data['mutation_id']
        assert first.data['mutation_id'] != later.data['mutation_id']
        assert first.data['schema_version'] == 2


class TestCohortAndCheckpointWire:
    def test_dispatch_cohort_round_trips(self) -> None:
        cohort = DispatchCohort(
            project_root='/p', task_id='T', dispatched_at=_AT, source=_WD, pin_order=2,
        )
        event = cohort.to_event()
        assert event.event_type is EventType.pin_dispatch_cohort
        assert event.timestamp == _AT
        assert event.task_id == 'T'
        assert decode_cohort_event(event.data, task_id=event.task_id) == cohort

    def test_checkpoint_round_trips(self) -> None:
        checkpoint = PinCheckpoint(
            project_root='/p', synced_seq=12, effective_at=_AT,
            members=(PinMember('a', _MHF, 1), PinMember('b', _OP, 2)),
        )
        event = checkpoint.to_event()
        assert event.event_type is EventType.pin_journal_checkpoint
        assert event.timestamp == _AT
        assert event.task_id is None
        assert decode_checkpoint_event(event.data) == checkpoint

    def test_cohort_and_checkpoint_ids_differ_by_key(self) -> None:
        a = DispatchCohort('/p', 'T', _AT, _OP, 1).to_event().data['mutation_id']
        b = DispatchCohort('/p', 'U', _AT, _OP, 1).to_event().data['mutation_id']
        c = PinCheckpoint('/p', 3, _AT, ()).to_event().data['mutation_id']
        assert len({a, b, c}) == 3


class TestLegacyDecode:
    def test_legacy_task_pinned(self) -> None:
        decoded = decode_transition_event('task_pinned', {'pin_order': 3})
        assert decoded.kind is PinTransitionKind.PINNED
        assert decoded.after_order == 3
        assert (decoded.before_source, decoded.after_source) == ('unknown', 'unknown')
        assert decoded.reason == 'unknown'
        assert decoded.seq is None

    def test_legacy_task_unpinned(self) -> None:
        decoded = decode_transition_event('task_unpinned', {'previous_pin_order': 2})
        assert decoded.kind is PinTransitionKind.UNPINNED
        assert decoded.before_order == 2
        assert decoded.reason == 'unknown'

    def test_legacy_reorder_without_task(self) -> None:
        decoded = decode_transition_event('pin_queue_reordered', {'new_order': ['a', 'b']})
        assert decoded.kind is PinTransitionKind.REORDERED
        assert decoded.legacy_new_order == ('a', 'b')
        assert (decoded.before_source, decoded.after_source) == ('unknown', 'unknown')
        assert decoded.reason == 'unknown'

    def test_unrecognised_source_in_a_new_payload_reads_unknown(self) -> None:
        data = dict(_entry({}, {'T': _pinned(_OP, 1)}).to_event().data)
        data['after_source'] = 'future_owner'
        assert decode_transition_event('task_pinned', data).after_source == 'unknown'


class TestIdempotentEvent:
    def test_projected_types_are_exactly_six(self) -> None:
        assert frozenset({
            EventType.task_pinned, EventType.task_unpinned,
            EventType.pin_queue_reordered, EventType.pin_owner_changed,
            EventType.pin_journal_checkpoint, EventType.pin_dispatch_cohort,
        }) == IDEMPOTENT_EVENT_TYPES

    def test_refuses_a_non_idempotent_type(self) -> None:
        with pytest.raises(ValueError, match='invocation_end'):
            IdempotentEvent(EventType.invocation_end, _AT, None, {'mutation_id': 'm'})

    @pytest.mark.parametrize('data', [{}, {'mutation_id': ''}, {'mutation_id': '  '}])
    def test_refuses_a_blank_or_missing_mutation_id(self, data: dict) -> None:
        with pytest.raises(ValueError, match='mutation_id'):
            IdempotentEvent(EventType.task_pinned, _AT, 'T', data)

    def test_refuses_a_naive_timestamp(self) -> None:
        naive = datetime(2026, 12, 24, 12, 0)
        with pytest.raises(ValueError, match='2026-12-24'):
            IdempotentEvent(EventType.task_pinned, naive, 'T', {'mutation_id': 'm'})
