"""The test-unit cache's session journal (``verify_cache.units.journal``): the records the C client and
Python append to one session's journal, and the names of everything in a session directory.

Small cases on tmp_path only.
"""
from __future__ import annotations

import fcntl
import json
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from orchestrator.verify_cache.units import journal
from orchestrator.verify_cache.units.documents import TestUnitClass

FIRST_USE = journal.FirstUse(host='h1', pid=4100, sid=4000, cwd='/w', at=datetime(2026, 12, 25, 19, 0, tzinfo=UTC))
ENTERED = journal.Entered(
    test_unit='scripts/probe.sh', unit_class=TestUnitClass.INFRA, attempt=1, limit_seconds=30.0,
    unit_dir='u-AbC123', policy_key='0123456789abcdef', untraced_reason=None, started_ns=1_798_000_000_123_456_789,
    pid=4200, cwd='/w/scripts', unit_temp='/tmp/df-unit-x1', outputs=('/w/target/count', '/w/target/mark'),
)
ENDED = journal.Ended(unit_dir='u-AbC123', exit_code=0, signal=None, stopped=False, cpu_seconds=0.25, wall_seconds=1.5)
FAULT = journal.Fault(test_unit=None, reason='the session directory is gone')


def _lines(session: Path) -> list[dict[str, Any]]:
    return [json.loads(line) for line in (session / journal.JOURNAL).read_text().splitlines()]


class TestRoundTrip:
    def test_every_record_type_comes_back_as_it_was_appended(self, tmp_path: Path) -> None:
        records = (
            FIRST_USE,
            ENTERED,
            journal.Entered(
                test_unit='app$tests::one', unit_class=TestUnitClass.RUST, attempt=2, limit_seconds=None,
                unit_dir='u-Zz9999', policy_key='fedcba9876543210',
                untraced_reason=journal.UntracedReason.LATER_ATTEMPT, started_ns=1, pid=4300, cwd='/w/crate',
                unit_temp='/tmp/df-unit-x2',
            ),
            ENDED,
            journal.Ended(unit_dir='u-Zz9999', exit_code=None, signal=15, stopped=True, cpu_seconds=0.0,
                          wall_seconds=0.1),
            FAULT,
            journal.Fault(test_unit='scripts/probe.sh', reason='the policy file is not valid'),
        )
        for record in records:
            journal.append(tmp_path, record)

        read, offset = journal.read_journal(tmp_path)

        assert read == records
        assert offset == (tmp_path / journal.JOURNAL).stat().st_size

    def test_each_line_names_its_kind_under_one_record_key(self, tmp_path: Path) -> None:
        journal.append(tmp_path, ENTERED)
        journal.append(tmp_path, ENDED)

        assert [line['record'] for line in _lines(tmp_path)] == ['entered', 'ended']

    def test_reading_from_an_offset_returns_only_what_was_appended_since(self, tmp_path: Path) -> None:
        journal.append(tmp_path, ENTERED)
        _, offset = journal.read_journal(tmp_path)
        journal.append(tmp_path, ENDED)

        assert journal.read_journal(tmp_path, offset)[0] == (ENDED,)

    def test_a_session_with_no_journal_yet_has_no_records(self, tmp_path: Path) -> None:
        assert journal.read_journal(tmp_path) == ((), 0)

    def test_traced_says_whether_the_unit_ran_under_the_tracer(self) -> None:
        untraced = replace(ENTERED, untraced_reason=journal.UntracedReason.NEVER_TRACE)

        assert ENTERED.traced and not untraced.traced


class TestPartialAndInvalidLines:
    def test_a_partial_last_line_is_not_returned_and_the_offset_stays_before_it(self, tmp_path: Path) -> None:
        journal.append(tmp_path, ENTERED)
        complete = (tmp_path / journal.JOURNAL).stat().st_size
        with open(tmp_path / journal.JOURNAL, 'a') as handle:
            handle.write('{"record":"ended","unit_dir":"u-Ab')

        assert journal.read_journal(tmp_path) == ((ENTERED,), complete)

    def test_an_unknown_record_kind_names_its_byte_offset(self, tmp_path: Path) -> None:
        journal.append(tmp_path, ENTERED)
        offset = (tmp_path / journal.JOURNAL).stat().st_size
        with open(tmp_path / journal.JOURNAL, 'a') as handle:
            handle.write('{"record":"exploded"}\n')

        with pytest.raises(journal.JournalError, match=rf'byte {offset}\b.*exploded'):
            journal.read_journal(tmp_path)

    def test_read_lines_keeps_a_line_that_is_no_record_as_its_error_and_reads_on(self, tmp_path: Path) -> None:
        journal.append(tmp_path, ENTERED)
        bad = (tmp_path / journal.JOURNAL).stat().st_size
        with open(tmp_path / journal.JOURNAL, 'a') as handle:
            handle.write('{"record":"ent{"record":"exploded"}\n')
        after = (tmp_path / journal.JOURNAL).stat().st_size
        journal.append(tmp_path, ENDED)

        lines, offset = journal.read_lines(tmp_path)

        assert [line.offset for line in lines] == [0, bad, after]
        assert (lines[0].record, lines[2].record) == (ENTERED, ENDED)
        assert isinstance(lines[1].record, journal.JournalError) and f'byte {bad}' in str(lines[1].record)
        assert offset == (tmp_path / journal.JOURNAL).stat().st_size

    @pytest.mark.parametrize(('change', 'field'), [
        (lambda line: line.pop('attempt'), 'attempt'),
        (lambda line: line.update(colour='blue'), 'colour'),
        (lambda line: line.update(attempt='one'), 'attempt'),
    ])
    def test_a_missing_extra_or_mistyped_field_names_its_byte_offset_and_the_field(
        self, tmp_path: Path, change: Any, field: str,
    ) -> None:
        line = ENTERED.to_wire()
        change(line)
        (tmp_path / journal.JOURNAL).write_text(json.dumps(line) + '\n')

        with pytest.raises(journal.JournalError, match=rf'byte 0\b.*{field}'):
            journal.read_journal(tmp_path)


class TestUnitsWithoutEnd:
    def test_an_entered_unit_with_no_end_is_named_and_an_ended_one_is_not(self) -> None:
        killed = replace(ENTERED, unit_dir='u-Kill01', test_unit='scripts/killed.sh')

        assert journal.units_without_end((FIRST_USE, ENTERED, killed, ENDED, FAULT)) == (killed,)


class TestNames:
    def test_the_session_directory_names_are_distinct_plain_names(self) -> None:
        names = (
            journal.SESSION_FILE, journal.JOURNAL, journal.UNITS_DIR, journal.CLIENT_DIR, journal.COLLECTOR_LOCK,
            journal.COLLECTOR_STOP, journal.DRAIN_REQUEST, journal.DRAIN_DONE, journal.COLLECTOR_STATE,
            journal.LATER_RUNS_LOCK,
        )
        unit_names = (
            journal.COMMAND, journal.TRACE, journal.TRACE_LOCK, journal.TRACER_CPU, journal.OUTPUTS_DIR,
            journal.COLLECTED, journal.UNTRACED_MARK, journal.LATER_LIMIT, journal.LATER_OUTPUT,
        )

        for group in (names, unit_names):
            assert len(set(group)) == len(group)
            assert all(name and '/' not in name for name in group)

    def test_a_units_directory_lies_under_the_sessions_units_directory(self, tmp_path: Path) -> None:
        assert journal.unit_directory(tmp_path, ENTERED.unit_dir) == tmp_path / journal.UNITS_DIR / 'u-AbC123'

    @pytest.mark.parametrize('name', ['', '.', '..', 'a/b'])
    def test_a_unit_dir_that_is_not_one_plain_name_is_refused(self, tmp_path: Path, name: str) -> None:
        with pytest.raises(ValueError, match='unit_dir'):
            journal.unit_directory(tmp_path, name)


class TestCollectorRunning:
    def test_it_is_running_only_while_its_lock_is_held(self, tmp_path: Path) -> None:
        lock = tmp_path / journal.COLLECTOR_LOCK
        absent = journal.collector_running(tmp_path)
        with open(lock, 'a') as handle:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            held = journal.collector_running(tmp_path)

        assert (absent, held, journal.collector_running(tmp_path)) == (False, True, False)


OPENED = journal.Opened(
    at=datetime(2026, 12, 26, 9, 0, tzinfo=UTC), pass_name='debug.json',
    programs=('/w/target/debug/deps/app-0123', '/w/target/debug/deps/lib-4567'),
)
REPLAYED = journal.Replayed(test_unit='scripts/probe.sh', unit_class=TestUnitClass.INFRA, attempt=1,
                            started_ns=1_798_000_000_123_456_789, pid=4400, policy_key='0123456789abcdef')


class TestOpenedAndReplayed:
    def test_a_begun_an_opened_and_a_replayed_record_come_back_as_appended(self, tmp_path: Path) -> None:
        begun = journal.Begun('0123.json')
        for record in (begun, OPENED, ENTERED, ENDED, REPLAYED):
            journal.append(tmp_path, record)

        assert journal.read_journal(tmp_path)[0] == (begun, OPENED, ENTERED, ENDED, REPLAYED)

    def test_a_begun_record_names_a_document_and_no_path(self) -> None:
        with pytest.raises(ValueError, match='document'):
            journal.Begun('../0123.json')

    def test_an_opened_record_at_a_naive_instant_is_refused(self) -> None:
        with pytest.raises(ValueError, match='at'):
            replace(OPENED, at=datetime(2026, 12, 26, 9, 0))

    def test_a_replayed_line_as_the_client_spells_it_reads_as_that_record(self, tmp_path: Path) -> None:
        (tmp_path / journal.JOURNAL).write_text(
            '{"record":"replayed","test_unit":"scripts/probe.sh","class":"infra","attempt":1,'
            '"started_ns":1798000000123456789,"pid":4400,"policy_key":"0123456789abcdef"}\n'
        )

        assert journal.read_journal(tmp_path)[0] == (REPLAYED,)

    def test_a_replayed_unit_is_no_unit_without_an_end(self) -> None:
        assert journal.units_without_end((OPENED, REPLAYED, ENTERED, ENDED)) == ()


@pytest.mark.defect('review:15453:bf283015ceee')
class TestUnitsFellBack:
    """R1: units whose `run` started the test itself, on a fault of its own before the client did."""

    def test_are_those_a_fault_names_that_no_attempt_entered_or_replayed_each_once(self) -> None:
        fell_back = tuple(journal.Fault(unit, 'prepare failed') for unit in ('scripts/a.sh', 'scripts/b.sh', 'scripts/a.sh'))

        assert journal.units_fell_back((FIRST_USE, *fell_back)) == ('scripts/a.sh', 'scripts/b.sh')

    @pytest.mark.parametrize('of_the_unit', [
        (journal.Fault(ENTERED.test_unit, 'the decide call failed; the unit runs'), ENTERED, ENDED),
        (ENTERED, ENDED, journal.Fault(ENTERED.test_unit, "a later run's temporary directory cannot be made")),
        (REPLAYED, journal.Fault(REPLAYED.test_unit, 'a replayed output cannot be written')),
    ])
    def test_are_none_of_those_entered_or_replayed_whatever_else_went_wrong(self, of_the_unit) -> None:
        assert journal.units_fell_back(of_the_unit) == ()

    def test_are_none_for_a_fault_that_names_no_unit(self) -> None:
        assert journal.units_fell_back((FIRST_USE, FAULT)) == ()


PREPARING = journal.Preparing(test_unit=ENTERED.test_unit)


class TestUnitsGivenUp:
    """R1: units whose `run` was stopped while it waited for the session's first call."""

    def test_the_record_as_the_client_spells_it_reads_as_that_record(self, tmp_path: Path) -> None:
        (tmp_path / journal.JOURNAL).write_text('{"record":"preparing","test_unit":"scripts/probe.sh"}\n')
        journal.append(tmp_path, PREPARING)

        assert journal.read_journal(tmp_path)[0] == (PREPARING, PREPARING)

    def test_are_those_that_waited_and_of_which_nothing_came_each_once(self) -> None:
        other = journal.Preparing('scripts/other.sh')

        assert journal.units_given_up((PREPARING, FIRST_USE, other, PREPARING)) == (ENTERED.test_unit, 'scripts/other.sh')

    @pytest.mark.parametrize('came', [
        (ENTERED,), (ENTERED, ENDED), (REPLAYED,), (journal.Fault(ENTERED.test_unit, 'prepare failed'),),
    ], ids=['entered', 'ended', 'replayed', 'fell-back'])
    def test_are_none_of_those_a_later_record_names(self, came) -> None:
        assert journal.units_given_up((PREPARING, FIRST_USE, *came)) == ()


GRANTED = journal.LaterRunGranted(unit_dir='u-AbC123', number=1, limit_seconds=12.5, unit_temp='/tmp/df-unit-later1')
LATER_ENDED = journal.LaterRunEnded(unit_dir='u-AbC123', number=1, exit_code=7, signal=None, stopped=False, wall_seconds=2.5)


class TestLaterRuns:
    def test_the_two_records_come_back_as_appended(self, tmp_path: Path) -> None:
        killed = replace(LATER_ENDED, number=2, exit_code=None, signal=9, stopped=True)
        for record in (GRANTED, LATER_ENDED, killed):
            journal.append(tmp_path, record)

        assert journal.read_journal(tmp_path)[0] == (GRANTED, LATER_ENDED, killed)

    @pytest.mark.parametrize(('record', 'changes', 'named'), [
        (GRANTED, {'number': 0}, 'number'), (LATER_ENDED, {'number': 0}, 'number'),
        (GRANTED, {'unit_dir': 'a/b'}, 'unit_dir'), (LATER_ENDED, {'unit_dir': '..'}, 'unit_dir'),
        (LATER_ENDED, {'signal': 9}, 'exit_code'), (LATER_ENDED, {'exit_code': None}, 'exit_code'),
    ])
    def test_a_record_breaking_its_rules_is_refused(self, record: Any, changes: dict[str, Any], named: str) -> None:
        with pytest.raises(ValueError, match=named):
            replace(record, **changes)

    def test_they_alone_are_read_from_a_journal_of_every_kind_past_a_damaged_line(self, tmp_path: Path) -> None:
        for record in (FIRST_USE, ENTERED, ENDED, GRANTED, FAULT):
            journal.append(tmp_path, record)
        with open(tmp_path / journal.JOURNAL, 'a') as handle:
            handle.write('{"record":"later_run_ended","unit_dir":\n{"record":"ent\n')
        journal.append(tmp_path, LATER_ENDED)
        with open(tmp_path / journal.JOURNAL, 'a') as handle:
            handle.write('{"record":"later_run_ended","unit_dir":"u-AbC123","num')

        assert journal.later_run_records(tmp_path) == (GRANTED, LATER_ENDED)

    def test_a_session_with_no_journal_has_none(self, tmp_path: Path) -> None:
        assert journal.later_run_records(tmp_path) == ()

    def test_a_later_run_with_no_end_is_no_unit_without_an_end(self) -> None:
        assert journal.units_without_end((ENTERED, ENDED, GRANTED)) == ()

    def test_each_later_run_has_a_directory_of_its_own_in_its_units(self, tmp_path: Path) -> None:
        directories = {journal.later_run_directory(tmp_path, 'u-AbC123', number) for number in (1, 2, 3)}

        assert len(directories) == 3
        assert {directory.parent for directory in directories} == {journal.unit_directory(tmp_path, 'u-AbC123')}

    def test_an_ended_line_as_the_client_spells_it_reads_as_that_record(self, tmp_path: Path) -> None:
        (tmp_path / journal.JOURNAL).write_text(
            '{"record":"later_run_ended","unit_dir":"u-AbC123","number":1,"exit_code":7,"signal":null,'
            '"stopped":false,"wall_seconds":2.500000}\n'
        )

        assert journal.later_run_records(tmp_path) == (LATER_ENDED,)
