"""When a class of the test-unit cache is in log and when it is on, as a pure function of the loop's
rows (plans/verify-result-cache-prd-a8-recorded-runs.md A8.6, A8.8 rows 17 and 18)."""

from __future__ import annotations

import dataclasses
from datetime import datetime, timedelta

import pytest
from _verify_cache_test_units import NOW, PROGRAM, rust_unit
from _verify_cache_units_sessions import divergence, report, reported, unit_report, verify_record

from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import economics, pins, state
from orchestrator.verify_cache.units.state import Condition, NoticeKind
from orchestrator.verify_cache.units.verify_record import LegSession, OffReason
from orchestrator.verify_evidence import Leg

RUST = docs.TestUnitClass.RUST
INFRA = docs.TestUnitClass.INFRA
GUI = docs.TestUnitClass.GUI
LOG = docs.ClassState.LOG
ON = docs.ClassState.ON
HOUR = timedelta(hours=1)
DAY = timedelta(days=1)
SECOND = timedelta(seconds=1)
UNIT = rust_unit('beam::cantilever')
_ENOUGH_CHECKS = {RUST: 1000, INFRA: 100, GUI: 0}


def _ready(unit_class: docs.TestUnitClass = RUST, **changes: object) -> state.ClassRecord:
    """A class in log that meets every condition of its own row at NOW, with *changes*."""
    record = dataclasses.replace(
        state.ClassRecord.started(unit_class, NOW - 3 * DAY), period_start=NOW - DAY, merge_verifies=10,
        checks=_ENOUGH_CHECKS[unit_class], unit_checks={'panels/main.spec.ts': 10} if unit_class is GUI else {},
    )
    return dataclasses.replace(record, **changes)


def _on(**changes: object) -> state.ClassRecord:
    """rust, on since ten days ago, with *changes*."""
    return _ready(**{'state': ON, 'state_since': NOW - 10 * DAY, **changes})


def _host(**changes: object) -> state.HostRecord:
    """A host that verified an hour ago and passed its canary just before, with *changes*."""
    record = state.HostRecord('runner-1', canary_passed_at=NOW - 2 * HOUR, verified_at=NOW - HOUR)
    return dataclasses.replace(record, **changes)


def _pin(kind: docs.DivergenceKind, subject: str = UNIT, unit_class: docs.TestUnitClass = RUST) -> pins.Pin:
    return pins.pinned_by(divergence(kind, subject, unit_class), None, NOW - DAY)


def _facts(**changes: object) -> state.ClassFacts:
    """A class of one recorded unit with no pins and no day counted, on one host that passes its canary,
    with *changes*."""
    facts = state.ClassFacts(pins=(), hosts=(_host(),), recorded_units=frozenset({UNIT}), days=())
    return dataclasses.replace(facts, **changes)


_GUI_FACTS = _facts(recorded_units=frozenset({'panels/main.spec.ts'}))


def _unmet(record: state.ClassRecord, facts: state.ClassFacts) -> dict[Condition, str]:
    return {status.condition: status.detail for status in state.conditions(record, facts, NOW) if not status.met}


def _kinds(moved: state.Moved) -> list[NoticeKind]:
    return [notice.kind for notice in moved.notices]


class TestTurningOn:
    @pytest.mark.parametrize(('unit_class', 'facts'), [(RUST, _facts()), (INFRA, _facts()), (GUI, _GUI_FACTS)])
    def test_a_class_meeting_every_condition_turns_on_once_and_says_what_it_rests_on(self, unit_class, facts):
        record = _ready(unit_class)

        moved = state.moved(record, facts, NOW)

        assert moved.record == dataclasses.replace(record, state=ON, state_since=NOW)
        [notice] = moved.notices
        assert (notice.kind, notice.subject, notice.at) == (NoticeKind.STATE_CHANGED, unit_class.value, NOW)
        assert 'on' in notice.headline.split()
        assert all(status.detail in notice.text for status in state.conditions(record, facts, NOW))
        assert state.moved(moved.record, facts, NOW) == state.Moved(moved.record, ())

    def test_conditions_names_each_one_once_whether_met_or_not(self):
        statuses = state.conditions(_ready(), _facts(), NOW)

        assert [status.condition for status in statuses] == list(Condition)
        assert all(status.met and status.detail for status in statuses)

    @pytest.mark.parametrize(('record', 'facts', 'condition', 'figure'), [
        pytest.param(_ready(period_start=NOW - DAY + SECOND), _facts(), Condition.CLEAN_PERIOD,
                     (NOW - DAY + SECOND).isoformat(), id='period-a-second-short'),
        pytest.param(_ready(merge_verifies=9), _facts(), Condition.MERGE_VERIFIES, '9', id='nine-merge-verifies'),
        pytest.param(_ready(checks=999), _facts(), Condition.CHECKS, '999', id='rust-checks'),
        pytest.param(_ready(INFRA, checks=99), _facts(), Condition.CHECKS, '99', id='infra-checks'),
        pytest.param(_ready(GUI), _facts(recorded_units=frozenset()), Condition.CHECKS, 'no', id='gui-nothing-recorded'),
        pytest.param(
            _ready(GUI, unit_checks={'a.spec.ts': 10, 'b.spec.ts': 9}),
            _facts(recorded_units=frozenset({'a.spec.ts', 'b.spec.ts'})), Condition.CHECKS, '1 of 2', id='gui-one-short',
        ),
        pytest.param(_ready(), _facts(pins=(_pin(docs.DivergenceKind.UNCLASSIFIED),)), Condition.NO_UNCLASSIFIED_PIN,
                     UNIT, id='unclassified-pin'),
        pytest.param(_ready(), _facts(hosts=(_host(canary_failing_since=NOW - HOUR),)), Condition.CANARY, 'runner-1',
                     id='canary-failing'),
        pytest.param(_ready(), _facts(hosts=(_host(canary_passed_at=None),)), Condition.CANARY, 'runner-1',
                     id='canary-never-passed'),
        pytest.param(_ready(), _facts(hosts=(_host(canary_passed_at=NOW - DAY - SECOND),)), Condition.CANARY,
                     'runner-1', id='canary-passed-too-long-ago'),
        pytest.param(_ready(), _facts(hosts=(_host(), _host(host='runner-2', canary_passed_at=None))), Condition.CANARY,
                     'runner-2', id='one-host-of-two'),
        pytest.param(_ready(), _facts(hosts=()), Condition.CANARY, 'no host', id='no-host'),
        pytest.param(_ready(), _facts(hosts=(_host(verified_at=None),)), Condition.CANARY, 'no host',
                     id='no-host-that-verified'),
        pytest.param(
            _ready(inhibitions=(state.Inhibition(state.InhibitionReason.ECONOMICS, NOW - DAY),)), _facts(),
            Condition.NOT_INHIBITED, 'economics', id='inhibited',
        ),
    ])
    def test_one_condition_unmet_keeps_it_in_log_and_is_named_with_its_figure(self, record, facts, condition, figure):
        unmet = _unmet(record, facts)

        assert list(unmet) == [condition]
        assert figure in unmet[condition]
        assert state.moved(record, facts, NOW) == state.Moved(record, ())

    @pytest.mark.parametrize('kind', [kind for kind in docs.DivergenceKind if kind is not docs.DivergenceKind.UNCLASSIFIED])
    def test_a_pin_of_another_kind_does_not_hold_it(self, kind):
        subject = PROGRAM if kind is docs.DivergenceKind.WRONG_BUILD else UNIT

        assert state.moved(_ready(), _facts(pins=(_pin(kind, subject),)), NOW).record.state is ON

    def test_a_failing_host_that_last_verified_more_than_a_day_ago_does_not_hold_it(self):
        gone = _host(host='runner-2', canary_failing_since=NOW - 3 * DAY, canary_passed_at=None,
                     verified_at=NOW - DAY - SECOND)

        assert state.moved(_ready(), _facts(hosts=(_host(), gone)), NOW).record.state is ON


class TestReturningToLog:
    def test_two_missed_inputs_within_seven_days_since_it_turned_on_return_it_and_start_the_period_again(self):
        misses = (NOW - 7 * DAY, NOW)
        record = _on(missed_inputs=misses, unit_checks={UNIT: 3}, returns_to_log=(NOW - 20 * DAY,))

        moved = state.moved(record, _facts(), NOW)

        assert moved.record == dataclasses.replace(
            record, state=LOG, state_since=NOW, period_start=NOW, merge_verifies=0, checks=0, unit_checks={},
            returns_to_log=(NOW - 20 * DAY, NOW),
        )
        [notice] = moved.notices
        assert (notice.kind, notice.subject, notice.at) == (NoticeKind.STATE_CHANGED, 'rust', NOW)
        assert 'log' in notice.headline.split()
        assert all(miss.isoformat() in notice.text for miss in misses)
        assert state.moved(moved.record, _facts(), NOW) == state.Moved(moved.record, ())

    @pytest.mark.parametrize('misses', [
        (NOW,),
        (NOW - 10 * DAY - HOUR, NOW - 6 * DAY),
        (NOW - 7 * DAY - SECOND, NOW),
    ], ids=['one', 'one-before-it-turned-on', 'more-than-seven-days-apart'])
    def test_fewer_or_further_apart_do_not(self, misses):
        record = _on(missed_inputs=misses)

        assert state.moved(record, _facts(), NOW) == state.Moved(record, ())

    def test_an_inhibition_alone_returns_it(self):
        record = _on(inhibitions=(state.Inhibition(state.InhibitionReason.ECONOMICS, NOW - HOUR),))

        moved = state.moved(record, _facts(), NOW)

        assert moved.record.state is LOG
        assert _kinds(moved) == [NoticeKind.STATE_CHANGED]
        assert 'economics' in moved.notices[0].text

    def test_after_a_return_it_turns_on_again_and_the_same_missed_inputs_do_not_return_it(self):
        returned = state.moved(_on(missed_inputs=(NOW - HOUR, NOW)), _facts(), NOW)
        later = NOW + 25 * HOUR
        facts = _facts(hosts=(_host(canary_passed_at=later, verified_at=later),))
        met_again = dataclasses.replace(returned.record, merge_verifies=10, checks=1000)

        again = state.moved(met_again, facts, later)

        assert again.record.state is ON
        assert state.moved(again.record, facts, later + HOUR) == state.Moved(again.record, ())
        assert _kinds(returned) + _kinds(again) == [NoticeKind.STATE_CHANGED] * 2

    @pytest.mark.parametrize(('returns', 'often'), [
        ((NOW - DAY,), False),
        ((NOW - 30 * DAY, NOW - DAY), True),
        ((NOW - 31 * DAY, NOW - DAY), False),
    ], ids=['second', 'third', 'third-whose-first-is-31-days-old'])
    def test_the_third_return_in_thirty_days_is_told_apart(self, returns, often):
        moved = state.moved(_on(missed_inputs=(NOW - HOUR, NOW), returns_to_log=returns), _facts(), NOW)

        assert _kinds(moved) == [NoticeKind.STATE_CHANGED, *([NoticeKind.RETURNED_OFTEN] if often else [])]
        assert moved.record.returns_to_log[-1] == NOW


def _units(count: int, program: str = PROGRAM) -> frozenset[str]:
    return frozenset(rust_unit(f'beam::case_{number}', program) for number in range(count))


def _pinned(count: int) -> tuple[pins.Pin, ...]:
    """Pins of the first *count* of _units."""
    return tuple(_pin(docs.DivergenceKind.UNSTABLE_RESULT, unit) for unit in sorted(_units(count)))


def _capped(*days_ago: int) -> tuple[state.FilingDay, ...]:
    """The cap reached on each of these days before NOW's."""
    return tuple(state.FilingDay(NOW.date() - timedelta(days=ago), state.TASKS_A_DAY) for ago in days_ago)


def _storm(since: datetime) -> state.Inhibition:
    return state.Inhibition(state.InhibitionReason.STORM, since)


class TestStorms:
    def test_three_units_over_one_in_a_hundred_inhibit_the_class_and_are_told_once(self):
        facts = _facts(pins=_pinned(3), recorded_units=_units(200))
        record = _ready(merge_verifies=0)

        moved = state.moved(record, facts, NOW)

        assert moved.record == dataclasses.replace(record, inhibitions=(_storm(NOW),))
        [notice] = moved.notices
        assert (notice.kind, notice.subject, notice.at) == (NoticeKind.STORM, 'rust', NOW)
        assert '3 of 200' in notice.text
        assert state.moved(moved.record, facts, NOW + HOUR) == state.Moved(moved.record, ())

    @pytest.mark.parametrize(('pinned', 'known'), [(2, 100), (3, 400)], ids=['two', 'under-one-in-a-hundred'])
    def test_fewer_pinned_units_inhibit_nothing(self, pinned, known):
        record = _ready(merge_verifies=0)

        assert state.moved(record, _facts(pins=_pinned(pinned), recorded_units=_units(known)), NOW) == state.Moved(record, ())

    def test_a_pinned_program_holds_back_each_of_its_recorded_units(self):
        facts = _facts(
            pins=(_pin(docs.DivergenceKind.WRONG_BUILD, 'reify-core::lib@debug'),),
            recorded_units=_units(197) | _units(3, 'reify-core::lib@debug'),
        )

        assert state.moved(_ready(merge_verifies=0), facts, NOW).record.inhibitions == (_storm(NOW),)

    def test_a_pinned_unit_whose_recordings_are_gone_counts_among_the_known(self):
        facts = _facts(pins=_pinned(3), recorded_units=frozenset())

        assert '3 of 3' in state.moved(_ready(merge_verifies=0), facts, NOW).notices[0].text

    @pytest.mark.parametrize(('filings', 'inhibited'), [
        (_capped(6, 0), True), (_capped(0), False), (_capped(8, 0), False),
        ((*_capped(0), state.FilingDay(NOW.date() - timedelta(days=1), state.TASKS_A_DAY - 1)), False),
    ], ids=['twice-in-a-week', 'once', 'eight-days-apart', 'once-and-nearly'])
    def test_the_daily_cap_reached_twice_in_a_week_inhibits(self, filings, inhibited):
        moved = state.moved(_ready(merge_verifies=0, filings=filings), _facts(), NOW)

        assert moved.record.inhibitions == ((_storm(NOW),) if inhibited else ())
        assert _kinds(moved) == ([NoticeKind.STORM] if inhibited else [])

    @pytest.mark.parametrize(('filings', 'facts', 'ends'), [
        (_capped(6), _facts(), False),
        (_capped(7), _facts(), True),
        ((), _facts(), True),
        ((), _facts(pins=_pinned(3), recorded_units=_units(200)), False),
    ], ids=['capped-six-days-ago', 'capped-a-week-ago', 'never-capped', 'still-pinned'])
    def test_a_storm_ends_once_fewer_are_held_back_and_a_week_passed_without_the_cap(self, filings, facts, ends):
        economics = state.Inhibition(state.InhibitionReason.ECONOMICS, NOW - 9 * DAY)
        record = _ready(merge_verifies=0, filings=filings, inhibitions=(economics, _storm(NOW - 8 * DAY)))

        moved = state.moved(record, facts, NOW)

        assert moved.record.inhibitions == ((economics,) if ends else record.inhibitions)
        assert moved.notices == ()

    def test_a_class_that_is_on_returns_to_log_with_the_storm(self):
        moved = state.moved(_on(), _facts(pins=_pinned(3), recorded_units=_units(200)), NOW)

        assert moved.record.state is LOG and moved.record.inhibitions == (_storm(NOW),)
        assert sorted(_kinds(moved)) == [NoticeKind.STATE_CHANGED, NoticeKind.STORM]


def _days(count: int, cost: float, saving: float) -> tuple[economics.ClassDay, ...]:
    """The last *count* days to NOW, each of this cost and saving."""
    return tuple(
        economics.ClassDay(NOW.date() - timedelta(days=ago), cost, saving, tracer_cpu_unknown=0, changed_units=0, recorded_units=1)
        for ago in range(count))


_PAYS, _DOES_NOT_PAY = _days(4, 1.0, 2.0), _days(4, 2.0, 1.5)
#: The same figures over too few days to be judged.
_TOO_FEW = _days(3, 1.0, 2.0), _days(3, 2.0, 1.5)


def _unpaid(since: datetime) -> state.Inhibition:
    return state.Inhibition(state.InhibitionReason.ECONOMICS, since)


class TestPayingForItself:
    def test_a_class_whose_week_does_not_pay_is_inhibited_and_told_once_with_its_figures(self):
        record = _ready()

        moved = state.moved(record, _facts(days=_DOES_NOT_PAY), NOW)

        assert moved.record == dataclasses.replace(record, inhibitions=(_unpaid(NOW),))
        [notice] = moved.notices
        assert (notice.kind, notice.subject, notice.at) == (NoticeKind.NOT_PAYING, 'rust', NOW)
        assert all(said in notice.text for said in ('8.0 s', '6.0 s', 'verify_cache.units_rust', 'off'))
        assert state.moved(moved.record, _facts(days=_DOES_NOT_PAY), NOW + HOUR) == state.Moved(moved.record, ())

    @pytest.mark.parametrize('days', [(), *_TOO_FEW, _PAYS], ids=['none', 'three', 'three-that-cost', 'pays'])
    def test_any_other_week_lets_it_turn_on(self, days):
        assert state.moved(_ready(), _facts(days=days), NOW).record.state is ON

    def test_a_class_that_is_on_returns_to_log_with_it(self):
        moved = state.moved(_on(), _facts(days=_DOES_NOT_PAY), NOW)

        assert moved.record.state is LOG and moved.record.inhibitions == (_unpaid(NOW),)
        assert sorted(_kinds(moved)) == [NoticeKind.NOT_PAYING, NoticeKind.STATE_CHANGED]

    @pytest.mark.parametrize('days', [(), *_TOO_FEW, _DOES_NOT_PAY], ids=['none', 'three', 'three-that-cost', 'still-not'])
    def test_it_lasts_until_a_week_pays(self, days):
        record = _ready(inhibitions=(_unpaid(NOW - 8 * DAY),))

        assert state.moved(record, _facts(days=days), NOW) == state.Moved(record, ())

    def test_a_later_week_that_pays_ends_it_and_the_class_turns_on(self):
        moved = state.moved(_ready(inhibitions=(_unpaid(NOW - 8 * DAY),)), _facts(days=_PAYS), NOW)

        assert moved.record.inhibitions == () and moved.record.state is ON
        assert _kinds(moved) == [NoticeKind.STATE_CHANGED]

    def test_a_week_that_pays_ends_no_storm(self):
        record = _ready(filings=_capped(0), inhibitions=(_storm(NOW - DAY), _unpaid(NOW - 8 * DAY)))

        assert state.moved(record, _facts(days=_PAYS), NOW) == state.Moved(
            dataclasses.replace(record, inhibitions=(_storm(NOW - DAY),)), ())


#: Its canary failed an hour ago and has passed since, in a session that started half an hour ago and was admitted now.
_RECOVERED = _host(canary_passed_at=NOW - HOUR / 2, canary_failed_at=NOW - HOUR, canary_recovered_at=NOW)
_FAILING = _host(canary_failing_since=NOW - HOUR, canary_failed_at=NOW - HOUR)
_NOT_DUE, _PASSED = docs.CanaryState.NOT_DUE, docs.CanaryState.PASSED


def _started(at: datetime, canary: docs.CanaryState = _NOT_DUE) -> LegSession:
    return reported(report(canary=canary), started_at=at)


class TestTheCanaryOfAHost:
    @pytest.mark.parametrize(('host', 'due'), [
        (None, True),
        (state.HostRecord('runner-1'), True),
        (_host(canary_failing_since=NOW - HOUR), True),
        (_host(canary_passed_at=NOW - DAY), True),
        (_host(canary_passed_at=NOW - DAY + SECOND), False),
    ], ids=['no-row', 'never-passed', 'failing', 'passed-a-day-ago', 'passed-within-the-day'])
    def test_is_due_once_a_day_and_while_it_fails(self, host, due):
        assert state.canary_due(host, NOW) is due

    @pytest.mark.parametrize(('host', 'session', 'trusted'), [
        (_host(), _started(NOW), True),
        (_FAILING, _started(NOW), False),
        (_FAILING, _started(NOW, _PASSED), True),
        (_FAILING, _started(NOW - HOUR, _PASSED), False),
        (_RECOVERED, _started(NOW - SECOND), False),
        (_RECOVERED, _started(NOW), True),
        (_RECOVERED, _started(NOW - SECOND, _PASSED), True),
        (_RECOVERED, _started(NOW - HOUR, _PASSED), False),
    ], ids=[
        'never-failed', 'failing', 'passed-its-own-since', 'passed-its-own-no-later-than-the-failure',
        'started-before-the-pass-was-admitted', 'started-once-it-was', 'passed-its-own-before-it-was',
        'recovered-and-passed-its-own-no-later-than-the-failure',
    ])
    def test_after_its_failure_trusts_a_session_that_passed_its_own_or_started_once_a_pass_was_admitted(
        self, host, session, trusted,
    ):
        assert state.trusted(host, session) is trusted

    def test_trusts_no_session_that_was_never_handed_over(self):
        assert not state.trusted(_host(), LegSession.off('alpha', Leg.TEST, OffReason.FORCED_OFF))

    def test_a_later_pass_leaves_a_session_trusted_that_started_before_it_was_admitted(self):
        later = state.canary_passed(_RECOVERED, NOW + DAY, NOW + DAY + HOUR)

        assert later.canary_passed_at == NOW + DAY
        assert state.trusted(later, _started(NOW))

    def test_a_pass_is_dated_by_its_sessions_start_and_the_hosts_recovery_by_its_admission(self):
        passed = state.canary_passed(_FAILING, NOW - HOUR / 2, NOW)

        assert (passed.canary_passed_at, passed.canary_failing_since, passed.canary_recovered_at) == (
            NOW - HOUR / 2, None, NOW)

    @pytest.mark.parametrize(('passed_at', 'failed', 'since'), [
        (None, [NOW], None),
        (NOW - DAY, [NOW], NOW - DAY),
        (NOW, [NOW], None),
        (NOW + HOUR, [NOW], None),
        (NOW, [NOW + HOUR, NOW - HOUR], None),
        (NOW - DAY, [None], None),
    ], ids=['never-passed', 'passed-before', 'passed-at-once', 'passed-after', 'passed-between-two', 'start-unknown'])
    def test_a_failure_withdraws_what_it_recorded_since_a_pass_only_when_that_pass_came_before(
        self, passed_at, failed, since,
    ):
        verify = verify_record(*(reported(report(canary=docs.CanaryState.FAILED), started_at=at) for at in failed))

        assert state.suspect_since(_host(canary_passed_at=passed_at), verify) == since

    def test_a_failure_after_a_pass_ends_the_trust_of_every_session_known(self):
        failed = state.canary_failed(_RECOVERED, NOW + HOUR).record

        assert not state.trusted(failed, _started(NOW + 2 * HOUR))
        assert not state.trusted(
            state.canary_passed(failed, NOW + 2 * HOUR, NOW + 3 * HOUR), _started(NOW + 2 * HOUR))


@pytest.mark.parametrize(('offline_recording', 'kinds'), [(False, [state.SightingKind.REPLAYED]), (True, [])])
def test_what_an_offline_recording_replayed_is_no_sighting_of_a_verify(offline_recording, kinds):
    replayed = unit_report(UNIT, decision=docs.TestUnitDecision.REPLAY, cites=docs.Citation(1, 1))
    record = dataclasses.replace(
        verify_record(reported(report(units=(replayed,))), role='background'), offline_recording=offline_recording)

    assert [sighting.kind for sighting in state.seen(record, 'runner-1', 7, NOW)] == kinds


class TestRules:
    @pytest.mark.parametrize(('changes', 'named'), [
        ({'unit_checks': {UNIT: -1}}, 'unit_checks'),
        ({'inhibitions': (state.Inhibition(state.InhibitionReason.STORM, NOW),) * 2}, 'inhibitions'),
        ({'inhibitions': (state.Inhibition(state.InhibitionReason.STORM, NOW.replace(tzinfo=None)),)}, 'inhibition'),
    ])
    def test_a_class_record_breaking_its_rules_is_refused(self, changes, named):
        with pytest.raises(ValueError, match=named):
            _ready(**changes)
