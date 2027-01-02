"""Whether a class of the test-unit cache saves more than it costs (units/economics.py,
plans/verify-result-cache-prd-a8-recorded-runs.md A8.5 "A class must pay for itself")."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import timedelta

import pytest
from _verify_cache_test_units import BUILD_FACTS, NOW, PROGRAM, build, rust_unit
from _verify_cache_units_sessions import report, reported, unit_report, verify_record

from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import economics
from orchestrator.verify_cache.units.economics import ChangedMiss, ClassDay, Spent, Verdict
from orchestrator.verify_cache.units.parts import ObservationKind
from orchestrator.verify_cache.units.verify_record import TestUnitsRecord

RUST, INFRA, GUI = docs.TestUnitClass
TODAY = NOW.date()
_UNIT, _OTHER = rust_unit('beam::cantilever'), rust_unit('beam::plate')
_SCRIPT = 'scripts/check.sh'
_CITES = docs.Citation(1, 7)
_LIBC = '/usr/lib/x86_64-linux-gnu/libc.so.6'


def _day(ago: int, *, cost: float = 1.0, saving: float = 2.0, changed: int = 0, recorded: int = 10) -> ClassDay:
    """The day *ago* days before today."""
    return ClassDay(TODAY - timedelta(days=ago), cost, saving, changed_units=changed, recorded_units=recorded)


class TestAWeek:
    @pytest.mark.parametrize(('cost', 'saving', 'verdict'), [
        (1.0, 1.5, Verdict.PAYS), (1.0, 1.0, Verdict.DOES_NOT_PAY), (1.5, 1.0, Verdict.DOES_NOT_PAY),
    ], ids=['below', 'equal', 'above'])
    def test_pays_when_its_cost_is_below_its_saving(self, cost, saving, verdict):
        week = economics.week([_day(ago, cost=cost, saving=saving) for ago in range(4)], TODAY)

        assert (week.verdict, week.cost_cpu_seconds, week.saved_cpu_seconds) == (verdict, 4 * cost, 4 * saving)

    def test_is_judged_by_its_sums_and_not_day_by_day(self):
        days = [_day(0, cost=100.0, saving=0.0), *(_day(ago, cost=1.0, saving=40.0) for ago in (1, 2, 3))]

        assert economics.week(days, TODAY).verdict is Verdict.PAYS

    @pytest.mark.parametrize('saving', [0.0, 100.0])
    def test_of_three_days_is_not_enough_whatever_they_cost_and_saved(self, saving):
        week = economics.week([_day(ago, saving=saving) for ago in range(3)], TODAY)

        assert week.verdict is Verdict.NOT_ENOUGH_DAYS

    def test_is_today_and_the_six_days_before(self):
        days = [_day(ago, cost=10.0 ** ago, saving=0.0) for ago in range(9)]

        week = economics.week(days, TODAY)

        assert [day.day for day in week.days] == [TODAY - timedelta(days=ago) for ago in reversed(range(7))]
        assert week.cost_cpu_seconds == 1_111_111.0

    def test_leaves_out_a_day_on_which_more_than_half_the_recordings_missed_for_a_change(self):
        changed = _day(4, cost=1000.0, saving=7.0, changed=6)

        week = economics.week([*(_day(ago) for ago in range(4)), changed], TODAY)

        assert week.left_out == (changed,)
        assert (week.verdict, week.cost_cpu_seconds, week.saved_cpu_seconds) == (Verdict.PAYS, 4.0, 8.0)

    def test_counts_a_day_on_which_exactly_half_did(self):
        half = _day(4, cost=1000.0, changed=5)

        week = economics.week([*(_day(ago) for ago in range(4)), half], TODAY)

        assert week.left_out == ()
        assert week.verdict is Verdict.DOES_NOT_PAY

    @pytest.mark.parametrize(('left_out', 'verdict'), [(3, Verdict.DOES_NOT_PAY), (4, Verdict.NOT_ENOUGH_DAYS)])
    def test_needs_four_days_beside_those_left_out(self, left_out, verdict):
        days = [_day(ago, cost=3.0, changed=10 if ago < left_out else 0) for ago in range(7)]

        assert economics.week(days, TODAY).verdict is verdict

    def test_its_detail_gives_both_figures_the_days_they_are_over_and_those_left_out(self):
        week = economics.week([*(_day(ago, cost=1.25, saving=2.5) for ago in range(4)), _day(4, changed=10)], TODAY)

        assert all(said in week.detail for said in ('5.0 s', '10.0 s', '4 of the last 7 days', '2026-12-21'))

    def test_its_detail_without_a_day_claims_no_figure(self):
        detail = economics.week([], TODAY).detail

        assert '0.0' not in detail and 'no verify' in detail


def _verify(*reports: docs.SessionReport) -> TestUnitsRecord:
    return verify_record(*(reported(one) for one in reports), classes=frozenset(docs.TestUnitClass))


class TestWhatAVerifySpentOnAClass:
    def test_is_the_tracers_cpu_and_the_recorded_cpu_of_what_replayed_or_would_have_over_every_report(self):
        verify = _verify(
            report(units=(
                unit_report(_UNIT, decision=docs.TestUnitDecision.REPLAY, cites=_CITES, cpu_seconds=3.0),
                unit_report(_OTHER, tracer_cpu_seconds=0.5),
            )),
            report(units=(
                unit_report(rust_unit('beam::shell'), decision=docs.TestUnitDecision.WOULD_REPLAY, cites=_CITES,
                            cpu_seconds=2.0, tracer_cpu_seconds=0.25),
                unit_report(_SCRIPT, unit_class=INFRA, tracer_cpu_seconds=64.0),
            )),
        )

        assert economics.spent(verify, RUST) == Spent(cost_cpu_seconds=0.75, saved_cpu_seconds=5.0)
        assert economics.spent(verify, INFRA) == Spent(cost_cpu_seconds=64.0, saved_cpu_seconds=0.0)

    def test_a_held_recording_of_a_unit_that_ran_for_another_reason_saved_nothing(self):
        pinned = unit_report(_UNIT, reason=docs.DecisionReason.PINNED, cites=_CITES, tracer_cpu_seconds=0.25)

        assert economics.spent(_verify(report(units=(pinned,))), RUST) == Spent(0.25, 0.0)

    def test_is_nothing_when_no_report_names_a_unit_of_it(self):
        assert economics.spent(_verify(report(units=(unit_report(_UNIT),))), GUI) is None
        assert economics.spent(_verify(), RUST) is None


def _missed(path: str, kind: ObservationKind = ObservationKind.FILE) -> docs.TestUnitReport:
    """A unit whose recording did not hold because *path* answered otherwise."""
    return unit_report(_UNIT, unheld=docs.Unheld(kind, path))


def _differed(part: docs.CommandPart) -> docs.TestUnitReport:
    return unit_report(_UNIT, cites=_CITES, differing=(part,))


#: The unit's program is not the one its recording ran.
_REBUILT = _missed('target/debug/deps/harness_modal-0123', ObservationKind.PROGRAM)
_NEW_COMPILER = {**BUILD_FACTS, 'rustc': '1.93.0'}


def _causes(
    unit: docs.TestUnitReport, now: Mapping[str, str] | None = None, before: Iterable[Mapping[str, str]] = (),
) -> list[str]:
    """What of the toolchain or the host *unit* missed for, its program built with *now* (None: no build
    of it was reported) and, earlier, with each of *before*."""
    verify = _verify(report(units=(unit,), builds=() if now is None else (build(facts=now),)))
    before = tuple(before)
    misses = economics.changed_misses(verify, unit.unit_class, lambda program: before if program == PROGRAM else ())
    assert all((miss.test_unit, miss.host) == (unit.test_unit, 'runner-1') for miss in misses)
    return [miss.cause for miss in misses]


class TestAMissForAChange:
    @pytest.mark.parametrize('unit', [
        pytest.param(_missed(_LIBC), id='a-library'),
        pytest.param(_missed('/proc/cmdline'), id='the-kernel'),
        pytest.param(_missed('/usr/local/bin/jq', ObservationKind.ABSENT), id='a-tool-that-appeared'),
        *(pytest.param(_differed(part), id=part.value) for part in (
            docs.CommandPart.PROCESSORS, docs.CommandPart.AFFINITY, docs.CommandPart.LIMITS)),
    ])
    def test_is_one_for_something_of_the_host(self, unit):
        assert len(_causes(unit)) == 1

    @pytest.mark.parametrize('unit', [
        pytest.param(_missed('crates/reify-eval/data/beam.json', ObservationKind.TRACKED), id='a-tracked-file'),
        pytest.param(_missed('target/debug/libfoo.so'), id='a-file-of-the-build'),
        pytest.param(_missed('/tmp', ObservationKind.DIRECTORY), id='a-place-tests-write'),
        pytest.param(_missed('/tmp/seed.json'), id='a-file-there'),
        pytest.param(_differed(docs.CommandPart.ENV), id='a-variable'),
        pytest.param(_differed(docs.CommandPart.ARGV), id='an-argument'),
        pytest.param(unit_report(_UNIT), id='no-recording'),
        pytest.param(unit_report(_UNIT, decision=docs.TestUnitDecision.WOULD_REPLAY, cites=_CITES), id='held'),
        pytest.param(
            unit_report(_SCRIPT, unit_class=INFRA, unheld=docs.Unheld(ObservationKind.PROGRAM, '/opt/target/reify')),
            id='a-program-a-script-runs',
        ),
    ])
    def test_is_none_for_anything_else(self, unit):
        assert _causes(unit) == []

    def test_is_one_for_a_program_first_built_with_these_tools(self):
        older = {**BUILD_FACTS, 'rustc': '1.91.0'}

        assert len(_causes(_REBUILT, _NEW_COMPILER, [BUILD_FACTS, older])) == 1

    @pytest.mark.parametrize(('now', 'before'), [
        (BUILD_FACTS, [BUILD_FACTS]),
        (BUILD_FACTS, [_NEW_COMPILER, BUILD_FACTS]),
        ({**BUILD_FACTS, 'packages': 'reify-eval', 'features': 'occt'}, [BUILD_FACTS]),
        (_NEW_COMPILER, []),
        (None, [BUILD_FACTS]),
    ], ids=['the-same', 'the-same-as-before-last', 'another-selection', 'no-earlier-build', 'no-build-reported'])
    def test_is_none_for_a_program_that_changed_otherwise(self, now, before):
        assert _causes(_REBUILT, now, before) == []

    def test_names_what_changed_so_that_the_next_change_is_another(self):
        library, next_library = _causes(_missed(_LIBC)), _causes(_missed('/usr/lib/libz.so.1'))
        tools = _causes(_REBUILT, _NEW_COMPILER, [BUILD_FACTS])
        next_tools = _causes(_REBUILT, {**BUILD_FACTS, 'rustc': '1.94.0'}, [BUILD_FACTS, _NEW_COMPILER])

        assert len({*library, *next_library, *tools, *next_tools}) == 4
        assert library == _causes(_missed(_LIBC))

    def test_is_of_the_asked_class_alone_and_of_each_reports_host(self):
        script = unit_report(_SCRIPT, unit_class=INFRA, unheld=docs.Unheld(ObservationKind.FILE, _LIBC))
        verify = _verify(
            report(host='ws-1', units=(_missed(_LIBC), script)), report(host='ws-2', units=(_missed(_LIBC),)))

        assert economics.changed_misses(verify, RUST, lambda program: ()) == (
            ChangedMiss(_UNIT, 'ws-1', _LIBC), ChangedMiss(_UNIT, 'ws-2', _LIBC))
