"""Whether a class of the test-unit cache saves more than it costs (units/economics.py,
plans/verify-result-cache-prd-a8-recorded-runs.md A8.5 "A class must pay for itself")."""

from __future__ import annotations

import dataclasses
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime, time, timedelta
from pathlib import Path

import pytest
from _verify_cache_test_units import BUILD_FACTS, NOW, PROGRAM, build, run, rust_unit
from _verify_cache_units_sessions import (
    divergence,
    report,
    reported,
    unit_report,
    verify_record,
)

from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import economics
from orchestrator.verify_cache.units.economics import ChangedMiss, ClassDay, Spent, Verdict
from orchestrator.verify_cache.units.parts import ObservationKind
from orchestrator.verify_cache.units.store import TestUnitStore
from orchestrator.verify_cache.units.verify_record import TestUnitsRecord

RUST, INFRA, GUI = docs.TestUnitClass
TODAY = NOW.date()
_UNIT, _OTHER = rust_unit('beam::cantilever'), rust_unit('beam::plate')
_SCRIPT = 'scripts/check.sh'
_CITES = docs.Citation(1, 7)
_LIBC = '/usr/lib/x86_64-linux-gnu/libc.so.6'


def _day(
    ago: int, *, cost: float = 1.0, saving: float = 2.0, unknown: int = 0, changed: int = 0, recorded: int = 10,
) -> ClassDay:
    """The day *ago* days before today."""
    return ClassDay(
        TODAY - timedelta(days=ago), cost, saving, tracer_cpu_unknown=unknown, changed_units=changed,
        recorded_units=recorded)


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

    def test_its_detail_says_of_how_many_runs_the_cost_is_not_known_on_the_days_it_is_over(self):
        days = [*(_day(ago, cost=0.0, saving=0.0, unknown=2) for ago in range(4)), _day(4, unknown=64, changed=10)]

        week = economics.week(days, TODAY)

        assert week.tracer_cpu_unknown == 8 and 'unknown for 8 of its runs' in week.detail
        assert 'unknown' not in economics.week([_day(ago) for ago in range(4)], TODAY).detail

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

        assert economics.spent(verify, RUST) == Spent(0.75, 5.0, tracer_cpu_unknown=0)
        assert economics.spent(verify, INFRA) == Spent(64.0, 0.0, tracer_cpu_unknown=0)

    def test_a_held_recording_of_a_unit_that_ran_for_another_reason_saved_nothing(self):
        pinned = unit_report(_UNIT, reason=docs.DecisionReason.PINNED, cites=_CITES, tracer_cpu_seconds=0.25)

        assert economics.spent(_verify(report(units=(pinned,))), RUST) == Spent(0.25, 0.0, tracer_cpu_unknown=0)

    def test_counts_the_runs_whose_tracer_cpu_is_not_known(self):
        verify = _verify(report(units=(
            unit_report(_UNIT, tracer_cpu_seconds=None),
            unit_report(_OTHER, ended=docs.TestUnitEnding.UNENDED),
            unit_report(rust_unit('beam::shell'), decision=docs.TestUnitDecision.REPLAY, cites=_CITES),
            unit_report(_SCRIPT, unit_class=INFRA, tracer_cpu_seconds=None),
        )), report(units=(unit_report(_UNIT, tracer_cpu_seconds=None),)))

        assert economics.spent(verify, RUST) == Spent(0.0, 0.5, tracer_cpu_unknown=3)

    @pytest.mark.parametrize('reason', [docs.DecisionReason.RETRY, docs.DecisionReason.CANARY_FAILED])
    def test_a_unit_of_a_session_that_traces_nothing_has_no_tracer_cpu_to_know(self, reason):
        untraced = unit_report(_UNIT, reason=reason, tracer_cpu_seconds=None)

        assert economics.spent(_verify(report(units=(untraced,))), RUST) == Spent(0.0, 0.0, tracer_cpu_unknown=0)

    def test_nor_has_one_the_policy_never_traces_which_a_report_only_counts(self):
        verify = _verify(report(
            units=(unit_report(_UNIT, tracer_cpu_seconds=None), unit_report(_OTHER, tracer_cpu_seconds=None),
                   unit_report(_SCRIPT, unit_class=INFRA, tracer_cpu_seconds=None)),
            not_recorded={docs.NotRecordedReason.NEVER_TRACE: 1}))

        assert economics.spent(verify, RUST) == Spent(0.0, 0.0, tracer_cpu_unknown=1)
        assert economics.spent(verify, INFRA) == Spent(0.0, 0.0, tracer_cpu_unknown=0)

    def test_nor_has_one_of_a_class_the_offline_lane_records_which_hides_none_of_another(self):
        scripts = [unit_report(f'scripts/{number}.sh', unit_class=INFRA, tracer_cpu_seconds=None) for number in range(3)]
        rust = [unit_report(unit, tracer_cpu_seconds=None) for unit in (_UNIT, _OTHER)]
        verify = dataclasses.replace(
            _verify(report(units=(*scripts, *rust), not_recorded={docs.NotRecordedReason.OFFLINE: 3})),
            unobserved=frozenset({INFRA}))

        assert economics.spent(verify, INFRA) == Spent(0.0, 0.0, tracer_cpu_unknown=0)
        assert economics.spent(verify, RUST) == Spent(0.0, 0.0, tracer_cpu_unknown=2)

    @pytest.mark.parametrize(('offline_recording', 'saved'), [(False, 3.0), (True, 0.0)])
    def test_an_offline_recording_costs_what_it_traced_and_saves_nothing(self, offline_recording, saved):
        record = dataclasses.replace(_verify(report(units=(
            unit_report(_UNIT, decision=docs.TestUnitDecision.REPLAY, cites=_CITES, cpu_seconds=3.0),
            unit_report(_OTHER, tracer_cpu_seconds=0.5),
        ))), role='background', offline_recording=offline_recording)

        assert economics.spent(record, RUST) == Spent(0.5, saved, tracer_cpu_unknown=0)
        fields = record.event_fields()
        assert (fields['saved_cpu_seconds'], fields['tracer_cpu_seconds'], fields['replayed']) == (saved, 0.5, 1)

    def test_is_nothing_when_no_report_names_a_unit_of_it(self):
        assert economics.spent(_verify(report(units=(unit_report(_UNIT),))), GUI) is None
        assert economics.spent(_verify(), RUST) is None


def test_a_verify_began_when_its_first_session_was_handed_over():
    sessions = [reported(report(), started_at=NOW - timedelta(minutes=ago)) for ago in (5, 30, 10)]

    assert economics.began(verify_record(*sessions), NOW) == NOW - timedelta(minutes=30)
    assert economics.began(verify_record(), NOW) == NOW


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


class _Days:
    """A registry whose clock a test moves by days, and the verifies counted in it, each an event of its own."""

    def __init__(self, tmp_path: Path) -> None:
        self.now = NOW
        self._path = tmp_path / 'verify_cache.db'
        self._event = 0

    @property
    def store(self) -> TestUnitStore:
        """A fresh store over the one file, as a restarted dispatcher has."""
        return TestUnitStore(self._path, clock=lambda: self.now)

    async def verify(
        self, *units: docs.TestUnitReport, host: str = 'runner-1', facts: Mapping[str, str] | None = None,
        took: timedelta = timedelta(minutes=1),
    ) -> None:
        """Counts a verify of *host* that *took* this long and reported *units*, after admitting the build
        it made with *facts*."""
        self._event += 1
        builds = () if facts is None else (build(built_at=self.now, facts=facts),)
        await self.store.record_builds(builds, host=host, evidence_event_id=self._event, run_id='r')
        session = reported(report(host=host, units=units, builds=builds), started_at=self.now - took)
        await self.store.count_verify(
            verify_record(session, classes=frozenset(docs.TestUnitClass)), evidence_event_id=self._event)

    async def record(self, *test_units: str) -> None:
        await self.store.record_runs(
            [run(unit, ran_at=self.now) for unit in test_units], host='runner-1', evidence_event_id=1, run_id='r')

    async def days(self, unit_class: docs.TestUnitClass = RUST) -> dict[int, ClassDay]:
        """The days of *unit_class*'s week, by how many days ago they were."""
        week = (await self.store.summary()).classes[unit_class].week(self.now)
        return {(self.now.date() - day.day).days: day for day in week.days}

    async def changed(self) -> dict[int, int]:
        """How many units missed for a change on each day, by how many days ago."""
        return {ago: day.changed_units for ago, day in (await self.days()).items()}


@pytest.fixture
def days(tmp_path: Path) -> _Days:
    return _Days(tmp_path)


def _held(test_unit: str = _UNIT) -> docs.TestUnitReport:
    return unit_report(test_unit, decision=docs.TestUnitDecision.WOULD_REPLAY, cites=_CITES)


def _missing(test_unit: str, path: str = _LIBC) -> docs.TestUnitReport:
    return unit_report(test_unit, unheld=docs.Unheld(ObservationKind.FILE, path))


_DAY, _MINUTE = timedelta(days=1), timedelta(minutes=1)
_MIDNIGHT = datetime.combine(TODAY + _DAY, time(), UTC)


class TestTheDaysOfAClass:
    @pytest.mark.asyncio
    async def test_the_verifies_of_a_day_add_up_and_the_next_day_starts_again(self, days):
        await days.record(_UNIT, _OTHER)
        await days.verify(_held(), _missing(_OTHER))
        await days.verify(_held())
        days.now += _DAY
        await days.verify(unit_report(_UNIT))

        assert await days.days() == {
            1: ClassDay(TODAY, 0.75, 1.0, tracer_cpu_unknown=0, changed_units=1, recorded_units=2),
            0: ClassDay(TODAY + _DAY, 0.25, 0.0, tracer_cpu_unknown=0, changed_units=0, recorded_units=2),
        }

    @pytest.mark.asyncio
    async def test_the_runs_of_a_day_whose_tracer_cpu_is_not_known_add_up(self, days):
        for _ in range(2):
            await days.verify(unit_report(_UNIT, tracer_cpu_seconds=None), unit_report(_OTHER))

        assert (await days.days())[0] == ClassDay(
            TODAY, 0.5, 0.0, tracer_cpu_unknown=2, changed_units=0, recorded_units=0)

    @pytest.mark.asyncio
    async def test_an_allowed_class_gets_no_day_from_a_verify_without_a_unit_of_it(self, days):
        await days.verify(_held())
        await days.verify()

        assert await days.days(INFRA) == {}

    @pytest.mark.asyncio
    async def test_a_class_has_the_most_recordings_it_had_that_day(self, days):
        await days.record(_UNIT, _OTHER)
        await days.verify(_held())
        await days.store.record_divergences([divergence(docs.DivergenceKind.MISSED_INPUT, _OTHER)])
        await days.verify(_held())

        assert (await days.days())[0].recorded_units == 2

    @pytest.mark.asyncio
    async def test_a_day_out_of_the_window_is_deleted(self, days):
        await days.verify(_held())
        days.now += 7 * _DAY
        await days.verify(_held())
        days.now -= _DAY

        assert set(await days.days()) == set()


class TestTheUnitsAChangeMadeMiss:
    @pytest.mark.asyncio
    async def test_are_counted_once_over_the_verifies_of_a_day(self, days):
        await days.verify(_missing(_UNIT))
        await days.verify(_missing(_UNIT), _missing(_OTHER))
        await days.verify(_held(_UNIT), host='runner-2')

        assert await days.changed() == {0: 2}

    @pytest.mark.asyncio
    async def test_a_morning_of_misses_leaves_the_day_out_however_many_verifies_hold_after_it(self, days):
        await days.record(_UNIT, _OTHER)
        await days.verify(_missing(_UNIT), _missing(_OTHER))
        for _ in range(5):
            await days.verify(_held(_UNIT), _held(_OTHER))

        assert (await days.days())[0].left_out

    @pytest.mark.asyncio
    async def test_a_path_that_keeps_a_unit_from_holding_on_two_days_varies_and_is_no_change(self, days):
        await days.verify(_missing(_UNIT))
        assert await days.changed() == {0: 1}
        days.now += 2 * _DAY
        await days.verify(_missing(_UNIT))

        assert await days.changed() == {2: 0, 0: 0}

    @pytest.mark.asyncio
    async def test_one_change_met_by_two_verifies_in_flight_over_midnight_counts_on_both_days(self, days):
        await days.record(_UNIT, _OTHER)
        days.now = _MIDNIGHT - 10 * _MINUTE
        await days.verify(_missing(_UNIT), _missing(_OTHER), took=20 * _MINUTE)
        days.now = _MIDNIGHT + 10 * _MINUTE
        await days.verify(_missing(_UNIT), _missing(_OTHER), took=30 * _MINUTE)

        assert {ago: (day.changed_units, day.left_out) for ago, day in (await days.days()).items()} == {
            1: (2, True), 0: (2, True)}

    @pytest.mark.asyncio
    async def test_and_on_neither_once_a_verify_that_began_after_the_first_misses_too(self, days):
        days.now = _MIDNIGHT - 10 * _MINUTE
        await days.verify(_missing(_UNIT), took=20 * _MINUTE)
        days.now = _MIDNIGHT + 10 * _MINUTE
        await days.verify(_missing(_UNIT), took=30 * _MINUTE)
        days.now += _MINUTE
        await days.verify(_missing(_UNIT), took=15 * _MINUTE)
        days.now += _MINUTE
        await days.verify(_missing(_UNIT), took=60 * _MINUTE)

        assert await days.changed() == {1: 0, 0: 0}

    @pytest.mark.asyncio
    async def test_a_miss_from_before_the_week_does_not_make_one_of_it_vary(self, days):
        await days.record(_UNIT)
        await days.verify(_missing(_UNIT))
        days.now += 3 * _DAY
        await days.verify(_missing(_UNIT))
        assert await days.changed() == {3: 0, 0: 0}
        days.now += 5 * _DAY

        before = await days.days()
        await days.verify(unit_report(_SCRIPT, unit_class=INFRA))

        assert {ago: (day.changed_units, day.left_out) for ago, day in before.items()} == {5: (1, True)}
        assert await days.days() == before

    @pytest.mark.asyncio
    @pytest.mark.parametrize('second', [
        {'units': (_missing(_UNIT, '/usr/bin/jq'),)},
        {'units': (_missing(_UNIT),), 'host': 'runner-2'},
        {'units': (_missing(_OTHER),)},
    ], ids=['another-path', 'another-host', 'a-unit-the-first-day-did-not-ask'])
    async def test_a_second_change_or_more_of_the_first_counts_on_its_own_day(self, days, second):
        await days.verify(_missing(_UNIT))
        days.now += _DAY
        await days.verify(*second['units'], host=second.get('host', 'runner-1'))

        assert await days.changed() == {1: 1, 0: 1}

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('compilers', 'changed'), [
        (('1.92', '1.92', '1.93', '1.93', '1.94'), [0, 0, 1, 0, 1]),
        (('1.92', '1.93', '1.92', '1.93', '1.92'), [0, 1, 0, 0, 0]),
        (('1.92', '1.93', '1.93', '1.93', '1.93', '1.92'), [0, 1, 0, 0, 0, 1]),
    ], ids=['two-upgrades', 'two-hosts-taking-turns', 'a-return-after-its-recordings-are-gone'])
    async def test_a_program_counts_on_each_day_a_compiler_it_has_no_recording_of_built_it(
        self, days, compilers, changed,
    ):
        for rustc in compilers:
            await days.verify(_REBUILT, facts={**BUILD_FACTS, 'rustc': rustc})
            days.now += _DAY

        assert list((await days.changed()).values()) == changed
