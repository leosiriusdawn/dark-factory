"""Whether a class of the test-unit cache saves more than it costs (units/economics.py,
plans/verify-result-cache-prd-a8-recorded-runs.md A8.5 "A class must pay for itself")."""

from __future__ import annotations

from datetime import timedelta

import pytest
from _verify_cache_test_units import NOW

from orchestrator.verify_cache.units import economics
from orchestrator.verify_cache.units.economics import ClassDay, Verdict

TODAY = NOW.date()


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
