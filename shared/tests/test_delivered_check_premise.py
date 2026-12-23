"""Tests for shared.delivered_check_premise — the dated premise a world-claim check rests on.

  - TestCheckPremise: the premise shape, ``{stated, as_of}``.
  - TestOverduePremise: whether one raw metadata check is overdue for a recheck.
  - TestOverduePremises: the overdue checks of a list, in order.
"""

from __future__ import annotations

from datetime import date

import pytest
from pydantic import ValidationError

from shared.delivered_check_premise import (
    CheckPremise,
    OverduePremise,
    overdue_premise,
    overdue_premises,
)

_VALID = {'stated': 'neither file exists', 'as_of': '2026-08-24'}


class TestCheckPremise:
    def test_accepts_a_stated_claim_with_an_iso_date(self) -> None:
        premise = CheckPremise.model_validate(_VALID)
        assert premise.stated == 'neither file exists'
        assert premise.as_of == '2026-08-24'

    def test_as_of_date_is_the_parsed_date(self) -> None:
        assert CheckPremise.model_validate(_VALID).as_of_date == date(2026, 8, 24)

    def test_age_days_counts_whole_days_since_as_of(self) -> None:
        assert CheckPremise.model_validate(_VALID).age_days(date(2026, 9, 7)) == 14

    def test_is_frozen(self) -> None:
        premise = CheckPremise.model_validate(_VALID)
        with pytest.raises(ValidationError):
            premise.as_of = '2026-09-01'

    @pytest.mark.parametrize('stated', [None, '', '   ', '\n\t'])
    def test_rejects_missing_or_blank_stated(self, stated: str | None) -> None:
        raw = {'as_of': '2026-08-24'} if stated is None else {**_VALID, 'stated': stated}
        with pytest.raises(ValidationError):
            CheckPremise.model_validate(raw)

    def test_rejects_missing_as_of(self) -> None:
        with pytest.raises(ValidationError):
            CheckPremise.model_validate({'stated': 'neither file exists'})

    @pytest.mark.parametrize(
        'as_of',
        ['2026-13-01', '2026-02-30', '20260824', '2026-W34-1', '2026-08-24T00:00:00'],
    )
    def test_rejects_an_as_of_that_is_not_a_calendar_date_string(self, as_of: str) -> None:
        with pytest.raises(ValidationError) as exc_info:
            CheckPremise.model_validate({**_VALID, 'as_of': as_of})
        assert as_of in str(exc_info.value)

    @pytest.mark.parametrize('as_of', [20260824, date(2026, 8, 24)])
    def test_rejects_a_non_str_as_of(self, as_of: object) -> None:
        with pytest.raises(ValidationError):
            CheckPremise.model_validate({**_VALID, 'as_of': as_of})

    def test_rejects_an_extra_key(self) -> None:
        with pytest.raises(ValidationError):
            CheckPremise.model_validate({**_VALID, 'evidence': 'ls showed nothing'})


_TODAY = date(2026, 11, 28)


def _check(name: object = 'no-legacy-file', **premise: object) -> dict[str, object]:
    check: dict[str, object] = {
        'name': name,
        'kind': 'path',
        'expect': 'absent',
        'paths': ['legacy.py'],
    }
    if premise:
        check['premise'] = premise
    return check


def _overdue_one(check: dict[str, object]) -> OverduePremise | None:
    return overdue_premise(check, today=_TODAY, recheck_after_days=14)


def _overdue(*checks: dict[str, object]) -> tuple[OverduePremise, ...]:
    return overdue_premises(checks, today=_TODAY, recheck_after_days=14)


class TestOverduePremise:
    def test_a_premise_exactly_at_the_threshold_is_not_overdue(self) -> None:
        assert _overdue_one(_check(stated='gone', as_of='2026-11-14')) is None

    def test_a_premise_one_day_past_the_threshold_is_overdue(self) -> None:
        overdue = _overdue_one(_check(stated='gone', as_of='2026-11-13'))
        assert overdue == OverduePremise(
            check_name='no-legacy-file',
            premise=CheckPremise(stated='gone', as_of='2026-11-13'),
            age_days=15,
        )

    def test_a_future_premise_is_not_overdue(self) -> None:
        assert _overdue_one(_check(stated='gone', as_of='2027-01-01')) is None

    def test_a_check_without_a_premise_is_not_overdue(self) -> None:
        assert _overdue_one(_check()) is None

    @pytest.mark.parametrize(
        'premise',
        [
            {'stated': 'gone', 'as_of': 'last week'},
            {'as_of': '2026-01-01'},
            'gone since 2026-01-01',
            ['gone', '2026-01-01'],
        ],
        ids=['bad-as_of', 'no-stated', 'str', 'list'],
    )
    def test_a_malformed_stored_premise_is_not_overdue(self, premise: object) -> None:
        check = {**_check(), 'premise': premise}
        assert _overdue_one(check) is None

    @pytest.mark.parametrize('name', [None, 7])
    def test_a_check_without_a_str_name_is_not_overdue(self, name: object) -> None:
        assert _overdue_one(_check(name, stated='gone', as_of='2026-01-01')) is None


class TestOverduePremises:
    def test_results_keep_input_order(self) -> None:
        overdue = _overdue(
            _check('b', stated='gone', as_of='2026-01-01'),
            _check('fresh', stated='gone', as_of='2026-11-27'),
            _check('a', stated='gone', as_of='2026-02-01'),
        )
        assert [o.check_name for o in overdue] == ['b', 'a']
        assert all(isinstance(o.premise, CheckPremise) for o in overdue)

    def test_no_checks_yields_nothing(self) -> None:
        assert _overdue() == ()
