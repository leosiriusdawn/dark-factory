"""Tests for shared.delivered_check_premise — the dated premise a world-claim check rests on.

  - TestCheckPremise: the premise shape, ``{stated, as_of}``.
"""

from __future__ import annotations

from datetime import date

import pytest
from pydantic import ValidationError

from shared.delivered_check_premise import CheckPremise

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
