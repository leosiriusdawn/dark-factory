"""shared.delivered_check_premise — the dated claim a world-claim delivered_check rests on.

A world-claim check asserts a standing fact about the tree ("neither file
exists") rather than a change its producer lands, so it can rot while staying
green. Its premise names the claim and the day it was last verified. The
authoring rules live in ``docs/task-authoring.md`` §3.3.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

__all__ = ['CheckPremise', 'OverduePremise', 'overdue_premise', 'overdue_premises']

_ISO_DATE = re.compile(r'\d{4}-\d{2}-\d{2}')


class CheckPremise(BaseModel):
    """``{stated, as_of}``: the claim, and the ``YYYY-MM-DD`` day it was verified.

    ``as_of`` stays a ``str`` so a stored entry round-trips byte-identically
    through JSON metadata.
    """

    model_config = ConfigDict(extra='forbid', frozen=True)

    stated: str = Field(strict=True)
    as_of: str = Field(strict=True)

    @field_validator('stated')
    @classmethod
    def _stated_is_not_blank(cls, stated: str) -> str:
        if not stated.strip():
            raise ValueError('premise.stated must name the claim; it is blank.')
        return stated

    @field_validator('as_of')
    @classmethod
    def _as_of_is_a_calendar_date(cls, as_of: str) -> str:
        if not _ISO_DATE.fullmatch(as_of):
            raise ValueError(f'premise.as_of {as_of!r} is not a YYYY-MM-DD date.')
        try:
            date.fromisoformat(as_of)
        except ValueError as exc:
            raise ValueError(f'premise.as_of {as_of!r} is not a calendar date: {exc}.') from exc
        return as_of

    @property
    def as_of_date(self) -> date:
        return date.fromisoformat(self.as_of)

    def age_days(self, today: date) -> int:
        return (today - self.as_of_date).days


@dataclass(frozen=True)
class OverduePremise:
    check_name: str
    premise: CheckPremise
    age_days: int


def overdue_premise(
    check: Mapping[str, Any], *, today: date, recheck_after_days: int
) -> OverduePremise | None:
    """*check*'s premise when the check is named and the premise is more than *recheck_after_days* old on *today*.

    A malformed stored premise is never overdue: it breached the write
    boundary, and the ``parse_metadata`` read census already reports it.
    """
    name = check.get('name')
    raw = check.get('premise')
    if raw is None or not isinstance(name, str):
        return None
    try:
        premise = CheckPremise.model_validate(raw)
    except ValidationError:
        return None
    age = premise.age_days(today)
    if age <= recheck_after_days:
        return None
    return OverduePremise(check_name=name, premise=premise, age_days=age)


def overdue_premises(
    checks: Iterable[Mapping[str, Any]], *, today: date, recheck_after_days: int
) -> tuple[OverduePremise, ...]:
    """The :func:`overdue_premise` of each of *checks* that has one, in input order."""
    found = (
        overdue_premise(check, today=today, recheck_after_days=recheck_after_days)
        for check in checks
    )
    return tuple(overdue for overdue in found if overdue is not None)
