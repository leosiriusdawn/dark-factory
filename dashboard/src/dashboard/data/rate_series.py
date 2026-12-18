"""The one pure rate-series builder every dashboard ``RateCard`` reads.

Its single purpose is to turn a producer's raw evidence of activity (weighted
instants, hourly counters or cumulative samples) into a rate over a UTC
window, with honest holes where the evidence is missing. The contract is
``plans/dashboard-unified-rate-card-prd.md`` §5 C1; this docstring points at it
rather than restating it.

The module is pure: ``now`` is injected, nothing here reads a clock or does
I/O, and :func:`build_rate_series` always returns a :class:`RateSeries`. Only
:func:`rate_series_datum` wraps one in a :class:`~dashboard.data.datum.Datum`.

Four sections, each depending only on those above it:

1. UTC time grid and window ladder: steps, alignment, ``RATE_WINDOW_SPEC``.
2. Input tracks: every source kind normalised into one per-key track.
3. Arithmetic over tracks: smooth values, bins, holes, headline, ratios.
4. Wire, validator and ``Datum`` adapter.
"""

from __future__ import annotations

import enum
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

__all__ = [
    'DEFAULT_FIXED_ORIGIN',
    'MAX_ALL_DAYS',
    'MIN_PARTIAL_COVERAGE_FRACTION',
    'MONDAY_1970_EPOCH',
    'CalendarStep',
    'CalendarUnit',
    'FixedStep',
    'align_ceil',
    'align_floor',
]


# --- Section 1: UTC time grid and window ladder (§5 C1 ladder table) ---------

MONDAY_1970_EPOCH = datetime(1970, 1, 5, tzinfo=UTC)
"""Origin for weekly steps, so a 7d boundary falls on a Monday at 00:00Z."""

DEFAULT_FIXED_ORIGIN = datetime(1970, 1, 1, tzinfo=UTC)
"""Origin for every other fixed step: hour, day and 3d boundaries."""

MAX_ALL_DAYS = 3650
"""``window=all`` never reaches further back than this many days (§5 C1 item 1)."""

MIN_PARTIAL_COVERAGE_FRACTION = 0.10
"""Below this exposure a partial bin carries no value (D6)."""

_ONE_MICROSECOND = timedelta(microseconds=1)
_MICROSECONDS_PER_SECOND = 1_000_000


class CalendarUnit(enum.StrEnum):
    MONTH = 'month'
    QUARTER = 'quarter'
    YEAR = 'year'


_MONTHS_PER_UNIT = {CalendarUnit.MONTH: 1, CalendarUnit.QUARTER: 3, CalendarUnit.YEAR: 12}

# A calendar month's nominal length, used only to ORDER steps of different
# kinds (is a 1-month tick at least a 7-day bin?), never to place a boundary.
_NOMINAL_MONTH_SECONDS = 365.2425 * 86400 / 12


def _require_aware(field: str, value: datetime) -> datetime:
    """*value* converted to UTC, or ValueError naming *field* when it is naive."""
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError(
            f'{field} must be a tz-aware instant, got {field}={value!r}',
        )
    return value.astimezone(UTC)


@dataclass(frozen=True)
class FixedStep:
    """A fixed-length step whose boundaries are ``origin + n * minutes``."""

    minutes: int = 60
    origin: datetime = DEFAULT_FIXED_ORIGIN

    def __post_init__(self) -> None:
        if isinstance(self.minutes, bool) or not isinstance(self.minutes, int) or self.minutes <= 0:
            raise ValueError(f'FixedStep minutes must be a positive int, got minutes={self.minutes!r}')
        if not isinstance(self.origin, datetime) or self.origin.utcoffset() != timedelta(0):
            raise ValueError(
                f'FixedStep origin must be tz-aware with a zero UTC offset, '
                f'got origin={self.origin!r}',
            )

    @property
    def length(self) -> timedelta:
        return timedelta(minutes=self.minutes)


@dataclass(frozen=True)
class CalendarStep:
    """A step of whole calendar months, aligned to day 1 at 00:00Z.

    Boundaries fall where ``(year * 12 + month - 1) % months == 0``: a quarter
    on Jan/Apr/Jul/Oct, two months on odd months, six on Jan/Jul.
    """

    unit: CalendarUnit
    count: int = 1

    def __post_init__(self) -> None:
        try:
            unit = CalendarUnit(self.unit)
        except ValueError:
            raise ValueError(
                f'CalendarStep unit must be one of {[u.value for u in CalendarUnit]}, '
                f'got unit={self.unit!r}',
            ) from None
        object.__setattr__(self, 'unit', unit)
        if isinstance(self.count, bool) or not isinstance(self.count, int) or self.count < 1:
            raise ValueError(f'CalendarStep count must be an int >= 1, got count={self.count!r}')

    @property
    def months(self) -> int:
        return _MONTHS_PER_UNIT[self.unit] * self.count


TimeStep = FixedStep | CalendarStep


def _nominal_seconds(step: TimeStep) -> float:
    """A step's length for ordering steps against each other (see ``_NOMINAL_MONTH_SECONDS``)."""
    if isinstance(step, FixedStep):
        return step.minutes * 60.0
    return step.months * _NOMINAL_MONTH_SECONDS


def _month_index(t: datetime) -> int:
    return t.year * 12 + t.month - 1


def _from_month_index(index: int) -> datetime:
    return datetime(index // 12, index % 12 + 1, 1, tzinfo=UTC)


def align_floor(t: datetime, step: TimeStep) -> datetime:
    """The latest *step* boundary at or before *t*, in UTC.

    Floors (never truncates), so an instant before the step's origin aligns
    downward too. Raises ValueError naming ``t`` when *t* is naive.
    """
    t = _require_aware('t', t)
    if isinstance(step, FixedStep):
        return step.origin + ((t - step.origin) // step.length) * step.length
    index = _month_index(t)
    return _from_month_index(index - index % step.months)


def _next_boundary(boundary: datetime, step: TimeStep) -> datetime:
    """The boundary after *boundary*, which must itself be aligned to *step*."""
    if isinstance(step, FixedStep):
        return boundary + step.length
    return _from_month_index(_month_index(boundary) + step.months)


def align_ceil(t: datetime, step: TimeStep) -> datetime:
    """The earliest *step* boundary at or after *t*, in UTC (see :func:`align_floor`)."""
    floor = align_floor(t, step)
    return floor if floor == t else _next_boundary(floor, step)
