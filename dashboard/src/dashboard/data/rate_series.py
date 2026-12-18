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
import math
from bisect import bisect_left, bisect_right
from collections.abc import Callable, Iterable, Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import accumulate, groupby, pairwise
from types import MappingProxyType
from typing import Any, NoReturn, TypeVar

from dashboard.data.datum import DatumContractError, DatumInvariant, DatumState

__all__ = [
    'DEFAULT_BURNDOWN_CADENCE',
    'DEFAULT_FIXED_ORIGIN',
    'HOLE_PRECEDENCE',
    'MAX_ALL_DAYS',
    'MIN_PARTIAL_COVERAGE_FRACTION',
    'MONDAY_1970_EPOCH',
    'RATE_WINDOW_SPEC',
    'SCHEMA_VERSION',
    'BinEdge',
    'BinLine',
    'BinSeries',
    'CalendarStep',
    'CalendarUnit',
    'CoverageState',
    'CumulativeMode',
    'CumulativeSample',
    'Diagnostics',
    'FixedStep',
    'Headline',
    'Hole',
    'HoleReason',
    'HourlyCount',
    'KeyHeadline',
    'NowBasis',
    'RateMark',
    'RatioSpec',
    'RateSeries',
    'RateSeriesContractError',
    'RateSeriesInvariant',
    'RateSpan',
    'RateTick',
    'RateWindowSpec',
    'SmoothLine',
    'SmoothSeries',
    'SourceKind',
    'SpanKind',
    'TickLabel',
    'WeightedInstant',
    'align_ceil',
    'align_floor',
    'build_rate_series',
    'validate_rate_series',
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


_E = TypeVar('_E', bound=enum.StrEnum)
_I = TypeVar('_I')


def _parse_enum(enum_type: type[_E], field: str, value: object) -> _E:
    """*value* as a member of *enum_type*; it may be a member or the PRD's plain string."""
    try:
        return enum_type(value)
    except ValueError:
        raise ValueError(
            f'{field} must be one of {[member.value for member in enum_type]}, '
            f'got {field}={value!r}',
        ) from None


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


def _iso(t: datetime | None) -> str | None:
    """An instant's wire spelling: ISO-8601 normalised to +00:00."""
    return None if t is None else t.astimezone(UTC).isoformat()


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
        object.__setattr__(self, 'unit', _parse_enum(CalendarUnit, 'unit', self.unit))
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


def _boundaries(start: datetime, end: datetime, step: TimeStep) -> list[datetime]:
    """Every *step* boundary in ``[start, end]``, ascending."""
    found: list[datetime] = []
    boundary = align_ceil(start, step)
    while boundary <= end:
        found.append(boundary)
        boundary = _next_boundary(boundary, step)
    return found


def _boundary_count(start: datetime, end: datetime, step: TimeStep) -> int:
    """``len(_boundaries(start, end, step))``, computed without generating them."""
    first = align_ceil(start, step)
    if first > end:
        return 0
    if isinstance(step, FixedStep):
        return (end - first) // step.length + 1
    return (_month_index(align_floor(end, step)) - _month_index(first)) // step.months + 1


MAX_SMOOTH_POINTS = 525
MAX_BINS = 125
MAX_TICKS = 13


class SourceKind(enum.StrEnum):
    WEIGHTED_INSTANTS = 'weighted_instants'
    HOURLY_COUNTS = 'hourly_counts'
    CUMULATIVE_SAMPLES = 'cumulative_samples'


class TickLabel(enum.StrEnum):
    """How a tick's instant is rendered; each value spells its format."""

    MINUTE = 'HH:MM'
    HOUR = 'HH:00'  # 'MM-DD' on a 00:00Z tick
    WEEKDAY = 'Wkd D'
    DAY = 'MM-DD'
    MONTH = 'YYYY-MM'
    YEAR = 'YYYY'


# English and fixed, never locale strftime('%a'), so labels are host-independent.
_WEEKDAY_NAMES = ('Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun')


def _render_tick_label(at: datetime, label: TickLabel) -> str:
    if label is TickLabel.MINUTE:
        return f'{at.hour:02d}:{at.minute:02d}'
    if label is TickLabel.HOUR:
        midnight = at.hour == 0 and at.minute == 0
        return f'{at.month:02d}-{at.day:02d}' if midnight else f'{at.hour:02d}:00'
    if label is TickLabel.WEEKDAY:
        return f'{_WEEKDAY_NAMES[at.weekday()]} {at.day}'
    if label is TickLabel.DAY:
        return f'{at.month:02d}-{at.day:02d}'
    if label is TickLabel.MONTH:
        return f'{at.year:04d}-{at.month:02d}'
    return f'{at.year:04d}'


@dataclass(frozen=True)
class RateTick:
    at: datetime
    label: str

    def to_wire(self) -> dict[str, object]:
        return {'at': _iso(self.at), 'label': self.label}


def _require(condition: bool, field: str, value: object, rule: str) -> None:
    """Raise ValueError naming *field*, its *value* and the *rule* it breaks."""
    if not condition:
        raise ValueError(f'RateWindowSpec {field}={value!r} breaks the rule: {rule}')


@dataclass(frozen=True)
class RateWindowSpec:
    """One rung of the ladder: how a window is stepped, smoothed, binned and ticked.

    ``window`` is None only for a resolved ``all`` spec, which is built per
    call from the observed span and so checks only the step invariants (a
    1-hour-old store cannot hold four trailing windows; a calendar-month bin
    is no multiple of a 7d step). The hard bounds are re-checked on every
    generated series regardless.
    """

    window_key: str
    window: timedelta | None
    smooth_step: FixedStep
    trailing_minutes: int
    bin_step: TimeStep
    tick_step: TimeStep
    tick_label: TickLabel

    def __post_init__(self) -> None:
        step = self.smooth_step.minutes
        trailing = self.trailing_minutes
        _require(trailing % step == 0, 'trailing_minutes', trailing,
                 f'a multiple of the {step}m smooth step')
        _require(trailing >= 4 * step, 'trailing_minutes', trailing,
                 f'at least 4 smooth steps ({4 * step}m)')
        if isinstance(self.bin_step, FixedStep):
            _require(self.bin_step.minutes % step == 0, 'bin_step', self.bin_step,
                     f'a multiple of the {step}m smooth step')
        if self.window is None:
            return
        bin_seconds = _nominal_seconds(self.bin_step)
        tick_seconds = _nominal_seconds(self.tick_step)
        window_seconds = self.window.total_seconds()
        _require(tick_seconds >= bin_seconds, 'tick_step', self.tick_step,
                 'at least the bin step')
        if isinstance(self.tick_step, FixedStep) and isinstance(self.bin_step, FixedStep):
            _require(self.tick_step.minutes % self.bin_step.minutes == 0, 'tick_step',
                     self.tick_step, 'a multiple of the bin step')
        _require(self.window >= timedelta(minutes=4 * trailing), 'window', self.window,
                 f'at least 4 trailing windows ({4 * trailing}m)')
        _require(window_seconds // tick_seconds + 1 <= MAX_TICKS, 'tick_step', self.tick_step,
                 f'at most {MAX_TICKS} ticks per window')
        _require(window_seconds // (step * 60) + 1 <= MAX_SMOOTH_POINTS, 'smooth_step',
                 self.smooth_step, f'at most {MAX_SMOOTH_POINTS} smooth points per window')
        _require(window_seconds // bin_seconds + 2 <= MAX_BINS, 'bin_step', self.bin_step,
                 f'at most {MAX_BINS} bins per window')


_QUARTER_HOUR = FixedStep(15)
_HOUR = FixedStep(60)
_SIX_HOURS = FixedStep(360)
_DAY = FixedStep(1440)
_THREE_DAYS = FixedStep(3 * 1440)
_WEEK = FixedStep(7 * 1440, origin=MONDAY_1970_EPOCH)
_MONTH = CalendarStep(unit=CalendarUnit.MONTH)

RATE_WINDOW_SPEC: Mapping[str, RateWindowSpec] = MappingProxyType({
    spec.window_key: spec
    for spec in (
        RateWindowSpec('24h', timedelta(hours=24), _QUARTER_HOUR, 360, _HOUR, FixedStep(180),
                       TickLabel.HOUR),
        RateWindowSpec('7d', timedelta(days=7), _HOUR, 1440, _SIX_HOURS, _DAY, TickLabel.WEEKDAY),
        RateWindowSpec('28d', timedelta(days=28), _SIX_HOURS, 10080, _DAY, _THREE_DAYS,
                       TickLabel.DAY),
        RateWindowSpec('30d', timedelta(days=30), _SIX_HOURS, 10080, _DAY, _THREE_DAYS,
                       TickLabel.DAY),
        RateWindowSpec('90d', timedelta(days=90), _DAY, 10080, _DAY, _WEEK, TickLabel.DAY),
    )
})
"""The five fixed windows of the §5 C1 ladder table; ``all`` is resolved per call."""

ALL_WINDOW_KEY = 'all'

# The C1 `all` bands: (inclusive upper bound in days, or None for the rest, value).
_ALL_SMOOTH_STEP_BANDS: tuple[tuple[int | None, FixedStep], ...] = (
    (3, _HOUR), (30, _SIX_HOURS), (400, _DAY), (None, _WEEK),
)
_ALL_TRAILING_BANDS: tuple[tuple[int | None, int], ...] = (
    (3, 360), (14, 1440), (400, 10080), (None, 4 * 10080),
)
_ALL_BIN_BANDS: tuple[tuple[int | None, TimeStep], ...] = (
    (2, _HOUR), (14, _SIX_HOURS), (120, _DAY), (400, _WEEK), (None, _MONTH),
)
_ALL_TICK_CANDIDATES: tuple[TimeStep, ...] = (
    _QUARTER_HOUR, FixedStep(30), _HOUR, FixedStep(180), _SIX_HOURS, FixedStep(720), _DAY,
    FixedStep(2 * 1440), _THREE_DAYS, _WEEK, FixedStep(14 * 1440, origin=MONDAY_1970_EPOCH),
    _MONTH, CalendarStep(unit=CalendarUnit.MONTH, count=2),
    CalendarStep(unit=CalendarUnit.QUARTER), CalendarStep(unit=CalendarUnit.MONTH, count=6),
    CalendarStep(unit=CalendarUnit.YEAR),
)
# At or below this span the `all` tick search ignores the bin step (the PRD's
# short-span fallback), so a 2h store still gets a readable 15-minute axis.
_SHORT_SPAN = timedelta(hours=3)

_V = TypeVar('_V')


def _band(bands: tuple[tuple[int | None, _V], ...], span: timedelta) -> _V:
    for bound, value in bands:
        if bound is None or span <= timedelta(days=bound):
            return value
    raise AssertionError('every band table ends with an unbounded row')


def _all_tick_step(start: datetime, end: datetime, bin_step: TimeStep) -> TimeStep:
    """The smallest candidate at least the bin step that yields at most 13 ticks."""
    short = end - start <= _SHORT_SPAN
    for candidate in _ALL_TICK_CANDIDATES:
        if not short and _nominal_seconds(candidate) < _nominal_seconds(bin_step):
            continue
        if _boundary_count(start, end, candidate) <= MAX_TICKS:
            return candidate
    raise ValueError(
        f'no tick step yields at most {MAX_TICKS} ticks over the span '
        f'start={start.isoformat()}, end={end.isoformat()}',
    )


def _tick_label_for(step: TimeStep) -> TickLabel:
    if isinstance(step, CalendarStep):
        return TickLabel.YEAR if step.months % 12 == 0 else TickLabel.MONTH
    if step.minutes < 60:
        return TickLabel.MINUTE
    return TickLabel.HOUR if step.minutes < 1440 else TickLabel.DAY


def _resolve_all_spec(start: datetime, end: datetime) -> RateWindowSpec:
    """The ``all`` rung for the observed span ``[start, end]`` (C1 band table)."""
    span = end - start
    bin_step = _band(_ALL_BIN_BANDS, span)
    tick_step = _all_tick_step(start, end, bin_step)
    return RateWindowSpec(
        window_key=ALL_WINDOW_KEY,
        window=None,
        smooth_step=_band(_ALL_SMOOTH_STEP_BANDS, span),
        trailing_minutes=_band(_ALL_TRAILING_BANDS, span),
        bin_step=bin_step,
        tick_step=tick_step,
        tick_label=_tick_label_for(tick_step),
    )


def _fixed_spec(window_key: str) -> RateWindowSpec | None:
    """The fixed rung for *window_key*, None for ``all``, ValueError for anything else."""
    if window_key == ALL_WINDOW_KEY:
        return None
    spec = RATE_WINDOW_SPEC.get(window_key)
    if spec is None:
        raise ValueError(
            f'window_key must be one of {[*RATE_WINDOW_SPEC, ALL_WINDOW_KEY]}, '
            f'got window_key={window_key!r}',
        )
    return spec


def _smooth_step_for(spec: RateWindowSpec, source_kind: SourceKind) -> FixedStep:
    """Hourly counters have no sub-hour timestamps, so they smooth on at least 1h (D5)."""
    if source_kind is SourceKind.HOURLY_COUNTS and spec.smooth_step.minutes < 60:
        return _HOUR
    return spec.smooth_step


def _ticks(start: datetime, end: datetime, spec: RateWindowSpec) -> tuple[RateTick, ...]:
    return tuple(
        RateTick(at, _render_tick_label(at, spec.tick_label))
        for at in _boundaries(start, end, spec.tick_step)
    )



class SpanKind(enum.StrEnum):
    WINDOW = 'window'
    OBSERVED = 'observed'
    TRUNCATED = 'truncated'


@dataclass(frozen=True)
class RateSpan:
    """The exact span a series measures: never aligned to a step or tick (D6)."""

    start: datetime
    end: datetime
    kind: SpanKind
    requested_hours: float | None
    truncated: bool
    truncated_at: datetime | None

    @property
    def is_zero(self) -> bool:
        return self.start >= self.end

    def to_wire(self) -> dict[str, object]:
        return {
            'start': _iso(self.start), 'end': _iso(self.end), 'kind': self.kind.value,
            'requested_hours': self.requested_hours, 'truncated': self.truncated,
            'truncated_at': _iso(self.truncated_at),
        }


def _resolve_span(
    spec: RateWindowSpec | None, now: datetime, store_epoch: datetime | None, has_evidence: bool,
) -> RateSpan:
    """C1 item 1: ``[now - window, now]``, or ``[min(store_epoch, now), now]`` capped on ``all``."""
    if spec is not None and spec.window is not None:
        return RateSpan(now - spec.window, now, SpanKind.WINDOW,
                        spec.window.total_seconds() / 3600, False, None)
    if store_epoch is None:
        if has_evidence:
            raise ValueError(
                'store_epoch is required on window_key=\'all\' when any source carries '
                'evidence: without it the observed span has no start (got store_epoch=None)',
            )
        return RateSpan(now, now, SpanKind.OBSERVED, None, False, None)
    floor = now - timedelta(days=MAX_ALL_DAYS)
    epoch = min(store_epoch, now)
    if epoch < floor:
        return RateSpan(floor, now, SpanKind.TRUNCATED, None, True, floor)
    return RateSpan(epoch, now, SpanKind.OBSERVED, None, False, None)


@dataclass(frozen=True)
class BinEdge:
    """One discrete bin and its exposure to the span (shared by every key)."""

    start: datetime
    end: datetime
    covered_seconds: float
    covered_fraction: float
    partial: bool
    insufficient_exposure: bool

    def to_wire(self) -> dict[str, object]:
        return {
            'start': _iso(self.start), 'end': _iso(self.end), 'covered_seconds': self.covered_seconds,
            'covered_fraction': round(self.covered_fraction, 4), 'partial': self.partial,
            'insufficient_exposure': self.insufficient_exposure,
        }


def _micros(delta: timedelta) -> int:
    return delta // _ONE_MICROSECOND


def _edges(span: RateSpan, bin_step: TimeStep, exposure_floor: float) -> list[BinEdge]:
    """Bins from ``align_floor(span.start)`` while a bin still starts before now."""
    edges: list[BinEdge] = []
    start = align_floor(span.start, bin_step)
    while start < span.end:
        end = _next_boundary(start, bin_step)
        covered = _micros(min(end, span.end) - max(start, span.start))
        width = _micros(end - start)
        fraction = covered / width
        edges.append(BinEdge(start, end, covered / _MICROSECONDS_PER_SECOND, fraction,
                             covered < width, fraction < exposure_floor))
        start = end
    return edges


def _check_hard_bound(what: str, count: int, bound: int) -> None:
    if count > bound:
        raise ValueError(f'generated {count} {what}, over the hard bound of {bound}')


@dataclass(frozen=True)
class _Grid:
    """Where a series is evaluated: its span, rung and generated axes."""

    span: RateSpan
    spec: RateWindowSpec
    smooth_step: FixedStep
    instants: tuple[datetime, ...]
    edges: tuple[BinEdge, ...]
    ticks: tuple[RateTick, ...]

    @property
    def trailing(self) -> timedelta:
        return timedelta(minutes=self.spec.trailing_minutes)


def _build_grid(
    span: RateSpan, spec: RateWindowSpec, source_kind: SourceKind, exposure_floor: float,
) -> _Grid:
    step = _smooth_step_for(spec, source_kind)
    if span.is_zero:
        return _Grid(span, spec, step, (), (), ())
    grid = _Grid(
        span, spec, step,
        instants=tuple(_boundaries(span.start, span.end, step)),
        edges=tuple(_edges(span, spec.bin_step, exposure_floor)),
        ticks=_ticks(span.start, span.end, spec),
    )
    _check_hard_bound('smooth instants', len(grid.instants), MAX_SMOOTH_POINTS)
    _check_hard_bound('bins', len(grid.edges), MAX_BINS)
    _check_hard_bound('ticks', len(grid.ticks), MAX_TICKS)
    return grid


# --- Section 2: inputs normalised into per-key tracks ------------------------


class HoleReason(enum.StrEnum):
    """Why a point carries no value (§5 C1 HoleReason)."""

    TRAILING_WARMUP = 'trailing_warmup'
    NO_PRODUCER = 'no_producer'
    RETENTION_HORIZON = 'retention_horizon'
    COLLECTOR_GAP = 'collector_gap'
    ZERO_DENOMINATOR = 'zero_denominator'
    SOURCE_LAG = 'source_lag'
    SOURCE_UNAVAILABLE = 'source_unavailable'


HOLE_PRECEDENCE: tuple[HoleReason, ...] = (
    HoleReason.SOURCE_UNAVAILABLE,
    HoleReason.NO_PRODUCER,
    HoleReason.RETENTION_HORIZON,
    HoleReason.SOURCE_LAG,
    HoleReason.COLLECTOR_GAP,
    HoleReason.TRAILING_WARMUP,
    HoleReason.ZERO_DENOMINATOR,
)
"""Highest first: when several causes null one point, the earliest here names it (C1 item 3)."""


def _top_reason(reasons: Iterable[HoleReason]) -> HoleReason:
    """The one place a 'which reason wins' choice is made: the highest in HOLE_PRECEDENCE."""
    return min(reasons, key=HOLE_PRECEDENCE.index)


def _require_number(owner: str, field: str, value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f'{owner} {field} must be a number, got {field}={value!r}')
    return float(value)


def _require_text(owner: str, field: str, value: object) -> None:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f'{owner} {field} must be a non-empty string, got {field}={value!r}')


@dataclass(frozen=True)
class WeightedInstant:
    """One event at *at* carrying *weight* (1.0 for a count, dollars for spend).

    A non-finite weight is accepted here and excluded at build time into
    ``diagnostics.non_finite_excluded``, so one bad row never fails a series.
    """

    at: datetime
    weight: float = 1.0

    def __post_init__(self) -> None:
        _require_aware('at', self.at)
        _require_number('WeightedInstant', 'weight', self.weight)


@dataclass(frozen=True)
class HourlyCount:
    """One hour of a counter: *count* events over its first *covered_seconds*.

    ``count=None`` means the hour could not be read; ``0.0`` is a confirmed zero.
    """

    hour_start: datetime
    count: float | None
    covered_seconds: float

    def __post_init__(self) -> None:
        start = _require_aware('hour_start', self.hour_start)
        if align_floor(start, _HOUR) != start:
            raise ValueError(
                f'HourlyCount hour_start must fall on a UTC hour boundary, '
                f'got hour_start={self.hour_start.isoformat()}',
            )
        if self.count is not None:
            _require_number('HourlyCount', 'count', self.count)
        covered = _require_number('HourlyCount', 'covered_seconds', self.covered_seconds)
        if not 0.0 <= covered <= 3600.0:
            raise ValueError(
                f'HourlyCount covered_seconds must lie in [0, 3600], '
                f'got covered_seconds={self.covered_seconds!r}',
            )


@dataclass(frozen=True)
class CumulativeSample:
    """One reading of a cumulative counter (a non-finite value is excluded and counted)."""

    at: datetime
    value: float

    def __post_init__(self) -> None:
        _require_aware('at', self.at)
        _require_number('CumulativeSample', 'value', self.value)


@dataclass(frozen=True)
class RatioSpec:
    """A derived series ``key = numerator_key / denominator_key`` (C1 item 5)."""

    key: str
    numerator_key: str
    denominator_key: str

    def __post_init__(self) -> None:
        for field in ('key', 'numerator_key', 'denominator_key'):
            _require_text('RatioSpec', field, getattr(self, field))


@dataclass(frozen=True)
class RateMark:
    """A labelled instant drawn on the chart (``chart_marks.js`` style *kind*)."""

    key: str
    kind: str
    label: str
    at: datetime

    def __post_init__(self) -> None:
        _require_text('RateMark', 'key', self.key)
        _require_text('RateMark', 'kind', self.kind)
        if not isinstance(self.label, str):
            raise ValueError(f'RateMark label must be a string, got label={self.label!r}')
        _require_aware('at', self.at)

    def to_wire(self) -> dict[str, object]:
        return {'key': self.key, 'kind': self.kind, 'label': self.label, 'at': _iso(self.at)}


DEFAULT_BURNDOWN_CADENCE: tuple[tuple[timedelta | None, float], ...] = (
    (timedelta(days=7), 600.0),  # burndown RAW_RETENTION: raw 600 s samples
    (None, 3600.0),  # downsampled hourly beyond it, up to MAX_RETENTION
)
"""Expected sample spacing by sample age, youngest tier first (C1 item 4)."""


class CumulativeMode(enum.StrEnum):
    NET_CLAMPED = 'net_clamped'
    NET_SIGNED = 'net_signed'


def _to_us(t: datetime) -> int:
    """*t* as integer microseconds since 1970-01-01Z, so interval edges compare exactly."""
    return _micros(t - DEFAULT_FIXED_ORIGIN)


def _from_us(us: int) -> datetime:
    return DEFAULT_FIXED_ORIGIN + timedelta(microseconds=us)


@dataclass(frozen=True)
class _Track:
    """One key's evidence, whatever its source kind.

    ``points`` are point masses at an instant; ``uniform`` masses spread evenly
    over ``[start, end)``; ``gaps`` are stretches the source itself reports as
    unmeasured, each tagged with its reason. All instants are microseconds.
    """

    point_at: tuple[int, ...] = ()
    point_prefix: tuple[float, ...] = (0.0,)
    uniform: tuple[tuple[int, int, float], ...] = ()
    uniform_ends: tuple[int, ...] = ()
    gaps: tuple[tuple[int, int, HoleReason], ...] = ()
    gap_ends: tuple[int, ...] = ()


def _make_track(
    points: Iterable[tuple[int, float]],
    uniform: Iterable[tuple[int, int, float]] = (),
    gaps: Iterable[tuple[int, int, HoleReason]] = (),
) -> _Track:
    ordered = sorted(points, key=lambda point: point[0])
    spread = tuple(sorted(uniform))
    holes = tuple(sorted(gaps, key=lambda gap: gap[0]))
    return _Track(
        point_at=tuple(at for at, _ in ordered),
        point_prefix=tuple(accumulate((weight for _, weight in ordered), initial=0.0)),
        uniform=spread,
        uniform_ends=tuple(end for _, end, _ in spread),
        gaps=holes,
        gap_ends=tuple(end for _, end, _ in holes),
    )


@dataclass(frozen=True)
class _Frame:
    """Where one key's evidence can be trusted (C1 item 3), in microseconds.

    ``producer_floor`` is the latest of the key's coverage_start and the store
    epoch; ``retention_floor`` is ``now - retention_horizon``. Before the later
    of them (the support start) nothing was produced or kept; after ``end``
    (``min(now, coverage_through)``) the source has not reported yet.
    """

    unavailable: bool
    producer_floor: int | None
    retention_floor: int | None
    end: int

    @property
    def support(self) -> int | None:
        floors = [floor for floor in (self.producer_floor, self.retention_floor) if floor is not None]
        return max(floors) if floors else None


@dataclass
class _Tally:
    """Diagnostics accumulated while inputs are normalised."""

    future_excluded: int = 0
    non_finite_excluded: int = 0
    reopens: float = 0.0


@dataclass(frozen=True)
class _TrackContext:
    """What every normaliser may read besides its own key's items and frame."""

    now: int
    span_start: int
    domain_start: int  # span.start - trailing: the earliest instant any value reads
    signed: bool
    cumulative_mode: CumulativeMode
    cadence: tuple[tuple[timedelta | None, float], ...]
    tally: _Tally


def _items_of(key: str, items: Sequence[object], item_type: type[_I], kind: SourceKind) -> list[_I]:
    typed: list[_I] = []
    for index, item in enumerate(items):
        if not isinstance(item, item_type):
            raise ValueError(
                f'sources[{key!r}][{index}] must be a {item_type.__name__} for '
                f'source_kind={kind.value!r}, got {item!r}',
            )
        typed.append(item)
    return typed


def _weighted_track(key: str, items: Sequence[object], frame: _Frame, ctx: _TrackContext) -> _Track:
    """One point mass per instant; future and non-finite weights are excluded and counted."""
    points: list[tuple[int, float]] = []
    for item in _items_of(key, items, WeightedInstant, SourceKind.WEIGHTED_INSTANTS):
        at = _to_us(item.at)
        if at > ctx.now:
            ctx.tally.future_excluded += 1
            continue
        weight = float(item.weight)
        if not math.isfinite(weight):
            ctx.tally.non_finite_excluded += 1
            continue
        if weight < 0 and not ctx.signed:
            raise ValueError(
                f'source {key!r} carries a negative weight on an unsigned series '
                f'(signed=False): at={item.at.astimezone(UTC).isoformat()}, weight={item.weight!r}; '
                f'declare signed=True for a source that carries credits',
            )
        points.append((at, weight))
    return _make_track(points)


_HOUR_US = _micros(timedelta(hours=1))


def _hours_by_start(key: str, items: Sequence[object], ctx: _TrackContext) -> dict[int, HourlyCount]:
    by_start: dict[int, HourlyCount] = {}
    for item in _items_of(key, items, HourlyCount, SourceKind.HOURLY_COUNTS):
        start = _to_us(item.hour_start)
        if start in by_start:
            raise ValueError(
                f'source {key!r} holds hour_start={item.hour_start.astimezone(UTC).isoformat()} '
                f'more than once',
            )
        by_start[start] = item
    ctx.tally.future_excluded += sum(1 for start in by_start if start >= ctx.now)
    return by_start


def _hourly_track(key: str, items: Sequence[object], frame: _Frame, ctx: _TrackContext) -> _Track:
    """Each hour's count spread evenly over its covered seconds (D5).

    An hour's mass covers ``[hour_start, hour_start + min(covered_seconds, now -
    hour_start))``; clamping to now absorbs clock skew. Every expected hour
    inside the key's support and before its end that is absent, unreadable
    (``count=None``) or uncovered past its covered seconds is a
    ``source_unavailable`` gap. A zero-length bucket carries no mass.
    """
    by_start = _hours_by_start(key, items, ctx)
    support = frame.support
    domain_start = ctx.domain_start if support is None else max(ctx.domain_start, support)
    first_hour = domain_start - (domain_start % _HOUR_US)
    uniform: list[tuple[int, int, float]] = []
    gaps: list[tuple[int, int, HoleReason]] = []
    for start in range(first_hour, frame.end, _HOUR_US):
        end = min(start + _HOUR_US, frame.end)
        item = by_start.get(start)
        count = None if item is None or item.count is None else float(item.count)
        if item is not None and count is not None and not math.isfinite(count):
            ctx.tally.non_finite_excluded += 1
            count = None
        if item is None or count is None:
            gaps.append((start, end, HoleReason.SOURCE_UNAVAILABLE))
            continue
        if count < 0 and not ctx.signed:
            raise ValueError(
                f'source {key!r} carries a negative count on an unsigned series (signed=False): '
                f'hour_start={item.hour_start.astimezone(UTC).isoformat()}, count={item.count!r}',
            )
        covered_end = start + min(_micros(timedelta(seconds=item.covered_seconds)), ctx.now - start)
        if covered_end > start:
            uniform.append((start, covered_end, count))
        if covered_end < end:
            gaps.append((max(covered_end, start), end, HoleReason.SOURCE_UNAVAILABLE))
    return _make_track((), uniform, gaps)


def _cadence_seconds(cadence: Sequence[tuple[timedelta | None, float]], age: int) -> float:
    """The expected spacing of a sample *age* microseconds old (the last tier past every bound)."""
    for bound, seconds in cadence:
        if bound is None or age <= _micros(bound):
            return seconds
    return cadence[-1][1]


def _gap_limit(ctx: _TrackContext, older: int) -> float:
    """Microseconds after the sample at *older* beyond which the collector missed a beat.

    Judged at the OLDER sample's age, so a pair straddling the raw/hourly
    retention boundary is held to the hourly cadence (§6 row 5).
    """
    return 2.0 * _cadence_seconds(ctx.cadence, ctx.now - older) * _MICROSECONDS_PER_SECOND


def _cumulative_track(key: str, items: Sequence[object], frame: _Frame, ctx: _TrackContext) -> _Track:
    """Each sample's increment from its predecessor as a point mass at the sample (C1 item 4).

    Under net_clamped a negative increment counts as zero and its magnitude is
    added to ``reopens``. A pair further apart than twice the cadence is a
    ``collector_gap`` whose increment is dropped, never dumped on the
    returning sample; so is the stretch before the first sample and after a
    late last one.
    """
    readings: list[tuple[int, float]] = []
    for item in _items_of(key, items, CumulativeSample, SourceKind.CUMULATIVE_SAMPLES):
        at, value = _to_us(item.at), float(item.value)
        if at > ctx.now:
            ctx.tally.future_excluded += 1
        elif not math.isfinite(value):
            ctx.tally.non_finite_excluded += 1
        else:
            readings.append((at, value))
    readings.sort(key=lambda reading: reading[0])
    support = frame.support
    domain_start = ctx.domain_start if support is None else max(ctx.domain_start, support)
    if not readings:
        return _make_track((), (), [(domain_start, max(domain_start, frame.end), HoleReason.COLLECTOR_GAP)])
    gaps: list[tuple[int, int, HoleReason]] = []
    if readings[0][0] > domain_start:
        gaps.append((domain_start, readings[0][0], HoleReason.COLLECTOR_GAP))
    points: list[tuple[int, float]] = []
    for (older, before), (at, after) in pairwise(readings):
        if at - older > _gap_limit(ctx, older):
            gaps.append((older, at, HoleReason.COLLECTOR_GAP))
            continue
        increment = after - before
        if increment < 0 and ctx.cumulative_mode is CumulativeMode.NET_CLAMPED:
            if at >= ctx.span_start:
                ctx.tally.reopens += -increment
            increment = 0.0
        points.append((at, increment))
    last = readings[-1][0]
    if frame.end - last > _gap_limit(ctx, last):
        gaps.append((last, frame.end, HoleReason.COLLECTOR_GAP))
    return _make_track(points, (), gaps)


_Normaliser = Callable[[str, Sequence[object], _Frame, _TrackContext], _Track]

_NORMALISERS: Mapping[SourceKind, _Normaliser] = MappingProxyType({
    SourceKind.WEIGHTED_INSTANTS: _weighted_track,
    SourceKind.HOURLY_COUNTS: _hourly_track,
    SourceKind.CUMULATIVE_SAMPLES: _cumulative_track,
})


# --- Section 3: arithmetic over tracks — the output types --------------------


SCHEMA_VERSION = 1


class NowBasis(enum.StrEnum):
    EXACT_NOW = 'exact_now'
    LAST_COMPLETE_HOUR = 'last_complete_hour'


class CoverageState(enum.StrEnum):
    FULL = 'full'
    PARTIAL_PRODUCER = 'partial_producer'
    NO_PRODUCER = 'no_producer'
    SOURCE_UNAVAILABLE = 'source_unavailable'
    ZERO_SPAN = 'zero_span'


@dataclass(frozen=True)
class Hole:
    """A maximal run of null points sharing one reason, inclusive at both ends."""

    start: datetime
    end: datetime
    reason: HoleReason

    def to_wire(self) -> dict[str, object]:
        return {'start': _iso(self.start), 'end': _iso(self.end), 'reason': self.reason.value}


@dataclass(frozen=True)
class SmoothLine:
    key: str
    values: tuple[float | None, ...]
    holes: tuple[Hole, ...]

    def to_wire(self) -> dict[str, object]:
        return {'key': self.key, 'values': list(self.values), 'holes': [h.to_wire() for h in self.holes]}


@dataclass(frozen=True)
class SmoothSeries:
    step_minutes: int
    trailing_minutes: int
    instants: tuple[datetime, ...]
    series: tuple[SmoothLine, ...]

    def to_wire(self) -> dict[str, object]:
        return {
            'step_minutes': self.step_minutes, 'trailing_minutes': self.trailing_minutes,
            'instants': [_iso(t) for t in self.instants],
            'series': [line.to_wire() for line in self.series],
        }


@dataclass(frozen=True)
class BinLine:
    key: str
    values: tuple[float | None, ...]
    counts: tuple[float | None, ...]
    projected_values: tuple[float | None, ...]
    holes: tuple[Hole, ...]

    def to_wire(self) -> dict[str, object]:
        return {
            'key': self.key, 'values': list(self.values), 'counts': list(self.counts),
            'projected_values': list(self.projected_values),
            'holes': [hole.to_wire() for hole in self.holes],
        }


@dataclass(frozen=True)
class BinSeries:
    """``width_months`` is set for calendar bins, which have no integer minutes."""

    width_minutes: int | None
    width_months: int | None
    edges: tuple[BinEdge, ...]
    series: tuple[BinLine, ...]

    def to_wire(self) -> dict[str, object]:
        return {
            'width_minutes': self.width_minutes, 'width_months': self.width_months,
            'edges': [edge.to_wire() for edge in self.edges],
            'series': [line.to_wire() for line in self.series],
        }


@dataclass(frozen=True)
class KeyHeadline:
    now: float | None
    mean: float | None
    total: float | None
    coverage_start: datetime | None
    coverage_through: datetime | None
    state: DatumState

    def to_wire(self) -> dict[str, object]:
        return {
            'now': self.now, 'mean': self.mean, 'total': self.total,
            'coverage_start': _iso(self.coverage_start),
            'coverage_through': _iso(self.coverage_through), 'state': self.state.value,
        }


@dataclass(frozen=True)
class Headline:
    primary_keys: tuple[str, ...]
    now: float | None
    mean: float | None
    total: float | None
    trailing_minutes: int
    now_basis: NowBasis
    now_as_of: datetime
    mean_span_seconds: float | None
    coverage_state: CoverageState
    by_key: Mapping[str, KeyHeadline]

    def to_wire(self) -> dict[str, object]:
        return {
            'primary_keys': list(self.primary_keys), 'now': self.now, 'mean': self.mean,
            'total': self.total, 'trailing_minutes': self.trailing_minutes,
            'now_basis': self.now_basis.value, 'now_as_of': _iso(self.now_as_of),
            'mean_span_seconds': self.mean_span_seconds,
            'coverage_state': self.coverage_state.value,
            'by_key': {key: entry.to_wire() for key, entry in self.by_key.items()},
        }


@dataclass(frozen=True)
class Diagnostics:
    future_excluded: int = 0
    non_finite_excluded: int = 0
    reopens: float = 0.0

    def to_wire(self) -> dict[str, object]:
        return {
            'future_excluded': self.future_excluded,
            'non_finite_excluded': self.non_finite_excluded, 'reopens': self.reopens,
        }


@dataclass(frozen=True)
class RateSeries:
    """One built series, mirroring the §5 C1 item 7 wire."""

    span: RateSpan
    unit: str
    signed: bool
    ticks: tuple[RateTick, ...]
    smooth: SmoothSeries
    bins: BinSeries
    headline: Headline
    marks: tuple[RateMark, ...]
    diagnostics: Diagnostics

    def to_wire(self) -> dict[str, object]:
        """The C1 item 7 wire, plus ``bins.width_months`` for calendar bins."""
        return {
            'schema_version': SCHEMA_VERSION,
            'span': self.span.to_wire(),
            'unit': self.unit,
            'signed': self.signed,
            'ticks': [tick.to_wire() for tick in self.ticks],
            'smooth': self.smooth.to_wire(),
            'bins': self.bins.to_wire(),
            'headline': self.headline.to_wire(),
            'marks': [mark.to_wire() for mark in self.marks],
            'diagnostics': self.diagnostics.to_wire(),
        }


def _bin_widths(step: TimeStep) -> tuple[int | None, int | None]:
    if isinstance(step, FixedStep):
        return step.minutes, None
    return None, step.months



# --- Section 3 (cont.): arithmetic over tracks — the computation ------------


@dataclass(frozen=True)
class _KeyModel:
    """One key's frame and track, plus how much of a trailing window it must cover."""

    key: str
    frame: _Frame
    track: _Track
    required_fraction: float


def _gap_overlap(track: _Track, start: int, end: int) -> tuple[int, set[HoleReason]]:
    """Microseconds of ``[start, end]`` inside the track's own gaps, and their reasons."""
    total = 0
    reasons: set[HoleReason] = set()
    for gap_start, gap_end, reason in track.gaps[bisect_right(track.gap_ends, start):]:
        if gap_start >= end:
            break
        overlap = min(gap_end, end) - max(gap_start, start)
        if overlap > 0:
            total += overlap
            reasons.add(reason)
    return total, reasons


def _covered(model: _KeyModel, start: int, end: int) -> int:
    """Microseconds of ``[start, end]`` where *model*'s evidence is trustworthy."""
    frame = model.frame
    if frame.unavailable:
        return 0
    low = start if frame.support is None else max(start, frame.support)
    high = min(end, frame.end)
    if high <= low:
        return 0
    return high - low - _gap_overlap(model.track, low, high)[0]


def _mass(track: _Track, start: int, end: int, *, closed_left: bool) -> float:
    """Evidence in ``(start, end]``, or ``[start, end]`` when *closed_left* (C1 item 1).

    Uniform masses contribute pro rata to their overlap, so the edge rule is moot for them.
    """
    low = (bisect_left if closed_left else bisect_right)(track.point_at, start)
    high = bisect_right(track.point_at, end)
    mass = track.point_prefix[high] - track.point_prefix[low] if high > low else 0.0
    for mass_start, mass_end, amount in track.uniform[bisect_right(track.uniform_ends, start):]:
        if mass_start >= end:
            break
        overlap = min(mass_end, end) - max(mass_start, start)
        if overlap > 0:
            mass += amount * overlap / (mass_end - mass_start)
    return mass


def _rate(mass: float, covered_us: int, rate_scale_seconds: float) -> float:
    return mass * rate_scale_seconds * _MICROSECONDS_PER_SECOND / covered_us


def _trailing(
    model: _KeyModel, t: int, trailing: int, rate_scale_seconds: float,
) -> tuple[float | None, HoleReason | None]:
    """The trailing rate over ``(t - trailing, t]``, or None and the reason that wins.

    A cause is anything that alone nulls the value; the highest in
    HOLE_PRECEDENCE names the hole (C1 item 3).
    """
    frame = model.frame
    window_start = t - trailing
    causes: list[HoleReason] = []
    if frame.unavailable:
        causes.append(HoleReason.SOURCE_UNAVAILABLE)
    if frame.producer_floor is not None:
        if t < frame.producer_floor:
            causes.append(HoleReason.NO_PRODUCER)
        elif window_start < frame.producer_floor:
            causes.append(HoleReason.TRAILING_WARMUP)
    if frame.retention_floor is not None and window_start < frame.retention_floor:
        causes.append(HoleReason.RETENTION_HORIZON)
    if t > frame.end:
        causes.append(HoleReason.SOURCE_LAG)
    gap, gap_reasons = _gap_overlap(model.track, window_start, t)
    if trailing - gap < model.required_fraction * trailing:
        causes.extend(gap_reasons)
    if causes:
        return None, _top_reason(causes)
    mass = _mass(model.track, window_start, t, closed_left=False)
    return _rate(mass, trailing - gap, rate_scale_seconds), None


def _uncovered_reasons(model: _KeyModel, start: int, end: int) -> set[HoleReason]:
    """Every reason some part of ``[start, end]`` is uncovered for *model*."""
    frame = model.frame
    reasons = set(_gap_overlap(model.track, start, end)[1])
    if frame.unavailable:
        reasons.add(HoleReason.SOURCE_UNAVAILABLE)
    if frame.producer_floor is not None and start < frame.producer_floor:
        reasons.add(HoleReason.NO_PRODUCER)
    if frame.retention_floor is not None and start < frame.retention_floor:
        reasons.add(HoleReason.RETENTION_HORIZON)
    if end > frame.end:
        reasons.add(HoleReason.SOURCE_LAG)
    return reasons


def _effective_start(model: _KeyModel, span_start: int) -> int:
    support = model.frame.support
    return span_start if support is None else max(span_start, support)


@dataclass(frozen=True)
class _BinPoint:
    value: float | None
    count: float | None
    projected: float | None
    reason: HoleReason | None


def _bin_point(
    model: _KeyModel, edge: BinEdge, span_start: int, now: int,
    rate_scale_seconds: float, exposure_floor: float,
) -> _BinPoint:
    """One key's figures for one bin (C1 item 3, D6).

    ``count`` is the raw partition sum whenever the key covers any of the bin
    or the bin holds evidence (an increment landing exactly on the
    left-closed effective start can sit in a bin with no covered seconds), so
    ``Σ counts == total`` holds even where ``value`` is withheld.
    """
    edge_start, edge_end = _to_us(edge.start), _to_us(edge.end)
    effective_start = _effective_start(model, span_start)
    low, high = max(edge_start, effective_start), min(edge_end, model.frame.end)
    covered = _covered(model, low, high) if high > low else 0
    mass = _mass(model.track, low, high, closed_left=low == effective_start) if high > low else 0.0
    count = mass if covered or mass else None
    projected = _rate(mass, covered, rate_scale_seconds) if covered else None
    if edge.insufficient_exposure:
        return _BinPoint(None, count, projected, None)
    if covered and covered / (edge_end - edge_start) >= exposure_floor:
        return _BinPoint(projected, count, projected, None)
    reasons = _uncovered_reasons(model, max(edge_start, span_start), min(edge_end, now))
    return _BinPoint(None, count, projected, _top_reason(reasons))


def _holes(
    extents: Sequence[tuple[datetime, datetime]], reasons: Sequence[HoleReason | None],
) -> tuple[Hole, ...]:
    """Maximal runs of consecutive points sharing one reason."""
    holes: list[Hole] = []
    for reason, run in groupby(zip(extents, reasons, strict=True), key=lambda pair: pair[1]):
        if reason is None:
            continue
        members = [extent for extent, _ in run]
        holes.append(Hole(members[0][0], members[-1][1], reason))
    return tuple(holes)


@dataclass(frozen=True)
class _KeyFigures:
    """One output key's points and headline, before they are assembled into lines."""

    smooth: tuple[tuple[float | None, HoleReason | None], ...]
    bins: tuple[_BinPoint, ...]
    headline: KeyHeadline
    covered_us: int
    effective: tuple[int, int] | None


def _key_figures(
    model: _KeyModel, grid: _Grid, now_point: int, rate_scale_seconds: float,
    exposure_floor: float,
) -> _KeyFigures:
    span_start, now = _to_us(grid.span.start), _to_us(grid.span.end)
    trailing = _micros(grid.trailing)
    smooth = tuple(
        _trailing(model, _to_us(instant), trailing, rate_scale_seconds) for instant in grid.instants
    )
    bins = tuple(
        _bin_point(model, edge, span_start, now, rate_scale_seconds, exposure_floor)
        for edge in grid.edges
    )
    effective_start, effective_end = _effective_start(model, span_start), model.frame.end
    covered = 0 if grid.span.is_zero else _covered(model, effective_start, effective_end)
    if not covered:
        unknown = KeyHeadline(None, None, None, None, None, DatumState.UNKNOWN)
        return _KeyFigures(smooth, bins, unknown, 0, None)
    total = _mass(model.track, effective_start, effective_end, closed_left=True)
    headline = KeyHeadline(
        now=_trailing(model, now_point, trailing, rate_scale_seconds)[0],
        mean=_rate(total, covered, rate_scale_seconds),
        total=total,
        coverage_start=_from_us(effective_start),
        coverage_through=_from_us(effective_end),
        state=DatumState.FRESH,
    )
    return _KeyFigures(smooth, bins, headline, covered, (effective_start, effective_end))


def _smooth_line(key: str, figures: _KeyFigures, grid: _Grid) -> SmoothLine:
    extents = [(instant, instant) for instant in grid.instants]
    return SmoothLine(
        key,
        tuple(value for value, _ in figures.smooth),
        _holes(extents, [reason for _, reason in figures.smooth]),
    )


def _bin_line(key: str, figures: _KeyFigures, grid: _Grid) -> BinLine:
    extents = [(edge.start, edge.end) for edge in grid.edges]
    return BinLine(
        key,
        tuple(point.value for point in figures.bins),
        tuple(point.count for point in figures.bins),
        tuple(point.projected for point in figures.bins),
        _holes(extents, [point.reason for point in figures.bins]),
    )


def _ratio_point(
    numerator: float | None, numerator_reason: HoleReason | None,
    denominator: float | None, denominator_reason: HoleReason | None,
) -> tuple[float | None, HoleReason | None]:
    """One ratio point from its components' values at the same point (C1 item 5).

    Both components are normalised over the same interval, so this is exactly
    the ratio of their sums there. A missing component passes its reason on
    (the higher-precedence of the two); a zero denominator is its own hole.
    """
    if numerator is None or denominator is None:
        reasons = [reason for reason in (numerator_reason, denominator_reason) if reason is not None]
        return None, _top_reason(reasons) if reasons else None
    if denominator == 0:
        return None, HoleReason.ZERO_DENOMINATOR
    return numerator / denominator, None


def _quotient(numerator: float | None, denominator: float | None) -> float | None:
    if numerator is None or denominator is None or denominator == 0:
        return None
    return numerator / denominator


def _ratio_figures(numerator: _KeyFigures, denominator: _KeyFigures) -> _KeyFigures:
    """A RatioSpec's points and headline, derived from its components' (D3)."""
    smooth = tuple(
        _ratio_point(n_value, n_reason, d_value, d_reason)
        for (n_value, n_reason), (d_value, d_reason) in zip(
            numerator.smooth, denominator.smooth, strict=True,
        )
    )
    bins: list[_BinPoint] = []
    for n_point, d_point in zip(numerator.bins, denominator.bins, strict=True):
        value, reason = _ratio_point(n_point.value, n_point.reason, d_point.value, d_point.reason)
        bins.append(_BinPoint(value, None, _quotient(n_point.projected, d_point.projected), reason))
    n_head, d_head = numerator.headline, denominator.headline
    effective = None
    if numerator.effective is not None and denominator.effective is not None:
        start = max(numerator.effective[0], denominator.effective[0])
        end = min(numerator.effective[1], denominator.effective[1])
        effective = (start, end) if start <= end else None
    known = n_head.state is DatumState.FRESH and d_head.state is DatumState.FRESH
    headline = KeyHeadline(
        now=_quotient(n_head.now, d_head.now),
        mean=_quotient(n_head.total, d_head.total),
        total=None,
        coverage_start=None if effective is None else _from_us(effective[0]),
        coverage_through=None if effective is None else _from_us(effective[1]),
        state=DatumState.FRESH if known else DatumState.UNKNOWN,
    )
    return _KeyFigures(
        tuple(smooth), tuple(bins), headline,
        min(numerator.covered_us, denominator.covered_us), effective,
    )


def _rollup(figures: Iterable[float | None]) -> float | None:
    """The sum over primary keys, or None when any of them is unknown (INV-11)."""
    values = list(figures)
    if any(value is None for value in values):
        return None
    return math.fsum(value for value in values if value is not None)


def _coverage_state(
    span: RateSpan, models: Sequence[_KeyModel], figures: Mapping[str, _KeyFigures],
) -> CoverageState:
    if span.is_zero:
        return CoverageState.ZERO_SPAN
    if any(model.frame.unavailable for model in models):
        return CoverageState.SOURCE_UNAVAILABLE
    if any(not figures[model.key].covered_us for model in models):
        return CoverageState.NO_PRODUCER
    span_us = _micros(span.end - span.start)
    if any(figures[model.key].covered_us < span_us for model in models):
        return CoverageState.PARTIAL_PRODUCER
    return CoverageState.FULL


def _mean_span_seconds(figures: Iterable[_KeyFigures]) -> float | None:
    extents = [figure.effective for figure in figures if figure.effective is not None]
    if not extents:
        return None
    hull = max(end for _, end in extents) - min(start for start, _ in extents)
    return hull / _MICROSECONDS_PER_SECOND


def _check_parameters(
    unit: str, rate_scale_seconds: float, min_coverage_fraction: float, min_partial_exposure: float,
) -> None:
    _require_text('build_rate_series', 'unit', unit)
    scale = _require_number('build_rate_series', 'rate_scale_seconds', rate_scale_seconds)
    if not (math.isfinite(scale) and scale > 0):
        raise ValueError(
            f'rate_scale_seconds must be finite and > 0, got rate_scale_seconds={rate_scale_seconds!r}',
        )
    fraction = _require_number('build_rate_series', 'min_coverage_fraction', min_coverage_fraction)
    if not 0 < fraction <= 1:
        raise ValueError(
            f'min_coverage_fraction must lie in (0, 1], got min_coverage_fraction={fraction!r}',
        )
    exposure = _require_number('build_rate_series', 'min_partial_exposure', min_partial_exposure)
    if not 0 <= exposure <= 1:
        raise ValueError(
            f'min_partial_exposure must lie in [0, 1], got min_partial_exposure={exposure!r}',
        )


def _source_keys(sources: Mapping[str, Sequence[object]]) -> tuple[str, ...]:
    if not isinstance(sources, Mapping) or not sources:
        raise ValueError(f'sources must map at least one key to its items, got sources={sources!r}')
    for key in sources:
        _require_text('build_rate_series', 'sources key', key)
    return tuple(sources)


def _per_key(
    parameter: str, value: datetime | Mapping[str, datetime | None] | None, keys: Sequence[str],
) -> dict[str, datetime | None]:
    """A shared instant or a per-key mapping, as one aware instant (or None) per source key."""
    if value is None:
        return dict.fromkeys(keys)
    if isinstance(value, datetime):
        return dict.fromkeys(keys, _require_aware(parameter, value))
    if not isinstance(value, Mapping):
        raise ValueError(
            f'{parameter} must be an instant or a mapping of source key to instant, '
            f'got {parameter}={value!r}',
        )
    _require_known_keys(parameter, value, keys)
    resolved: dict[str, datetime | None] = {}
    for key in keys:
        instant = value.get(key)
        resolved[key] = None if instant is None else _require_aware(f'{parameter}[{key!r}]', instant)
    return resolved


def _require_known_keys(parameter: str, named: Iterable[str], keys: Sequence[str]) -> None:
    unknown = sorted(set(named) - set(keys))
    if unknown:
        raise ValueError(f'{parameter} names keys that are not sources: {unknown}; sources are {list(keys)}')


def _frames(
    keys: Sequence[str],
    now: datetime,
    store_epoch: datetime | None,
    coverage_start: datetime | Mapping[str, datetime | None] | None,
    coverage_through: datetime | Mapping[str, datetime | None] | None,
    unavailable_keys: AbstractSet[str],
    retention_horizon: timedelta | None,
) -> dict[str, _Frame]:
    """Each key's support and end (C1 item 3, and the coverage design of task 14545).

    The producer floor is the later of the key's coverage_start and the store
    epoch, honoured on every window; the retention floor is ``now -
    retention_horizon``; the end is coverage_through clamped to now.
    """
    starts = _per_key('coverage_start', coverage_start, keys)
    throughs = _per_key('coverage_through', coverage_through, keys)
    if isinstance(unavailable_keys, str) or not isinstance(unavailable_keys, AbstractSet):
        raise ValueError(f'unavailable_keys must be a set of source keys, got unavailable_keys={unavailable_keys!r}')
    _require_known_keys('unavailable_keys', unavailable_keys, keys)
    if retention_horizon is not None and (
        not isinstance(retention_horizon, timedelta) or retention_horizon <= timedelta(0)
    ):
        raise ValueError(
            f'retention_horizon must be a positive timedelta, got retention_horizon={retention_horizon!r}',
        )
    retention_floor = None if retention_horizon is None else _to_us(now - retention_horizon)
    frames: dict[str, _Frame] = {}
    for key in keys:
        floors = [instant for instant in (starts[key], store_epoch) if instant is not None]
        through = throughs[key]
        frames[key] = _Frame(
            unavailable=key in unavailable_keys,
            producer_floor=_to_us(max(floors)) if floors else None,
            retention_floor=retention_floor,
            end=_to_us(now if through is None else min(now, through)),
        )
    return frames


def _validate_ratios(ratios: Sequence[RatioSpec], source_keys: Sequence[str]) -> tuple[RatioSpec, ...]:
    """Each ratio names two distinct source keys and a key of its own (C1 item 5)."""
    specs = tuple(ratios)
    declared: set[str] = set()
    for index, ratio in enumerate(specs):
        if not isinstance(ratio, RatioSpec):
            raise ValueError(f'ratios[{index}] must be a RatioSpec, got {ratio!r}')
        if ratio.key in source_keys or ratio.key in declared:
            raise ValueError(
                f'ratios[{index}] key={ratio.key!r} collides with a source key or an earlier ratio; '
                f'sources are {list(source_keys)}',
            )
        declared.add(ratio.key)
        for field in ('numerator_key', 'denominator_key'):
            if getattr(ratio, field) not in source_keys:
                raise ValueError(
                    f'ratios[{index}] {field}={getattr(ratio, field)!r} names no source key; '
                    f'sources are {list(source_keys)}',
                )
        if ratio.numerator_key == ratio.denominator_key:
            raise ValueError(
                f'ratios[{index}] numerator_key and denominator_key must differ, got '
                f'denominator_key={ratio.denominator_key!r}',
            )
    return specs


def _primary_keys(
    primary_keys: Sequence[str] | None, source_keys: Sequence[str], ratio_keys: Sequence[str],
) -> tuple[str, ...]:
    """C1 item 2: the keys the headline rolls up; ratio keys by default when any exist.

    A ratio cannot be summed with anything, so a primary ratio key stands alone.
    """
    if primary_keys is None:
        return tuple(ratio_keys) if ratio_keys else tuple(source_keys)
    if isinstance(primary_keys, str):
        raise ValueError(f'primary_keys must be a sequence of keys, got primary_keys={primary_keys!r}')
    primary = tuple(primary_keys)
    outputs = (*source_keys, *ratio_keys)
    unknown = [key for key in primary if key not in outputs]
    if not primary or unknown or len(set(primary)) != len(primary):
        raise ValueError(
            f'primary_keys must name distinct output keys {list(outputs)}, got '
            f'primary_keys={list(primary)} (unknown: {unknown})',
        )
    if any(key in ratio_keys for key in primary) and len(primary) > 1:
        raise ValueError(
            f'primary_keys may name one ratio key and nothing else, got primary_keys={list(primary)}',
        )
    return primary


def _resolve_cumulative_mode(signed: bool, cumulative_mode: CumulativeMode | str | None) -> CumulativeMode:
    """C1 item 4 ties the mode to the sign, so an explicit mode may only restate it."""
    if not isinstance(signed, bool):
        raise ValueError(f'signed must be a bool, got signed={signed!r}')
    derived = CumulativeMode.NET_SIGNED if signed else CumulativeMode.NET_CLAMPED
    if cumulative_mode is None:
        return derived
    mode = _parse_enum(CumulativeMode, 'cumulative_mode', cumulative_mode)
    if mode is not derived:
        raise ValueError(
            f'cumulative_mode={mode.value!r} contradicts signed={signed!r}: a signed series '
            f'uses net_signed and an unsigned one net_clamped (leave cumulative_mode None to derive it)',
        )
    return mode


def _validate_cadence(
    sample_cadence: Sequence[tuple[timedelta | None, float]],
) -> tuple[tuple[timedelta | None, float], ...]:
    """Tiers of (max sample age, expected seconds between samples), youngest first."""
    tiers = tuple(sample_cadence)
    if not tiers:
        raise ValueError('sample_cadence must hold at least one (age, cadence_seconds) tier, got ()')
    previous: timedelta | None = None
    for index, tier in enumerate(tiers):
        if not (isinstance(tier, tuple) and len(tier) == 2):
            raise ValueError(f'sample_cadence[{index}] must be an (age, cadence_seconds) pair, got {tier!r}')
        age, cadence = tier
        if age is None and index != len(tiers) - 1:
            raise ValueError(
                f'sample_cadence[{index}] has no age bound, which only the last tier may omit: '
                f'sample_cadence={tiers!r}',
            )
        if age is not None and (
            not isinstance(age, timedelta) or age <= timedelta(0)
            or (previous is not None and age <= previous)
        ):
            raise ValueError(
                f'sample_cadence ages must be positive and strictly ascend, got '
                f'sample_cadence[{index}] age={age!r} after {previous!r}',
            )
        seconds = _require_number('build_rate_series', f'sample_cadence[{index}] cadence', cadence)
        if not (math.isfinite(seconds) and seconds > 0):
            raise ValueError(
                f'sample_cadence[{index}] cadence must be finite and > 0, got cadence={cadence!r}',
            )
        previous = age
    return tiers


def _sorted_marks(marks: Sequence[RateMark]) -> tuple[RateMark, ...]:
    for index, mark in enumerate(marks):
        if not isinstance(mark, RateMark):
            raise ValueError(f'marks[{index}] must be a RateMark, got {mark!r}')
    return tuple(sorted(marks, key=lambda mark: (mark.at, mark.key)))


def build_rate_series(
    *,
    sources: Mapping[str, Sequence[WeightedInstant] | Sequence[HourlyCount] | Sequence[CumulativeSample]],
    source_kind: SourceKind | str,
    window_key: str,
    now: datetime,
    unit: str,
    rate_scale_seconds: float = 86400.0,
    primary_keys: Sequence[str] | None = None,
    store_epoch: datetime | None = None,
    coverage_start: datetime | Mapping[str, datetime | None] | None = None,
    coverage_through: datetime | Mapping[str, datetime | None] | None = None,
    unavailable_keys: AbstractSet[str] = frozenset(),
    signed: bool = False,
    cumulative_mode: CumulativeMode | str | None = None,
    ratios: Sequence[RatioSpec] = (),
    marks: Sequence[RateMark] = (),
    sample_cadence: Sequence[tuple[timedelta | None, float]] = DEFAULT_BURNDOWN_CADENCE,
    min_coverage_fraction: float = 0.5,
    min_partial_exposure: float = MIN_PARTIAL_COVERAGE_FRACTION,
    retention_horizon: timedelta | None = None,
) -> RateSeries:
    """Build one rate series over *window_key* ending at the injected *now* (§5 C1).

    Pure: no clock, no I/O, inputs untouched, and always a :class:`RateSeries`.
    Parameters keep the PRD's names and meaning, plus *retention_horizon* (the
    age past which the source expires evidence; points older than ``now -
    retention_horizon`` read ``retention_horizon``). *cumulative_mode*
    defaults to None, meaning derived from *signed*.

    Raises:
        ValueError: naming the parameter and value, for any input that breaks
            the builder's contract.
    """
    kind = _parse_enum(SourceKind, 'source_kind', source_kind)
    fixed = _fixed_spec(window_key)
    now = _require_aware('now', now)
    store_epoch = None if store_epoch is None else _require_aware('store_epoch', store_epoch)
    _check_parameters(unit, rate_scale_seconds, min_coverage_fraction, min_partial_exposure)
    mode = _resolve_cumulative_mode(signed, cumulative_mode)
    cadence = _validate_cadence(sample_cadence)
    keys = _source_keys(sources)
    span = _resolve_span(fixed, now, store_epoch, any(len(sources[key]) for key in keys))
    spec = fixed if fixed is not None else _resolve_all_spec(span.start, span.end)
    grid = _build_grid(span, spec, kind, min_partial_exposure)
    frames = _frames(keys, now, store_epoch, coverage_start, coverage_through, unavailable_keys,
                     retention_horizon)
    tally = _Tally()
    context = _TrackContext(
        now=_to_us(now),
        span_start=_to_us(span.start),
        domain_start=_to_us(span.start - grid.trailing),
        signed=signed,
        cumulative_mode=mode,
        cadence=cadence,
        tally=tally,
    )
    required = min_coverage_fraction if kind is SourceKind.CUMULATIVE_SAMPLES else 1.0
    normalise = _NORMALISERS[kind]
    models = {
        key: _KeyModel(key, frames[key], normalise(key, sources[key], frames[key], context), required)
        for key in keys
    }
    hourly = kind is SourceKind.HOURLY_COUNTS
    now_as_of = align_floor(now, _HOUR) if hourly else now
    figures = {
        key: _key_figures(model, grid, _to_us(now_as_of), rate_scale_seconds, min_partial_exposure)
        for key, model in models.items()
    }
    ratio_specs = _validate_ratios(ratios, keys)
    for ratio in ratio_specs:
        figures[ratio.key] = _ratio_figures(figures[ratio.numerator_key], figures[ratio.denominator_key])
    outputs = (*keys, *(ratio.key for ratio in ratio_specs))
    primary = _primary_keys(primary_keys, keys, outputs[len(keys):])
    components = {ratio.key: (ratio.numerator_key, ratio.denominator_key) for ratio in ratio_specs}
    measured = tuple(dict.fromkeys(
        component for key in primary for component in components.get(key, (key,))
    ))
    by_key = MappingProxyType({key: figures[key].headline for key in outputs})
    width_minutes, width_months = _bin_widths(spec.bin_step)
    return RateSeries(
        span=span,
        unit=unit,
        signed=signed,
        ticks=grid.ticks,
        smooth=SmoothSeries(grid.smooth_step.minutes, spec.trailing_minutes, grid.instants,
                            tuple(_smooth_line(key, figures[key], grid) for key in outputs)),
        bins=BinSeries(width_minutes, width_months, grid.edges,
                       tuple(_bin_line(key, figures[key], grid) for key in outputs)),
        headline=Headline(
            primary_keys=primary,
            now=_rollup(by_key[key].now for key in primary),
            mean=_rollup(by_key[key].mean for key in primary),
            total=_rollup(by_key[key].total for key in primary),
            trailing_minutes=spec.trailing_minutes,
            now_basis=NowBasis.LAST_COMPLETE_HOUR if hourly else NowBasis.EXACT_NOW,
            now_as_of=now_as_of,
            mean_span_seconds=_mean_span_seconds(figures[key] for key in measured),
            coverage_state=_coverage_state(span, [models[key] for key in measured], figures),
            by_key=by_key,
        ),
        marks=_sorted_marks(marks),
        diagnostics=Diagnostics(tally.future_excluded, tally.non_finite_excluded, tally.reopens),
    )


# --- Section 4: wire validator and Datum adapter (C1 items 6, 7 and 10) ------


class RateSeriesInvariant(enum.StrEnum):
    """The rule a :class:`RateSeriesContractError` reports."""

    SCHEMA = 'schema'
    BOUNDS = 'bounds'
    SPAN = 'span'
    ARRAY_LENGTH = 'array_length'
    INSTANT_ORDER = 'instant_order'
    EDGES = 'edges'
    HOLES = 'holes'
    HEADLINE = 'headline'
    SIGN = 'sign'
    CONSERVATION = 'conservation'
    NULL_EXPLAINED = 'null_explained'


class RateSeriesContractError(DatumContractError):
    """A rate-series wire payload broke one of its declared rules, named by :attr:`rule`."""

    def __init__(self, rule: RateSeriesInvariant, message: str) -> None:
        super().__init__(DatumInvariant.VALUE_CONTRACT, f'{rule.value}: {message}')
        self.rule = rule


def _fail(rule: RateSeriesInvariant, message: str) -> NoReturn:
    raise RateSeriesContractError(rule, message)


_WIRE_KEYS: Mapping[str, frozenset[str]] = MappingProxyType({
    level: frozenset(keys) for level, keys in {
        '': ('schema_version', 'span', 'unit', 'signed', 'ticks', 'smooth', 'bins', 'headline',
             'marks', 'diagnostics'),
        'span': ('start', 'end', 'kind', 'requested_hours', 'truncated', 'truncated_at'),
        'tick': ('at', 'label'),
        'smooth': ('step_minutes', 'trailing_minutes', 'instants', 'series'),
        'smooth_line': ('key', 'values', 'holes'),
        'hole': ('start', 'end', 'reason'),
        'bins': ('width_minutes', 'width_months', 'edges', 'series'),
        'edge': ('start', 'end', 'covered_seconds', 'covered_fraction', 'partial',
                 'insufficient_exposure'),
        'bin_line': ('key', 'values', 'counts', 'projected_values', 'holes'),
        'headline': ('primary_keys', 'now', 'mean', 'total', 'trailing_minutes', 'now_basis',
                     'now_as_of', 'mean_span_seconds', 'coverage_state', 'by_key'),
        'key_headline': ('now', 'mean', 'total', 'coverage_start', 'coverage_through', 'state'),
        'mark': ('key', 'kind', 'label', 'at'),
        'diagnostics': ('future_excluded', 'non_finite_excluded', 'reopens'),
    }.items()
})


def _mapping(path: str, value: object, level: str) -> Mapping[str, Any]:
    """*value* as a mapping holding exactly the keys of wire *level*, or a SCHEMA failure."""
    if not isinstance(value, Mapping):
        _fail(RateSeriesInvariant.SCHEMA, f'{path or "payload"} must be an object, got {value!r}')
    expected = _WIRE_KEYS[level]
    if set(value) != expected:
        _fail(RateSeriesInvariant.SCHEMA,
              f'{path or "payload"} keys differ from the contract: missing '
              f'{sorted(expected - set(value))}, unexpected {sorted(set(value) - expected)}')
    return value


def _array(path: str, value: object) -> Sequence[Any]:
    if not isinstance(value, (list, tuple)):
        _fail(RateSeriesInvariant.SCHEMA, f'{path} must be an array, got {value!r}')
    return value


def _instant(path: str, value: object) -> datetime:
    if not isinstance(value, str):
        _fail(RateSeriesInvariant.SCHEMA, f'{path} must be an ISO-8601 instant, got {value!r}')
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        _fail(RateSeriesInvariant.SCHEMA, f'{path} is not an ISO-8601 instant: {value!r}')
    if parsed.utcoffset() is None:
        _fail(RateSeriesInvariant.SCHEMA, f'{path} must carry a UTC offset: {value!r}')
    return parsed


@dataclass(frozen=True)
class _ParsedWire:
    """The parts of a payload several rules read, parsed once after the schema check."""

    payload: Mapping[str, Any]
    start: datetime
    end: datetime
    instants: tuple[datetime, ...]
    edges: tuple[tuple[datetime, datetime], ...]
    smooth_lines: tuple[Mapping[str, Any], ...]
    bin_lines: tuple[Mapping[str, Any], ...]
    by_key: Mapping[str, Mapping[str, Any]]


def _check_schema(payload: object) -> _ParsedWire:
    top = _mapping('', payload, '')
    if top['schema_version'] != SCHEMA_VERSION:
        _fail(RateSeriesInvariant.SCHEMA,
              f'schema_version must be {SCHEMA_VERSION}, got {top["schema_version"]!r}')
    if not isinstance(top['signed'], bool):
        _fail(RateSeriesInvariant.SCHEMA, f'signed must be a bool, got {top["signed"]!r}')
    span = _mapping('span', top['span'], 'span')
    for index, tick in enumerate(_array('ticks', top['ticks'])):
        _instant(f'ticks[{index}].at', _mapping(f'ticks[{index}]', tick, 'tick')['at'])
    smooth = _mapping('smooth', top['smooth'], 'smooth')
    bins = _mapping('bins', top['bins'], 'bins')
    smooth_lines = tuple(
        _mapping(f'smooth.series[{i}]', line, 'smooth_line')
        for i, line in enumerate(_array('smooth.series', smooth['series']))
    )
    bin_lines = tuple(
        _mapping(f'bins.series[{i}]', line, 'bin_line')
        for i, line in enumerate(_array('bins.series', bins['series']))
    )
    for group, lines in (('smooth', smooth_lines), ('bins', bin_lines)):
        for i, line in enumerate(lines):
            for j, hole in enumerate(_array(f'{group}.series[{i}].holes', line['holes'])):
                path = f'{group}.series[{i}].holes[{j}]'
                _mapping(path, hole, 'hole')
                _instant(f'{path}.start', hole['start'])
                _instant(f'{path}.end', hole['end'])
    edges = tuple(
        _mapping(f'bins.edges[{i}]', edge, 'edge') for i, edge in enumerate(_array('bins.edges', bins['edges']))
    )
    headline = _mapping('headline', top['headline'], 'headline')
    by_key = headline['by_key']
    if not isinstance(by_key, Mapping):
        _fail(RateSeriesInvariant.SCHEMA, f'headline.by_key must be an object, got {by_key!r}')
    for key, entry in by_key.items():
        _mapping(f'headline.by_key[{key!r}]', entry, 'key_headline')
    _instant('headline.now_as_of', headline['now_as_of'])
    for index, mark in enumerate(_array('marks', top['marks'])):
        _instant(f'marks[{index}].at', _mapping(f'marks[{index}]', mark, 'mark')['at'])
    _mapping('diagnostics', top['diagnostics'], 'diagnostics')
    return _ParsedWire(
        payload=top,
        start=_instant('span.start', span['start']),
        end=_instant('span.end', span['end']),
        instants=tuple(_instant(f'smooth.instants[{i}]', at)
                       for i, at in enumerate(_array('smooth.instants', smooth['instants']))),
        edges=tuple((_instant(f'bins.edges[{i}].start', edge['start']),
                     _instant(f'bins.edges[{i}].end', edge['end'])) for i, edge in enumerate(edges)),
        smooth_lines=smooth_lines,
        bin_lines=bin_lines,
        by_key=by_key,
    )


def _check_bounds(wire: _ParsedWire) -> None:
    for what, count, bound in (
        ('smooth.instants', len(wire.instants), MAX_SMOOTH_POINTS),
        ('bins.edges', len(wire.edges), MAX_BINS),
        ('ticks', len(wire.payload['ticks']), MAX_TICKS),
    ):
        if count > bound:
            _fail(RateSeriesInvariant.BOUNDS, f'{what} holds {count} entries, over the hard bound {bound}')


def _check_span(wire: _ParsedWire) -> None:
    span = wire.payload['span']
    if wire.start > wire.end:
        _fail(RateSeriesInvariant.SPAN, f'span.start {span["start"]} is after span.end {span["end"]}')
    if span['kind'] not in set(SpanKind):
        _fail(RateSeriesInvariant.SPAN, f'span.kind {span["kind"]!r} is not one of {[k.value for k in SpanKind]}')
    truncated = span['kind'] == SpanKind.TRUNCATED
    if span['truncated'] is not truncated or (span['truncated_at'] is None) == truncated:
        _fail(RateSeriesInvariant.SPAN,
              f'span.kind={span["kind"]!r}, truncated={span["truncated"]!r} and '
              f'truncated_at={span["truncated_at"]!r} disagree')
    if (span['requested_hours'] is None) != (span['kind'] != SpanKind.WINDOW):
        _fail(RateSeriesInvariant.SPAN,
              f'span.requested_hours={span["requested_hours"]!r} must be set exactly for a window span')


def _check_array_lengths(wire: _ParsedWire) -> None:
    for line in wire.smooth_lines:
        if len(_array(f'smooth values of {line["key"]!r}', line['values'])) != len(wire.instants):
            _fail(RateSeriesInvariant.ARRAY_LENGTH,
                  f'smooth series {line["key"]!r} has {len(line["values"])} values for '
                  f'{len(wire.instants)} instants')
    for line in wire.bin_lines:
        for field in ('values', 'counts', 'projected_values'):
            if len(_array(f'bins {field} of {line["key"]!r}', line[field])) != len(wire.edges):
                _fail(RateSeriesInvariant.ARRAY_LENGTH,
                      f'bin series {line["key"]!r} has {len(line[field])} {field} for '
                      f'{len(wire.edges)} edges')


def _check_instant_order(wire: _ParsedWire) -> None:
    ticks = tuple(datetime.fromisoformat(tick['at']) for tick in wire.payload['ticks'])
    for what, instants in (('smooth.instants', wire.instants), ('ticks', ticks)):
        for index, instant in enumerate(instants):
            if not wire.start <= instant <= wire.end:
                _fail(RateSeriesInvariant.INSTANT_ORDER,
                      f'{what}[{index}]={instant.isoformat()} lies outside the span '
                      f'[{wire.start.isoformat()}, {wire.end.isoformat()}]')
            if index and instant <= instants[index - 1]:
                _fail(RateSeriesInvariant.INSTANT_ORDER,
                      f'{what}[{index}]={instant.isoformat()} does not follow '
                      f'{instants[index - 1].isoformat()}')


def _check_edges(wire: _ParsedWire) -> None:
    raw = wire.payload['bins']['edges']
    for index, (start, end) in enumerate(wire.edges):
        if end <= start or (index and start != wire.edges[index - 1][1]):
            _fail(RateSeriesInvariant.EDGES,
                  f'bins.edges[{index}] [{start.isoformat()}, {end.isoformat()}] is not ascending '
                  f'and contiguous with the edge before it')
    if wire.edges and not (wire.edges[0][0] <= wire.start < wire.edges[0][1]
                           and wire.edges[-1][0] < wire.end <= wire.edges[-1][1]):
        _fail(RateSeriesInvariant.EDGES, 'bins.edges do not tile the span from its start to its end')
    for index, ((start, end), edge) in enumerate(zip(wire.edges, raw, strict=True)):
        width = (end - start).total_seconds()
        covered, fraction = edge['covered_seconds'], edge['covered_fraction']
        if not (0 <= fraction <= 1 and 0 <= covered <= width
                and abs(fraction - covered / width) <= 5e-5 + 1e-12
                and edge['partial'] is (covered < width)):
            _fail(RateSeriesInvariant.EDGES,
                  f'bins.edges[{index}] exposure is inconsistent: covered_seconds={covered!r}, '
                  f'covered_fraction={fraction!r}, partial={edge["partial"]!r}, width={width!r}s')


def _check_holes(wire: _ParsedWire) -> None:
    reasons = {reason.value for reason in HoleReason}
    bounds = {
        'smooth': (wire.start, wire.end),
        'bins': (wire.edges[0][0], wire.edges[-1][1]) if wire.edges else (wire.start, wire.end),
    }
    for group, lines in (('smooth', wire.smooth_lines), ('bins', wire.bin_lines)):
        low, high = bounds[group]
        for line in lines:
            for hole in line['holes']:
                start, end = datetime.fromisoformat(hole['start']), datetime.fromisoformat(hole['end'])
                if hole['reason'] not in reasons or not low <= start <= end <= high:
                    _fail(RateSeriesInvariant.HOLES,
                          f'{group} series {line["key"]!r} has a hole {dict(hole)!r} with an unknown '
                          f'reason or outside [{low.isoformat()}, {high.isoformat()}]')


def _check_headline(wire: _ParsedWire) -> None:
    headline = wire.payload['headline']
    if headline['now_basis'] not in {basis.value for basis in NowBasis}:
        _fail(RateSeriesInvariant.HEADLINE, f'headline.now_basis {headline["now_basis"]!r} is unknown')
    if headline['coverage_state'] not in {state.value for state in CoverageState}:
        _fail(RateSeriesInvariant.HEADLINE,
              f'headline.coverage_state {headline["coverage_state"]!r} is unknown')
    smooth_keys = [line['key'] for line in wire.smooth_lines]
    bin_keys = [line['key'] for line in wire.bin_lines]
    if smooth_keys != bin_keys or smooth_keys != list(wire.by_key) or len(set(smooth_keys)) != len(smooth_keys):
        _fail(RateSeriesInvariant.HEADLINE,
              f'series keys disagree: smooth {smooth_keys}, bins {bin_keys}, '
              f'headline.by_key {list(wire.by_key)}')
    primary = _array('headline.primary_keys', headline['primary_keys'])
    if not primary or not set(primary) <= set(smooth_keys):
        _fail(RateSeriesInvariant.HEADLINE,
              f'headline.primary_keys {list(primary)} must be a non-empty subset of {smooth_keys}')
    states = {DatumState.FRESH.value, DatumState.UNKNOWN.value}
    for key, entry in wire.by_key.items():
        if entry['state'] not in states:
            _fail(RateSeriesInvariant.HEADLINE, f'headline.by_key[{key!r}].state {entry["state"]!r} is unknown')


def _figures(wire: _ParsedWire) -> Iterable[tuple[str, object]]:
    """Every numeric figure a sign rule constrains, with its path."""
    headline = wire.payload['headline']
    for field in ('now', 'mean', 'total'):
        yield f'headline.{field}', headline[field]
    for key, entry in wire.by_key.items():
        for field in ('now', 'mean', 'total'):
            yield f'headline.by_key[{key!r}].{field}', entry[field]
    for line in wire.smooth_lines:
        for index, value in enumerate(line['values']):
            yield f'smooth series {line["key"]!r} values[{index}]', value
    for line in wire.bin_lines:
        for field in ('values', 'counts', 'projected_values'):
            for index, value in enumerate(line[field]):
                yield f'bin series {line["key"]!r} {field}[{index}]', value


def _check_sign(wire: _ParsedWire) -> None:
    signed = wire.payload['signed']
    for path, value in _figures(wire):
        if value is None:
            continue
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
            _fail(RateSeriesInvariant.SCHEMA, f'{path} must be a finite number or null, got {value!r}')
        if value < 0 and not signed:
            _fail(RateSeriesInvariant.SIGN, f'{path}={value!r} is negative on an unsigned series')


def _check_conservation(wire: _ParsedWire) -> None:
    for line in wire.bin_lines:
        total = wire.by_key[line['key']]['total']
        if total is None:
            continue
        counts = [count for count in line['counts'] if count is not None]
        counted = math.fsum(counts)
        scale = max(1.0, math.fsum(abs(count) for count in counts), abs(total))
        if not math.isclose(counted, total, rel_tol=1e-9, abs_tol=1e-9 * scale):
            _fail(RateSeriesInvariant.CONSERVATION,
                  f'bin counts of {line["key"]!r} sum to {counted!r}, not its headline total {total!r}')


def _covered_by_hole(holes: Sequence[Mapping[str, Any]], start: datetime, end: datetime) -> bool:
    return any(
        datetime.fromisoformat(hole['start']) <= start and end <= datetime.fromisoformat(hole['end'])
        for hole in holes
    )


def _check_nulls(wire: _ParsedWire) -> None:
    for line in wire.smooth_lines:
        for index, value in enumerate(line['values']):
            instant = wire.instants[index]
            if value is None and not _covered_by_hole(line['holes'], instant, instant):
                _fail(RateSeriesInvariant.NULL_EXPLAINED,
                      f'smooth series {line["key"]!r} is null at {instant.isoformat()} with no hole')
    insufficient = [edge['insufficient_exposure'] for edge in wire.payload['bins']['edges']]
    for line in wire.bin_lines:
        fields = ('values', 'counts') if wire.by_key[line['key']]['total'] is not None else ('values',)
        for field in fields:
            for index, value in enumerate(line[field]):
                start, end = wire.edges[index]
                if value is None and not insufficient[index] and not _covered_by_hole(line['holes'], start, end):
                    _fail(RateSeriesInvariant.NULL_EXPLAINED,
                          f'bin series {line["key"]!r} {field} is null on [{start.isoformat()}, '
                          f'{end.isoformat()}] with no hole and sufficient exposure')


def validate_rate_series(payload: Mapping[str, Any]) -> None:
    """Raise :class:`RateSeriesContractError` if *payload* breaks a C1 item 7 rule.

    *payload* is a :meth:`RateSeries.to_wire` dict. The error is a
    :class:`~dashboard.data.datum.DatumContractError` with invariant
    ``VALUE_CONTRACT`` and a :class:`RateSeriesInvariant` as ``rule``, so route
    code that already degrades on a contract error handles a bad series too.
    """
    wire = _check_schema(payload)
    for check in (_check_bounds, _check_span, _check_array_lengths, _check_instant_order,
                  _check_edges, _check_holes, _check_headline, _check_sign, _check_conservation,
                  _check_nulls):
        check(wire)
