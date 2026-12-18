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
from collections.abc import Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import MappingProxyType
from typing import TypeVar

from dashboard.data.datum import DatumState

__all__ = [
    'DEFAULT_FIXED_ORIGIN',
    'MAX_ALL_DAYS',
    'MIN_PARTIAL_COVERAGE_FRACTION',
    'MONDAY_1970_EPOCH',
    'RATE_WINDOW_SPEC',
    'BinEdge',
    'BinLine',
    'BinSeries',
    'CalendarStep',
    'CalendarUnit',
    'CoverageState',
    'Diagnostics',
    'FixedStep',
    'Headline',
    'Hole',
    'HoleReason',
    'KeyHeadline',
    'NowBasis',
    'RateMark',
    'RateSeries',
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


@dataclass(frozen=True)
class WeightedInstant:
    """One event at *at* carrying *weight* (1.0 for a count, dollars for spend)."""

    at: datetime
    weight: float = 1.0


@dataclass(frozen=True)
class RateMark:
    """A labelled instant drawn on the chart (``chart_marks.js`` style *kind*)."""

    key: str
    kind: str
    label: str
    at: datetime


# --- Section 3: arithmetic over tracks ---------------------------------------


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


@dataclass(frozen=True)
class SmoothLine:
    key: str
    values: tuple[float | None, ...]
    holes: tuple[Hole, ...]


@dataclass(frozen=True)
class SmoothSeries:
    step_minutes: int
    trailing_minutes: int
    instants: tuple[datetime, ...]
    series: tuple[SmoothLine, ...]


@dataclass(frozen=True)
class BinLine:
    key: str
    values: tuple[float | None, ...]
    counts: tuple[float | None, ...]
    projected_values: tuple[float | None, ...]
    holes: tuple[Hole, ...]


@dataclass(frozen=True)
class BinSeries:
    """``width_months`` is set for calendar bins, which have no integer minutes."""

    width_minutes: int | None
    width_months: int | None
    edges: tuple[BinEdge, ...]
    series: tuple[BinLine, ...]


@dataclass(frozen=True)
class KeyHeadline:
    now: float | None
    mean: float | None
    total: float | None
    coverage_start: datetime | None
    coverage_through: datetime | None
    state: DatumState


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


@dataclass(frozen=True)
class Diagnostics:
    future_excluded: int = 0
    non_finite_excluded: int = 0
    reopens: float = 0.0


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


def _bin_widths(step: TimeStep) -> tuple[int | None, int | None]:
    if isinstance(step, FixedStep):
        return step.minutes, None
    return None, step.months


def build_rate_series(
    *,
    sources: Mapping[str, Sequence[object]],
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
    cumulative_mode: str | None = None,
    ratios: Sequence[object] = (),
    marks: Sequence[RateMark] = (),
    sample_cadence: Sequence[tuple[timedelta | None, float]] = (),
    min_coverage_fraction: float = 0.5,
    min_partial_exposure: float = MIN_PARTIAL_COVERAGE_FRACTION,
    retention_horizon: timedelta | None = None,
) -> RateSeries:
    """Build one rate series (§5 C1). Series arithmetic arrives in task 14545 step-8."""
    kind = _parse_enum(SourceKind, 'source_kind', source_kind)
    fixed = _fixed_spec(window_key)
    now = _require_aware('now', now)
    if store_epoch is not None:
        store_epoch = _require_aware('store_epoch', store_epoch)
    has_evidence = any(len(sequence) for sequence in sources.values())
    span = _resolve_span(fixed, now, store_epoch, has_evidence)
    spec = fixed if fixed is not None else _resolve_all_spec(span.start, span.end)
    grid = _build_grid(span, spec, kind, min_partial_exposure)
    keys = tuple(sources)
    hourly = kind is SourceKind.HOURLY_COUNTS
    width_minutes, width_months = _bin_widths(spec.bin_step)
    no_smooth = (None,) * len(grid.instants)
    no_bins = (None,) * len(grid.edges)
    return RateSeries(
        span=span,
        unit=unit,
        signed=signed,
        ticks=grid.ticks,
        smooth=SmoothSeries(grid.smooth_step.minutes, spec.trailing_minutes, grid.instants,
                            tuple(SmoothLine(key, no_smooth, ()) for key in keys)),
        bins=BinSeries(width_minutes, width_months, grid.edges,
                       tuple(BinLine(key, no_bins, no_bins, no_bins, ()) for key in keys)),
        headline=Headline(
            primary_keys=keys, now=None, mean=None, total=None,
            trailing_minutes=spec.trailing_minutes,
            now_basis=NowBasis.LAST_COMPLETE_HOUR if hourly else NowBasis.EXACT_NOW,
            now_as_of=align_floor(now, _HOUR) if hourly else now,
            mean_span_seconds=None,
            coverage_state=CoverageState.ZERO_SPAN if span.is_zero else CoverageState.FULL,
            by_key=MappingProxyType({
                key: KeyHeadline(None, None, None, None, None, DatumState.UNKNOWN) for key in keys
            }),
        ),
        marks=tuple(marks),
        diagnostics=Diagnostics(),
    )
