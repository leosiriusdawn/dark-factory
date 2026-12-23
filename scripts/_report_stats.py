"""Shared statistics and window parsing for the read-only report CLIs in scripts/.

The API: :func:`interpolated_percentile` and :func:`nearest_rank_percentile`
(two named methods, because method is a real axis of variability and neither
replaces the other), :func:`parse_instant` (an ISO-8601 stamp to a tz-aware UTC
instant, naive meaning UTC), :func:`parse_window` over the one ``--window``
grammar :data:`WINDOW_GRAMMAR`, and :func:`format_stat`. Every percentile
returns ``None`` on an empty series, never ``0.0``, and the report renderers
print :data:`NOT_AVAILABLE` for it; verify_budget_census's series lines are the
one exception, printing ``-`` as their cost tests pin. Rationale: ruling D9 in
plans/review-all-s25-scripts-instruments-prd.md. Stdlib only.
"""
from __future__ import annotations

import argparse
import math
import re
from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from typing import TypeVar

_N = TypeVar('_N', int, float)

# `<N>h` or `<N>d`, N a positive integer with no leading zero. Matched with
# re.fullmatch, so '24h\n' cannot slip through the way `$` would let it.
_RELATIVE_RE = re.compile(r'([1-9]\d*)([hd])')

_RANGE_SEP = '..'

WINDOW_GRAMMAR = '<N>h | <N>d | <iso>..<iso>'

NOT_AVAILABLE = 'n/a'


def interpolated_percentile(values: Iterable[float], pct: float) -> float | None:
    """The *pct*-th percentile of *values* by linear interpolation, or ``None``.

    Interpolates between the two nearest order statistics (the
    ``numpy.percentile`` default) of the ascending sort: with
    ``k = (n - 1) * pct / 100`` the result is
    ``s[floor(k)] + (k - floor(k)) * (s[ceil(k)] - s[floor(k)])``.
    """
    ordered = sorted(values)
    if not ordered:
        return None
    if len(ordered) == 1:
        return float(ordered[0])
    k = (len(ordered) - 1) * (pct / 100.0)
    lo = math.floor(k)
    hi = math.ceil(k)
    if lo == hi:
        return float(ordered[lo])
    return float(ordered[lo] + (k - lo) * (ordered[hi] - ordered[lo]))


def nearest_rank_percentile(values: Iterable[_N], pct: float) -> _N | None:
    """The *pct*-th percentile by nearest rank: the ceil(pct/100 * n)-th smallest.

    Nearest rank always returns an OBSERVED value, so a reader can reproduce it
    by hand from the per-run rows. ``None`` for no values.
    """
    ordered = sorted(values)
    if not ordered:
        return None
    rank = max(1, math.ceil(pct / 100 * len(ordered)))
    return ordered[rank - 1]


def parse_instant(raw: object) -> datetime | None:
    """Parse an ISO-8601 *raw* stamp to a tz-aware UTC instant, or ``None``.

    A naive stamp is read as UTC: every store these reports read writes UTC,
    and reading it as host-local time would shift it silently. Non-string,
    empty or unparseable input is ``None`` rather than a substituted default,
    which would invent an event inside whatever window is being reported.
    """
    if not isinstance(raw, str) or not raw:
        return None
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def parse_window(spec: str, now: datetime) -> tuple[datetime, datetime]:
    """Resolve a ``--window`` *spec* against an injected *now* into ``(lo, hi)``.

    ``<N>h`` and ``<N>d`` give ``(now - N hours|days, now)``; ``<iso>..<iso>``
    gives exactly those two instants, which is how a dated report is
    reproduced. *now* is a parameter, never read inside.

    Raises :class:`argparse.ArgumentTypeError`, echoing the spec, for a
    malformed, empty, reversed or out-of-range window. A reversed range is
    rejected rather than swapped: it far more often means bounds pasted
    backwards.
    """
    relative = _RELATIVE_RE.fullmatch(spec)
    if relative:
        size = int(relative.group(1))
        unit = 'hours' if relative.group(2) == 'h' else 'days'
        try:
            return (now - timedelta(**{unit: size}), now)
        except (OverflowError, ValueError) as exc:
            raise argparse.ArgumentTypeError(
                f'bad --window {spec!r}: span out of range'
            ) from exc

    if _RANGE_SEP in spec:
        parts = spec.split(_RANGE_SEP)
        if len(parts) != 2 or not all(part.strip() for part in parts):
            raise argparse.ArgumentTypeError(
                f'bad --window {spec!r}: the dated form takes exactly two '
                f'ISO-8601 endpoints separated by "..".'
            )
        lo = parse_instant(parts[0].strip())
        hi = parse_instant(parts[1].strip())
        if lo is None or hi is None:
            raise argparse.ArgumentTypeError(
                f'bad --window {spec!r}: both endpoints must be ISO-8601 instants, '
                f'e.g. 2026-08-20T16:10:00+00:00.'
            )
        if lo >= hi:
            raise argparse.ArgumentTypeError(
                f'bad --window {spec!r}: start {lo.isoformat()} is not before '
                f'end {hi.isoformat()}.'
            )
        return (lo, hi)

    raise argparse.ArgumentTypeError(
        f'bad --window {spec!r}: expected {WINDOW_GRAMMAR} with N a positive '
        f'integer, e.g. 6h, 14d or '
        f'2026-08-20T16:10:00+00:00..2026-09-03T16:10:00+00:00.'
    )


def format_stat(value: float | None, digits: int = 1) -> str:
    """*value* to *digits* decimals, or :data:`NOT_AVAILABLE` when it is ``None``."""
    return NOT_AVAILABLE if value is None else f'{value:.{digits}f}'
