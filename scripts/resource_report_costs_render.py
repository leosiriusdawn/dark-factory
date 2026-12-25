"""The ``costs`` report rendered: the text an operator reads, and the JSON a script reads.

It renders what scripts/resource_report_costs.py reads, and is never imported
back. Every time prints through the report's one time format,
``resource_report_holds_render.format_utc``.
"""
from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import datetime
from typing import Any, TypeVar

import _checkout as _checkout
from _report_stats import NOT_AVAILABLE, format_stat
from resource_report_costs import (
    CostKey,
    CostRow,
    CostsReport,
    Distribution,
    RootCosts,
    SourceRead,
    SourceState,
    VerifyKey,
)
from resource_report_holds import RootStatus
from resource_report_holds_render import format_utc

__all__ = ['render_text', 'report_json']

_LABELS = {'verify': 'verify runs', 'agents': 'agent attempts'}


def _sources(root: RootCosts) -> tuple[tuple[str, SourceRead[VerifyKey] | None], ...]:
    """Each source of *root* under its JSON key, in report order."""
    return (('verify', root.verify), ('agents', root.agents))


def _root_line(root: RootCosts) -> str:
    if root.status is RootStatus.MISSING:
        found = f'runs.db missing: {root.runs_db}'
    elif root.status is RootStatus.UNREADABLE:
        found = f'runs.db unreadable: {root.runs_db} ({root.detail})'
    else:
        found = f'runs.db {root.runs_db}'
    return f'  {root.root}: {found}'


def _time_text(moment: datetime | None) -> str:
    return NOT_AVAILABLE if moment is None else format_utc(moment)


def _unplaced_note(source: SourceRead[CostKey]) -> str:
    if not source.unplaced:
        return ''
    noun = 'attempt' if source.unplaced == 1 else 'attempts'
    return f'; {source.unplaced} unplaced {noun} (no cgroup reading)'


_KiB = 2**10
_MiB = 2**20
_GiB = 2**30


def _size(value: int | None) -> str:
    if value is None:
        return NOT_AVAILABLE
    if value >= _GiB:
        return f'{value / _GiB:.2f} GiB'
    if value >= _MiB:
        return f'{value / _MiB:.1f} MiB'
    return f'{value / _KiB:.1f} KiB'


def _seconds(value: float | None) -> str:
    return NOT_AVAILABLE if value is None else f'{value:.1f} s'


def _skipped_note(source: SourceRead[CostKey]) -> str:
    return f'; {source.skipped} skipped, did not decode' if source.skipped else ''


_FIGURE_HEADINGS = (
    'runs', 'captures', 'cpu total', 'cpu p50', 'cpu p90', 'cpu max', 'peak p50', 'peak p90', 'peak max',
)
_TEXT_FIGURES = frozenset({'captures'})
_Figure = TypeVar('_Figure', int, float)


def _distribution_cells(
    distribution: Distribution[_Figure], cell: Callable[[_Figure | None], str]
) -> list[str]:
    return [cell(distribution.p50), cell(distribution.p90), cell(distribution.max)]


def _row_cells(row: CostRow[CostKey]) -> list[str]:
    return [
        *(value or '-' for value in row.key),
        str(row.runs),
        ','.join(f'{capture}={count}' for capture, count in row.captures.items()),
        format_stat(row.cpu_seconds_total),
        *_distribution_cells(row.cpu_seconds, format_stat),
        *_distribution_cells(row.memory_peak_bytes, _size),
    ]


def _table(key_fields: Sequence[str], rows: Sequence[CostRow[CostKey]]) -> list[str]:
    headings = (*key_fields, *_FIGURE_HEADINGS)
    grid = [list(headings), *(_row_cells(row) for row in rows)]
    widths = [max(len(cells[i]) for cells in grid) for i in range(len(headings))]
    left = {*key_fields, *_TEXT_FIGURES}

    def line(cells: Sequence[str]) -> str:
        return '    ' + '  '.join(
            cell.ljust(width) if heading in left else cell.rjust(width)
            for heading, cell, width in zip(headings, cells, widths, strict=True)
        ).rstrip()

    return [line(cells) for cells in grid]


def _source_lines(label: str, source: SourceRead[CostKey], since: datetime) -> list[str]:
    notes = f'{_skipped_note(source)}{_unplaced_note(source)}'
    if source.state is SourceState.NO_PRODUCER:
        return [f'  {label}: no producer has written here ({source.detail}){notes}']
    if source.state is SourceState.QUIET:
        latest = _time_text(source.latest)
        return [f'  {label}: nothing written since {format_utc(since)}; the latest was {latest}{notes}']
    heading = (
        f'  {label}: {source.runs} since {format_utc(since)}, '
        f'CPU {_seconds(source.cpu_seconds_total)}{notes}'
    )
    key_fields = source.rows[0].key._fields if source.rows else ()
    if not key_fields:
        return [heading]
    return [
        heading,
        '    CPU in seconds; peak memory includes file cache',
        *_table(key_fields, source.rows),
    ]


def _project_lines(root: RootCosts, since: datetime) -> list[str]:
    lines = ['', str(root.root)]
    for name, source in _sources(root):
        if source is not None:
            lines += _source_lines(_LABELS[name], source, since)
    return lines


def _read(report: CostsReport) -> tuple[RootCosts, ...]:
    return tuple(root for root in report.roots if root.status is RootStatus.READ)


def render_text(report: CostsReport) -> str:
    lines = [
        f'roots ({len(report.roots)}):',
        *(_root_line(root) for root in report.roots),
        f'since {format_utc(report.since)}',
    ]
    for root in _read(report):
        lines += _project_lines(root, report.since)
    return '\n'.join(lines)


def _root_json(root: RootCosts) -> dict[str, Any]:
    return {
        'root': str(root.root),
        'runs_db': str(root.runs_db),
        'status': root.status.value,
        'detail': root.detail,
    }


def _distribution_json(distribution: Distribution[_Figure]) -> dict[str, _Figure | None]:
    return {'p50': distribution.p50, 'p90': distribution.p90, 'max': distribution.max}


def _row_json(row: CostRow[CostKey]) -> dict[str, Any]:
    return {
        **row.key._asdict(),
        'runs': row.runs,
        'captures': dict(row.captures),
        'cpu_seconds': {'total': row.cpu_seconds_total, **_distribution_json(row.cpu_seconds)},
        'memory_peak_bytes': _distribution_json(row.memory_peak_bytes),
    }


def _source_json(source: SourceRead[CostKey] | None) -> dict[str, Any] | None:
    if source is None:
        return None
    return {
        'state': source.state.value,
        'detail': source.detail,
        'latest': None if source.latest is None else format_utc(source.latest),
        'skipped': source.skipped,
        'unplaced': source.unplaced,
        'cpu_seconds_total': source.cpu_seconds_total,
        'rows': [_row_json(row) for row in source.rows],
    }


def _project_json(root: RootCosts) -> dict[str, Any]:
    return {'root': str(root.root), **{name: _source_json(source) for name, source in _sources(root)}}


def report_json(report: CostsReport) -> dict[str, Any]:
    return {
        'roots': [_root_json(root) for root in report.roots],
        'since': format_utc(report.since),
        'projects': [_project_json(root) for root in _read(report)],
    }
