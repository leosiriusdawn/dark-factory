"""The ``costs`` report rendered: the text an operator reads, and the JSON a script reads.

It renders what scripts/resource_report_costs.py reads, and is never imported
back. Every time prints through the report's one time format,
``resource_report_holds_render.format_utc``.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any

import _checkout as _checkout
from _report_stats import NOT_AVAILABLE
from resource_report_costs import CostsReport, RootCosts, SourceRead, SourceState
from resource_report_holds import RootStatus
from resource_report_holds_render import format_utc

__all__ = ['render_text', 'report_json']

_LABELS = {'verify': 'verify runs', 'agents': 'agent attempts'}


def _sources(root: RootCosts) -> tuple[tuple[str, SourceRead | None], ...]:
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


def _unplaced_note(source: SourceRead) -> str:
    if not source.unplaced:
        return ''
    noun = 'attempt' if source.unplaced == 1 else 'attempts'
    return f'; {source.unplaced} unplaced {noun} (no cgroup reading)'


def _source_lines(label: str, source: SourceRead, since: datetime) -> list[str]:
    if source.state is SourceState.NO_PRODUCER:
        heading = f'no producer has written here ({source.detail})'
    else:
        heading = f'nothing written since {format_utc(since)}; the latest was {_time_text(source.latest)}'
    return [f'  {label}: {heading}{_unplaced_note(source)}']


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


def _source_json(source: SourceRead | None) -> dict[str, Any] | None:
    if source is None:
        return None
    return {
        'state': source.state.value,
        'detail': source.detail,
        'latest': None if source.latest is None else format_utc(source.latest),
        'skipped': source.skipped,
        'unplaced': source.unplaced,
        'rows': [],
    }


def _project_json(root: RootCosts) -> dict[str, Any]:
    return {'root': str(root.root), **{name: _source_json(source) for name, source in _sources(root)}}


def report_json(report: CostsReport) -> dict[str, Any]:
    return {
        'roots': [_root_json(root) for root in report.roots],
        'since': format_utc(report.since),
        'projects': [_project_json(root) for root in _read(report)],
    }
