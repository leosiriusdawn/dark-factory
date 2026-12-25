"""The ``costs`` report rendered: the text an operator reads, and the JSON a script reads.

It renders what scripts/resource_report_costs.py reads, and is never imported
back. Every time prints through the report's one time format,
``resource_report_holds_render.format_utc``.
"""
from __future__ import annotations

from typing import Any

import _checkout as _checkout
from resource_report_costs import CostsReport, RootCosts
from resource_report_holds import RootStatus
from resource_report_holds_render import format_utc

__all__ = ['render_text', 'report_json']


def _root_line(root: RootCosts) -> str:
    if root.status is RootStatus.MISSING:
        found = f'runs.db missing: {root.runs_db}'
    elif root.status is RootStatus.UNREADABLE:
        found = f'runs.db unreadable: {root.runs_db} ({root.detail})'
    else:
        found = f'runs.db {root.runs_db}'
    return f'  {root.root}: {found}'


def render_text(report: CostsReport) -> str:
    return '\n'.join([
        f'roots ({len(report.roots)}):',
        *(_root_line(root) for root in report.roots),
        f'since {format_utc(report.since)}',
    ])


def _root_json(root: RootCosts) -> dict[str, Any]:
    return {
        'root': str(root.root),
        'runs_db': str(root.runs_db),
        'status': root.status.value,
        'detail': root.detail,
    }


def report_json(report: CostsReport) -> dict[str, Any]:
    return {
        'roots': [_root_json(root) for root in report.roots],
        'since': format_utc(report.since),
        'projects': [],
    }
