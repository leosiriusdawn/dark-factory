#!/usr/bin/env python3
"""Print a project's verify-admission promotion period: the p95 task-leg admission wait, rounded up to the hour.

The value is ``verify_admission_priority_age_secs``
(plans/priority-at-later-gates-prd.md D9). The measurement rule is
plans/priority-at-later-gates-prd.evidence/measure.md Item 1. Read every
``verify_admission_plan`` event whose timestamp is in [start, end + 1 day),
where start = end - days. Count each leg of a ``task``-role plan whose
``arrived_at`` is in [start, end) and whose ``granted_at`` is set. Its wait is
granted_at - arrived_at, not the ``waited_secs`` field. The p95 is linear
interpolation, rounded up to the whole hour. The runs.db is opened read-only.

  verify_admission_promotion_period.py --db data/orchestrator/runs.db [--days 14] [--end ISO]
"""
from __future__ import annotations

import sys
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any

from _admission_plan_rows import plan_rows
from _promotion_period import (
    Window,
    p95,
    parse_instant,
    promotion_period,
    run_cli,
)

TASK_ROLE = 'task'
BACKGROUND_ROLE = 'background'
ROW_GRACE = timedelta(days=1)
CONFIG_KEY = 'verify_admission_priority_age_secs'


@dataclass(frozen=True)
class Sample:
    waits: tuple[float, ...]
    background_legs: int
    ungranted_legs: int


def _plan_payloads(db_path: Path, window: Window) -> Iterator[dict[str, Any]]:
    for timestamp, payload in plan_rows(db_path):
        if window.holds(parse_instant(timestamp), grace=ROW_GRACE):
            yield payload


def load_task_waits(db_path: Path, window: Window) -> Sample:
    waits: list[float] = []
    background = ungranted = 0
    for payload in _plan_payloads(db_path, window):
        legs = [leg for leg in payload.get('legs') or () if window.holds(parse_instant(leg['arrived_at']))]
        if payload.get('role') == BACKGROUND_ROLE:
            background += len(legs)
            continue
        if payload.get('role') != TASK_ROLE:
            continue
        for leg in legs:
            if leg.get('granted_at') is None:
                ungranted += 1
                continue
            waits.append((parse_instant(leg['granted_at']) - parse_instant(leg['arrived_at'])).total_seconds())
    return Sample(waits=tuple(waits), background_legs=background, ungranted_legs=ungranted)


def _report(db_path: Path, window: Window) -> int:
    sample = load_task_waits(db_path, window)
    span = f'[{window.start.isoformat()}, {window.end.isoformat()})'
    if not sample.waits:
        print(f'{db_path}: no task-role legs granted with arrival in {span}; no period to print')
        return 1
    raw = p95(sample.waits)
    print(f'{db_path}: task-role legs granted with arrival in {span}')
    print(
        f'n={len(sample.waits)} (excluded: {sample.background_legs} background legs, '
        f'{sample.ungranted_legs} task legs never granted)',
    )
    print(f'p95 wait (linear interpolation): {raw:.1f} s')
    print(f'{CONFIG_KEY}: {promotion_period(raw)}')
    return 0


def main(argv: list[str] | None = None) -> int:
    return run_cli(argv, description=__doc__, report=_report)


if __name__ == '__main__':
    sys.exit(main())
