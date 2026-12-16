"""The emit side of shared/src/shared/dispatch_acquire.py::is_dispatch_acquire (task 12593).

Readers of the event store (scripts/start_wait_report.py) tell a dispatch
``lock_acquired`` from every other acquire by its missing ``reason``. That rule
holds only while the scheduler's emit sites keep it, so this pins them: among
``Scheduler._emit_lock_event(EventType.lock_acquired, ...)`` calls in
scheduler.py, exactly one passes no reason, and none hides its keywords behind
a ``**`` splat. AST, not grep: a call spans lines. ``_emit_lock_event`` is the
single writer of lock events (test_lock_event_emit_site_guard.py), so its
callers are the scheduler's own methods.
"""

from __future__ import annotations

import ast
from pathlib import Path

from shared.dispatch_acquire import is_dispatch_acquire

_SCHEDULER = Path(__file__).resolve().parents[1] / 'src' / 'orchestrator' / 'scheduler.py'


def _acquire_sites() -> list[tuple[int, tuple[str | None, ...]]]:
    """``(line, keyword names)`` of each ``_emit_lock_event(EventType.lock_acquired, ...)`` call."""
    sites = []
    for node in ast.walk(ast.parse(_SCHEDULER.read_text(), filename=str(_SCHEDULER))):
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)):
            continue
        if node.func.attr != '_emit_lock_event' or not node.args:
            continue
        event = node.args[0]
        if isinstance(event, ast.Attribute) and event.attr == 'lock_acquired':
            sites.append((node.lineno, tuple(kw.arg for kw in node.keywords)))
    return sites


def test_the_scheduler_emits_lock_acquired_from_several_sites():
    assert len(_acquire_sites()) >= 2


def test_no_acquire_site_splats_its_keywords():
    splatted = [line for line, keywords in _acquire_sites() if None in keywords]
    assert not splatted, f'scheduler.py lines {splatted} pass ** to _emit_lock_event; is_dispatch_acquire cannot be pinned'


def test_exactly_one_acquire_site_is_a_dispatch():
    dispatch = [
        line for line, keywords in _acquire_sites()
        if is_dispatch_acquire(dict.fromkeys(name for name in keywords if name is not None))
    ]
    assert len(dispatch) == 1, (
        f'scheduler.py lock_acquired sites with no reason: lines {dispatch}. Only the dispatch acquire may omit '
        'one (shared/src/shared/dispatch_acquire.py); give every other acquire a reason.'
    )


def test_is_dispatch_acquire():
    assert is_dispatch_acquire({'modules': ['a.py'], 'priority': 'high'})
    assert not is_dispatch_acquire({'modules': ['a.py'], 'reason': 'plan_refinement'})
