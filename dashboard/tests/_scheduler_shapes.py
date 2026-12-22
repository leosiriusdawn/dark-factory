"""Scheduler rows, modules and pins in the shapes the collector in dashboard/src/dashboard/data/scheduler.py emits.

A row is scheduler.py::_compose_rows's, a module
scheduler.py::_module_contention_counts's, and a pin as
scheduler.py::collect_scheduler_state tags it. Each builder starts from the
value a task or module with no scheduler state gets; a keyword overrides a
field or adds one.
"""

from __future__ import annotations

from typing import Any


def scheduler_row(
    task_id: str, *, project: str = 'proj-a', project_root: str = '/srv/proj-a', **fields: Any,
) -> dict[str, Any]:
    return {
        'task_id': task_id,
        'title': f'Task {task_id} of {project}',
        'declared_priority': None,
        'effective_priority': None,
        'priority_differs': False,
        'skip_count': 0,
        'park_state': None,
        'age_seconds': 0,
        'lock_set': [],
        'pinned': False,
        'reserve_now': False,
        'boost_tier': None,
        'ttl_until': None,
        'pin_order': None,
        'project': project,
        'project_root': project_root,
        **fields,
    }


def scheduler_module(path: str, *, project: str = 'proj-a', **fields: Any) -> dict[str, Any]:
    return {
        'path': path,
        'holders': [],
        'holder': None,
        'at_holder_limit': False,
        'contention': 0,
        'project': project,
        'holder_project': None,
        'holder_live': None,
        'parked_by': None,
        'parked_by_project': None,
        'parked_owner_live': False,
        'park_stack': [],
        'has_dead_park': False,
        **fields,
    }


def scheduler_pin(
    task_id: str, order: int, *, project: str = 'proj-a', project_root: str = '/srv/proj-a',
) -> dict[str, Any]:
    return {'task_id': task_id, 'order': order, 'project': project, 'project_root': project_root}
