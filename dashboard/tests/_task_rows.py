"""A complete active /tasks row for tests, built from the encoder's one defaults table.

``dashboard/src/dashboard/data/tasks_wire.py::snapshot_entry`` refuses a row
lacking a defaulted key, so every canned row the route serves must carry them
all; building the row from ``ROW_DEFAULTS`` keeps that set in one place.
"""

from __future__ import annotations

import copy
from typing import Any

from dashboard.data.tasks_wire import ROW_DEFAULTS


def complete_task_row(uid: str, project: str, **overrides: Any) -> dict[str, Any]:
    """An active row of *project* with every defaulted key at its default, then *overrides*.

    Beside the defaults it carries the per-row keys ``active_tasks._build_task_row``
    gives a row and the ``deps`` an active row adds.
    """
    return {
        'id': uid,
        'title': '',
        'created_at': None,
        'meta_files': [],
        'deps': [],
        **copy.deepcopy(dict(ROW_DEFAULTS)),
        'project': project,
        **overrides,
    }
