"""Run static/redux/tasks_wire.js::expandTasksSnapshot from pytest, so the decoder exists in one copy only.

Executing it needs node: absent from PATH it skips, or fails when CI is set.
"""

from __future__ import annotations

import pathlib
from collections.abc import Mapping
from typing import Any

from _node_export import run_node_export

TASKS_WIRE_PATH = pathlib.Path(__file__).parent.parent / 'src/dashboard/static/redux/tasks_wire.js'


def expand_tasks_snapshot(snapshot: Mapping[str, Any]) -> dict[str, Any]:
    """The TASKS_SNAPSHOT value data.js holds once expandTasksSnapshot has run over *snapshot*."""
    return run_node_export(TASKS_WIRE_PATH, 'expandTasksSnapshot', snapshot)
