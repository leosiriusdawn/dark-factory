"""The /api/v2/dashboard/tasks wire encoding of one TASKS_SNAPSHOT entry; dashboard/src/dashboard/static/redux/tasks_wire.js::expandTasksSnapshot is its one inverse."""

from __future__ import annotations

import copy
from collections.abc import Mapping
from dataclasses import replace
from types import MappingProxyType
from typing import Any

from dashboard.data.active_tasks import IN_PROCESS_ROW_FIELDS
from dashboard.data.task_snapshot import TaskSnapshot

ROW_DEFAULTS: Mapping[str, Any] = MappingProxyType({
    'status': 'pending',
    'agent': None,
    'loops': 0,
    'attempts': 0,
    'lane': None,
    'phase': None,
    'lane_state': None,
    'runtime_offline': False,
    'runtime_status': 'ok',
    'queued_work': None,
    'claimant_run_id': None,
    'heartbeat_at': None,
    'stranded': False,
    'created_at_source': 'stamped',
    'train': None,
    'external_deps': [],
    'prd': None,
    'started': 0,
})


def _is_default(value: object, default: object) -> bool:
    """Type-strict, so ``False`` and ``0``, which the client reads apart, are never merged."""
    return type(value) is type(default) and value == default


def _require_keys(label: str, row: Mapping[str, Any], defaults: Mapping[str, Any]) -> None:
    if not defaults.keys() <= row.keys():
        raise ValueError(
            f"tasks row {label!r}/{row.get('id')!r} lacks {sorted(defaults.keys() - row.keys())}"
        )


def _compact_row(label: str, row: Mapping[str, Any], defaults: Mapping[str, Any]) -> dict[str, Any]:
    _require_keys(label, row, defaults)
    return {
        key: value
        for key, value in row.items()
        if key not in IN_PROCESS_ROW_FIELDS and not (key in defaults and _is_default(value, defaults[key]))
    }


def snapshot_entry(label: str, snapshot: TaskSnapshot) -> dict[str, object]:
    """*snapshot* as its ``TASKS_SNAPSHOT[label]`` entry crosses the wire; the unit is never mutated.

    A unit whose rows Datum holds a list serves each row without the
    in-process-only fields and without every key equal to its default, and
    the entry carries those defaults once, as ``row_defaults``:
    :data:`ROW_DEFAULTS` plus ``project`` set to *label*. A unit holding no
    row list serves exactly ``TaskSnapshot.to_wire``'s five keys.

    Raises:
        ValueError: If a row lacks a defaulted key, which it would otherwise
            decode as holding the default.
    """
    rows = snapshot.rows.value
    if not isinstance(rows, list):
        return snapshot.to_wire()
    defaults = {**ROW_DEFAULTS, 'project': label}
    compact_rows = replace(snapshot.rows, value=[_compact_row(label, row, defaults) for row in rows])
    return {**replace(snapshot, rows=compact_rows).to_wire(), 'row_defaults': copy.deepcopy(defaults)}
